"""Explicit pinned Claude experiment with one disposable Read-only fixture file."""

import json
import re
import subprocess
import time
from contextlib import ExitStack
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Thread
from typing import BinaryIO, Literal, cast
from uuid import UUID

from ..artifacts import staged_output
from ..backends.workspace import read_tree
from ..cas import workspace_digest
from ..checkpoints import CheckpointStore, EnvironmentSnapshot
from ..core.canonical import decode, digest, encode
from ..core.errors import ArtifactIntegrityError
from ..core.models import Digest, Record, VersionedRecord, WorkspaceFragment
from ..native import MAX_NATIVE_FRAME_BYTES, NativeID, NativeProtocolError, decode_native_frame
from ._claude import fixture_command, fixture_reply, prepare_fixture, text_turn
from ._process import PipeFrames, isolate_loopback, materialize_workspace
from ._profiles import native_profile

_PROFILE = native_profile("claude-code")
_SOURCE_PROMPT = "CONTINUUM_WORKSPACE_SOURCE"
_ARM_PROMPT = "CONTINUUM_WORKSPACE_CHECK"
_SOURCE_ANSWER = "source-ready"
_TOOL_ID = "toolu_continuum_workspace"
_MARKER = b"continuum synthetic workspace marker\n"
_CHANGED = b"continuum changed workspace control\n"
_CWD = ("/work/restored", "/work/changed")
_READ_TAIL = re.compile(
    r"2(?:\n\n<system-reminder>\n<total_tokens>[0-9]+ tokens left</total_tokens>"
    r"\n</system-reminder>)?"
)


class ClaudeWorkspaceArm(Record):
    session_id: NativeID
    cwd: str
    declared_workspace_digest: Digest
    observed_file_digest: Digest
    reported_turns: Literal[2] = 2


class ClaudeWorkspaceProbe(VersionedRecord):
    cli_version: str
    binary_digest: Digest
    source_session_id: NativeID
    source_snapshot: Digest
    restored: ClaudeWorkspaceArm
    changed_control: ClaudeWorkspaceArm
    requests: Literal[5] = 5
    tools: tuple[Literal["Read"]] = ("Read",)
    paid_calls: Literal[0] = 0


def _blocks(messages: list[dict[str, object]], *, role: str) -> tuple[dict[str, object], ...]:
    items: list[dict[str, object]] = []
    for msg in messages:
        content = msg.get("content")
        if msg.get("role") == role and isinstance(content, list):
            items.extend(
                cast(dict[str, object], item)
                for item in cast(list[object], content)
                if isinstance(item, dict)
            )
    return tuple(items)


def _read_marker(result: dict[str, object], expected: bytes) -> bool:
    content = result.get("content")
    if result.get("is_error") is True or not isinstance(content, str):
        return False
    numbered_line, _, remaining = content.partition("\n")
    return (
        numbered_line == "1\t" + expected.decode().rstrip("\n")
        and _READ_TAIL.fullmatch(remaining) is not None
    )


def _reply(index: int, *, cwd: str | None, answer: str) -> bytes:
    tool = cwd is not None
    event_content: dict[str, object] = (
        {"type": "tool_use", "id": _TOOL_ID, "name": "Read", "input": {}}
        if tool
        else {"type": "text", "text": ""}
    )
    delta: dict[str, object] = (
        {
            "type": "input_json_delta",
            "partial_json": json.dumps({"file_path": f"{cwd}/marker.txt"}),
        }
        if tool
        else {"type": "text_delta", "text": answer}
    )
    return fixture_reply(
        index,
        content=event_content,
        delta=delta,
        stop_reason="tool_use" if tool else "end_turn",
        id_prefix="workspace",
    )


class _WorkspaceMessages(BaseHTTPRequestHandler):
    requests: int = 0
    observed_files: list[Digest] = []

    def log_message(self, format: str, *args: object) -> None:
        return

    def do_POST(self) -> None:
        try:
            length = int(self.headers.get("Content-Length", "0"))
            if self.path.partition("?")[0] != "/v1/messages" or not (
                0 < length < MAX_NATIVE_FRAME_BYTES
            ):
                raise ValueError("unexpected fixture request")
            request = decode_native_frame(self.rfile.read(length) + b"\n")
            response = self._response(request)
        except (ArtifactIntegrityError, ValueError, TypeError, AttributeError):
            self.send_error(400)
            return
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.send_header("Content-Length", str(len(response)))
        self.end_headers()
        self.wfile.write(response)

    @classmethod
    def _response(cls, request: dict[str, object]) -> bytes:
        index = cls.requests
        if index >= 5:
            raise ValueError("request budget exhausted")
        messages = cast(list[dict[str, object]], request.get("messages"))
        tools = cast(list[dict[str, object]], request.get("tools") or [])
        prompts = tuple(
            item.get("text")
            for item in _blocks(messages, role="user")
            if item.get("type") == "text"
        )
        if index == 0:
            if tools or _SOURCE_PROMPT not in prompts:
                raise ValueError("source request must contain its prompt and no tools")
            body = _reply(index, cwd=None, answer=_SOURCE_ANSWER)
        else:
            assistant = _blocks(messages, role="assistant")
            if (
                _SOURCE_PROMPT not in prompts
                or _ARM_PROMPT not in prompts
                or not any(
                    item.get("type") == "text" and item.get("text") == _SOURCE_ANSWER
                    for item in assistant
                )
                or [tool.get("name") for tool in tools] != ["Read"]
            ):
                raise ValueError("branch did not inherit history or expose only Read")
            cwd = _CWD[(index - 1) // 2]
            if index % 2:
                body = _reply(index, cwd=cwd, answer="")
            else:
                results = tuple(
                    item
                    for item in _blocks(messages, role="user")
                    if item.get("type") == "tool_result"
                )
                expected = _MARKER if index == 2 else _CHANGED
                if (
                    len(results) != 1
                    or results[0].get("tool_use_id") != _TOOL_ID
                    or not _read_marker(results[0], expected)
                    or not any(
                        item.get("type") == "tool_use"
                        and item.get("id") == _TOOL_ID
                        and item.get("name") == "Read"
                        and item.get("input") == {"file_path": f"{cwd}/marker.txt"}
                        for item in assistant
                    )
                ):
                    raise ValueError("branch did not observe its expected file")
                cls.observed_files.append(digest(expected))
                body = _reply(index, cwd=None, answer="file-verified")
        cls.requests += 1
        return body


def _check_branch(frames: tuple[dict[str, object], ...], *, cwd: str, parent: str) -> str:
    start, _, _, _, finish = frames
    session_id = start.get("session_id")
    if (
        not isinstance(session_id, str)
        or session_id == parent
        or any(frame.get("session_id") != session_id for frame in frames)
        or tuple(frame.get("type") for frame in frames)
        != ("system", "assistant", "user", "assistant", "result")
        or start.get("subtype") != "init"
        or start.get("cwd") != cwd
        or start.get("claude_code_version") != _PROFILE.cli_version
        or start.get("permissionMode") != "default"
        or start.get("tools") != ["Read"]
        or start.get("mcp_servers") != []
        or finish.get("subtype") != "success"
        or finish.get("is_error") is not False
        or type(finish.get("num_turns")) is not int
        or finish.get("num_turns") != 2
        or finish.get("stop_reason") != "end_turn"
        or finish.get("result") != "file-verified"
    ):
        raise ArtifactIntegrityError("Claude workspace experiment failed its visible boundary")
    try:
        if str(UUID(session_id)) != session_id:
            raise ValueError("noncanonical UUID")
    except ValueError as error:
        raise ArtifactIntegrityError("Claude workspace fork has an invalid identity") from error
    return session_id


def _branch(command: tuple[str, ...], env: dict[str, str], *, cwd: str, parent: str) -> str:
    with subprocess.Popen(
        (
            *command,
            cwd,
            "--print",
            "--verbose",
            "--output-format",
            "stream-json",
            "--tools",
            "Read",
            "--allowedTools",
            "Read",
            "--model",
            "claude-sonnet-4-6",
            "--max-turns",
            "2",
            "--permission-mode",
            "default",
            "--resume",
            parent,
            "--fork-session",
            "--",
            _ARM_PROMPT,
        ),
        env=env,
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.DEVNULL,
    ) as process:
        try:
            reader = PipeFrames(cast(BinaryIO, process.stdout))
            deadline = time.monotonic() + 25
            frames = tuple(decode_native_frame(reader.read(deadline)) for _ in range(5))
            if process.wait(timeout=max(0, deadline - time.monotonic())) != 0:
                raise NativeProtocolError("Claude workspace probe exited unsuccessfully")
            reader.assert_closed()
            return _check_branch(frames, cwd=cwd, parent=parent)
        finally:
            if process.poll() is None:
                process.kill()
                process.wait(timeout=5)


def _exercise(
    command: tuple[str, ...], env: dict[str, str], root: Path, store: CheckpointStore
) -> ClaudeWorkspaceProbe:
    source_path = root / "work/source"
    (source_path / "marker.txt").write_bytes(_MARKER)
    source = text_turn(command, env, "/work/source", _SOURCE_PROMPT)
    declared = read_tree(source_path)
    ref = store.put(EnvironmentSnapshot(fragment=declared))
    snapshot = store.get(EnvironmentSnapshot, ref).fragment
    if not isinstance(snapshot, WorkspaceFragment) or snapshot != declared:
        raise ArtifactIntegrityError("Claude workspace fixture failed snapshot verification")
    paths = tuple(root / cwd.lstrip("/") for cwd in _CWD)
    for path in paths:
        materialize_workspace(path, snapshot)
        if read_tree(path) != snapshot:
            raise ArtifactIntegrityError("Claude workspace fork did not restore declared bytes")
    (paths[1] / "marker.txt").write_bytes(_CHANGED)
    pre_run = tuple(read_tree(path) for path in paths)
    children = tuple(_branch(command, env, cwd=cwd, parent=source.session_id) for cwd in _CWD)
    if (
        children[0] == children[1]
        or _WorkspaceMessages.requests != 5
        or tuple(_WorkspaceMessages.observed_files) != (digest(_MARKER), digest(_CHANGED))
        or tuple(read_tree(path) for path in paths) != pre_run
        or pre_run[0] != snapshot
        or pre_run[1] == snapshot
        or read_tree(source_path) != snapshot
    ):
        raise ArtifactIntegrityError("Claude workspace probe failed its paired negative control")
    arms = tuple(
        ClaudeWorkspaceArm(
            session_id=child,
            cwd=cwd,
            declared_workspace_digest=workspace_digest(tree),
            observed_file_digest=observed,
        )
        for child, cwd, tree, observed in zip(
            children, _CWD, pre_run, _WorkspaceMessages.observed_files, strict=True
        )
    )
    return ClaudeWorkspaceProbe(
        cli_version=_PROFILE.cli_version,
        binary_digest=_PROFILE.binary_digest,
        source_session_id=source.session_id,
        source_snapshot=ref.digest,
        restored=arms[0],
        changed_control=arms[1],
    )


def run(binary: Path, output: Path) -> None:
    isolate_loopback()
    with (
        staged_output(output) as stage,
        TemporaryDirectory(prefix="continuum-claude-workspace-probe-") as temporary,
        ExitStack() as cleanup,
    ):
        root = Path(temporary)
        mock = cleanup.enter_context(ThreadingHTTPServer(("127.0.0.1", 0), _WorkspaceMessages))
        _WorkspaceMessages.requests = 0
        _WorkspaceMessages.observed_files = []
        Thread(target=mock.serve_forever, daemon=True).start()
        cleanup.callback(mock.shutdown)
        env = prepare_fixture(root, binary, mock.server_port, cleanup)
        command = fixture_command(root)
        version = subprocess.check_output(
            (*command, "/work/source", "--version"), env=env, text=True, timeout=15
        )
        if version.strip() != _PROFILE.command_version:
            raise NativeProtocolError("Claude Code workspace probe requires the pinned CLI")
        store = CheckpointStore(stage)
        report = _exercise(command, env, root, store)
        payload = encode(report)
        store.write_named("report.json", data=payload)
        if decode(ClaudeWorkspaceProbe, store.read_named("report.json", limit=4096)) != report:
            raise ArtifactIntegrityError(
                "Claude workspace probe did not publish canonical evidence"
            )
    print(payload.decode())
