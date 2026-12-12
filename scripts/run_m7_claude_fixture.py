"""Verify the pinned Claude Code CLI against a private canned Messages endpoint."""

import json
import os
import re
import shutil
import subprocess
import time
from contextlib import ExitStack
from hashlib import file_digest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Thread
from typing import BinaryIO, Literal, cast

from run_m7_fixture import PipeFrames, fixture_main, isolate_loopback

from continuum.artifacts import staged_output
from continuum.checkpoints import CheckpointStore
from continuum.core.canonical import decode, digest, encode
from continuum.core.errors import ArtifactIntegrityError, CapabilityError
from continuum.core.models import Digest, VersionedRecord
from continuum.native import (
    CLAUDE_VERSION,
    MAX_NATIVE_FRAME_BYTES,
    ClaudeObservation,
    NativeProtocolError,
    observe_claude_turn,
)

_BINARY_DIGEST = "sha256:bfcf0ae2dbf94b2b6a106074aabf3938b9a10889c3b678e4cb5a00c03274d5d5"
_SOURCE = "CONTINUUM_CLAUDE_SOURCE"
_ALTERNATIVE = "CONTINUUM_CLAUDE_ALTERNATIVE"
_HISTORY = ((_SOURCE,), (_SOURCE, _ALTERNATIVE))
_ANSWERS = ("total_units,3", "total_units,12")


class ClaudeFixtureEvidence(VersionedRecord):
    cli_version: Literal["2.1.235"] = CLAUDE_VERSION
    sdk_package_version: Literal["0.2.140"] = "0.2.140"
    binary_digest: Digest
    source: ClaudeObservation
    alternative: ClaudeObservation
    mock_user_history: tuple[tuple[str, ...], ...]
    paid_calls: Literal[0] = 0


class FixtureMessages(BaseHTTPRequestHandler):
    requests: list[tuple[str, ...]] = []

    def log_message(self, _format: str, *args: object) -> None:
        return

    def do_POST(self) -> None:
        size = int(self.headers.get("Content-Length", "0"))
        index = len(self.requests)
        if (
            self.path.partition("?")[0] != "/v1/messages"
            or not 0 < size <= MAX_NATIVE_FRAME_BYTES
            or index >= len(_HISTORY)
        ):
            self.send_error(400)
            return
        request = json.loads(self.rfile.read(size))
        messages = request["messages"]
        user_text = json.dumps(
            [msg.get("content") for msg in messages if msg.get("role") == "user"]
        )
        prompts = tuple(re.findall(r"CONTINUUM_CLAUDE_[A-Z_]+", user_text))
        assistant_text = json.dumps(
            [msg.get("content") for msg in messages if msg.get("role") == "assistant"]
        )
        if prompts != _HISTORY[index] or (index == 1 and _ANSWERS[0] not in assistant_text):
            self.send_error(400)
            return
        self.requests.append(prompts)
        events = (
            {
                "type": "message_start",
                "message": {
                    "id": f"msg_continuum_fixture_{index}",
                    "type": "message",
                    "role": "assistant",
                    "model": "claude-sonnet-4-6",
                    "content": [],
                    "stop_reason": None,
                    "stop_sequence": None,
                    "usage": {"input_tokens": 4, "output_tokens": 0},
                },
            },
            {
                "type": "content_block_start",
                "index": 0,
                "content_block": {"type": "text", "text": ""},
            },
            {
                "type": "content_block_delta",
                "index": 0,
                "delta": {"type": "text_delta", "text": _ANSWERS[index]},
            },
            {"type": "content_block_stop", "index": 0},
            {
                "type": "message_delta",
                "delta": {"stop_reason": "end_turn", "stop_sequence": None},
                "usage": {"output_tokens": 3},
            },
            {"type": "message_stop"},
        )
        body = "".join(
            f"event: {event['type']}\ndata: {json.dumps(event)}\n\n" for event in events
        ).encode()
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)


def _copy_dependencies(binary: Path, root: Path) -> None:
    # The caller has verified the vendor executable before invoking ldd.
    runtime = subprocess.check_output(("ldd", binary), text=True, timeout=10)
    for library in re.findall(r"(/[^\s]+)\s+\(0x", runtime):
        target = root / library.lstrip("/")
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(library, target)


def _prepare(root: Path, binary: Path, port: int, cleanup: ExitStack) -> dict[str, str]:
    home = Path(os.environ["HOME"])
    if (
        not home.is_absolute()
        or len(home.parts) < 2
        or ".." in home.parts
        or "\n" in str(home)
        or ":" in str(home)
    ):
        raise CapabilityError("the Linux account home path is unsuitable for this fixture")
    for folder in (
        "usr/bin",
        "bin",
        "tmp",
        "work/source",
        "work/alternative",
        "etc",
        "dev",
        "proc",
    ):
        (root / folder).mkdir(parents=True, exist_ok=True)
    (root / home.relative_to("/")).mkdir(parents=True, exist_ok=True)
    executable = root / "usr/bin/claude"
    shutil.copy2(binary, executable)
    with executable.open("rb") as file:
        if "sha256:" + file_digest(file, "sha256").hexdigest() != _BINARY_DIGEST:
            raise CapabilityError("the fixture requires the verified bundled Claude Code binary")
    executable.chmod(0o700)
    _copy_dependencies(executable, root)
    shell = Path("/bin/sh")
    shutil.copy2(shell, root / "bin/sh")
    _copy_dependencies(shell, root)
    (root / "etc/passwd").write_text(f"root:x:0:0:root:{home}:/bin/sh\n", encoding="utf-8")
    (root / "etc/group").write_text("root:x:0:\n", encoding="utf-8")
    procfs = root / "proc"
    subprocess.run(
        ("mount", "-t", "proc", "-o", "ro,nosuid,nodev,noexec", "proc", procfs), check=True
    )
    cleanup.callback(subprocess.run, ("umount", "-l", procfs), check=True)
    for device in ("null", "urandom"):
        target = root / "dev" / device
        target.touch()
        subprocess.run(("mount", "--bind", f"/dev/{device}", target), check=True)
        cleanup.callback(subprocess.run, ("umount", "-l", target), check=True)
    return {
        "HOME": str(home),
        "USER": "root",
        "LOGNAME": "root",
        "TMPDIR": "/tmp",
        "PATH": "/usr/bin:/bin",
        "SHELL": "/bin/sh",
        "CI": "true",
        "TERM": "dumb",
        "ANTHROPIC_BASE_URL": f"http://127.0.0.1:{port}",
        "ANTHROPIC_API_KEY": "continuum-fixture-only",
        "CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC": "1",
    }


def _turn(
    command: tuple[str, ...], env: dict[str, str], cwd: str, prompt: str, parent: str | None = None
) -> ClaudeObservation:
    fork_args = ("--resume", parent, "--fork-session") if parent is not None else ()
    with subprocess.Popen(
        (
            *command,
            cwd,
            "--print",
            "--verbose",
            "--output-format",
            "stream-json",
            "--tools",
            "",
            "--model",
            "claude-sonnet-4-6",
            "--max-turns",
            "1",
            "--permission-mode",
            "default",
            *fork_args,
            prompt,
        ),
        env=env,
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.DEVNULL,
    ) as process:
        try:
            reader = PipeFrames(cast(BinaryIO, process.stdout))
            deadline = time.monotonic() + 25
            frames = (reader.read(deadline), reader.read(deadline), reader.read(deadline))
            if process.wait(timeout=max(0, deadline - time.monotonic())) != 0:
                raise NativeProtocolError("Claude Code fixture exited unsuccessfully")
            reader.assert_closed()
            return observe_claude_turn(CLAUDE_VERSION, frames, expected_cwd=cwd)
        finally:
            if process.poll() is None:
                process.kill()
                process.wait(timeout=5)


def _inside(binary: Path, output: Path) -> None:
    isolate_loopback()
    with (
        staged_output(output) as stage,
        TemporaryDirectory(prefix="continuum-claude-jail-") as temporary,
        ExitStack() as cleanup,
    ):
        root = Path(temporary)
        mock = cleanup.enter_context(ThreadingHTTPServer(("127.0.0.1", 0), FixtureMessages))
        FixtureMessages.requests = []
        Thread(target=mock.serve_forever, daemon=True).start()
        cleanup.callback(mock.shutdown)
        env = _prepare(root, binary, mock.server_port, cleanup)
        command = (
            "/usr/sbin/chroot",
            str(root),
            "/bin/sh",
            "-c",
            'cd "$1" || exit; shift; exec /usr/bin/claude "$@"',
            "fixture",
        )
        version = subprocess.check_output(
            (*command, "/work/source", "--version"), env=env, text=True, timeout=15
        )
        if version.strip() != f"{CLAUDE_VERSION} (Claude Code)":
            raise CapabilityError(f"native fixture requires Claude Code {CLAUDE_VERSION}")
        source = _turn(command, env, "/work/source", _SOURCE)
        alternative = _turn(
            command, env, "/work/alternative", _ALTERNATIVE, parent=source.session_id
        )
        if (
            alternative.session_id == source.session_id
            or tuple(FixtureMessages.requests) != _HISTORY
            or (source.assistant_digest, alternative.assistant_digest)
            != tuple(digest(answer.encode()) for answer in _ANSWERS)
        ):
            raise ArtifactIntegrityError("Claude Code did not prove the expected native fork")
        evidence = ClaudeFixtureEvidence(
            binary_digest=_BINARY_DIGEST,
            source=source,
            alternative=alternative,
            mock_user_history=tuple(FixtureMessages.requests),
        )
        store = CheckpointStore(stage)
        events = b"".join(encode(item) + b"\n" for item in (source, alternative))
        if tuple(decode(ClaudeObservation, line) for line in events.splitlines()) != (
            source,
            alternative,
        ):
            raise ArtifactIntegrityError("Claude Code observations failed canonical verification")
        store.write_named("observations.jsonl", data=events)
        store.write_named("report.json", data=encode(evidence))
    print(encode(evidence).decode())


if __name__ == "__main__":
    fixture_main(__doc__, Path(__file__), "--claude-bin", _inside)
