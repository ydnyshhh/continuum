"""Exercise the pinned native Codex protocol against a private canned model."""

import argparse
import json
import os
import select
import shutil
import subprocess
import sys
import time
from collections.abc import Callable
from contextlib import ExitStack
from hashlib import file_digest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Thread
from typing import BinaryIO, Literal, cast

from continuum.artifacts import staged_output
from continuum.backends.workspace import checked_tree, read_tree
from continuum.checkpoints import CheckpointStore, EnvironmentSnapshot
from continuum.core.canonical import decode, digest, encode
from continuum.core.errors import ArtifactIntegrityError, CapabilityError
from continuum.core.models import Digest, Record, Reward, VersionedRecord, WorkspaceFragment
from continuum.native import (
    CODEX_VERSION,
    MAX_NATIVE_FRAME_BYTES,
    CodexAppServer,
    NativeObservation,
    NativeProtocolError,
    NativeThread,
    NativeTurn,
)

_SOURCE = "CONTINUUM_FIXTURE_SOURCE"
_ORIGINAL = "CONTINUUM_FIXTURE_ORIGINAL"
_ALTERNATIVE = "CONTINUUM_FIXTURE_ALTERNATIVE"
_PROMPTS = (_SOURCE, _ORIGINAL, _ALTERNATIVE)
_CWD = frozenset(("/work/parent", "/work/original", "/work/alternative"))
_PROVIDER = "continuum_fixture"
_BINARY_DIGEST = "sha256:a2a05dafaa1acb002a45eaec0a462de5b13694fcfcd7bc43305f14781ce7be14"


class FixtureBranch(Record):
    thread: NativeThread
    inherited_history: tuple[Digest, ...]
    continued_turn: NativeTurn
    reward: Reward


class CodexFixtureEvidence(VersionedRecord):
    cli_version: Literal["0.145.0"] = CODEX_VERSION
    binary_digest: Digest
    source: NativeThread
    completed_source_turn: NativeTurn
    workspace_digest: Digest
    original: FixtureBranch
    alternative: FixtureBranch
    mock_requests: tuple[tuple[str, ...], ...]
    workspace_byte_isolation: Literal[True] = True
    paid_calls: Literal[0] = 0


class FixtureResponses(BaseHTTPRequestHandler):
    requests: list[tuple[str, ...]] = []

    def log_message(self, _format: str, *args: object) -> None:
        return

    def do_POST(self) -> None:
        size = int(self.headers.get("Content-Length", "0"))
        if (
            self.path != "/v1/responses"
            or not 0 < size <= MAX_NATIVE_FRAME_BYTES
            or len(self.requests) >= len(_PROMPTS)
        ):
            self.send_error(400)
            return
        payload = json.loads(self.rfile.read(size))
        inputs = tuple(
            fragment["text"]
            for item in payload["input"]
            if item.get("role") == "user"
            for fragment in item.get("content", ())
            if fragment.get("text") in _PROMPTS
        )
        stage = len(self.requests)
        expected = (_SOURCE,) if stage == 0 else (_SOURCE, _PROMPTS[stage])
        if inputs != expected:
            self.send_error(400)
            return
        self.requests.append(inputs)
        response_id = f"response_{stage}"
        answer = "total_units,12" if stage == 2 else "total_units,3"
        item = {
            "id": f"message_{stage}",
            "type": "message",
            "role": "assistant",
            "content": [{"type": "output_text", "text": answer}],
        }
        usage = {
            "input_tokens": 4,
            "input_tokens_details": None,
            "output_tokens": 3,
            "output_tokens_details": None,
            "total_tokens": 7,
        }
        events = (
            {"type": "response.created", "response": {"id": response_id}},
            {"type": "response.output_item.added", "item": item},
            {"type": "response.output_item.done", "item": item},
            {"type": "response.completed", "response": {"id": response_id, "usage": usage}},
        )
        body = "".join(
            f"event: {event['type']}\ndata: {json.dumps(event)}\n\n" for event in events
        ).encode()
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)


class PipeFrames:
    """Bounded newline reads through a Linux process pipe."""

    def __init__(self, pipe: BinaryIO) -> None:
        self._fd = pipe.fileno()
        self._pending = bytearray()

    def read(self, deadline: float) -> bytes:
        while True:
            newline = self._pending.find(b"\n")
            if newline >= 0:
                line = bytes(self._pending[: newline + 1])
                del self._pending[: newline + 1]
                return line
            if len(self._pending) >= MAX_NATIVE_FRAME_BYTES:
                raise ArtifactIntegrityError("native pipe frame exceeds its byte limit")
            remaining = deadline - time.monotonic()
            if remaining <= 0 or not select.select([self._fd], [], [], remaining)[0]:
                raise NativeProtocolError("native pipe timed out")
            chunk = os.read(self._fd, min(16_384, MAX_NATIVE_FRAME_BYTES - len(self._pending)))
            if not chunk:
                raise NativeProtocolError("native app server disconnected")
            self._pending.extend(chunk)

    def assert_closed(self) -> None:
        if self._pending or not select.select([self._fd], [], [], 1)[0] or os.read(self._fd, 1):
            raise NativeProtocolError("native pipe contained additional frames or failed to close")


def _native_environment(root: Path, binary: Path, port: int) -> dict[str, str]:
    user_home = Path(os.environ["HOME"])
    if (
        not user_home.is_absolute()
        or len(user_home.parts) < 2
        or ".." in user_home.parts
        or "\n" in str(user_home)
        or ":" in str(user_home)
    ):
        raise CapabilityError("the Linux account home path is unsuitable for this fixture")
    private_home = root / user_home.relative_to("/")
    for path in (
        private_home / ".codex",
        root / "usr/bin",
        root / "work/parent",
        root / "etc",
        root / "proc",
        root / "tmp",
        root / "dev",
    ):
        path.mkdir(parents=True, exist_ok=True)
    executable = root / "usr/bin/codex"
    shutil.copy2(binary, executable)
    with executable.open("rb") as file:
        if "sha256:" + file_digest(file, "sha256").hexdigest() != _BINARY_DIGEST:
            raise CapabilityError("the fixture requires the verified Codex AMD64 Linux binary")
    executable.chmod(0o700)
    (root / "etc/passwd").write_text(f"root:x:0:0:root:{user_home}:/bin/sh\n", encoding="utf-8")
    (root / "etc/group").write_text("root:x:0:\n", encoding="utf-8")
    (root / "work/parent/orders.csv").write_bytes(b"quantity\n1\n2\n9\n")
    (private_home / ".codex/config.toml").write_text(
        'model = "gpt-5.2"\n'
        f'model_provider = "{_PROVIDER}"\n'
        'cli_auth_credentials_store = "ephemeral"\n'
        'sandbox_mode = "read-only"\napproval_policy = "never"\nweb_search = "disabled"\n'
        "[analytics]\nenabled = false\n"
        f'[model_providers.{_PROVIDER}]\nname = "Continuum fixture"\n'
        f'base_url = "http://127.0.0.1:{port}/v1"\nwire_api = "responses"\n'
        "requires_openai_auth = false\nrequest_max_retries = 0\nstream_max_retries = 0\n",
        encoding="utf-8",
    )
    return {
        "HOME": str(user_home),
        "USER": "root",
        "LOGNAME": "root",
        "PATH": "/usr/bin",
        "TMPDIR": "/tmp",
    }


def _materialize(destination: Path, fragment: WorkspaceFragment) -> None:
    destination.mkdir()
    for entry, content in checked_tree(fragment):
        target = destination / entry.path
        if entry.kind == "directory":
            target.mkdir()
        else:
            with target.open("xb") as file:
                file.write(content)


def _capture_workspace(stage: Path, root: Path) -> WorkspaceFragment:
    parent = read_tree(root / "work/parent")
    store = CheckpointStore(stage)
    ref = store.put(EnvironmentSnapshot(fragment=parent))
    snapshot = store.get(EnvironmentSnapshot, ref).fragment
    if not isinstance(snapshot, WorkspaceFragment) or snapshot != parent:
        raise ArtifactIntegrityError("native fixture could not verify its workspace snapshot")
    for branch in ("original", "alternative"):
        path = root / "work" / branch
        _materialize(path, snapshot)
        if read_tree(path) != snapshot:
            raise ArtifactIntegrityError("native branch workspace did not match its snapshot")
    return snapshot


def _validate_workspace_isolation(root: Path, snapshot: WorkspaceFragment) -> None:
    for cwd in _CWD:
        if read_tree(root / cwd.lstrip("/")) != snapshot:
            raise ArtifactIntegrityError("native fixture unexpectedly changed workspace bytes")
    marker = root / "work/original/orders.csv"
    marker.write_bytes(b"quantity\n0\n")
    for name in ("parent", "alternative"):
        if read_tree(root / "work" / name) != snapshot:
            raise ArtifactIntegrityError("native fork workspaces were not independent copies")


def _reward(turn: NativeTurn) -> Reward:
    if turn.status != "completed" or len(turn.assistant_digests) != 1:
        raise NativeProtocolError("fixture requires one completed native assistant answer")
    return 1 if turn.assistant_digests[0] == digest(b"total_units,12") else 0


def _exercise(client: CodexAppServer, root: Path, stage: Path) -> CodexFixtureEvidence:
    client.initialize()
    source = client.start("/work/parent")
    source_turn = client.turn(source, _SOURCE)
    if source_turn.status != "completed" or source_turn.observed_usage is None:
        raise NativeProtocolError("the synthetic source did not reach its observed turn boundary")
    root_history = client.history(source)
    snapshot = _capture_workspace(stage, root)
    original = client.fork(source, "/work/original")
    alternative = client.fork(source, "/work/alternative")
    original_turn = client.turn(original, _ORIGINAL)
    alternative_turn = client.turn(alternative, _ALTERNATIVE)
    if client.history(source) != root_history:
        raise ArtifactIntegrityError("continuing native forks mutated their source thread")
    _validate_workspace_isolation(root, snapshot)
    first_reward = _reward(original_turn)
    second_reward = _reward(alternative_turn)
    if (first_reward, second_reward) != (0, 1) or len(FixtureResponses.requests) != 3:
        raise ArtifactIntegrityError("native fixture diverged from its declared control outcomes")
    ref = CheckpointStore(stage).put(EnvironmentSnapshot(fragment=snapshot))
    return CodexFixtureEvidence(
        binary_digest=_BINARY_DIGEST,
        source=source,
        completed_source_turn=source_turn,
        workspace_digest=ref.digest,
        original=FixtureBranch(
            thread=original,
            inherited_history=root_history,
            continued_turn=original_turn,
            reward=first_reward,
        ),
        alternative=FixtureBranch(
            thread=alternative,
            inherited_history=root_history,
            continued_turn=alternative_turn,
            reward=second_reward,
        ),
        mock_requests=tuple(FixtureResponses.requests),
    )


def isolate_loopback() -> None:
    links = subprocess.check_output(("ip", "-o", "link", "show"), text=True).splitlines()
    if os.getpid() != 1 or len(links) != 1 or ": lo:" not in links[0]:
        raise CapabilityError("native fixture requires private PID and loopback-only networking")
    subprocess.run(("ip", "link", "set", "lo", "up"), check=True)


def _inside(binary: Path, output: Path) -> None:
    isolate_loopback()
    with (
        staged_output(output) as stage,
        TemporaryDirectory(prefix="continuum-native-jail-") as temporary,
        ExitStack() as cleanup,
    ):
        root = Path(temporary)
        mock = cleanup.enter_context(ThreadingHTTPServer(("127.0.0.1", 0), FixtureResponses))
        FixtureResponses.requests = []
        Thread(target=mock.serve_forever, daemon=True).start()
        cleanup.callback(mock.shutdown)
        env = _native_environment(root, binary, mock.server_port)
        procfs = root / "proc"
        subprocess.run(
            ("mount", "-t", "proc", "-o", "ro,nosuid,nodev,noexec", "proc", procfs), check=True
        )
        cleanup.callback(subprocess.run, ("umount", "-l", procfs), check=True)
        command = ("/usr/sbin/chroot", str(root), "/usr/bin/codex")
        version = subprocess.check_output((*command, "--version"), env=env, text=True, timeout=15)
        if version.strip() != f"codex-cli {CODEX_VERSION}":
            raise CapabilityError(f"native fixture requires Codex CLI {CODEX_VERSION}")
        with subprocess.Popen(
            (*command, "app-server", "--listen", "stdio://"),
            env=env,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
        ) as process:
            writer, reader = cast(BinaryIO, process.stdin), cast(BinaryIO, process.stdout)

            def write(frame: bytes) -> None:
                writer.write(frame)
                writer.flush()

            client = CodexAppServer(
                CODEX_VERSION,
                write,
                PipeFrames(reader).read,
                provider=_PROVIDER,
                allowed_cwds=_CWD,
            )
            try:
                report = _exercise(client, root, stage)
            finally:
                process.terminate()
                try:
                    process.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait(timeout=5)
        store = CheckpointStore(stage)
        events = b"".join(encode(item) + b"\n" for item in client.observations)
        if not events or any(
            decode(NativeObservation, line).sequence != index
            for index, line in enumerate(events.splitlines())
        ):
            raise ArtifactIntegrityError("native evidence is missing its ordered observations")
        store.write_named("observations.jsonl", data=events)
        store.write_named("report.json", data=encode(report))
    print(encode(report).decode())


def fixture_main(
    description: str | None,
    script: Path,
    binary_option: str,
    run: Callable[[Path, Path], None],
) -> None:
    parser = argparse.ArgumentParser(description=description)
    parser.add_argument(binary_option, dest="binary", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--isolated-entry", action="store_true", help=argparse.SUPPRESS)
    args = parser.parse_args()
    if not sys.platform.startswith("linux"):
        raise CapabilityError("the verified native fixture runner requires Linux user namespaces")
    binary = args.binary.resolve(strict=True)
    output = args.output.absolute()
    if args.isolated_entry:
        run(binary, output)
    else:
        if os.getuid() == 0:
            raise CapabilityError("run the fixture from an unprivileged Linux account")
        subprocess.run(
            (
                "unshare",
                "--user",
                "--map-root-user",
                "--mount",
                "--net",
                "--pid",
                "--fork",
                "--kill-child",
                sys.executable,
                str(script.resolve()),
                binary_option,
                str(binary),
                "--output",
                str(output),
                "--isolated-entry",
            ),
            check=True,
            timeout=150,
        )


if __name__ == "__main__":
    fixture_main(__doc__, Path(__file__), "--codex-bin", _inside)
