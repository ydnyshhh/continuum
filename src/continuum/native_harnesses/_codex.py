"""Exercise the pinned native Codex protocol against a private canned model."""

import json
import shutil
import subprocess
from contextlib import ExitStack
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Thread
from typing import BinaryIO, cast

from ..artifacts import staged_output
from ..backends.workspace import read_tree
from ..checkpoints import CheckpointStore, EnvironmentSnapshot
from ..core.canonical import digest, encode
from ..core.errors import ArtifactIntegrityError, CapabilityError
from ..core.models import Reward, WorkspaceFragment
from ..native import (
    CODEX_VERSION,
    MAX_NATIVE_FRAME_BYTES,
    CodexAppServer,
    NativeProtocolError,
    NativeTurn,
)
from ._evidence import (
    ANSWERS,
    CODEX_CWDS,
    CODEX_ORDERS,
    CODEX_PROMPTS,
    CodexFixtureEvidence,
    FixtureBranch,
    audit_native_bundle,
)
from ._process import FIXTURE_HOME, PipeFrames, isolate_loopback, materialize_workspace
from ._profiles import check_native_binary, host_environment, native_profile

_SOURCE, _ORIGINAL, _ALTERNATIVE = CODEX_PROMPTS
_CWD = frozenset(CODEX_CWDS)
_PROVIDER = "continuum_fixture"
_PROFILE = native_profile("codex-app-server")


class FixtureResponses(BaseHTTPRequestHandler):
    requests: list[tuple[str, ...]] = []

    def log_message(self, format: str, *args: object) -> None:
        return

    def do_POST(self) -> None:
        size = int(self.headers.get("Content-Length", "0"))
        if (
            self.path != "/v1/responses"
            or not 0 < size <= MAX_NATIVE_FRAME_BYTES
            or len(self.requests) >= len(CODEX_PROMPTS)
        ):
            self.send_error(400)
            return
        payload = json.loads(self.rfile.read(size))
        inputs = tuple(
            fragment["text"]
            for item in payload["input"]
            if item.get("role") == "user"
            for fragment in item.get("content", ())
            if fragment.get("text") in CODEX_PROMPTS
        )
        stage = len(self.requests)
        expected = (_SOURCE,) if stage == 0 else (_SOURCE, CODEX_PROMPTS[stage])
        if inputs != expected:
            self.send_error(400)
            return
        self.requests.append(inputs)
        response_id = f"response_{stage}"
        answer = ANSWERS[int(stage == 2)]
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


def _native_environment(root: Path, binary: Path, port: int) -> dict[str, str]:
    user_home = FIXTURE_HOME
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
    check_native_binary(_PROFILE, executable)
    executable.chmod(0o700)
    (root / "etc/passwd").write_text(f"root:x:0:0:root:{user_home}:/bin/sh\n", encoding="utf-8")
    (root / "etc/group").write_text("root:x:0:\n", encoding="utf-8")
    (root / "work/parent/orders.csv").write_bytes(CODEX_ORDERS)
    (private_home / ".codex/config.toml").write_text(
        'model = "gpt-5.2"\n'
        f'model_provider = "{_PROVIDER}"\n'
        'cli_auth_credentials_store = "ephemeral"\n'
        'sandbox_mode = "read-only"\napproval_policy = "never"\nweb_search = "disabled"\n'
        "[analytics]\nenabled = false\n"
        "[features]\nshell_tool = false\nunified_exec = false\n"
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


def _capture_workspace(stage: Path, root: Path) -> WorkspaceFragment:
    parent = read_tree(root / "work/parent")
    store = CheckpointStore(stage)
    ref = store.put(EnvironmentSnapshot(fragment=parent))
    snapshot = store.get(EnvironmentSnapshot, ref).fragment
    if not isinstance(snapshot, WorkspaceFragment) or snapshot != parent:
        raise ArtifactIntegrityError("native fixture could not verify its workspace snapshot")
    for branch in ("original", "alternative"):
        path = root / "work" / branch
        materialize_workspace(path, snapshot)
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
        binary_digest=_PROFILE.binary_digest,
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


def run(binary: Path, output: Path) -> None:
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
        host_env = host_environment()
        subprocess.run(
            ("mount", "-t", "proc", "-o", "ro,nosuid,nodev,noexec", "proc", procfs),
            env=host_env,
            check=True,
        )
        cleanup.callback(subprocess.run, ("umount", "-l", procfs), env=host_env, check=True)
        command = ("/usr/sbin/chroot", str(root), "/usr/bin/codex")
        version = subprocess.check_output((*command, "--version"), env=env, text=True, timeout=15)
        if version.strip() != _PROFILE.command_version:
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
        store.write_named("observations.jsonl", data=events)
        store.write_named("report.json", data=encode(report))
        audit_native_bundle(_PROFILE.harness, stage)
    print(encode(report).decode())
