"""Real loopback TLS, separate processes, and failure controls for M11."""

import json
import shutil
import ssl
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from email.message import Message
from http.client import HTTPSConnection
from io import BytesIO
from pathlib import Path
from threading import Event, Thread
from time import monotonic, sleep
from types import SimpleNamespace

import pytest

from continuum import distributed
from continuum.artifacts import ArtifactRef, digest_leaf
from continuum.checkpoints import CheckpointStore
from continuum.config import RunConfig
from continuum.core.canonical import decode, digest, encode, json_bytes
from continuum.core.errors import (
    ArtifactIntegrityError,
    ArtifactWriteError,
    JobCancelled,
    LeaseLost,
)
from continuum.core.models import FrozenTerminalState
from continuum.distributed import (
    DispatchReceipt,
    FixtureHTTPServer,
    FixtureRequest,
    FixtureService,
    profile,
    work,
)
from continuum.distributed_fixture import (
    FixtureProcesses,
    await_file,
    fixture_processes,
    generate_certificate,
    run_fixture,
    terminate,
    worker_summary,
)
from continuum.jobs import JobRegistry
from continuum.orchestration import QueueOptions, audit, schedule
from continuum.remote_protocol import (
    MAX_OBJECT,
    Ack,
    ClaimReply,
    Completion,
    Principal,
    ServerSecrets,
    Settlement,
    Update,
    WorkerRPC,
    WorkerScopeError,
    WorkerSettings,
    WorkerTransportError,
)

pytestmark = pytest.mark.skipif(shutil.which("openssl") is None, reason="fixture requires openssl")


@pytest.mark.parametrize(
    ("declared_length", "body_started", "discarded"),
    [(3, False, 3), (0, False, 0), (3, True, 0), (MAX_OBJECT + 1, False, 0)],
)
def test_rejection_acknowledges_before_discarding_only_a_bounded_frame(
    declared_length, body_started, discarded
):
    events = []

    class Body(BytesIO):
        def read1(self, size):
            events.append(("read", size))
            return super().read1(size)

    def validate_timeout(timeout):
        assert 0 < timeout <= 1.0

    handler = FixtureRequest.__new__(FixtureRequest)
    handler.command = "PUT"
    handler.headers = Message()
    handler.headers["Content-Length"] = str(declared_length)
    handler.rfile = Body(b"xyznext")
    handler.connection = SimpleNamespace(settimeout=validate_timeout)
    handler._body_started = body_started
    handler._reply = lambda status: events.append(("reply", status))

    handler._reject(400)

    assert events == [("reply", 400)] + ([("read", discarded)] if discarded else [])
    assert handler.rfile.tell() == discarded


def test_launcher_tracks_the_interpreter_process_in_the_same_environment(tmp_path):
    run = tmp_path / "comparison"
    schedule(run, RunConfig(backend="logical"), QueueOptions(workers=1))
    with fixture_processes(run, 1) as fixture:
        directory = fixture.directory
        probe = fixture.launch(
            ("-c", "import json, os, sys; print(json.dumps([os.getpid(), sys.prefix]))")
        )
        stdout, _ = probe.communicate(timeout=10)
        pid, prefix = json.loads(stdout)
        assert probe.returncode == 0
        assert pid == probe.pid
        assert Path(prefix) == Path(sys.prefix)
    assert not directory.exists()


def _connect(fixture: FixtureProcesses, index: int, *, artifacts: bool = False) -> WorkerRPC:
    port = fixture.artifact_port if artifacts else fixture.coordinator_port
    return WorkerRPC(port, fixture.principals[index], fixture.cert)


def _claim(client: WorkerRPC) -> ClaimReply:
    assignment = client.call("claim", profile(), ClaimReply)
    assert assignment.grant is not None and assignment.inputs is not None
    return assignment


def _report(run: Path):
    report = audit(run)
    assert report.n_valid == 8 and report.n_invalid == 0
    assert report.historical_original_score == 0 and report.tested_regret == 1
    assert [arm.mean_reward for arm in report.arms] == [0, 1, 0, 0]
    return report


@contextmanager
def _loopback_worker_settings(run: Path, directory: Path):
    cert, key, _ = generate_certificate(directory)
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.minimum_version = ssl.TLSVersion.TLSv1_2
    context.load_cert_chain(cert, key)
    principal = Principal(worker="worker-0", token="1" * 64)
    secrets = ServerSecrets(signing_key="2" * 64, principals=(principal,))
    with (
        FixtureHTTPServer(FixtureService("coordinator", run, secrets), context, 0) as coordinator,
        FixtureHTTPServer(FixtureService("artifacts", run, secrets), context, 0) as artifacts,
    ):
        servers = (coordinator, artifacts)
        threads = [Thread(target=server.serve_forever) for server in servers]
        for thread in threads:
            thread.start()
        try:
            yield (
                WorkerSettings(
                    principal=principal,
                    coordinator_port=coordinator.server_port,
                    artifact_port=artifacts.server_port,
                ),
                cert,
            )
        finally:
            for server in servers:
                server.shutdown()
            for thread in threads:
                thread.join()


@pytest.mark.parametrize("role", ("coordinator", "artifacts", "worker"))
def test_startup_credential_errors_hide_secrets_in_stderr(tmp_path, role):
    # Repeating canaries also detect values truncated by the validation error renderer.
    key_marker = "6eadcafe"
    token_marker = "b37aa023"
    principal = {"schema_version": 1, "worker": "worker-0", "token": token_marker * 8}
    credentials = tmp_path / "invalid-credentials.json"
    ready = tmp_path / "ready.port"
    if role == "worker":
        payload = {
            "schema_version": 1,
            "coordinator_port": 1,
            "artifact_port": 2,
            "principal": {**principal, "token": "invalid-" + token_marker * 8},
        }
        arguments = (
            "--settings",
            str(credentials),
            "--cert",
            str(tmp_path / "unused-cert.pem"),
            "--scratch-parent",
            str(tmp_path),
        )
        message = "could not load fixture worker settings"
    else:
        if role == "coordinator":
            # Duplicate tokens fail the model-level uniqueness check.
            principals = [principal, {**principal, "worker": "worker-1"}]
        else:
            # A validation location can expose an unexpected field name as well as its value.
            principals = [{**principal, token_marker * 8: "unexpected"}]
        payload = {
            "schema_version": 1,
            "signing_key": key_marker * 8,
            "principals": principals,
        }
        cert, key, _ = generate_certificate(tmp_path)
        arguments = (
            "--run",
            str(tmp_path / "unused-run"),
            "--cert",
            str(cert),
            "--key",
            str(key),
            "--credentials",
            str(credentials),
            "--ready",
            str(ready),
        )
        message = "could not load fixture server credentials"
    credentials.write_bytes(json_bytes(payload))

    result = subprocess.run(
        (sys.executable, "-IB", "-m", "continuum.distributed", role, *arguments),
        cwd=tmp_path,
        capture_output=True,
        encoding="utf-8",
        timeout=15,
        check=False,
    )
    assert result.returncode == 1
    assert result.stdout == ""
    assert key_marker not in result.stderr
    assert token_marker not in result.stderr
    assert result.stderr == message + "\n"
    assert not ready.exists()


def test_real_secure_process_fixture_reuses_verified_checkpoint(tmp_path):
    run = tmp_path / "comparison"
    result = run_fixture(run, repeats=2, workers=4, timeout=90)
    _report(run)
    assert result["committed_jobs"] == 8 and result["duplicates"] == 0
    assert result["known_action_charges"] == 16 and result["unresolved_actions"] == 0
    assert result["provider_calls"] == 0
    assert result["cache_hits"] == result["worker_cache_hits"]
    assert result["cache_hits"] == 8 - result["workers_with_jobs"]
    assert result["cache_hits"] >= 4
    assert result["byte_totals"]["uploaded_payload_bytes"] > 0
    processes = result["launch_metadata"]
    assert (
        len(
            {
                processes["coordinator_pid"],
                processes["artifact_service_pid"],
                *processes["worker_pids"],
            }
        )
        == 6
    )
    for entry in JobRegistry(run).committed():
        receipt = decode(
            DispatchReceipt, (run / "remote-dispatch" / f"{entry.attempt_id}.json").read_bytes()
        )
        assert receipt.grant.job == entry.job and receipt.profile.backend == "logical"


def test_scope_tls_and_input_integrity_fail_closed(tmp_path, monkeypatch):
    run = tmp_path / "comparison"
    schedule(run, RunConfig(backend="logical"), QueueOptions(workers=2, lease_ms=15_000))
    with fixture_processes(run, 2) as fixture:
        good = _connect(fixture, 0)
        good_artifacts = _connect(fixture, 0, artifacts=True)
        other = _connect(fixture, 1)
        other_artifacts = _connect(fixture, 1, artifacts=True)
        invalid_identity = WorkerRPC(
            fixture.coordinator_port,
            Principal(worker="worker-0", token="0" * 64),
            fixture.cert,
        )
        wrong_cert, _, _ = generate_certificate(tmp_path)
        wrong_peer = WorkerRPC(fixture.coordinator_port, fixture.principals[0], wrong_cert)
        try:
            with pytest.raises(WorkerTransportError) as tls:
                _claim(wrong_peer)
            assert isinstance(tls.value.__cause__, ssl.SSLCertVerificationError)
            with pytest.raises(WorkerScopeError):
                _claim(invalid_identity)
            with pytest.raises(WorkerScopeError):
                good.call(
                    "claim",
                    profile().model_copy(update={"runtime_version": "different"}),
                    ClaimReply,
                )
            with pytest.raises(ArtifactIntegrityError):
                good.call(
                    "claim", profile().model_copy(update={"backend": "workspace"}), ClaimReply
                )
            assigned = _claim(good)
            ref = assigned.inputs.environment
            leaf = digest_leaf(ref.digest)
            path = f"/v1/object/{leaf}"
            data = good_artifacts.request(path, lease=assigned.grant, method="GET", limit=ref.size)
            assert digest(data) == ref.digest
            with pytest.raises(WorkerScopeError):
                other_artifacts.request(path, lease=assigned.grant, method="GET")
            with pytest.raises(WorkerScopeError):
                other.call("heartbeat", Update(grant=assigned.grant), Ack)
            edited_grant = assigned.grant.model_copy(
                update={
                    "grant": assigned.grant.grant.model_copy(update={"generation": 2}),
                }
            )
            with pytest.raises(WorkerScopeError):
                good.call("heartbeat", Update(grant=edited_grant), Ack)
            with pytest.raises(WorkerScopeError):
                good_artifacts.request("/v1/object/" + "0" * 64, lease=assigned.grant, method="GET")
            with pytest.raises(WorkerScopeError):
                good_artifacts.request(
                    "/v1/result/Secrets",
                    lease=assigned.grant,
                    method="PUT",
                    body=data,
                    object_ref=ref,
                )
            with pytest.raises(ArtifactIntegrityError):
                good_artifacts.request(
                    "/v1/result/Outcome",
                    lease=assigned.grant,
                    method="PUT",
                    body=b"z",
                    object_ref=ref,
                )
            with monkeypatch.context() as rejected:

                def unexpected_request(*args, **kwargs):
                    pytest.fail("a locally oversized body was sent")

                rejected.setattr(HTTPSConnection, "request", unexpected_request)
                with pytest.raises(ArtifactIntegrityError, match="body exceeds the method limit"):
                    good_artifacts.request(
                        "/v1/result/Outcome",
                        lease=assigned.grant,
                        method="PUT",
                        body=b"z" * (MAX_OBJECT + 1),
                        object_ref=ref,
                    )
            connections = []
            connect = HTTPSConnection.connect

            def observe_connect(connection):
                connect(connection)
                connections.append(connection)

            with monkeypatch.context() as accepted:
                accepted.setattr(HTTPSConnection, "connect", observe_connect)
                for _ in range(2):
                    assert (
                        good_artifacts.request(
                            path, lease=assigned.grant, method="GET", limit=ref.size
                        )
                        == data
                    )
            assert len(connections) == 1
            stored = run / "artifacts" / "sha256" / leaf[:2] / leaf
            stored.write_bytes(b"X" + data[1:])
            with pytest.raises(ArtifactIntegrityError):
                good_artifacts.request(path, lease=assigned.grant, method="GET", limit=ref.size)
            assert JobRegistry(run).status().completed == 0
            assert not (run / "remote-stage").exists()
        finally:
            for client in (
                good,
                good_artifacts,
                other,
                other_artifacts,
                invalid_identity,
                wrong_peer,
            ):
                client.close()


_HOLD = r"""
import sys
from pathlib import Path
from time import sleep
from continuum.artifacts import write_immutable_bytes
from continuum.core.canonical import decode, encode
from continuum.distributed import profile
from continuum.remote_protocol import Ack, ClaimReply, Update, WorkerRPC, WorkerSettings

settings, cert, ready = map(Path, sys.argv[1:])
settings = decode(WorkerSettings, settings.read_bytes())
client = WorkerRPC(settings.coordinator_port, settings.principal, cert)
assignment = client.call('claim', profile(), ClaimReply)
assert assignment.grant is not None
client.call('advance', Update(grant=assignment.grant, phase='RESTORING'), Ack)
client.call('heartbeat', Update(grant=assignment.grant), Ack)
write_immutable_bytes(ready, encode(assignment))
while True:
    sleep(0.25)
    client.call('heartbeat', Update(grant=assignment.grant), Ack)
"""


def test_process_loss_expires_and_retries_without_losing_budget_or_fence(tmp_path):
    run = tmp_path / "comparison"
    registry = JobRegistry(run)
    schedule(run, RunConfig(backend="logical"), QueueOptions(workers=3, lease_ms=3000, retry_ms=20))
    with fixture_processes(run, 4) as fixture:
        ready = fixture.directory / "held.json"
        crashed = fixture.launch(
            ("-c", _HOLD, str(fixture.settings(0)), str(fixture.cert), str(ready))
        )
        first = decode(ClaimReply, await_file(ready, crashed))
        assert first.grant is not None and first.inputs is not None
        assert registry.status().reserved_actions == 2
        crashed.kill()
        assert crashed.wait(timeout=10) != 0
        workers = [fixture.launch_worker(index) for index in (1, 2, 3)]
        assert sum(worker_summary(worker, 90).completed for worker in workers) == 8
        old_control = _connect(fixture, 0)
        old_artifacts = _connect(fixture, 0, artifacts=True)
        replacement = registry.committed()[0]
        try:
            with pytest.raises(LeaseLost):
                old_control.call("heartbeat", Update(grant=first.grant), Ack)
            with pytest.raises(LeaseLost):
                old_control.call(
                    "commit", Completion(grant=first.grant, result=replacement.result), Ack
                )
            with pytest.raises(LeaseLost):
                old_artifacts.request(
                    "/v1/object/" + digest_leaf(first.inputs.budget.digest),
                    lease=first.grant,
                    method="GET",
                )
            with pytest.raises(LeaseLost):
                old_artifacts.request(
                    "/v1/result/Outcome",
                    lease=first.grant,
                    method="PUT",
                    body=b"{}",
                    object_ref=replacement.result,
                )
        finally:
            old_control.close()
            old_artifacts.close()
    _report(run)
    state = registry.status()
    assert (
        state.attempts,
        state.spent_actions,
        state.reserved_actions,
        state.unresolved_actions,
    ) == (9, 16, 0, 2)
    events = registry.verify_events()
    assert any(
        event.kind == "heartbeat" and event.attempt_id == first.grant.grant.attempt_id
        for event in events
    )
    history = [event for event in events if event.rollout_id == first.grant.grant.job.rollout_id]
    assert [event.generation for event in history if event.kind == "leased"] == [1, 2]
    assert sum(event.kind == "lease_expired" and event.unresolved == 2 for event in history) == 1
    assert replacement.attempt_id != first.grant.grant.attempt_id


def test_warm_worker_recovers_after_artifact_connection_idles(tmp_path):
    run = tmp_path / "comparison"
    registry = JobRegistry(run)
    # The default 30-second lease outlasts the fixture's 20-second idle socket timeout.
    schedule(run, RunConfig(backend="logical"), QueueOptions(workers=2))
    with fixture_processes(run, 2) as fixture:
        ready = fixture.directory / "held.json"
        crashed = fixture.launch(
            ("-c", _HOLD, str(fixture.settings(0)), str(fixture.cert), str(ready))
        )
        first = decode(ClaimReply, await_file(ready, crashed))
        assert first.grant is not None
        healthy = fixture.launch_worker(1)
        deadline = monotonic() + 30
        while registry.status().completed < 7:
            assert healthy.poll() is None and crashed.poll() is None
            assert monotonic() < deadline, "worker did not complete the seven available rollouts"
            sleep(0.05)

        # The holder has been renewing its lease while the warm worker finishes other work.
        crashed.kill()
        assert crashed.wait(timeout=10) != 0
        summary = worker_summary(healthy, 60)
        assert (summary.completed, summary.interrupted, summary.locality_hits) == (8, 0, 7)
        update = Update(grant=first.grant)
        old_control = _connect(fixture, 0)
        try:
            with pytest.raises(LeaseLost):
                old_control.call("heartbeat", update, Ack)
        finally:
            old_control.close()

    _report(run)
    state = registry.status()
    assert (
        state.attempts,
        state.spent_actions,
        state.reserved_actions,
        state.unresolved_actions,
    ) == (9, 16, 0, 2)
    events = registry.verify_events()
    held_rollout = first.grant.grant.job.rollout_id
    history = [event for event in events if event.rollout_id == held_rollout]
    assert [event.generation for event in history if event.kind == "leased"] == [1, 2]
    (expired,) = [event for event in history if event.kind == "lease_expired"]
    assert expired.unresolved == 2
    last_warm_commit = max(
        event.at_ns
        for event in events
        if event.kind == "completed" and event.rollout_id != held_rollout
    )
    assert expired.at_ns - last_warm_commit > 20_000_000_000


def test_single_worker_retries_after_transient_scratch_write_failure(tmp_path, monkeypatch):
    run = tmp_path / "comparison"
    scratch = tmp_path / "scratch"
    scratch.mkdir()
    schedule(run, RunConfig(backend="logical"), QueueOptions(workers=1, retry_ms=0))
    put = CheckpointStore.put
    failed = False

    def fail_first_terminal(store, record):
        nonlocal failed
        if not failed and store.root.parent == scratch and isinstance(record, FrozenTerminalState):
            failed = True
            raise ArtifactWriteError("synthetic transient worker scratch write failure")
        return put(store, record)

    monkeypatch.setattr(CheckpointStore, "put", fail_first_terminal)
    with _loopback_worker_settings(run, tmp_path) as (settings, cert):
        summary = work(settings, cert, scratch)

    assert failed and (summary.completed, summary.interrupted) == (8, 1)
    _report(run)
    registry = JobRegistry(run)
    state = registry.status()
    assert (
        state.attempts,
        state.spent_actions,
        state.reserved_actions,
        state.unresolved_actions,
    ) == (9, 16, 0, 2)
    events = registry.verify_events()
    (failure,) = [event for event in events if event.kind == "infrastructure_failure"]
    assert (failure.charged, failure.unresolved) == (0, 2)
    history = [event for event in events if event.rollout_id == failure.rollout_id]
    assert [event.generation for event in history if event.kind == "leased"] == [1, 2]
    (completed,) = [event for event in history if event.kind == "completed"]
    assert completed.attempt_id != failure.attempt_id


def test_warm_worker_reconnects_heartbeat_after_idle_between_attempts(tmp_path, monkeypatch):
    run = tmp_path / "comparison"
    scratch = tmp_path / "scratch"
    scratch.mkdir()
    schedule(run, RunConfig(backend="logical"), QueueOptions(workers=1))
    pulse_seen: dict[str, Event] = {}
    acknowledged: set[str] = set()
    idle_elapsed = False

    class IdleHeartbeatRPC(WorkerRPC):
        opened_before_idle = False

        def call(self, name, request, reply):
            nonlocal idle_elapsed
            if name == "claim":
                if len(pulse_seen) == 1 and not idle_elapsed:
                    # Model a polling wait that outlasts the heartbeat socket's timeout.
                    idle_elapsed = True
                    return ClaimReply(delay_ms=0)
                assignment = super().call(name, request, reply)
                if assignment.grant is not None and len(pulse_seen) < 2:
                    pulse_seen[assignment.grant.grant.attempt_id] = Event()
                    # Speed up the worker's test heartbeat without shortening the real lease.
                    return assignment.model_copy(update={"lease_ms": 200})
                return assignment
            if name != "heartbeat":
                return super().call(name, request, reply)

            attempt_id = request.grant.grant.attempt_id
            try:
                if self.opened_before_idle and idle_elapsed:
                    self.close()
                    raise WorkerTransportError("synthetic heartbeat connection expired")
                response = super().call(name, request, reply)
                self.opened_before_idle = not idle_elapsed
                acknowledged.add(attempt_id)
                return response
            finally:
                if attempt_id in pulse_seen:
                    pulse_seen[attempt_id].set()

        def close(self):
            self.opened_before_idle = False
            super().close()

    run_branch = distributed.run_branch

    def wait_for_heartbeat(*args, attempt_id, **kwargs):
        if attempt_id in pulse_seen:
            assert pulse_seen[attempt_id].wait(5), "worker did not send its heartbeat"
        return run_branch(*args, attempt_id=attempt_id, **kwargs)

    monkeypatch.setattr(distributed, "WorkerRPC", IdleHeartbeatRPC)
    monkeypatch.setattr(distributed, "run_branch", wait_for_heartbeat)
    with _loopback_worker_settings(run, tmp_path) as (settings, cert):
        summary = work(settings, cert, scratch)

    assert idle_elapsed and len(pulse_seen) == 2
    assert pulse_seen.keys() <= acknowledged
    assert (summary.completed, summary.interrupted) == (8, 0)
    status = JobRegistry(run).status()
    assert (status.attempts, status.unresolved_actions) == (8, 0)
    _report(run)


def test_remote_claims_race_for_last_budget_and_cancel(tmp_path):
    run = tmp_path / "comparison"
    registry = JobRegistry(run)
    schedule(
        run,
        RunConfig(backend="logical"),
        QueueOptions(
            workers=4,
            action_cap=16,
            lease_ms=15_000,
            retry_ms=0,
        ),
    )
    with fixture_processes(run, 4) as fixture:
        clients = [_connect(fixture, index) for index in range(4)]
        try:
            for _ in range(7):
                assignment = _claim(clients[0])
                clients[0].call("fail", Settlement(grant=assignment.grant), Ack)
            with ThreadPoolExecutor(max_workers=4) as pool:
                result = list(
                    pool.map(lambda client: client.call("claim", profile(), ClaimReply), clients)
                )
            active = [
                (client, item.grant)
                for client, item in zip(clients, result, strict=True)
                if item.grant
            ]
            assert len(active) == 1
            client, grant = active[0]
            current = registry.status()
            assert (current.attempts, current.reserved_actions, current.unresolved_actions) == (
                8,
                2,
                14,
            )
            registry.cancel()
            with pytest.raises(JobCancelled):
                client.call("heartbeat", Update(grant=grant), Ack)
            client.call("cancelled", Settlement(grant=grant, charged=0), Ack)
            with pytest.raises(LeaseLost):
                client.call("cancelled", Settlement(grant=grant, charged=0), Ack)
            assert all(
                client.call("claim", profile(), ClaimReply).grant is None for client in clients
            )
        finally:
            for client in clients:
                client.close()
    final = registry.status()
    assert final.cancelled_jobs == 8 and final.completed == 0
    assert (
        final.reserved_actions == 0 and final.spent_actions == 0 and final.unresolved_actions == 14
    )


_CANCEL_BETWEEN_ACTIONS = r"""
import sys
from pathlib import Path
from time import monotonic, sleep
from continuum.artifacts import write_immutable_bytes
from continuum.core.canonical import decode, encode
from continuum.distributed import work
from continuum.remote_protocol import Update, WorkerRPC, WorkerSettings

settings, cert, ready, release, scratch = map(Path, sys.argv[1:])
settings = decode(WorkerSettings, settings.read_bytes())
original = WorkerRPC.call

def pause_after_first_action(self, name, request, reply):
    result = original(self, name, request, reply)
    if name == 'advance' and isinstance(request, Update) and request.phase == 'RUNNING':
        write_immutable_bytes(ready, b'first action applied')
        deadline = monotonic() + 15
        while not release.is_file():
            assert monotonic() < deadline
            sleep(0.02)
    return result

WorkerRPC.call = pause_after_first_action
print(encode(work(settings, cert, scratch)).decode())
"""


def test_running_worker_observes_cancellation_before_second_action(tmp_path):
    run = tmp_path / "comparison"
    schedule(run, RunConfig(backend="logical"), QueueOptions(workers=1, lease_ms=10_000))
    registry = JobRegistry(run)
    with fixture_processes(run, 1) as fixture:
        ready = fixture.directory / "first-action"
        release = fixture.directory / "resume"
        scratch = fixture.directory / "worker-scratch"
        scratch.mkdir()
        worker = fixture.launch(
            (
                "-c",
                _CANCEL_BETWEEN_ACTIONS,
                str(fixture.settings(0)),
                str(fixture.cert),
                str(ready),
                str(release),
                str(scratch),
            )
        )
        assert await_file(ready, worker) == b"first action applied"
        registry.cancel()
        release.touch(exist_ok=False)
        summary = worker_summary(worker, 30)
        assert summary.completed == 0 and summary.interrupted == 1
        assert not (run / "remote-stage").exists()
    status = registry.status()
    assert status.cancelled_jobs == 8 and status.spent_actions == 1 and status.attempts == 1
    assert status.completed == 0 and status.reserved_actions == status.unresolved_actions == 0
    assert (
        sum(event.charged for event in registry.verify_events() if event.kind == "cancelled") == 1
    )


_AFTER_COMMIT = r"""
import sys
from pathlib import Path
from time import sleep
from continuum.artifacts import write_immutable_bytes
from continuum.core.canonical import decode, encode
from continuum.distributed import work
from continuum.remote_protocol import Completion, WorkerRPC, WorkerSettings, WorkerTransportError

settings, cert, ready, scratch = map(Path, sys.argv[1:])
settings = decode(WorkerSettings, settings.read_bytes())
original = WorkerRPC.call
discarded = False

def interrupt_acknowledgement(self, name, request, reply):
    global discarded
    result = original(self, name, request, reply)
    if name == 'commit':
        assert isinstance(request, Completion)
        if not discarded:
            assert not result.duplicate
            discarded = True
            self.close()
            raise WorkerTransportError('fault control discarded acknowledgement after commit')
        assert result.duplicate
        write_immutable_bytes(ready, encode(request))
        while True:
            sleep(0.25)
    return result

WorkerRPC.call = interrupt_acknowledgement
work(settings, cert, scratch)
"""


def test_discarded_commit_ack_retries_exactly_then_survives_worker_and_coordinator_death(tmp_path):
    run = tmp_path / "comparison"
    schedule(run, RunConfig(backend="logical"), QueueOptions(workers=3, lease_ms=10_000))
    registry = JobRegistry(run)
    with fixture_processes(run, 4) as fixture:
        ready = fixture.directory / "committed.json"
        scratch = fixture.directory / "fault-scratch"
        scratch.mkdir()
        child = fixture.launch(
            (
                "-c",
                _AFTER_COMMIT,
                str(fixture.settings(0)),
                str(fixture.cert),
                str(ready),
                str(scratch),
            )
        )
        request = decode(Completion, await_file(ready, child, timeout=60))
        assert registry.status().completed == 1
        child.kill()
        assert child.wait(timeout=10) != 0
        terminate(fixture.coordinator)
        fixture.coordinator, fixture.coordinator_port = fixture.launch_service("coordinator")
        repeated = _connect(fixture, 0)
        try:
            assert repeated.call("commit", request, Ack).duplicate
            incorrect = ArtifactRef(digest=digest(encode(Ack())), size=20, schema_name="Outcome")
            with pytest.raises(LeaseLost):
                repeated.call("commit", Completion(grant=request.grant, result=incorrect), Ack)
        finally:
            repeated.close()
        workers = [fixture.launch_worker(index) for index in (1, 2, 3)]
        assert sum(worker_summary(worker, 90).completed for worker in workers) == 7
    _report(run)
    done = registry.status()
    assert (done.completed, done.attempts, done.spent_actions, done.unresolved_actions) == (
        8,
        8,
        16,
        0,
    )
    events = registry.verify_events()
    assert (
        sum(
            event.kind == "completed" and event.attempt_id == request.grant.grant.attempt_id
            for event in events
        )
        == 1
    )
