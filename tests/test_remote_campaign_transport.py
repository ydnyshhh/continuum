from contextlib import contextmanager
from hashlib import sha256
from importlib.util import module_from_spec, spec_from_file_location
from io import BytesIO
from json import dumps, loads
from pathlib import Path
from socket import create_connection, socket
from subprocess import run
from sys import executable, modules
from threading import Event, Thread
from types import ModuleType, SimpleNamespace

import pytest

from continuum.core.errors import ArtifactIntegrityError, LeaseLost
from continuum.remote_campaign.transport import (
    RemoteAuthorityError,
    RemoteClient,
    RemoteServer,
    RemoteTransportError,
    TransportLimits,
    certificate_fingerprint,
    client_tls,
    server_tls,
)
from continuum.v2 import BlobRef, bytes_identity


def _certificate(root: Path, name: str, extension: str) -> tuple[Path, Path]:
    certificate, key = root / f"{name}.crt", root / f"{name}.key"
    run(
        (
            "openssl",
            "req",
            "-x509",
            "-newkey",
            "rsa:2048",
            "-nodes",
            "-days",
            "1",
            "-subj",
            f"/CN={name}",
            "-addext",
            extension,
            "-out",
            str(certificate),
            "-keyout",
            str(key),
        ),
        check=True,
        capture_output=True,
        timeout=30,
    )
    return certificate, key


@pytest.fixture(scope="module")
def identities(tmp_path_factory):
    root = tmp_path_factory.mktemp("remote-campaign-tls")
    coordinator = _certificate(root, "localhost", "subjectAltName=DNS:localhost,IP:127.0.0.1")
    worker = _certificate(root, "registered-worker", "extendedKeyUsage=clientAuth")
    other = _certificate(root, "other-worker", "extendedKeyUsage=clientAuth")
    peers = root / "client-trust.pem"
    peers.write_bytes(worker[0].read_bytes() + other[0].read_bytes())
    return coordinator, worker, other, peers


class _Service:
    def __init__(self):
        self.received = {}
        self.calls = []
        self.connections = 0
        self.slow_started = Event()
        self.slow_released = Event()

    def dispatch(self, principal, route, body):
        self.calls.append((principal, route, body))
        if route == "expired":
            raise LeaseLost("expired")
        if route == "slow":
            self.slow_started.set()
            self.slow_released.wait(5)
        return body

    def _authorize(self, principal, token):
        if principal != "worker" or token != "grant-1":
            raise RemoteAuthorityError("outside scope")

    @contextmanager
    def open_download(self, principal, token, ref):
        self._authorize(principal, token)
        yield BytesIO(self.received[ref])

    def receive_upload(self, principal, token, ref, source):
        self._authorize(principal, token)
        parts = []
        while data := source.read(64 << 10):
            parts.append(data)
        self.received[ref] = b"".join(parts)


@contextmanager
def _serve(identities, service, *, timeout=5, tls_callback=None):
    coordinator, worker, other, peers = identities
    limits = TransportLimits(timeout_seconds=timeout)

    class ObservedServer(RemoteServer):
        def finish_request(self, request, client_address):
            service.connections += 1
            super().finish_request(request, client_address)

    tls = server_tls(*coordinator, peers)
    if tls_callback is not None:
        tls._msg_callback = tls_callback
    server = ObservedServer(
        ("127.0.0.1", 0),
        service,
        tls,
        {certificate_fingerprint(worker[0]): "worker"},
        limits=limits,
    )
    running = Thread(target=server.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True)
    running.start()
    try:
        port = server.server_address[1]
        yield (
            RemoteClient("127.0.0.1", port, client_tls(*worker, coordinator[0]), limits=limits),
            RemoteClient("127.0.0.1", port, client_tls(*other, coordinator[0]), limits=limits),
        )
    finally:
        service.slow_released.set()
        server.shutdown()
        running.join(5)
        server.server_close()


def _reference(payload):
    return BlobRef(digest=bytes_identity(payload), size=len(payload))


def test_transport_binds_peer_certificate_and_retains_control_failure(identities):
    service = _Service()
    with _serve(identities, service) as (worker, other):
        with pytest.raises(RemoteAuthorityError):
            # The peer is refused before request-body parsing.
            other.request("register", b"")
        assert service.calls == []
        assert (
            worker.request("register", b'{"name":"provided-name"}') == b'{"name":"provided-name"}'
        )
        with pytest.raises(LeaseLost):
            worker.request("expired", b"{}")
    assert service.calls == [
        ("worker", "register", b'{"name":"provided-name"}'),
        ("worker", "expired", b"{}"),
    ]


def test_transport_streams_checked_content_and_refuses_unscoped_requests(identities):
    service = _Service()
    payload = b"abcdefgh" * (1 << 18)
    ref = _reference(payload)
    with _serve(identities, service) as (worker, _):
        worker.upload("grant-1", ref, BytesIO(payload))
        assert service.received[ref] == payload
        with worker.download("grant-1", ref) as source:
            restored = b"".join(iter(lambda: source.read(32 << 10), b""))
        assert restored == payload
        empty = _reference(b"")
        worker.upload("grant-1", empty, BytesIO())
        with worker.download("grant-1", empty) as source:
            assert source.read(1) == b""
        with pytest.raises(RemoteAuthorityError), worker.download("another-grant", ref):
            pytest.fail("another grant entered the streaming scope")
        with pytest.raises(ArtifactIntegrityError):
            worker.upload("grant-1", ref, BytesIO(payload[:-1] + b"!"))
    assert service.received[ref] == payload


def test_lost_control_acknowledgement_is_bounded_and_never_resent(identities):
    service = _Service()
    with _serve(identities, service, timeout=0.75) as (worker, _):
        with pytest.raises(RemoteTransportError):
            worker.request("slow", b"{}")
        assert service.slow_started.is_set()
    assert service.calls == [("worker", "slow", b"{}")]


def test_streams_and_control_share_one_authenticated_connection(identities):
    service = _Service()
    content = b"immutable remotely staged bytes"
    ref = _reference(content)
    with _serve(identities, service) as (worker, _):
        assert worker.request("register", b"{}") == b"{}"
        worker.upload("grant-1", ref, BytesIO(content))
        with worker.download("grant-1", ref) as incoming:
            assert incoming.read(len(content)) == content
        assert worker.request("complete", b"{}") == b"{}"
        assert worker.connections_opened == 1
        worker.close()
    assert service.connections == 1


@pytest.fixture
def prime_faults(monkeypatch):
    prime = ModuleType("prime_sandboxes")
    prime.APIError = RuntimeError
    prime.LanRule = SimpleNamespace
    monkeypatch.setitem(modules, "prime_sandboxes", prime)
    script = Path(__file__).parents[1] / "scripts" / "prime_campaign_faults.py"
    monkeypatch.syspath_prepend(str(script.parent))
    spec = spec_from_file_location("offline_prime_network", script)
    faults = module_from_spec(spec)
    monkeypatch.setitem(modules, spec.name, faults)
    spec.loader.exec_module(faults)
    return faults


def _probe(faults, identities, port, *, host="localhost", other=False, timeout="2", trace=False):
    coordinator, worker, unenrolled, _ = identities
    certificate, key = unenrolled if other else worker
    probe_id = "a" * 32
    result = run(
        (
            executable,
            "-I",
            "-c",
            faults.AUTHENTICATED_PROBE,
            "127.0.0.1",
            str(port),
            host,
            str(coordinator[0]),
            str(certificate),
            str(key),
            timeout,
            probe_id,
        ),
        capture_output=True,
        text=True,
        timeout=10,
        check=False,
    )
    assert not result.stderr
    reply = SimpleNamespace(stdout=result.stdout, exit_code=result.returncode)
    telemetry = faults._validated_probe(reply, probe_id)
    assert telemetry is not None
    return result.returncode, telemetry if trace else telemetry["observation"]


def test_prime_private_probe_authenticates_enrolled_worker_and_never_dispatches(
    identities, prime_faults
):
    service = _Service()
    received = []

    def tls_message(_connection, direction, _version, content_type, message, data):
        if direction == "read" and content_type == 22 and message == 1:
            received.append(sha256(data).hexdigest())

    with _serve(identities, service, tls_callback=tls_message) as (worker, _):
        code, probe = _probe(prime_faults, identities, worker.port, trace=True)
        assert (code, probe["observation"], probe["http_status"]) == (0, "authenticated_404", 404)
        assert probe["client_hello_sha256"] == received[0]
        assert probe["server_tls_record_headers"] > 0 and probe["client_handshake_returned"]
        assert probe["error"] is None
        assert _probe(prime_faults, identities, worker.port, other=True) == (
            79,
            "unexpected_http_response",
        )
        assert _probe(prime_faults, identities, worker.port, host="wrong-host.invalid") == (
            79,
            "tls_identity_error",
        )
    assert service.connections == 2
    assert service.calls == [] and service.received == {}


def test_prime_private_probe_does_not_count_a_tls_alert_as_isolation(identities, prime_faults):
    coordinator, worker, other, _ = identities
    service = _Service()
    with _serve((coordinator, worker, other, worker[0]), service) as (client, _):
        assert _probe(prime_faults, identities, client.port, other=True) in (
            (79, "tls_protocol_error"),
            (79, "tls_transport_error"),
            (79, "http_transport_error"),
        )
    assert service.calls == []


@pytest.mark.parametrize("phase", ["tls", "http"])
def test_prime_private_probe_does_not_count_connected_peer_eof_as_isolation(
    identities, prime_faults, phase
):
    coordinator, worker, _, _ = identities
    context = server_tls(*coordinator, worker[0])
    received = Event()
    with socket() as listener:
        listener.bind(("127.0.0.1", 0))
        listener.listen()

        def close_without_reply():
            with listener.accept()[0] as peer:
                peer.settimeout(5)
                if phase == "tls":
                    if peer.recv(4096):
                        received.set()
                else:
                    with context.wrap_socket(peer, server_side=True) as secured:
                        if secured.getpeercert(binary_form=True) and secured.recv(4096):
                            received.set()

        serving = Thread(target=close_without_reply, daemon=True)
        serving.start()
        try:
            assert _probe(prime_faults, identities, listener.getsockname()[1]) == (
                79,
                f"{phase}_transport_error",
            )
            assert received.is_set()
        finally:
            serving.join(5)
        assert not serving.is_alive()


def test_prime_private_probe_distinguishes_tcp_accept_without_tls_and_refusal(
    identities, prime_faults
):
    accepted = Event()
    with socket() as listener:
        listener.bind(("127.0.0.1", 0))
        address = listener.getsockname()
        assert _probe(prime_faults, identities, address[1]) in (
            (78, "connection_refused"),
            (78, "tcp_timeout"),
        )
        listener.listen()
        with create_connection(address, timeout=2), listener.accept()[0]:
            pass

        def ignore_tls():
            with listener.accept()[0] as peer:
                peer.settimeout(5)
                accepted.set()
                while peer.recv(4096):
                    pass

        accepting = Thread(target=ignore_tls, daemon=True)
        accepting.start()
        try:
            assert _probe(prime_faults, identities, address[1], timeout="0.3") == (
                78,
                "tls_timeout",
            )
            assert accepted.is_set()
        finally:
            accepting.join(5)
        assert not accepting.is_alive()


def test_prime_private_probe_hard_failure_is_preserved_as_distinct_evidence(tmp_path, prime_faults):
    seen = []

    def probe(guest, *argv, check):
        assert guest == "offline-worker" and not check
        assert argv[4:7] == ("198.18.0.42", "8443", "coordinator.sandbox.internal")
        assert [item.name for item in argv[7:10]] == ["server.crt", "worker.crt", "worker.key"]
        seen.append(guest)
        result = {
            **dict.fromkeys(prime_faults.PROBE_FLAGS, False),
            **dict.fromkeys(prime_faults.PROBE_NUMBERS),
            "probe_id": argv[-1],
            "phase": "tls",
            "observation": "tls_identity_error",
            "elapsed_ns": 10,
            "tls_alerts": [],
            "client_hello_sha256": "b" * 64,
            "server_tls_record_headers": 2,
            "error": {
                "class": "SSLCertVerificationError",
                "errno": 1,
                "winerror": None,
                "verify_code": 62,
                "library": "SSL",
                "reason": "CERTIFICATE_VERIFY_FAILED",
            },
        }
        return SimpleNamespace(exit_code=79, stdout=dumps(result))

    exp = SimpleNamespace(
        args=SimpleNamespace(output=tmp_path),
        worker="offline-worker",
        cli=lambda mode: ("/tmp/continuum-private-campaign/venv/bin/python",),
        short=probe,
    )
    artifact = "mtls-isolated.json"
    with pytest.raises(prime_faults._FailedControl, match="identity, protocol or setup"):
        prime_faults._await_authenticated_probe(
            exp, artifact, "198.18.0.42", "coordinator.sandbox.internal", reachable=False
        )
    assert seen == ["offline-worker"]
    evidence = loads((tmp_path / artifact).read_bytes())
    assert evidence["expected_reachable"] is False
    assert evidence["observations"] == ["tls_identity_error"]
    assert evidence["probes"][0]["error"]["class"] == "SSLCertVerificationError"
    assert evidence["probes"][0]["client_hello_sha256"] == "b" * 64


@pytest.mark.parametrize("isolated_failure", [None, "identity", "listener", "lease"])
def test_prime_network_fault_probes_listener_after_isolation_and_restores_membership(
    tmp_path, prime_faults, monkeypatch, isolated_failure
):
    operations = []

    def capture(_root, phase, *, generation):
        assert generation == 0
        operations.append(phase)
        return phase

    exp = SimpleNamespace(
        args=SimpleNamespace(output=tmp_path),
        coordinator="coordinator",
        worker="worker",
        lan="offline-lan",
        keep_listener_diagnostics=capture,
        sdk=SimpleNamespace(
            remove_lan_member=lambda *args: operations.append("remove"),
            add_lan_member=lambda *args, **kwargs: operations.append("reattach"),
        ),
    )
    resolved = iter(("198.18.0.42", "198.18.0.43"))

    @contextmanager
    def trial(*args, lease_ms):
        assert lease_ms == prime_faults.NETWORK_LEASE_MS
        yield SimpleNamespace(exp=exp, root=tmp_path, generation=0)

    def authenticated(_exp, artifact, address, dns, *, reachable):
        assert dns == "coordinator.sandbox.internal"
        operations.append((artifact.removeprefix("fault-private-network-"), address))
        if isolated_failure == "identity" and not reachable:
            raise prime_faults._FailedControl("simulated identity failure")
        return [{"exit_code": 0 if reachable else 79}] * (1 if reachable else 2)

    def raw(_exp, artifact, guest, address, *, observe_eof=False):
        assert observe_eof == (guest == "coordinator")
        operations.append((artifact.removeprefix("fault-private-network-"), address))
        return 0

    def expire(_trial):
        operations.append("expire")
        return {"active": 0, "spent": {"actions": 1}, "attempts": 1}

    def inspect(_trial, option):
        assert option == "--recover"
        operations.append("check-live-lease")
        return {
            "active": int(isolated_failure != "lease"),
            "reserved": {"actions": int(isolated_failure != "lease")},
            "spent": {"actions": int(isolated_failure == "lease")},
            "attempts": 1,
        }

    def isolated(before, after, health, probes):
        assert (before, after, health) == ("isolated-before", "isolated-after", "isolated-health")
        assert probes == [{"exit_code": 79}, {"exit_code": 79}]
        operations.append("trace-gate")
        if isolated_failure == "listener":
            raise prime_faults.TraceEvidenceError("listener observed a connection")
        return {"provisional_tls_closures": 2}

    for name, helper in {
        "_trial": trial,
        "_held": lambda *_: (object(), object(), {"attempt": "old"}, {"active": 1, "succeeded": 0}),
        "_await_membership": lambda _exp, *, attached: None,
        "_overlay_address": lambda *_: next(resolved),
        "_record_tcp_probe": raw,
        "_await_authenticated_probe": authenticated,
        "verify_isolated": isolated,
        "verify_reachable": lambda before, _after, _probes: {"checkpoint": before},
        "verify_trace_continuity": lambda *_: None,
        "verify_isolation_continues": lambda *_: None,
        "_inspect": inspect,
        "_wait_expiry": expire,
        "_release": lambda *_: operations.append("release"),
        "_wait_rows": lambda *_: [{"kind": "interrupted", "reason": "LeaseLost"}],
        "_audit": lambda *args, **kwargs: {
            "status": {},
            "duplicate_results": 0,
            "verified_results": [
                {"attempt": "other", "generation": 1},
                {"attempt": "successor", "generation": 2},
            ],
        },
    }.items():
        monkeypatch.setattr(prime_faults, name, helper)

    results = []
    if isolated_failure:
        kind = (
            prime_faults._FailedControl
            if isolated_failure in {"identity", "lease"}
            else prime_faults.TraceEvidenceError
        )
        with pytest.raises(kind):
            prime_faults._network_interruption(exp, results)
        assert "expire" not in operations and "release" not in operations and not results
        if isolated_failure == "lease":
            assert "check-live-lease" in operations and "remove" not in operations
            return
    else:
        prime_faults._network_interruption(exp, results)
        assert (
            operations.index("check-live-lease")
            < operations.index("remove")
            < operations.index("trace-gate")
            < operations.index("expire")
            < operations.index("reattach")
            < operations.index("release")
        )
        assert results[0]["tcp_probe_exit_codes_before_during_after"] == [0, 0, 0]
        assert results[0]["authenticated_probe_before_during_after"] == [True, False, True]
        assert results[0]["listener_trace_proof"]["isolated"]["provisional_tls_closures"] == 2
        assert results[0]["overlay_address_unchanged_after_reattachment"] is False
    assert operations.index(("mtls-isolated.json", "198.18.0.42")) < operations.index(
        ("tcp-coordinator-listener.json", "127.0.0.1")
    )
    assert ("mtls-restored.json", "198.18.0.43") in operations
    assert operations.index("isolated-after") < operations.index("isolated-health")


@pytest.mark.parametrize(
    ("network_first", "network_fails"), [(True, False), (True, True), (False, True)]
)
def test_prime_fault_matrix_only_short_circuits_network_failure_when_requested(
    tmp_path, prime_faults, monkeypatch, network_first, network_fails
):
    events = []
    network = "fault-private-network"
    before = ["fault-process-restoring", "fault-process-action", "fault-lost-completion-reply"]
    after = [
        "fault-coordinator-restart",
        "fault-campaign-cancellation",
        "fault-complete-worker-vm-loss",
    ]
    expected = [network, *before, *after] if network_first else [*before, network, *after]

    def control(name, results):
        events.append(name)
        if name == network and network_fails:
            raise prime_faults._FailedControl("synthetic network failure after safe restoration")
        results.append({"trial": name})

    monkeypatch.setattr(
        prime_faults,
        "_process_loss",
        lambda _exp, results, stage, _admitted: control(f"fault-process-{stage}", results),
    )
    for method, name in (
        ("_lost_completion", before[-1]),
        ("_network_interruption", network),
        ("_coordinator_restart", after[0]),
        ("_cancellation", after[1]),
        ("_vm_loss", after[2]),
    ):
        monkeypatch.setattr(
            prime_faults, method, lambda _exp, results, name=name: control(name, results)
        )

    experiment = SimpleNamespace(args=SimpleNamespace(output=tmp_path))
    if network_fails:
        with pytest.raises(prime_faults._FailedControl, match="see the matrix"):
            prime_faults.verify_faults(experiment, network_first=network_first)
    else:
        prime_faults.verify_faults(experiment, network_first=network_first)

    matrix = loads((tmp_path / "fault-recovery-matrix.json").read_bytes())
    stopped_early = network_first and network_fails
    assert events == ([network] if stopped_early else expected)
    assert matrix["skipped"] == (expected[1:] if stopped_early else [])
    assert [case["trial"] for case in matrix["scenarios"]] == [
        name for name in events if not (name == network and network_fails)
    ]
    assert matrix["verified"] == len(matrix["scenarios"])
    assert [failure["trial"] for failure in matrix["failures"]] == (
        [network] if network_fails else []
    )
    if network_fails:
        assert matrix["failures"][0]["safe_to_continue"] is True
