from contextlib import contextmanager
from io import BytesIO
from pathlib import Path
from subprocess import run
from threading import Event, Thread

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
    coordinator = _certificate(root, "localhost", "subjectAltName=IP:127.0.0.1")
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
def _serve(identities, service, *, timeout=5):
    coordinator, worker, other, peers = identities
    limits = TransportLimits(timeout_seconds=timeout)

    class ObservedServer(RemoteServer):
        def finish_request(self, request, client_address):
            service.connections += 1
            super().finish_request(request, client_address)

    server = ObservedServer(
        ("127.0.0.1", 0),
        service,
        server_tls(*coordinator, peers),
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
            other.request("register", b"{}")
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
