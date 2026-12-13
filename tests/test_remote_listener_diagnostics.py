"""Exercise the optional coordinator listener trace with real loopback TLS."""

import json
from contextlib import contextmanager
from hashlib import sha256
from http.client import HTTPSConnection
from io import BytesIO
from socket import create_connection
from threading import Thread
from time import monotonic, sleep

from test_remote_campaign_transport import _Service
from test_remote_campaign_transport import identities as identities_fixture

from continuum.remote_campaign.transport import (
    ListenerDiagnostics,
    RemoteServer,
    TransportLimits,
    certificate_fingerprint,
    client_tls,
    server_tls,
)

_PROBE_PATH = "/__continuum_prime_lan_probe__"
listener_identities = identities_fixture


@contextmanager
def _listener(path, identities, *, timeout=5.0):
    coordinator, worker, _, peers = identities
    service = _Service()
    context = server_tls(*coordinator, peers)
    with path.open("xb", buffering=0) as output:
        diagnostics = ListenerDiagnostics(output)
        try:
            with RemoteServer(
                ("127.0.0.1", 0),
                service,
                context,
                {certificate_fingerprint(worker[0]): "worker"},
                limits=TransportLimits(timeout_seconds=timeout),
                listener_diagnostics=diagnostics,
            ) as server:
                listening = Thread(
                    target=server.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True
                )
                listening.start()
                try:
                    yield server.server_port, service
                finally:
                    server.shutdown()
                    listening.join(5)
                    assert not listening.is_alive()
        finally:
            diagnostics.close()
    assert context._msg_callback is None


def _read(path):
    body = path.read_bytes()
    return [json.loads(line) for line in body.split(b"\n")[:-1]]


def _await_connection_close(path, count):
    deadline = monotonic() + 5
    while monotonic() < deadline:
        rows = _read(path)
        if sum(row["event"] == "close" for row in rows) == count:
            return rows
        sleep(0.01)
    raise AssertionError("the listener did not retain its close event")


def _request(port, context, probe_id):
    connection = HTTPSConnection("127.0.0.1", port, context=context, timeout=5)
    try:
        connection.request("GET", _PROBE_PATH, headers={"X-Continuum-Probe": probe_id})
        with connection.getresponse() as response:
            return response.status, response.read()
    finally:
        connection.close()


def test_listener_matches_authenticated_probe_and_client_hello_without_peer_details(
    tmp_path, listener_identities
):
    path = tmp_path / "listener.jsonl"
    coordinator, worker, other, _ = listener_identities
    hellos = []
    enrolled = client_tls(*worker, coordinator[0])

    def messages(_socket, direction, _version, content_type, message_type, data):
        if direction == "write" and content_type == 22 and message_type == 1:
            hellos.append(sha256(data).hexdigest())

    enrolled._msg_callback = messages
    probe_id = "a5" * 16
    refused_probe = "a6" * 16
    with _listener(path, listener_identities) as (port, service):
        assert _request(port, enrolled, probe_id) == (404, b"")
        assert _request(port, client_tls(*other, coordinator[0]), refused_probe) == (403, b"")
        assert service.calls == []
        rows = _await_connection_close(path, 2)

    assert rows[0] == {
        "sequence": 1,
        "connection": None,
        "event": "listener_started",
        "schema": "continuum.listener-diagnostics.v1",
        "record_limit": 1024,
        "client_hello_available": True,
    }
    assert [row["sequence"] for row in rows] == list(range(1, len(rows) + 1))
    assert len(hellos) == 1
    expected = [
        ("accept", {"loopback": True}),
        ("client_hello", {"client_hello_sha256": hellos[0]}),
        ("authentication", {"enrolled": True}),
        ("probe_received", {"probe_id": probe_id}),
        ("probe_replied", {"probe_id": probe_id, "status": 404}),
    ]
    matched = [
        {key: value for key, value in row.items() if key not in {"sequence", "connection"}}
        for row in rows
        if row["connection"] == 1 and row["event"] in {event for event, _ in expected}
    ]
    assert matched == [{"event": event, **fields} for event, fields in expected]
    assert any(row["event"] == "authentication" and not row["enrolled"] for row in rows)
    assert all(row.get("probe_id") != refused_probe for row in rows)
    body = path.read_text(encoding="ascii")
    assert "127.0.0.1" not in body and "registered-worker" not in body
    assert _read(path)[-1]["event"] == "listener_stopped"


def test_listener_records_loopback_eof_before_client_hello(tmp_path, listener_identities):
    path = tmp_path / "listener.jsonl"
    with _listener(path, listener_identities) as (port, service):
        with create_connection(("127.0.0.1", port), timeout=5):
            pass
        rows = _await_connection_close(path, 1)
        assert service.calls == []

    connection = [row for row in rows if row["connection"] == 1]
    assert [row["event"] for row in connection if row["event"] != "tls_alert"] == [
        "accept",
        "handshake_started",
        "close",
    ]
    assert connection[0]["loopback"] is True
    assert connection[-1]["phase"] == "handshake"
    assert connection[-1]["reason"] in {"peer_eof", "tls_error", "connection_reset"}


def test_listener_local_handshake_deadline_does_not_record_a_peer_close(
    tmp_path, listener_identities
):
    path = tmp_path / "listener.jsonl"
    with _listener(path, listener_identities, timeout=0.2) as (port, _):
        with create_connection(("127.0.0.1", port), timeout=5):
            rows = _await_connection_close(path, 1)

    close = rows[-1]
    assert close["event"] == "close" and close["phase"] == "handshake"
    assert close["reason"] in {"listener_deadline", "timeout"}


def test_listener_diagnostics_mark_the_exact_record_bound():
    output = BytesIO()
    diagnostics = ListenerDiagnostics(output, record_limit=4)
    try:
        diagnostics.record("listener_started", None)
        for _ in range(10):
            diagnostics.accept(loopback=True)
    finally:
        diagnostics.close()

    rows = [json.loads(line) for line in output.getvalue().splitlines()]
    assert [row["sequence"] for row in rows] == [1, 2, 3, 4]
    assert rows[-1] == {"sequence": 4, "connection": None, "event": "truncated"}
