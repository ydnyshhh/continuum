"""Independent trace verdicts for the Prime LAN interruption fixture."""

import importlib
import json
from pathlib import Path

import pytest

START = {
    "connection": None,
    "event": "listener_started",
    "schema": "continuum.listener-diagnostics.v1",
    "record_limit": 1024,
    "client_hello_available": True,
}


@pytest.fixture
def verdict(monkeypatch):
    monkeypatch.syspath_prepend(str(Path(__file__).parents[1] / "scripts"))
    return importlib.import_module("prime_network_trace")


def _write(path, *rows):
    path.write_text(
        "".join(json.dumps({"sequence": key, **row}) + "\n" for key, row in enumerate(rows, 1)),
        encoding="utf-8",
    )
    return path


def _event(connection, event, **detail):
    return {"connection": connection, "event": event, **detail}


def _closed(symbol):
    return {
        "exit_code": 79,
        "observation": "tls_transport_error",
        "phase": "tls",
        "probe_id": symbol * 32,
        "tls_message_callback": True,
        "client_hello_sha256": symbol * 64,
        "server_tls_record_headers": 0,
        "tls_alerts": [],
        "tcp_connected": True,
        "client_handshake_returned": False,
        "http_request_sent": False,
        "http_status": None,
        "error": {"class": "SSLEOFError"},
    }


def test_connected_worker_eof_requires_an_uninterrupted_quiet_listener(verdict, tmp_path):
    before = _write(tmp_path / "before", START)
    after = _write(tmp_path / "after", START)
    alive = _write(tmp_path / "alive", START, _event(1, "accept", loopback=True))
    first, second = _closed("1"), _closed("2")
    report = verdict.verify_isolated(before, after, alive, [first, second])
    assert report["provisional_tls_closures"] == 2
    assert report["worker_connections_observed_by_coordinator"] == 0
    assert report["loopback_accept_sequence"] == 2
    assert first["exit_code"] == 79
    assert verdict.provisional_tls_closure(
        {**first, "tls_alerts": [{"direction": "write", "level": 2, "description": 50}]}
    )
    final = _write(tmp_path / "final", START, _event(1, "accept", loopback=True))
    verdict.verify_isolation_continues(alive, final)


@pytest.mark.parametrize(
    "change",
    [
        {"error": {"class": "SSLCertVerificationError"}},
        {"server_tls_record_headers": 1},
        {"tls_alerts": [{"direction": "read"}]},
        {"client_hello_sha256": None},
        {"client_handshake_returned": True},
        {"phase": "http"},
    ],
)
def test_connected_tls_failures_with_identity_or_server_evidence_stay_hard(verdict, change):
    assert not verdict.provisional_tls_closure({**_closed("1"), **change})


def test_isolated_accepted_connection_and_delayed_connection_fail(verdict, tmp_path):
    before = _write(tmp_path / "before", START)
    accept = _event(1, "accept", loopback=False)
    after = _write(tmp_path / "after", START, accept)
    alive = _write(tmp_path / "alive", START, accept, _event(2, "accept", loopback=True))
    with pytest.raises(verdict.TraceEvidenceError, match="received transport"):
        verdict.verify_isolated(before, after, alive, [_closed("1"), _closed("2")])
    late = _write(
        tmp_path / "late",
        START,
        accept,
        _event(2, "accept", loopback=True),
        _event(3, "accept", loopback=False),
    )
    with pytest.raises(verdict.TraceEvidenceError, match="before reattachment"):
        verdict.verify_isolation_continues(alive, late)


def test_marker_and_complete_prefix_are_required(verdict, tmp_path):
    before = _write(tmp_path / "before", START)
    after = _write(tmp_path / "after", START)
    wrong = _write(tmp_path / "wrong", START, _event(1, "accept", loopback=False))
    with pytest.raises(verdict.TraceEvidenceError, match="liveness marker"):
        verdict.verify_isolated(before, after, wrong, [_closed("1"), _closed("2")])
    with pytest.raises(verdict.TraceEvidenceError, match="sequence"):
        with wrong.open("ab") as stream:
            stream.write(b'{"sequence": 10, "event": "close", "connection": 1}\n')
        verdict.verify_trace_continuity(before, wrong)


def test_positive_probe_links_nonce_client_hello_and_listener_connection(verdict, tmp_path):
    before = _write(tmp_path / "before", START)
    hello, nonce = "a" * 64, "b" * 32
    rows = [
        START,
        _event(1, "accept", loopback=False),
        _event(1, "client_hello", client_hello_sha256=hello),
        _event(1, "handshake_complete"),
        _event(1, "authentication", enrolled=True),
        _event(1, "probe_received", probe_id=nonce),
        _event(1, "probe_replied", probe_id=nonce, status=404),
    ]
    after = _write(tmp_path / "after", *rows)
    probe = {
        "exit_code": 0,
        "observation": "authenticated_404",
        "http_status": 404,
        "probe_id": nonce,
        "client_hello_sha256": hello,
        "tls_message_callback": True,
        "client_handshake_returned": True,
        "http_request_sent": True,
    }
    assert verdict.verify_reachable(before, after, [probe])["connection"] == 1
    with pytest.raises(verdict.TraceEvidenceError, match="ClientHello"):
        verdict.verify_reachable(before, after, [{**probe, "client_hello_sha256": "c" * 64}])
    with pytest.raises(verdict.TraceEvidenceError, match="nonce"):
        verdict.verify_reachable(before, after, [{**probe, "probe_id": "c" * 32}])
