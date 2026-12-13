"""Validate paired TLS trace evidence for the opt-in Prime network fault."""

from __future__ import annotations

import json
import re
from pathlib import Path

SCHEMA = "continuum.listener-diagnostics.v1"
MAX_RECORDS = 1024
MAX_BYTES = 512 * 1024
TCP_UNAVAILABLE = {"tcp_timeout", "connection_refused", "network_unreachable", "connection_closed"}
DISCONNECT_CLASSES = {"SSLEOFError", "ConnectionResetError", "BrokenPipeError"}


class TraceEvidenceError(ValueError):
    """The diagnostic artifacts cannot support the requested conclusion."""


def _require(condition: bool, message: str) -> None:
    if not condition:
        raise TraceEvidenceError(message)


def _hex(value: object, length: int) -> bool:
    return isinstance(value, str) and re.fullmatch(rf"[0-9a-f]{{{length}}}", value) is not None


def _failed_before_server_tls(probe: dict) -> bool:
    return (
        probe.get("tls_message_callback") is True
        and probe.get("phase") == "tls"
        and probe.get("tcp_connected") is True
        and probe.get("client_handshake_returned") is False
        and probe.get("http_request_sent") is False
        and probe.get("http_status") is None
        and type(probe.get("server_tls_record_headers")) is int
        and probe["server_tls_record_headers"] == 0
        and probe.get("tls_alerts") in ([], [{"direction": "write", "level": 2, "description": 50}])
        and _hex(probe.get("client_hello_sha256"), 64)
    )


def provisional_tls_closure(probe: dict) -> bool:
    """Recognize transport closure for observation, without qualifying isolation."""
    error = probe.get("error")
    return (
        probe.get("exit_code") == 79
        and probe.get("observation") == "tls_transport_error"
        and isinstance(error, dict)
        and isinstance(error.get("class"), str)
        and error.get("class") in DISCONNECT_CLASSES
        and _failed_before_server_tls(probe)
    )


def _observed_unavailable(probe: dict) -> bool:
    if provisional_tls_closure(probe):
        return True
    if probe.get("exit_code") != 78:
        return False
    observation = probe.get("observation")
    if observation == "tls_timeout":
        return _failed_before_server_tls(probe)
    return (
        isinstance(observation, str)
        and observation in TCP_UNAVAILABLE
        and probe.get("phase") == "tcp"
        and probe.get("tcp_connected") is False
        and probe.get("client_handshake_returned") is False
        and probe.get("http_request_sent") is False
        and probe.get("client_hello_sha256") is None
    )


def _read_listener(path: Path) -> list[dict]:
    try:
        with path.open("rb") as stream:
            payload = stream.read(MAX_BYTES + 1)
        _require(len(payload) <= MAX_BYTES, "listener trace exceeded its byte limit")
        # A copy may end during an append. Later observer checkpoints must extend
        # this complete prefix and include the independently observed health marker.
        prefix, _, _ = payload.rpartition(b"\n")
        rows = [json.loads(line) for line in prefix.splitlines()]
    except (OSError, UnicodeError, json.JSONDecodeError) as error:
        raise TraceEvidenceError("listener trace could not be read") from error
    _require(0 < len(rows) < MAX_RECORDS, "listener trace has no bounded event prefix")
    first = rows[0]
    _require(
        isinstance(first, dict)
        and first.get("event") == "listener_started"
        and first.get("connection") is None
        and first.get("schema") == SCHEMA
        and first.get("record_limit") == MAX_RECORDS
        and first.get("client_hello_available") is True,
        "listener trace has no supported observer start marker",
    )
    accepted = set()
    for sequence, row in enumerate(rows, 1):
        _require(
            isinstance(row, dict)
            and type(row.get("sequence")) is int
            and row["sequence"] == sequence,
            "listener trace sequence is incomplete",
        )
        if sequence == 1:
            continue
        event, connection = row.get("event"), row.get("connection")
        _require(isinstance(event, str) and event != "truncated", "invalid listener trace event")
        _require(type(connection) is int and connection > 0, "invalid listener connection ordinal")
        if event == "accept":
            _require(
                connection not in accepted and type(row.get("loopback")) is bool,
                "invalid listener accept event",
            )
            accepted.add(connection)
        else:
            _require(connection in accepted, "listener event has no accepted connection")
    return rows


def _window(before: list[dict], after: list[dict]) -> list[dict]:
    _require(after[: len(before)] == before, "listener checkpoints do not share an intact prefix")
    return after[len(before) :]


def verify_trace_continuity(before: Path, after: Path) -> None:
    """Require phase boundaries to observe one uninterrupted listener."""
    _window(_read_listener(before), _read_listener(after))


def verify_reachable(before: Path, after: Path, probes: list[dict]) -> dict:
    """Require matching worker and listener markers for a successful probe."""
    _require(bool(probes), "worker did not record a reachable probe")
    probe = probes[-1]
    nonce, hello = probe.get("probe_id"), probe.get("client_hello_sha256")
    _require(
        probe.get("exit_code") == 0
        and probe.get("observation") == "authenticated_404"
        and probe.get("http_status") == 404
        and probe.get("tls_message_callback") is True
        and probe.get("client_handshake_returned") is True
        and probe.get("http_request_sent") is True
        and _hex(nonce, 32)
        and _hex(hello, 64),
        "worker did not retain complete authenticated probe evidence",
    )
    events = _window(_read_listener(before), _read_listener(after))
    markers = [row for row in events if row.get("probe_id") == nonce]
    _require(
        [row["event"] for row in markers] == ["probe_received", "probe_replied"]
        and markers[0]["connection"] == markers[1]["connection"]
        and markers[1].get("status") == 404,
        "listener did not record the authenticated probe nonce and response",
    )
    connection = markers[1]["connection"]
    related = [row for row in events if row["connection"] == connection]
    accepts = [row for row in related if row["event"] == "accept"]
    hellos = [row for row in related if row["event"] == "client_hello"]
    handshakes = [row for row in related if row["event"] == "handshake_complete"]
    auth = [row for row in related if row["event"] == "authentication"]
    _require(
        len(accepts) == len(hellos) == len(handshakes) == len(auth) == 1
        and hellos[0].get("client_hello_sha256") == hello
        and auth[0].get("enrolled") is True
        and accepts[0]["sequence"]
        < hellos[0]["sequence"]
        < handshakes[0]["sequence"]
        < auth[0]["sequence"]
        < markers[0]["sequence"],
        "listener did not associate the worker ClientHello with its enrolled probe response",
    )
    return {"connection": connection, "listener_probe_sequence": markers[1]["sequence"]}


def verify_isolated(before: Path, after: Path, health: Path, probes: list[dict]) -> dict:
    """Qualify worker unavailability only with a quiet, live listener window."""
    _require(
        len(probes) == 2
        and all(_observed_unavailable(probe) for probe in probes)
        and all(_hex(probe.get("probe_id"), 32) for probe in probes)
        and probes[0]["probe_id"] != probes[1]["probe_id"],
        "worker did not record two qualifying isolation observations",
    )
    sent = [probe.get("client_hello_sha256") for probe in probes]
    hellos = {value for value in sent if value is not None}
    _require(len(hellos) == sum(value is not None for value in sent), "worker reused a ClientHello")
    initial, isolated, final = map(_read_listener, (before, after, health))
    cut = _window(initial, isolated)
    check = _window(isolated, final)
    _require(
        not any(row["event"] in {"accept", "client_hello", "probe_received"} for row in cut),
        "coordinator received transport during the isolated probe window",
    )
    accepts = [row for row in check if row["event"] == "accept"]
    _require(
        len(accepts) == 1 and accepts[0]["loopback"] is True,
        "missing or ambiguous coordinator loopback liveness marker",
    )
    _require(
        not any(row.get("client_hello_sha256") in hellos for row in final),
        "coordinator observed an isolated worker ClientHello",
    )
    return {
        "worker_attempts": len(probes),
        "provisional_tls_closures": sum(provisional_tls_closure(probe) for probe in probes),
        "listener_before_sequence": initial[-1]["sequence"],
        "listener_after_sequence": isolated[-1]["sequence"],
        "loopback_accept_sequence": accepts[0]["sequence"],
        "worker_connections_observed_by_coordinator": 0,
    }


def verify_isolation_continues(health: Path, final: Path) -> None:
    """Guard against a delayed coordinator arrival before reattachment."""
    rows = _window(_read_listener(health), _read_listener(final))
    _require(
        not any(row["event"] in {"accept", "client_hello", "probe_received"} for row in rows),
        "coordinator received new transport before reattachment",
    )
