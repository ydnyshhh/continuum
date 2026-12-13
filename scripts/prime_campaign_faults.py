"""Exercise recovery with small, synthetic campaigns on the provisioned Prime VMs."""

from __future__ import annotations

import hashlib
import json
import re
from contextlib import contextmanager
from dataclasses import dataclass, field
from ipaddress import IPv4Address, IPv4Network
from pathlib import PurePosixPath
from time import monotonic, perf_counter_ns, sleep
from typing import TYPE_CHECKING
from uuid import UUID, uuid4

from prime_network_trace import (
    TraceEvidenceError,
    provisional_tls_closure,
    verify_isolated,
    verify_isolation_continues,
    verify_reachable,
    verify_trace_continuity,
)
from prime_sandboxes import APIError, LanRule

if TYPE_CHECKING:
    from verify_prime_campaign import Experiment

JOBS = 2
LEASE_MS = 18_000
NETWORK_LEASE_MS = 30_000
RESTART_LEASE_MS = 60_000
FAULT_CACHE = PurePosixPath("fault-cache")
RESOLVE = """
import socket
import sys
print(socket.getaddrinfo(sys.argv[1],8443,socket.AF_INET,socket.SOCK_STREAM)[0][4][0])
"""
PROBE = """
import socket
import sys
try:
    with socket.create_connection((sys.argv[1], int(sys.argv[2])), timeout=2) as connection:
        if sys.argv[3:] == ["observe-eof"]:
            connection.shutdown(socket.SHUT_WR)
            if connection.recv(1):
                raise OSError("listener returned bytes to the raw liveness probe")
        print("reachable")
except OSError as error:
    print(type(error).__name__)
    raise SystemExit(78)
"""
AUTHENTICATED_PROBE = r"""
import errno
import hashlib
import http.client
import json
import re
import socket
import ssl
import sys
from contextlib import ExitStack
from pathlib import Path
from time import perf_counter_ns

from continuum.remote_campaign.transport import client_tls

address, port, host, server_ca, certificate, key, timeout, probe_id = sys.argv[1:]
started = perf_counter_ns()
probe = {
    "probe_id": probe_id, "phase": "setup", "tcp_connected": False,
    "client_handshake_returned": False, "http_request_sent": False,
    "http_status": None, "local_port": None, "remote_port": int(port),
    "socket_open_at_capture": False, "socket_pending_error": None,
    "tls_message_callback": False, "client_hello_sha256": None,
    "server_tls_record_headers": 0, "tls_alerts": [], "error": None,
}

def tls_message(_connection, direction, _version, content_type, message, data):
    if direction == "read" and content_type == 256:  # OpenSSL record header callback.
        probe["server_tls_record_headers"] = min(65535, probe["server_tls_record_headers"] + 1)
    elif direction == "write" and content_type == 22 and message == 1:
        if probe["client_hello_sha256"] is None and len(data) >= 38 and data[0] == 1:
            if int.from_bytes(data[1:4], "big") == len(data) - 4:
                probe["client_hello_sha256"] = hashlib.sha256(data).hexdigest()
    elif content_type == 21 and len(data) == 2 and len(probe["tls_alerts"]) < 8:
        probe["tls_alerts"].append(
            {"direction": direction, "level": data[0], "description": data[1]}
        )

def error_details(error):
    def token(value):
        if isinstance(value, str) and re.fullmatch(r"[A-Za-z0-9_]{1,80}", value):
            return value
        return None

    probe["error"] = {"class": token(type(error).__name__)}
    for field in ("errno", "winerror", "verify_code"):
        value = getattr(error, field, None)
        probe["error"][field] = value if type(value) is int else None
    for field in ("library", "reason"):
        probe["error"][field] = token(getattr(error, field, None))

def finish(observation, code):
    probe["observation"] = observation
    probe["elapsed_ns"] = perf_counter_ns() - started
    print(json.dumps(probe, sort_keys=True, separators=(",", ":")))
    raise SystemExit(code)

def interrupted(observation):
    # A peer authentication failure can surface as an EOF or reset after TCP connects.
    if probe["phase"] == "tcp":
        finish(observation, 78)
    finish(f"{probe['phase']}_transport_error", 79)

def capture_socket(connection):
    if connection is None or connection.fileno() < 0:
        return
    probe["socket_open_at_capture"] = True
    try:
        probe["socket_pending_error"] = connection.getsockopt(socket.SOL_SOCKET, socket.SO_ERROR)
    except OSError:
        pass

try:
    context = client_tls(Path(certificate), Path(key), Path(server_ca))
except (OSError, ValueError) as error:
    error_details(error)
    finish("credential_configuration_error", 79)
try:
    context._msg_callback = tls_message
    probe["tls_message_callback"] = True
except (AttributeError, TypeError):
    pass
if not re.fullmatch(r"[a-f0-9]{32}", probe_id):
    finish("credential_configuration_error", 79)

connection = None
failure = None
try:
    with ExitStack() as resources:
        try:
            probe["phase"] = "tcp"
            raw = resources.enter_context(
                socket.create_connection((address, int(port)), timeout=float(timeout))
            )
            connection = raw
            probe["tcp_connected"] = True
            probe["local_port"] = raw.getsockname()[1]
            probe["phase"] = "tls"
            secured = resources.enter_context(
                context.wrap_socket(raw, server_hostname=host, do_handshake_on_connect=False)
            )
            connection = secured
            secured.do_handshake()
            probe["client_handshake_returned"] = True
            probe["phase"] = "http"
            request = (
                "GET /__continuum_prime_lan_probe__ HTTP/1.1\r\n"
                f"Host: {host}\r\nX-Continuum-Probe: {probe_id}\r\nConnection: close\r\n\r\n"
            )
            secured.sendall(request.encode("ascii"))
            probe["http_request_sent"] = True
            with http.client.HTTPResponse(secured) as response:
                response.begin()
                probe["http_status"] = response.status
                if (
                    response.status != 404
                    or response.headers.get_all("Content-Length") != ["0"]
                    or response.headers.get_all("Transfer-Encoding") is not None
                    or response.read(1)
                ):
                    finish("unexpected_http_response", 79)
        except (OSError, http.client.HTTPException, ValueError) as error:
            error_details(error)
            capture_socket(connection)
            raise
except (OSError, http.client.HTTPException, ValueError) as error:
    failure = error

if failure is not None:
    phase = probe["phase"]
    if isinstance(failure, ssl.SSLCertVerificationError):
        finish("tls_identity_error", 79)
    if isinstance(failure, ssl.SSLEOFError):
        interrupted("connection_closed")
    if isinstance(failure, ssl.SSLError):
        finish("tls_protocol_error", 79)
    if isinstance(failure, TimeoutError):
        if phase == "http":
            finish("http_transport_error", 79)
        finish(f"{phase}_timeout", 78)
    if isinstance(failure, ConnectionRefusedError):
        interrupted("connection_refused")
    if isinstance(failure, http.client.RemoteDisconnected):
        finish("http_transport_error", 79)
    if isinstance(failure, (ConnectionResetError, BrokenPipeError)):
        interrupted("connection_closed")
    if isinstance(failure, OSError):
        if failure.errno in (errno.ENETUNREACH, errno.EHOSTUNREACH):
            interrupted("network_unreachable")
        finish("unexpected_socket_error", 79)
    finish("invalid_http_response", 79)
finish("authenticated_404", 0)
"""
AUTHENTICATED_OBSERVATIONS = {
    0: frozenset(("authenticated_404",)),
    78: frozenset(
        (
            "tcp_timeout",
            "tls_timeout",
            "connection_refused",
            "network_unreachable",
            "connection_closed",
        )
    ),
    79: frozenset(
        (
            "credential_configuration_error",
            "tls_identity_error",
            "tls_protocol_error",
            "tls_transport_error",
            "http_transport_error",
            "unexpected_http_response",
            "unexpected_socket_error",
            "invalid_http_response",
        )
    ),
}
PROBE_FLAGS = (
    "tcp_connected",
    "client_handshake_returned",
    "http_request_sent",
    "socket_open_at_capture",
    "tls_message_callback",
)
PROBE_NUMBERS = ("http_status", "local_port", "remote_port", "socket_pending_error")
SSL_ERROR_NUMBERS = ("errno", "winerror", "verify_code")
SSL_ERROR_LABELS = ("class", "library", "reason")
OVERLAY = IPv4Network("198.18.0.0/15")
RULE = LanRule(from_="tag:worker", to="tag:coordinator", ports=[8443])
TERMINAL_VMS = frozenset(("TERMINATED", "TIMEOUT", "ERROR"))


class _FailedControl(RuntimeError):
    """A fixture assertion with a safe, static description."""


class _UnsafeContinuation(_FailedControl):
    """The prior fixture did not confirm restoration or owned process shutdown."""


def _require(condition, message):
    if not condition:
        raise _FailedControl(message)


def _write(exp, name, data):
    path = exp.args.output / name
    with path.open("x", encoding="utf-8", newline="\n") as output:
        json.dump(data, output, sort_keys=True, indent=2)
        output.write("\n")


@dataclass
class _Trial:
    exp: Experiment
    name: str
    root: PurePosixPath
    generation: int = 0
    online: bool = False
    workers: list[tuple[str, object, PurePosixPath]] = field(default_factory=list)
    stopped_workers: set[int] = field(default_factory=set)

    def start(self):
        try:
            self.exp.start_server(self.root, generation=self.generation)
        except Exception as error:
            raise _UnsafeContinuation(
                f"coordinator startup was not confirmed ({type(error).__name__})"
            ) from error
        self.online = True

    def stop(self):
        if self.online:
            try:
                self.exp.stop_server(self.root, generation=self.generation)
            except Exception as error:
                raise _UnsafeContinuation("owned coordinator shutdown was not confirmed") from error
            self.online = False
            self.exp.keep_timings(self.root, generation=self.generation)

    def stop_workers(self):
        exp = self.exp
        for guest, job, scratch in self.workers:
            if id(job) in self.stopped_workers:
                continue
            try:
                try:
                    vm = exp.sdk.get(guest)
                except APIError as error:
                    if error.status_code == 404:
                        continue
                    raise
                if vm.status in TERMINAL_VMS:
                    continue
                status = exp.sdk.get_background_job_status(guest, job, timeout=10)
                if not status.completed:
                    exp.kill(guest, scratch / "worker.pid", scratch)
                    exp.wait(guest, job, timeout=30)
            except Exception as error:
                raise _UnsafeContinuation("owned worker shutdown was not confirmed") from error

    def restart(self):
        self.stop()
        self.generation += 1
        self.start()


@contextmanager
def _trial(exp, name, lease_ms=LEASE_MS):
    root = exp.prepare(name, JOBS, 1, lease_ms=lease_ms)
    trial = _Trial(exp, name, root)
    trial.start()
    try:
        yield trial
    finally:
        try:
            trial.stop_workers()
        finally:
            trial.stop()


def _inspect(trial, option=None):
    exp = trial.exp
    argv = ("--root", trial.root) if option is None else ("--root", trial.root, option)
    result = exp.short(exp.coordinator, *exp.cli("inspect", *argv))
    return json.loads(result.stdout)


def _wait_expiry(trial):
    deadline = monotonic() + 45
    while monotonic() < deadline:
        status = _inspect(trial, "--recover")
        if status["active"] == 0:
            return status
        sleep(0.9)
    raise TimeoutError("coordinator did not expire the held remote attempt")


def _start(trial, suffix, *, barrier=None, target=JOBS, duplicate=False):
    name = f"{trial.name}-{suffix}"
    try:
        job, scratch = trial.exp.start_worker(
            name, target, 1, FAULT_CACHE / trial.name, barrier=barrier, duplicate=duplicate
        )
    except Exception as error:
        raise _UnsafeContinuation("worker launch acknowledgement was uncertain") from error
    trial.workers.append((trial.exp.worker, job, scratch))
    return job, scratch


def _held(trial, stage, *, target=JOBS, duplicate=False):
    job, scratch = _start(trial, "initial", barrier=stage, target=target, duplicate=duplicate)
    exp = trial.exp
    marker = scratch / "barrier"
    exp.wait_file(exp.worker, marker)
    barrier = json.loads(exp.short(exp.worker, "cat", marker).stdout)
    _require(barrier.get("stage") == stage and bool(barrier.get("attempt")), "wrong fault barrier")
    before = _inspect(trial)
    _write(exp, f"{trial.name}-barrier.json", {"barrier": barrier, "coordinator_status": before})
    return job, scratch, barrier, before


def _release(trial, scratch):
    exp = trial.exp
    exp.short(exp.worker, "touch", scratch / "barrier.release")


def _wait_rows(trial, job, scratch, suffix):
    exp = trial.exp
    finished = exp.wait(exp.worker, job)
    trial.stopped_workers.add(id(job))
    _require(finished.exit_code == 0, f"{trial.name} worker did not finish")
    path = exp.keep_worker(scratch, f"{trial.name}-{suffix}")
    rows = [json.loads(text) for text in path.read_text(encoding="utf-8").splitlines()]
    summaries = [row for row in rows if row["kind"] == "worker_summary"]
    _require(len(summaries) == 1 and summaries[0]["unmet"] == 0, "missing worker completion")
    return rows


def _kill(trial, job, scratch):
    exp = trial.exp
    exp.kill(exp.worker, scratch / "worker.pid", scratch)
    finished = exp.wait(exp.worker, job)
    trial.stopped_workers.add(id(job))
    _require(finished.exit_code != 0, "terminated worker acknowledged successful completion")
    return finished.exit_code


def _audit(trial, *, successes=JOBS, attempts, actions, cancelled=0):
    complete = successes == JOBS
    evidence = trial.exp.audit(trial.root, successes, complete=complete)
    status = evidence["status"]
    breakdown = status["spent"].copy()
    expected = breakdown.pop("actions", None)
    _require(
        status["planned"] == JOBS
        and status["succeeded"] == successes
        and status["cancelled"] == cancelled
        and status["attempts"] == attempts
        and not any(
            status[key] for key in ("queued", "active", "invalid", "failed", "evaluator_failed")
        )
        and expected == actions
        and not any(breakdown.values())
        and not any(status["reserved"].values())
        and not any(status["unresolved"].values())
        and not any(status["occupied"].values())
        and not status["provider_overage"]
        and not status["unattributed_tokens"]
        and evidence["duplicate_results"] == 0
        and len(evidence["verified_results"]) == successes,
        "fault recovery did not reconcile accepted results and recorded exposure",
    )
    return evidence


def _retried(audit, prior):
    results = audit["verified_results"]
    _require(
        sorted(row["generation"] for row in results) == [1, 2]
        and all(row["attempt"] != prior for row in results),
        "an expired attempt acquired result authority again",
    )


def _no_retry(audit, prior):
    results = audit["verified_results"]
    _require(
        all(row["generation"] == 1 for row in results)
        and sum(row["attempt"] == prior for row in results) == 1,
        "an accepted receipt was lost or accepted more than once",
    )


def _save(exp, results, name, started, audit, **proof):
    item = {
        "trial": name,
        "observed_ns": perf_counter_ns() - started,
        "status": audit["status"],
        "duplicate_results": audit["duplicate_results"],
        **proof,
    }
    _write(exp, f"{name}-fault-verification.json", item)
    results.append(item)


def _process_loss(exp, results, stage, admitted):
    name = f"fault-process-{stage}"
    with _trial(exp, name) as trial:
        started = perf_counter_ns()
        job, scratch, marker, before = _held(trial, stage)
        _require(before["active"] == 1 and before["succeeded"] == 0, "no active fault lease")
        fault_started = perf_counter_ns()
        exit_code = _kill(trial, job, scratch)
        replacement, continuation = _start(trial, "recovery")
        _wait_rows(trial, replacement, continuation, "recovery")
        recovery_ns = perf_counter_ns() - fault_started
        audit = _audit(trial, attempts=3, actions=JOBS + admitted)
        _retried(audit, marker["attempt"])
        _save(
            exp,
            results,
            name,
            started,
            audit,
            stopped_at=marker,
            killed_process_exit_code=exit_code,
            observed_recovery_ns=recovery_ns,
            abandoned_action_admissions=admitted,
            retry_generation=2,
        )


def _lost_completion(exp, results):
    name = "fault-lost-completion-reply"
    with _trial(exp, name) as trial:
        started = perf_counter_ns()
        job, scratch, marker, before = _held(trial, "complete-ack")
        _require(
            before["succeeded"] == 1 and before["attempts"] == 1 and before["active"] == 0,
            "the coordinator failed to commit before acknowledgement interception",
        )
        fault_started = perf_counter_ns()
        exit_code = _kill(trial, job, scratch)
        recovery, recovered = _start(trial, "recovery", target=JOBS - 1)
        _wait_rows(trial, recovery, recovered, "recovery")
        recovery_ns = perf_counter_ns() - fault_started
        audit = _audit(trial, attempts=JOBS, actions=JOBS)
        _no_retry(audit, marker["attempt"])
        _save(
            exp,
            results,
            name,
            started,
            audit,
            stopped_at=marker,
            killed_process_exit_code=exit_code,
            observed_recovery_ns=recovery_ns,
            acknowledgement_withheld_from_worker_runtime=True,
            previously_accepted_receipt_preserved=True,
        )


def _await_membership(exp, *, attached):
    expected = {exp.coordinator: ("coordinator",)}
    if attached:
        expected[exp.worker] = ("worker",)
    deadline = monotonic() + 35
    while monotonic() < deadline:
        network = exp.sdk.get_lan_network(exp.lan)
        members = {member.sandbox_id: member for member in network.members or ()}
        if network.rules != [RULE] or members.keys() - {exp.coordinator, exp.worker}:
            raise _UnsafeContinuation("experiment private LAN acquired unexpected scope")
        if (
            network.synced
            and members.keys() == expected.keys()
            and all(
                members[guest].synced and tuple(members[guest].tags) == tags
                for guest, tags in expected.items()
            )
        ):
            return
        sleep(0.5)
    raise _FailedControl("private network did not sync the scoped fixture membership")


def _overlay_address(exp, dns):
    interpreter = exp.cli("worker")[0]
    reply = exp.short(exp.worker, interpreter, "-I", "-c", RESOLVE, dns)
    address = IPv4Address(reply.stdout.strip())
    _require(address in OVERLAY, "coordinator did not resolve to the documented private overlay")
    return str(address)


def _record_tcp_probe(exp, artifact, guest, address, *, observe_eof=False):
    interpreter = exp.cli("worker")[0]
    mode = ("observe-eof",) if observe_eof else ()
    codes = []
    try:
        reply = exp.short(
            guest, interpreter, "-I", "-c", PROBE, address, "8443", *mode, check=False
        )
        codes.append(reply.exit_code)
    finally:
        _write(exp, artifact, {"exit_codes": codes})
    return reply.exit_code


def _validated_probe(reply, probe_id):
    stdout = reply.stdout or ""
    code = reply.exit_code
    if type(code) is not int or len(stdout) > 4096:
        return None
    try:
        probe = json.loads(stdout)
    except (ValueError, RecursionError):
        return None
    expected_keys = {
        "probe_id",
        "phase",
        "observation",
        "client_hello_sha256",
        "server_tls_record_headers",
        "elapsed_ns",
        "tls_alerts",
        "error",
        *PROBE_FLAGS,
        *PROBE_NUMBERS,
    }
    if (
        not isinstance(probe, dict)
        or probe.keys() != expected_keys
        or probe["probe_id"] != probe_id
    ):
        return None
    phase, observation = probe["phase"], probe["observation"]
    if phase not in ("setup", "tcp", "tls", "http") or not isinstance(observation, str):
        return None
    if observation not in AUTHENTICATED_OBSERVATIONS.get(code, ()):
        return None
    hello = probe["client_hello_sha256"]
    if hello is not None and (
        not isinstance(hello, str) or re.fullmatch(r"[0-9a-f]{64}", hello) is None
    ):
        return None
    if any(type(probe[key]) is not bool for key in PROBE_FLAGS):
        return None

    def number(value, minimum, maximum):
        return type(value) is int and minimum <= value <= maximum

    if any(probe[key] is not None and not number(probe[key], 0, 65535) for key in PROBE_NUMBERS):
        return None
    if not number(probe["server_tls_record_headers"], 0, 65535):
        return None
    if not number(probe["elapsed_ns"], 0, 2**63 - 1):
        return None
    alerts = probe["tls_alerts"]
    if not isinstance(alerts, list) or len(alerts) > 8:
        return None
    for alert in alerts:
        if not isinstance(alert, dict) or alert.keys() != {"direction", "level", "description"}:
            return None
        if alert["direction"] not in ("read", "write") or any(
            not number(alert[key], 0, 255) for key in ("level", "description")
        ):
            return None
    error = probe["error"]
    if error is not None:
        if not isinstance(error, dict) or error.keys() != {*SSL_ERROR_LABELS, *SSL_ERROR_NUMBERS}:
            return None
        if any(
            error[key] is not None and not number(error[key], -65535, 65535)
            for key in SSL_ERROR_NUMBERS
        ):
            return None
        if any(
            error[key] is not None
            and (
                not isinstance(error[key], str)
                or re.fullmatch(r"[A-Za-z0-9_]{1,80}", error[key]) is None
            )
            for key in SSL_ERROR_LABELS
        ):
            return None
    return {**probe, "exit_code": code}


def _await_authenticated_probe(exp, artifact, address, dns, *, reachable):
    interpreter = PurePosixPath(exp.cli("worker")[0])
    root = interpreter.parents[2]
    expected = 0 if reachable else 78
    deadline = monotonic() + 30
    observations = []
    probes = []
    streak = 0
    try:
        while monotonic() < deadline:
            probe_id = uuid4().hex
            try:
                reply = exp.short(
                    exp.worker,
                    interpreter,
                    "-I",
                    "-c",
                    AUTHENTICATED_PROBE,
                    address,
                    "8443",
                    dns,
                    root / "server.crt",
                    root / "worker.crt",
                    root / "worker.key",
                    "2",
                    probe_id,
                    check=False,
                )
            except Exception as error:
                label = type(error).__name__
                observations.append("management_command_failure")
                probes.append(
                    {
                        "probe_id": probe_id,
                        "observation": "management_command_failure",
                        "error_class": label
                        if re.fullmatch(r"[A-Za-z0-9_]{1,80}", label)
                        else None,
                    }
                )
                raise
            probe = _validated_probe(reply, probe_id)
            if probe is None:
                observations.append("invalid_probe_output")
                probes.append({"probe_id": probe_id, "observation": "invalid_probe_output"})
                raise _FailedControl("private mTLS probe returned an unrecognized observation")
            probes.append(probe)
            observations.append(probe["observation"])
            code = probe["exit_code"]
            provisional = not reachable and provisional_tls_closure(probe)
            if code == 79 and not provisional:
                raise _FailedControl("private mTLS probe failed identity, protocol or setup checks")
            streak = streak + 1 if code == expected or provisional else 0
            if streak >= (1 if reachable else 2):
                return probes
            sleep(0.5)
        raise _FailedControl("authenticated private route did not reach the expected state")
    finally:
        _write(
            exp,
            artifact,
            {"expected_reachable": reachable, "observations": observations, "probes": probes},
        )


def _trace_authenticated_probe(trial, artifact, phase, address, dns, *, reachable):
    exp = trial.exp
    before = exp.keep_listener_diagnostics(
        trial.root, f"{phase}-before", generation=trial.generation
    )
    try:
        probes = _await_authenticated_probe(exp, artifact, address, dns, reachable=reachable)
    finally:
        after = exp.keep_listener_diagnostics(
            trial.root, f"{phase}-after", generation=trial.generation
        )
    return before, after, probes


def _network_interruption(exp, results):
    name = "fault-private-network"
    with _trial(exp, name, lease_ms=NETWORK_LEASE_MS) as trial:
        started = perf_counter_ns()
        job, scratch, marker, before = _held(trial, "before-complete")
        _require(before["active"] == 1 and before["succeeded"] == 0, "no staged active attempt")
        _await_membership(exp, attached=True)
        dns = f"{exp.coordinator}.sandbox.internal"
        address = _overlay_address(exp, dns)
        tcp_before = _record_tcp_probe(exp, f"{name}-tcp-before.json", exp.worker, address)
        attached = _trace_authenticated_probe(
            trial, f"{name}-mtls-before.json", "attached", address, dns, reachable=True
        )
        attached_proof = verify_reachable(*attached)
        pre_detach = _inspect(trial, "--recover")
        _write(exp, f"{name}-pre-detach.json", {"coordinator_status": pre_detach})
        _require(
            pre_detach["active"] == 1
            and pre_detach["attempts"] == 1
            and pre_detach["reserved"]["actions"] == 1,
            "held attempt did not have a live lease with one reserved action before detachment",
        )
        disconnected = perf_counter_ns()
        try:
            exp.sdk.remove_lan_member(exp.lan, exp.worker)
            _await_membership(exp, attached=False)
            isolated_before = exp.keep_listener_diagnostics(
                trial.root, "isolated-before", generation=trial.generation
            )
            try:
                tcp_isolated = _record_tcp_probe(
                    exp, f"{name}-tcp-isolated.json", exp.worker, address
                )
                isolated_probes = _await_authenticated_probe(
                    exp, f"{name}-mtls-isolated.json", address, dns, reachable=False
                )
            finally:
                try:
                    isolated_after = exp.keep_listener_diagnostics(
                        trial.root, "isolated-after", generation=trial.generation
                    )
                finally:
                    listener = _record_tcp_probe(
                        exp,
                        f"{name}-tcp-coordinator-listener.json",
                        exp.coordinator,
                        "127.0.0.1",
                        observe_eof=True,
                    )
                    health = exp.keep_listener_diagnostics(
                        trial.root, "isolated-health", generation=trial.generation
                    )
            _require(listener == 0, "coordinator TCP listener was unavailable during isolation")
            verify_trace_continuity(attached[1], isolated_before)
            isolation_proof = verify_isolated(
                isolated_before, isolated_after, health, isolated_probes[-2:]
            )
            _write(exp, f"{name}-isolated-proof.json", isolation_proof)
            expired = _wait_expiry(trial)
            _require(
                expired["active"] == 0
                and expired["spent"]["actions"] == 1
                and expired["attempts"] == 1,
                "old lease did not expire with its admitted work preserved",
            )
            _write(exp, f"{name}-expired.json", {"coordinator_status": expired})
            isolated_final = exp.keep_listener_diagnostics(
                trial.root, "isolated-final", generation=trial.generation
            )
            verify_isolation_continues(health, isolated_final)
        finally:
            try:
                exp.sdk.add_lan_member(exp.lan, exp.worker, tags=["worker"])
                _await_membership(exp, attached=True)
                restored_address = _overlay_address(exp, dns)
                tcp_restored = _record_tcp_probe(
                    exp, f"{name}-tcp-restored.json", exp.worker, restored_address
                )
                restored = _trace_authenticated_probe(
                    trial,
                    f"{name}-mtls-restored.json",
                    "restored",
                    restored_address,
                    dns,
                    reachable=True,
                )
            except Exception as error:
                raise _UnsafeContinuation(
                    "isolated worker LAN restoration was not confirmed"
                ) from error
        verify_trace_continuity(isolated_final, restored[0])
        restored_proof = verify_reachable(*restored)
        reconnected_ns = perf_counter_ns() - disconnected
        _release(trial, scratch)
        rows = _wait_rows(trial, job, scratch, "resumed")
        recovery_ns = perf_counter_ns() - disconnected
        _require(
            any(row["kind"] == "interrupted" and row["reason"] == "LeaseLost" for row in rows),
            "stale staged result did not receive a lease rejection after reconnection",
        )
        audit = _audit(trial, attempts=3, actions=3)
        _retried(audit, marker["attempt"])
        _save(
            exp,
            results,
            name,
            started,
            audit,
            stopped_at=marker,
            tcp_probe_exit_codes_before_during_after=[tcp_before, tcp_isolated, tcp_restored],
            authenticated_probe_before_during_after=[True, False, True],
            listener_trace_proof={
                "attached": attached_proof,
                "isolated": isolation_proof,
                "restored": restored_proof,
            },
            overlay_address_unchanged_after_reattachment=restored_address == address,
            isolation_method="remove then re-add only the experiment worker member",
            observed_network_fault_ns=reconnected_ns,
            observed_recovery_ns=recovery_ns,
            stale_completion_refused=True,
            retry_generation=2,
        )


def _coordinator_restart(exp, results):
    name = "fault-coordinator-restart"
    with _trial(exp, name, lease_ms=RESTART_LEASE_MS) as trial:
        started = perf_counter_ns()
        job, scratch, marker, before = _held(trial, "complete-ack", duplicate=True)
        _require(
            before["succeeded"] == 1 and before["attempts"] == 1, "expected an accepted receipt"
        )
        restarting = perf_counter_ns()
        trial.restart()
        restart_ns = perf_counter_ns() - restarting
        after = _inspect(trial)
        _require(after == before, "restarted coordinator did not retain its exact local ledger")
        _release(trial, scratch)
        rows = _wait_rows(trial, job, scratch, "resumed")
        _require(
            any(
                row["kind"] == "attempt"
                and row["attempt"] == marker["attempt"]
                and row["duplicate_acknowledged"]
                for row in rows
            ),
            "restarted coordinator did not acknowledge the exact existing receipt",
        )
        audit = _audit(trial, attempts=JOBS, actions=JOBS)
        _no_retry(audit, marker["attempt"])
        _save(
            exp,
            results,
            name,
            started,
            audit,
            stopped_at=marker,
            restarted_generation=trial.generation,
            observed_restart_ns=restart_ns,
            duplicate_receipt_acknowledged=True,
        )


def _cancellation(exp, results):
    name = "fault-campaign-cancellation"
    with _trial(exp, name, lease_ms=RESTART_LEASE_MS) as trial:
        started = perf_counter_ns()
        job, scratch, marker, before = _held(trial, "action", target=1)
        _require(before["active"] == 1 and before["queued"] == 1, "unexpected cancellation setup")
        cancelled = _inspect(trial, "--cancel")
        _require(cancelled["cancellation_requested"], "campaign did not persist cancellation")
        _release(trial, scratch)
        rows = _wait_rows(trial, job, scratch, "cancelled")
        _require(
            any(
                row["kind"] == "attempt"
                and row["attempt"] == marker["attempt"]
                and row["result"]["status"] == "cancelled"
                for row in rows
            ),
            "active worker did not return a cancelled result",
        )
        audit = _audit(trial, successes=0, attempts=1, actions=1, cancelled=JOBS)
        _save(
            exp,
            results,
            name,
            started,
            audit,
            stopped_at=marker,
            durable_admissions_retained=1,
            cancellation_requested=True,
        )


def _vm_loss(exp, results):
    name = "fault-complete-worker-vm-loss"
    with _trial(exp, name) as trial:
        started = perf_counter_ns()
        lost_worker, _, marker, before = _held(trial, "action")
        _require(before["active"] == 1, "no active VM lease at termination")
        original = exp.worker
        replaced = perf_counter_ns()
        try:
            exp.replace_worker()
        except Exception as error:
            raise _UnsafeContinuation(
                "worker replacement and enrollment were not confirmed"
            ) from error
        trial.stopped_workers.add(id(lost_worker))
        replacement_ns = perf_counter_ns() - replaced
        _require(original != exp.worker, "replacement reused the lost sandbox")
        state = json.loads(exp.state_file.read_text(encoding="utf-8"))
        coordinator, worker, replacement = state["guests"]
        _require(
            worker["id"] == original
            and replacement["id"] == exp.worker
            and worker["cleanup"] in ("absent", "provider-terminal")
            and len({coordinator["boot_id"], worker["boot_id"], replacement["boot_id"]}) == 3,
            "provider did not confirm the lost VM and independent replacement boot",
        )
        recovery, scratch = _start(trial, "replacement")
        _wait_rows(trial, recovery, scratch, "replacement")
        recovery_ns = perf_counter_ns() - replaced
        audit = _audit(trial, attempts=3, actions=3)
        _retried(audit, marker["attempt"])
        _save(
            exp,
            results,
            name,
            started,
            audit,
            stopped_at=marker,
            replaced_worker_vm_confirmed_terminal=True,
            observed_replacement_ns=replacement_ns,
            observed_recovery_ns=recovery_ns,
            retry_generation=2,
            replacement_boot_sha256=hashlib.sha256(UUID(replacement["boot_id"]).bytes).hexdigest(),
        )


def verify_faults(experiment, *, network_first=False):
    """Run the fault matrix with an optional blocking network gate before other controls."""
    results = []
    failures = []
    network = ("fault-private-network", _network_interruption, ())
    worker_process_controls = (
        ("fault-process-restoring", _process_loss, ("restoring", 0)),
        ("fault-process-action", _process_loss, ("action", 1)),
        ("fault-lost-completion-reply", _lost_completion, ()),
    )
    first = (
        (network, *worker_process_controls)
        if network_first
        else (*worker_process_controls, network)
    )
    controls = (
        *first,
        ("fault-coordinator-restart", _coordinator_restart, ()),
        ("fault-campaign-cancellation", _cancellation, ()),
        ("fault-complete-worker-vm-loss", _vm_loss, ()),
    )
    for name, control, settings in controls:
        try:
            control(experiment, results, *settings)
        except Exception as error:
            safe = not isinstance(error, _UnsafeContinuation)
            failure = {
                "trial": name,
                "failure_kind": type(error).__name__,
                "description": str(error)
                if isinstance(error, _FailedControl | TraceEvidenceError)
                else None,
                "safe_to_continue": safe,
            }
            _write(experiment, f"{name}-fault-failure.json", failure)
            failures.append(failure)
            if not safe or (network_first and name == network[0]):
                break
    observed = {item["trial"] for item in (*results, *failures)}
    matrix = {
        "scenarios": results,
        "verified": len(results),
        "failures": failures,
        "skipped": [name for name, _, _ in controls if name not in observed],
    }
    _write(experiment, "fault-recovery-matrix.json", matrix)
    if failures:
        raise _FailedControl(
            "one or more required fault controls remain unverified; see the matrix"
        )
    return matrix
