"""Exercise recovery with small, synthetic campaigns on the provisioned Prime VMs."""

from __future__ import annotations

import hashlib
import json
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import PurePosixPath
from time import monotonic, perf_counter_ns, sleep
from typing import TYPE_CHECKING
from uuid import UUID

from prime_sandboxes import LanRule

if TYPE_CHECKING:
    from verify_prime_campaign import Experiment

JOBS = 2
LEASE_MS = 18_000
RESTART_LEASE_MS = 60_000
FAULT_CACHE = PurePosixPath("fault-cache")
PROBE = """
import socket
import sys
try:
    with socket.create_connection((sys.argv[1], int(sys.argv[2])), timeout=2):
        print("reachable")
except OSError:
    raise SystemExit(78)
"""


def _require(condition, message):
    if not condition:
        raise RuntimeError(message)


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

    def start(self):
        self.exp.start_server(self.root, generation=self.generation)
        self.online = True

    def stop(self):
        if self.online:
            self.online = False
            self.exp.stop_server(self.root, generation=self.generation)
            self.exp.keep_timings(self.root, generation=self.generation)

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
    return trial.exp.start_worker(
        name, target, 1, FAULT_CACHE / trial.name, barrier=barrier, duplicate=duplicate
    )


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


def _set_lan(exp, rules):
    exp.sdk.set_lan_rules(exp.lan, rules)
    deadline = monotonic() + 35
    while monotonic() < deadline:
        network = exp.sdk.get_lan_network(exp.lan)
        members = {member.sandbox_id: member for member in network.members or ()}
        if (
            network.synced
            and network.rules == rules
            and set(members) == {exp.coordinator, exp.worker}
            and all(member.synced for member in members.values())
        ):
            return
        sleep(0.5)
    raise TimeoutError("private network did not confirm its desired fault rules")


def _probe(exp, reachable):
    interpreter = exp.cli("worker")[0]
    address = f"{exp.coordinator}.sandbox.internal"
    result = exp.short(exp.worker, interpreter, "-I", "-c", PROBE, address, "8443", check=False)
    expected = 0 if reachable else 78
    _require(result.exit_code == expected, "private network TCP probe had an unexpected result")


def _network_interruption(exp, results):
    name = "fault-private-network"
    with _trial(exp, name) as trial:
        started = perf_counter_ns()
        job, scratch, marker, before = _held(trial, "before-complete")
        _require(before["active"] == 1 and before["succeeded"] == 0, "no staged active attempt")
        baseline = exp.sdk.get_lan_network(exp.lan)
        rule = LanRule(from_="tag:worker", to="tag:coordinator", ports=[8443])
        _require(baseline.synced and baseline.rules == [rule], "unexpected default private rule")
        _probe(exp, True)
        disconnected = perf_counter_ns()
        try:
            _set_lan(exp, [])
            _probe(exp, False)
            expired = _wait_expiry(trial)
            _require(
                expired["active"] == 0
                and expired["spent"]["actions"] == 1
                and expired["attempts"] == 1,
                "old lease did not expire with its admitted work preserved",
            )
            _write(exp, f"{name}-expired.json", {"coordinator_status": expired})
        finally:
            _set_lan(exp, [rule])
        _probe(exp, True)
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
            tcp_probe_before_during_after=[True, False, True],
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
        _, _, marker, before = _held(trial, "action")
        _require(before["active"] == 1, "no active VM lease at termination")
        original = exp.worker
        replaced = perf_counter_ns()
        exp.replace_worker()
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


def verify_faults(experiment):
    """Run destructive controls confined to the exact synthetic experiment resources."""
    results = []
    _process_loss(experiment, results, "restoring", 0)
    _process_loss(experiment, results, "action", 1)
    _lost_completion(experiment, results)
    _network_interruption(experiment, results)
    _coordinator_restart(experiment, results)
    _cancellation(experiment, results)
    _vm_loss(experiment, results)
    matrix = {"scenarios": results, "verified": len(results)}
    _write(experiment, "fault-recovery-matrix.json", matrix)
    return matrix
