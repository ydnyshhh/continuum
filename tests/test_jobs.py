"""Fencing, accounting, recovery, and real fixture integration for the local registry."""

import json
import sqlite3
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from functools import partial
from threading import Barrier

import pytest

from continuum.artifacts import ArtifactStore, digest_leaf
from continuum.cas import WorkspaceCAS
from continuum.checkpoints import CheckpointStore
from continuum.cli import main
from continuum.comparison import Outcome
from continuum.config import RunConfig
from continuum.core.canonical import digest
from continuum.core.errors import (
    ArtifactIntegrityError,
    ArtifactWriteError,
    JobCancelled,
    LeaseLost,
)
from continuum.core.models import Budget
from continuum.jobs import JobRegistry, JobSpec, Lease, QueuePolicy
from continuum.orchestration import (
    IncompleteComparison,
    QueueOptions,
    audit,
    cancel,
    resume,
    schedule,
)


class Clock:
    def __init__(self, now=1_000_000_000):
        self.now = now

    def __call__(self):
        return self.now

    def add_ms(self, duration):
        self.now += duration * 1_000_000


def registry(path, *, jobs=1, cap=3, attempts=2, workers=2, retry_ms=0, wall=None, boot_id=None):
    clock = Clock()
    queue = JobRegistry(path, clock_ns=clock, wall_clock_ns=wall or clock, boot_id=boot_id)
    queue.initialize(
        digest(b"test campaign"),
        QueuePolicy(
            action_cap=cap,
            lease_ms=200,
            retry_ms=retry_ms,
            max_attempts=attempts,
            workers=workers,
        ),
        tuple(
            JobSpec(
                ordinal=index,
                rollout_id=digest(str(index).encode()),
                arm="fixture",
                repeat=index,
                action_allowance=1,
            )
            for index in range(jobs)
        ),
    )
    return queue, clock


def evaluate(queue: JobRegistry, lease: Lease) -> None:
    queue.advance(lease, "RESTORING", "VALIDATING", "RUNNING", "FREEZING", "EVALUATING")


def test_renewal_fencing_and_duplicate_commit_settle_once(tmp_path):
    queue, clock = registry(tmp_path)
    first = queue.claim()
    assert first is not None
    clock.add_ms(150)
    queue.heartbeat(first)
    clock.add_ms(100)
    assert queue.claim() is None
    clock.add_ms(100)
    second = queue.claim()
    assert second is not None
    assert second.generation == 2
    assert second.job == first.job
    assert second.attempt_id != first.attempt_id
    promoted = []
    ref = ArtifactStore(tmp_path).put(Budget(remaining_actions=0))

    def promote():
        promoted.append(ref)
        return ref

    with pytest.raises(LeaseLost):
        queue.commit(first, charged=1, invalid=False, promote=promote)
    with pytest.raises(LeaseLost):
        queue.fail(first, charged=1)
    assert promoted == []
    evaluate(queue, second)
    queue.commit(second, charged=1, invalid=False, promote=promote)
    with pytest.raises(LeaseLost):
        queue.commit(second, charged=1, invalid=False, promote=promote)
    assert promoted == [ref]
    current = queue.status()
    assert (current.completed, current.attempts, current.spent_actions) == (1, 2, 1)
    assert (current.reserved_actions, current.unresolved_actions) == (0, 1)
    assert queue.committed()[0].result == ref
    assert sum(event.kind == "completed" for event in queue.verify_events()) == 1


@pytest.mark.parametrize("jump_ms", (86_400_000, -86_400_000), ids=("forward", "backward"))
def test_wall_clock_jump_does_not_change_lease_deadlines(tmp_path, jump_ms):
    wall = Clock(1_700_000_000_000_000_000)
    queue, clock = registry(tmp_path, retry_ms=100, wall=wall, boot_id="boot-a")
    lease = queue.claim()
    assert lease is not None
    clock.add_ms(150)
    wall.add_ms(jump_ms)

    queue.check(lease)
    assert queue.pending_delay() == pytest.approx(0.05)
    queue.heartbeat(lease)
    assert queue.verify_events()[-1].at_ns == wall.now
    clock.add_ms(199)
    queue.check(lease)
    assert queue.pending_delay() == pytest.approx(0.001)
    clock.add_ms(1)
    with pytest.raises(LeaseLost):
        queue.check(lease)
    assert queue.claim() is None
    assert queue.status().unresolved_actions == 1
    assert queue.pending_delay() == pytest.approx(0.1)
    clock.add_ms(100)
    replacement = queue.claim()
    assert replacement is not None and replacement.generation == 2
    assert queue.status().unresolved_actions == 1


@pytest.mark.parametrize("jump_ms", (86_400_000, -86_400_000), ids=("forward", "backward"))
def test_wall_clock_jump_does_not_change_retry_deadlines(tmp_path, jump_ms):
    wall = Clock(1_700_000_000_000_000_000)
    queue, clock = registry(tmp_path, retry_ms=100, wall=wall, boot_id="boot-a")
    lease = queue.claim()
    assert lease is not None
    queue.fail(lease, charged=0)
    wall.add_ms(jump_ms)

    assert queue.pending_delay() == pytest.approx(0.1)
    assert queue.claim() is None
    clock.add_ms(99)
    assert queue.claim() is None
    clock.add_ms(1)
    replacement = queue.claim()
    assert replacement is not None and replacement.generation == 2
    assert queue.verify_events()[-1].at_ns == wall.now


@pytest.mark.parametrize("elapsed_ms", (-900, 2000), ids=("lower", "higher"))
def test_reboot_fences_abandoned_leases_and_clears_old_retry_waits(tmp_path, elapsed_ms):
    queue, old_clock = registry(tmp_path, jobs=3, cap=6, retry_ms=100, boot_id="boot-a")
    completed = queue.claim()
    assert completed is not None
    evaluate(queue, completed)
    ref = ArtifactStore(tmp_path).put(Budget(remaining_actions=0))
    queue.commit(completed, charged=1, invalid=False, promote=lambda: ref)
    waiting = queue.claim()
    assert waiting is not None
    queue.fail(waiting, charged=1)
    abandoned = queue.claim()
    assert abandoned is not None
    original_events = queue.verify_events()

    new_clock = Clock()
    new_clock.add_ms(elapsed_ms)
    assert new_clock.now != old_clock.now
    reopened = JobRegistry(tmp_path, clock_ns=new_clock, boot_id="boot-b")
    with pytest.raises(LeaseLost, match="previous registry clock"):
        reopened.check(abandoned)
    assert reopened.pending_delay() == 0
    assert reopened.status().reserved_actions == 1
    assert reopened.verify_events() == original_events

    replacements = (reopened.claim(), reopened.claim())
    assert all(lease is not None and lease.generation == 2 for lease in replacements)
    assert {lease.job for lease in replacements if lease is not None} == {
        waiting.job,
        abandoned.job,
    }
    same_boot = JobRegistry(tmp_path, clock_ns=new_clock, boot_id="boot-b")
    assert same_boot.claim() is None
    assert same_boot.committed() == queue.committed()
    assert same_boot.committed()[0].result == ref
    status = same_boot.status()
    assert (status.spent_actions, status.reserved_actions, status.unresolved_actions) == (2, 2, 1)
    events = same_boot.verify_events()
    assert events[: len(original_events)] == original_events
    (expiry,) = [event for event in events if event.kind == "lease_expired"]
    assert (expiry.attempt_id, expiry.unresolved) == (abandoned.attempt_id, 1)


def test_legacy_wall_clock_registry_audits_before_migrating_on_claim(tmp_path):
    wall = Clock(1_700_000_000_000_000_000)
    queue, clock = registry(tmp_path, jobs=2, cap=4, wall=wall, boot_id="boot-a")
    clock.now = wall.now
    completed = queue.claim()
    assert completed is not None
    evaluate(queue, completed)
    ref = ArtifactStore(tmp_path).put(Budget(remaining_actions=0))
    queue.commit(completed, charged=1, invalid=False, promote=lambda: ref)
    abandoned = queue.claim()
    assert abandoned is not None
    original_events = queue.verify_events()
    original_results = queue.committed()

    # Recreate the version 1 layout with wall-clock deadlines and existing evidence.
    with closing(sqlite3.connect(queue.path)) as db, db:
        db.execute("BEGIN IMMEDIATE")
        db.execute("DROP TABLE deadline_clock")
        db.execute("PRAGMA user_version = 1")

    reopened = JobRegistry(tmp_path, clock_ns=Clock(), boot_id="boot-a")
    assert reopened.status().reserved_actions == 1
    assert reopened.committed() == original_results
    assert reopened.verify_events() == original_events
    assert reopened.pending_delay() == 0
    with pytest.raises(LeaseLost, match="previous registry clock"):
        reopened.check(abandoned)
    with closing(sqlite3.connect(queue.path)) as db:
        assert db.execute("PRAGMA user_version").fetchone() == (1,)

    replacement = reopened.claim()
    assert replacement is not None and replacement.generation == 2
    assert replacement.job == abandoned.job
    assert reopened.status().unresolved_actions == 1
    assert reopened.committed() == original_results
    assert reopened.verify_events()[: len(original_events)] == original_events
    with closing(sqlite3.connect(queue.path)) as db:
        assert db.execute("PRAGMA user_version").fetchone() == (2,)


def test_expiration_during_promotion_prevents_result_and_usage_commit(tmp_path):
    queue, clock = registry(tmp_path)
    lease = queue.claim()
    assert lease is not None
    evaluate(queue, lease)

    def promote():
        ref = ArtifactStore(tmp_path).put(Budget(remaining_actions=0))
        clock.add_ms(200)
        return ref

    with pytest.raises(LeaseLost):
        queue.commit(lease, charged=1, invalid=False, promote=promote)
    assert queue.committed() == ()
    assert not any(event.kind == "committing" for event in queue.verify_events())
    assert queue.status().spent_actions == 0
    retry = queue.claim()
    assert retry is not None and retry.generation == 2
    assert queue.status().unresolved_actions == 1


def test_concurrent_claims_cannot_spend_the_last_reservation_twice(tmp_path):
    queue, _ = registry(tmp_path, jobs=2, cap=2)
    first = queue.claim()
    assert first is not None
    queue.fail(first)
    race = Barrier(2)

    def claim():
        race.wait(timeout=10)
        return queue.claim()

    with ThreadPoolExecutor(2) as workers:
        candidates = [workers.submit(claim) for _ in range(2)]
        leases = [candidate.result(timeout=10) for candidate in candidates]
    assert sum(lease is not None for lease in leases) == 1
    current = queue.status()
    assert (current.unresolved_actions, current.reserved_actions, current.queued) == (1, 1, 1)


def test_known_failures_retry_only_to_configured_limit(tmp_path):
    queue, _ = registry(tmp_path)
    first = queue.claim()
    assert first is not None
    queue.fail(first, charged=1)
    last = queue.claim()
    assert last is not None
    assert last.job.rollout_id == first.job.rollout_id
    assert last.attempt_id != first.attempt_id
    queue.fail(last, charged=0)
    assert queue.claim() is None
    current = queue.status()
    assert (current.failed, current.spent_actions, current.unresolved_actions) == (1, 1, 0)


def test_cancellation_revokes_admission_and_preserves_completed_attempt(tmp_path):
    queue, _ = registry(tmp_path, jobs=3, cap=3)
    already = queue.claim()
    active = queue.claim()
    assert already is not None and active is not None
    evaluate(queue, already)
    ref = ArtifactStore(tmp_path).put(Budget(remaining_actions=0))
    queue.commit(already, charged=1, invalid=False, promote=lambda: ref)
    queue.cancel()
    with pytest.raises(JobCancelled):
        queue.check(active)
    with pytest.raises(JobCancelled):
        queue.commit(active, charged=0, invalid=True, promote=lambda: pytest.fail("promoted"))
    queue.settle_cancelled(active, charged=0)
    assert queue.claim() is None
    current = queue.status()
    assert current.cancelled
    assert (current.completed, current.cancelled_jobs, current.spent_actions) == (1, 2, 1)
    assert queue.committed()[0].attempt_id == already.attempt_id


@pytest.mark.parametrize("backend", ["logical", "workspace"])
def test_real_fixture_jobs_through_cli(tmp_path, capsys, backend):
    run = str(tmp_path / "scheduled")
    assert main(["jobs", "schedule", "--run", run, "--backend", backend, "--workers", "2"]) == 0
    queued = json.loads(capsys.readouterr().out)
    assert queued["queued"] == 8 and queued["completed"] == 0
    assert main(["jobs", "report", "--run", run]) == 3
    assert "one committed outcome" in capsys.readouterr().err
    assert main(["jobs", "resume", "--run", run]) == 0
    completed = json.loads(capsys.readouterr().out)
    assert completed["completed"] == 8
    assert completed["spent_actions"] == 16
    assert completed["model_calls"] == 0
    assert main(["jobs", "resume", "--run", run]) == 0
    assert json.loads(capsys.readouterr().out) == completed
    assert main(["jobs", "report", "--run", run]) == 0
    report = json.loads(capsys.readouterr().out)
    assert report["n_valid"] == 8
    assert report["historical_original_score"] == 0
    assert report["tested_regret"] == 1.0


def test_schedule_reopens_normalized_run_path(tmp_path, capsys):
    missing = tmp_path / "missing-parent"
    run = missing / ".." / "scheduled"

    def call(command, *options):
        result = main(["jobs", command, "--run", str(run), *options])
        captured = capsys.readouterr()
        assert result == 0, captured.err
        assert captured.err == ""
        return json.loads(captured.out)

    scheduled = call("schedule", "--backend", "logical")
    registry_status = JobRegistry(tmp_path / "scheduled").status()
    assert registry_status.queued == 8
    assert scheduled == registry_status.model_dump(mode="json")
    assert call("status") == scheduled
    assert call("resume")["completed"] == 8
    assert call("report")["n_valid"] == 8
    cancelled = call("cancel")
    assert cancelled["cancelled"] and cancelled["completed"] == 8
    assert not missing.exists()


def test_cancel_works_when_frozen_source_cannot_be_verified(tmp_path):
    run = tmp_path / "scheduled"
    schedule(run, RunConfig(backend="logical"), QueueOptions())
    (run / "source-events.jsonl").write_bytes(b"damaged")
    with pytest.raises(ArtifactIntegrityError):
        resume(run)
    assert cancel(run).cancelled_jobs == 8


def test_budget_block_is_not_a_completed_cli_run(tmp_path, capsys):
    run = tmp_path / "scheduled"
    schedule(
        run,
        RunConfig(backend="logical"),
        QueueOptions(action_cap=16, retry_ms=0, workers=1),
    )
    queue = JobRegistry(run)
    lease = queue.claim()
    assert lease is not None
    queue.fail(lease)
    assert main(["jobs", "resume", "--run", str(run)]) == 3
    result = json.loads(capsys.readouterr().out)
    assert (result["queued"], result["active"], result["unresolved_actions"]) == (1, 0, 2)
    with pytest.raises(IncompleteComparison):
        audit(run)


_KILL_WORKER = """
import os
import sys
from functools import partialmethod
from pathlib import Path
from continuum.jobs import JobRegistry
from continuum.orchestration import resume

original = JobRegistry.commit
when = sys.argv[2]
origin_ns = int(sys.argv[3])
JobRegistry.__init__ = partialmethod(JobRegistry.__init__, clock_ns=lambda: origin_ns)
def interrupted(self, lease, *, charged, invalid, promote):
    if when == 'before':
        def promote_then_exit():
            promote()
            os._exit(43)
        original(self, lease, charged=charged, invalid=invalid, promote=promote_then_exit)
    else:
        original(self, lease, charged=charged, invalid=invalid, promote=promote)
        os._exit(43)
JobRegistry.commit = interrupted
resume(Path(sys.argv[1]))
"""


@pytest.mark.parametrize("when", ["before", "after"])
def test_process_death_recovers_fenced_result_and_scratch(tmp_path, monkeypatch, when):
    from continuum import orchestration

    run = tmp_path / "scheduled"
    lease_ms = 1500
    schedule(run, RunConfig(), QueueOptions(workers=1, lease_ms=lease_ms, retry_ms=0))
    queue = JobRegistry(run)
    clock = Clock(1_000_000_000)
    # Freeze the child's lease clock until the real process-death injection.
    child = subprocess.run(
        [sys.executable, "-c", _KILL_WORKER, str(run), when, str(clock.now)],
        capture_output=True,
        timeout=45,
    )
    assert child.returncode == 43, child.stderr.decode(errors="replace")
    crash = queue.status()
    assert crash.completed == (when == "after")
    assert crash.attempts == 1, [
        (event.kind, event.attempt_id, event.at_ns) for event in queue.verify_events()
    ]
    (abandoned,) = (
        path for path in (run / "attempt-scratch").iterdir() if path.name.startswith("att_")
    )
    old_attempt = "att_" + abandoned.name.removeprefix("att_")[:32]
    old_pin = "pin_" + old_attempt.removeprefix("att_")
    with closing(sqlite3.connect(run / "cas" / "registry.sqlite3")) as catalog:
        catalog.execute("PRAGMA wal_autocheckpoint=0")
        assert catalog.execute("SELECT 1 FROM roots WHERE name=?", (old_pin,)).fetchone()
    marker = abandoned / "crash-marker"
    marker.write_bytes(b"abandoned scratch")
    # Recover at the abandoned lease's exact expiration, independently of runner load.
    clock.add_ms(lease_ms)
    with monkeypatch.context() as injected:
        injected.setattr(orchestration, "JobRegistry", partial(JobRegistry, clock_ns=clock))
        recovered = resume(run)
    assert recovered.completed == 8
    assert recovered.attempts == (9 if when == "before" else 8)
    assert recovered.unresolved_actions == (2 if when == "before" else 0)
    assert recovered.spent_actions == 16
    assert recovered.reserved_actions == 0
    with closing(sqlite3.connect(run / "cas" / "registry.sqlite3")) as catalog:
        catalog.execute("PRAGMA wal_autocheckpoint=0")
        pin = catalog.execute("SELECT 1 FROM roots WHERE name=?", (old_pin,)).fetchone()
        assert bool(pin) == (when == "after")
    assert not marker.exists()
    assert not any(path.name.startswith("att_") for path in (run / "attempt-scratch").iterdir())
    CheckpointStore(run).cas.collect(apply=True, grace_seconds=0)
    assert audit(run).n_valid == 8


_HOLD_ATTEMPT = """
import sys
from pathlib import Path
from continuum.attempt_storage import ownership

with ownership(Path(sys.argv[1]), sys.argv[2]) as held:
    assert held
    print("held", flush=True)
    sys.stdin.read()
"""


def test_recovery_preserves_scratch_owned_by_a_live_fenced_worker(tmp_path):
    run = tmp_path / "scheduled"
    schedule(run, RunConfig(backend="logical"), QueueOptions(workers=1, retry_ms=0))
    queue = JobRegistry(run)
    lease = queue.claim()
    assert lease is not None
    scratch = run / "attempt-scratch"
    with subprocess.Popen(
        [sys.executable, "-c", _HOLD_ATTEMPT, str(scratch), lease.attempt_id],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    ) as worker:
        assert worker.stdout is not None
        assert worker.stdin is not None
        try:
            assert worker.stdout.readline() == "held\n"
            owner = scratch / f"{lease.attempt_id}-abcd1234"
            owner.mkdir()
            marker = owner / "live-marker"
            marker.write_bytes(b"still owned")
            queue.fail(lease)
            result = resume(run)
            assert result.completed == 8
            assert result.attempts == 9
            assert marker.read_bytes() == b"still owned"
        finally:
            worker.stdin.close()
            worker.wait(timeout=10)
    assert resume(run) == result
    assert not owner.exists()


def test_audit_detects_corrupted_committed_terminal(tmp_path):
    run = tmp_path / "scheduled"
    schedule(run, RunConfig(backend="logical"), QueueOptions(workers=1))
    resume(run)
    (first, *_) = JobRegistry(run).committed()
    terminal = CheckpointStore(run).get(Outcome, first.result).terminal
    assert terminal is not None
    leaf = digest_leaf(terminal.digest)
    (run / "artifacts" / "sha256" / leaf[:2] / leaf).write_bytes(b"corrupted")
    with pytest.raises(ArtifactIntegrityError):
        audit(run)


def test_workspace_audit_reads_committed_terminals_once_with_retention_pins(tmp_path, monkeypatch):
    run = tmp_path / "scheduled"
    schedule(run, RunConfig(backend="workspace"), QueueOptions(workers=1))
    assert resume(run).completed == 8
    store = CheckpointStore(run)
    terminals = []
    for entry in JobRegistry(run).committed():
        terminal = store.get(Outcome, entry.result).terminal
        assert terminal is not None
        terminals.append((terminal, "pin_" + entry.attempt_id.removeprefix("att_")))

    get_terminal = WorkspaceCAS.get_terminal
    reads = []

    def track_terminal(cas, ref, *, pin_id=None):
        reads.append((ref, pin_id))
        return get_terminal(cas, ref, pin_id=pin_id)

    monkeypatch.setattr(WorkspaceCAS, "get_terminal", track_terminal)
    assert audit(run).n_valid == 8
    assert reads[0][1] is None  # Historical terminal.
    assert reads[1:] == terminals

    terminal, pin = terminals[0]
    store.cas.release_pin(pin)
    get_terminal(store.cas, terminal)
    with pytest.raises(ArtifactIntegrityError, match="missing its CAS pin"):
        audit(run)

    other = next(ref for ref, _ in terminals if ref != terminal)
    assert store.cas.put_terminal(get_terminal(store.cas, other), pin_id=pin) == other
    with pytest.raises(ArtifactIntegrityError, match="missing its CAS pin"):
        audit(run)


def test_attempt_cleanup_error_keeps_committed_result_and_is_audited(tmp_path, monkeypatch):
    from continuum import orchestration

    run = tmp_path / "scheduled"
    schedule(run, RunConfig(backend="logical"), QueueOptions(workers=1))
    temporary_directory = orchestration.TemporaryDirectory
    fail_once = True

    class BrokenCleanup:
        def __init__(self, **kwargs):
            self.directory = temporary_directory(**kwargs)

        def __enter__(self):
            return self.directory.__enter__()

        def __exit__(self, *args):
            nonlocal fail_once
            self.directory.__exit__(*args)
            if fail_once:
                fail_once = False
                raise OSError("injected cleanup error")

    monkeypatch.setattr(orchestration, "TemporaryDirectory", BrokenCleanup)
    with pytest.raises(ArtifactWriteError, match="left private scratch data"):
        resume(run)
    queue = JobRegistry(run)
    assert queue.status().completed == 1
    assert sum(event.kind == "cleanup_incident" for event in queue.verify_events()) == 1
    assert resume(run).attempts == 8
    assert audit(run).n_valid == 8
