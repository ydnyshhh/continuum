"""Restart a real worker process around durable campaign boundaries."""

import os
import subprocess
import sys
import time
from dataclasses import dataclass
from pathlib import Path

import pytest

from continuum.campaign import (
    Attempt,
    AttemptResult,
    Campaign,
    CampaignJob,
    CampaignPolicy,
    Lease,
    ProviderAdmission,
    ProviderSettlement,
    ProviderTicket,
    Usage,
    WorkerProfile,
)
from continuum.core.errors import JobCancelled, LeaseLost, RestoreMismatchError
from continuum.v2 import BlobRef, ImplementationRef, SchemaRef, record_identity
from continuum.v2.canonical import bytes_identity

_START_NS = 20_000_000_000
_LEASE_MS = 300
_DIED = 43
_PLAN = b"counterfactual-campaign-crash-fixture-v1"
_IMPLEMENTATION = ImplementationRef(
    implementation=SchemaRef(namespace="continuum.test", name="campaign_crash", version=1),
    configuration_digest=bytes_identity(_PLAN),
)
_WORKER = WorkerProfile(implementations=(_IMPLEMENTATION,))
_KNOWN_REQUEST = ProviderAdmission(
    client_request_id="known-call-001", model="mock-model", input_tokens=11, output_tokens=7
)
_PENDING_REQUEST = ProviderAdmission(
    client_request_id="pending-call-002", model="mock-model", input_tokens=13, output_tokens=9
)
_OBSERVED = ProviderSettlement(
    status="complete", provider_request_id="known-mock-receipt", input_tokens=3, output_tokens=2
)


@dataclass
class _Clock:
    now: int = _START_NS

    def __call__(self) -> int:
        return self.now


def _prepare(path: Path, *, provider: bool = False) -> tuple[Campaign, CampaignJob, _Clock]:
    clock = _Clock()
    allowance = (
        Usage(actions=1, model_requests=2, input_tokens=24, output_tokens=16)
        if provider
        else Usage(actions=1)
    )
    scheduler = Campaign(path, clock_ns=clock)
    job = CampaignJob(
        slot="fixture_slot",
        plan=scheduler.store.put_blob(_PLAN),
        implementation=_IMPLEMENTATION,
        allowance=allowance,
    )
    policy = CampaignPolicy(
        budget=allowance + allowance, workers=1, lease_ms=_LEASE_MS, max_attempts=2
    )
    return Campaign.create(path, policy, (job,), clock_ns=clock), job, clock


def _result_bytes(lease: Lease) -> bytes:
    return f"verified-mock:{lease.job.slot}:{lease.attempt_id}".encode("ascii")


def _execute(
    attempt: Attempt, *, crash: str = "", scheduler: Campaign | None = None
) -> AttemptResult:
    marker = attempt.scratch / "abandoned-marker"
    marker.write_bytes(b"private attempt-owned scratch")
    if crash == "lease":
        os._exit(_DIED)
    attempt.phase("restoring")
    assert attempt.store.get_blob(attempt.lease.job.plan) == _PLAN
    if crash == "restore":
        os._exit(_DIED)
    attempt.phase("validating")
    attempt.phase("running")
    attempt.admit_action()
    if crash in ("provider_known", "provider_unknown"):
        assert scheduler is not None
        known = scheduler.admit_provider(attempt.lease, _KNOWN_REQUEST)
        scheduler.settle_provider(known, _OBSERVED)
        if crash == "provider_unknown":
            scheduler.admit_provider(attempt.lease, _PENDING_REQUEST)
        os._exit(_DIED)
    attempt.phase("freezing")
    artifact = attempt.store.put_blob(_result_bytes(attempt.lease))
    if crash == "stage":
        os._exit(_DIED)
    if crash == "cancel_live":
        (attempt.scratch / "worker-ready").touch()
        sys.stdin.read()
        raise RuntimeError("parent must terminate the gated worker")
    attempt.phase("evaluating")
    assert attempt.store.get_blob(artifact) == _result_bytes(attempt.lease)
    if crash == "evaluate":
        os._exit(_DIED)
    attempt.phase("cleanup")
    if crash == "cleanup":
        os._exit(_DIED)
    marker.unlink()
    attempt.phase("committing")
    return AttemptResult(status="succeeded", artifact=artifact)


def _crashing_worker(path: Path, point: str) -> None:
    scheduler = Campaign(path, clock_ns=_Clock())
    if point == "commit_before":
        append = scheduler._append

        def die_inside_commit(*args, **kwargs):
            append(*args, **kwargs)
            if kwargs.get("kind") == "succeeded":
                os._exit(_DIED)

        scheduler._append = die_inside_commit
    if point == "commit_after":
        complete = scheduler.complete

        def die_after_commit(*args, **kwargs):
            complete(*args, **kwargs)
            os._exit(_DIED)

        scheduler.complete = die_after_commit
    scheduler.run(_WORKER, lambda attempt: _execute(attempt, crash=point, scheduler=scheduler))
    raise RuntimeError(f"worker did not reach crash point {point}")


def _kill_worker(path: Path, point: str) -> None:
    child = subprocess.run(
        (sys.executable, str(Path(__file__).resolve()), str(path), point),
        capture_output=True,
        text=True,
        timeout=45,
        check=False,
    )
    assert child.returncode == _DIED, (child.stdout, child.stderr)


def _crashed_lease(campaign: Campaign, job: CampaignJob) -> Lease:
    (event,) = (event for event in campaign.audit() if event.kind == "leased")
    assert event.slot == job.slot
    assert event.attempt_id is not None
    assert event.generation == 1
    return Lease(event.campaign_id, job, event.attempt_id, event.generation)


@pytest.mark.parametrize(
    ("point", "charged", "staged", "committed"),
    [
        ("lease", False, False, False),
        ("restore", False, False, False),
        ("stage", True, True, False),
        ("evaluate", True, True, False),
        ("cleanup", True, True, False),
        ("commit_before", True, True, False),
        ("commit_after", True, True, True),
    ],
)
def test_process_death_recovers_exactly_one_result(tmp_path, point, charged, staged, committed):
    _, job, clock = _prepare(tmp_path)
    _kill_worker(tmp_path, point)
    scheduler = Campaign(tmp_path, clock_ns=clock)
    lease = _crashed_lease(scheduler, job)
    first = scheduler.status()
    assert (first.active, first.succeeded, first.attempts) == (1 - committed, committed, 1)
    abandoned = next(tmp_path.rglob("abandoned-marker"), None)
    if point in ("commit_before", "commit_after"):
        assert abandoned is None
    else:
        assert abandoned is not None and abandoned.read_bytes() == b"private attempt-owned scratch"
    if staged:
        payload = _result_bytes(lease)
        ref = BlobRef(digest=bytes_identity(payload), size=len(payload))
        assert scheduler.store.get_blob(ref) == payload
        assert bool(scheduler.results()) is committed

    clock.now += _LEASE_MS * 1_000_000 - 1
    held = scheduler.recover()
    assert held.active == (1 - committed)
    if abandoned is not None:
        assert abandoned.exists()
    clock.now += 1
    recovered = scheduler.recover()
    assert recovered.active == 0
    assert recovered.queued == (1 - committed)
    if abandoned is not None:
        assert not abandoned.exists()
    if not committed:
        with pytest.raises(LeaseLost):
            scheduler.admit_action(lease)
        with pytest.raises(LeaseLost):
            scheduler.admit_provider(lease, _KNOWN_REQUEST)
        artifact = scheduler.store.put_blob(_result_bytes(lease))
        with pytest.raises(LeaseLost):
            scheduler.complete(lease, AttemptResult(status="succeeded", artifact=artifact))

    status = scheduler.run(_WORKER, _execute)
    assert status == scheduler.run(_WORKER, _execute)
    assert (status.succeeded, status.attempts) == (1, 2 - committed)
    assert status.spent == Usage(actions=1 + (charged and not committed))
    assert status.unresolved == status.reserved == Usage()
    (accepted,) = scheduler.results()
    assert accepted.job == job
    assert accepted.generation == 2 - committed
    assert (accepted.attempt_id == lease.attempt_id) is committed
    assert accepted.result.artifact is not None
    assert scheduler.store.get_blob(accepted.result.artifact) == (
        f"verified-mock:{job.slot}:{accepted.attempt_id}".encode("ascii")
    )
    if committed:
        scheduler.complete(lease, accepted.result)
        assert scheduler.status() == status
    events = scheduler.audit()
    assert sum(event.kind == "succeeded" for event in events) == 1
    assert sum(event.kind == "lease_expired" for event in events) == (1 - committed)


@pytest.mark.parametrize("uncertain", [False, True])
def test_provider_usage_survives_worker_exit_and_fences_automatic_redispatch(tmp_path, uncertain):
    _, job, clock = _prepare(tmp_path, provider=True)
    _kill_worker(tmp_path, "provider_unknown" if uncertain else "provider_known")
    scheduler = Campaign(tmp_path, clock_ns=clock)
    lease = _crashed_lease(scheduler, job)
    clock.now += _LEASE_MS * 1_000_000
    status = scheduler.recover()
    assert (status.failed, status.attempts, status.queued) == (1, 1, 0)
    assert status.spent == Usage(actions=1, model_requests=1, input_tokens=3, output_tokens=2)
    assert status.unresolved == (_PENDING_REQUEST.exposure if uncertain else Usage())
    assert status.reserved == Usage()
    assert scheduler.claim(_WORKER) is None
    (failed,) = scheduler.results()
    assert (failed.result.status, failed.result.reason) == ("failed", "lease_expired")
    assert failed.result.artifact is None
    assert failed.attempt_id == lease.attempt_id
    assert scheduler.provider_records(lease.attempt_id) == (
        ((_KNOWN_REQUEST, _OBSERVED), (_PENDING_REQUEST, None))
        if uncertain
        else ((_KNOWN_REQUEST, _OBSERVED),)
    )
    if uncertain:
        ticket = ProviderTicket(
            campaign_id=status.campaign_id,
            attempt_id=lease.attempt_id,
            client_request_id=_PENDING_REQUEST.client_request_id,
            admission_digest=record_identity(_PENDING_REQUEST),
        )
        reported = ProviderSettlement(
            status="complete", provider_request_id="late-receipt", input_tokens=5, output_tokens=4
        )
        scheduler.settle_provider(ticket, reported)
        scheduler.settle_provider(ticket, reported)
        status = scheduler.status()
        assert status.spent == Usage(actions=1, model_requests=2, input_tokens=8, output_tokens=6)
        assert status.unresolved == status.reserved == Usage()
        assert scheduler.provider_records(lease.attempt_id) == (
            (_KNOWN_REQUEST, _OBSERVED),
            (_PENDING_REQUEST, reported),
        )
        assert scheduler.claim(_WORKER) is None
    assert sum(event.kind == "provider_admitted" for event in scheduler.audit()) == 1 + uncertain


def test_cancellation_survives_worker_death_without_retry(tmp_path):
    scheduler, job, clock = _prepare(tmp_path)
    with subprocess.Popen(
        (sys.executable, str(Path(__file__).resolve()), str(tmp_path), "cancel_live"),
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    ) as worker:
        deadline = time.monotonic() + 20
        try:
            while not any(tmp_path.rglob("worker-ready")):
                if worker.poll() is not None:
                    assert worker.stderr is not None
                    pytest.fail(worker.stderr.read().decode(errors="replace"))
                if time.monotonic() >= deadline:
                    pytest.fail("worker did not reach the cancellation boundary")
                time.sleep(0.01)
            lease = _crashed_lease(scheduler, job)
            scheduler.cancel()
            with pytest.raises(JobCancelled):
                scheduler.admit_action(lease)
            assert scheduler.claim(_WORKER) is None
        finally:
            worker.kill()
            worker.wait(timeout=10)
    assert worker.returncode != 0
    clock.now += _LEASE_MS * 1_000_000
    status = scheduler.recover()
    assert status.cancellation_requested
    assert (status.cancelled, status.attempts, status.active, status.queued) == (1, 1, 0, 0)
    assert status.spent == Usage(actions=1)
    assert status.unresolved == status.reserved == Usage()
    (cancelled,) = scheduler.results()
    assert cancelled.result == AttemptResult(status="cancelled", reason="lease_expired")
    assert cancelled.attempt_id == lease.attempt_id
    assert scheduler.claim(_WORKER) is None
    assert not tuple(tmp_path.rglob("abandoned-marker"))


def test_invalid_restore_cannot_reach_the_evaluator(tmp_path):
    scheduler, _, _ = _prepare(tmp_path)

    def execute(attempt: Attempt) -> AttemptResult:
        attempt.phase("restoring")
        restored = attempt.store.get_blob(attempt.lease.job.plan)
        attempt.phase("validating")
        if restored != b"expected independent probe state":
            raise RestoreMismatchError("restore did not match the independent probe")
        pytest.fail("the negative control unexpectedly reached the evaluator")

    status = scheduler.run(_WORKER, execute)
    assert (status.invalid, status.succeeded, status.attempts) == (1, 0, 1)
    assert status.spent == Usage()
    assert not any(event.kind == "evaluating" for event in scheduler.audit())
    (invalid,) = scheduler.results()
    assert invalid.result.status == "invalid"
    assert invalid.result.artifact is None


if __name__ == "__main__":
    _crashing_worker(Path(sys.argv[1]), sys.argv[2])
