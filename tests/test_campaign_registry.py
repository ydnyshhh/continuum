import sqlite3
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass

import pytest

from continuum.campaign import (
    PHASES,
    Attempt,
    AttemptResult,
    Campaign,
    CampaignJob,
    CampaignPolicy,
    ProviderAdmission,
    ProviderSettlement,
    Resources,
    Usage,
    WorkerProfile,
)
from continuum.campaign import runner as campaign_runner
from continuum.core.errors import (
    ArtifactIntegrityError,
    BudgetExceeded,
    ConfigError,
    JobCancelled,
    LeaseLost,
)
from continuum.execution import Deadline
from continuum.execution import protocols as execution_protocols
from continuum.v2 import ImplementationRef, SchemaRef, bytes_identity, decode_record, encode_record

IMPLEMENTATION = ImplementationRef(
    implementation=SchemaRef(namespace="test.campaign", name="controlled", version=1),
    configuration_digest=bytes_identity(b"campaign-registry-control"),
)


@dataclass
class _Clock:
    ns: int = 1_000_000_000

    def now(self) -> int:
        return self.ns


def _campaign(
    root,
    *,
    slots=("first",),
    usage=None,
    resources=None,
    clock=None,
    budget=None,
    timeout_ms=30_000,
):
    clock = clock or _Clock()
    usage = usage or Usage(actions=1)
    resources = resources or Resources()
    handle = Campaign(root, clock_ns=clock.now)
    plan = handle.store.put_blob(b"immutable declared plan")
    result = handle.store.put_blob(b"immutable completion evidence")
    jobs = tuple(
        CampaignJob(
            slot=slot,
            plan=plan,
            implementation=IMPLEMENTATION,
            resources=resources,
            allowance=usage,
            timeout_ms=timeout_ms,
        )
        for slot in slots
    )
    campaign = Campaign.create(
        root,
        CampaignPolicy(
            budget=budget or usage,
            capacity=resources,
            workers=2,
            lease_ms=50,
        ),
        jobs,
        clock_ns=clock.now,
    )
    return campaign, WorkerProfile(implementations=(IMPLEMENTATION,), resources=resources), result


def test_worker_capacity_is_atomic_and_released_after_settlement(tmp_path):
    store, worker, artifact = _campaign(
        tmp_path,
        slots=("first", "second"),
        resources=Resources(cpu=2, environment_slots=1),
        budget=Usage(actions=2),
    )
    assert (
        store.claim(WorkerProfile(implementations=(IMPLEMENTATION,), resources=Resources())) is None
    )
    with ThreadPoolExecutor(max_workers=2) as pool:
        claims = list(pool.map(store.claim, (worker, worker)))
    (lease,) = [candidate for candidate in claims if candidate is not None]
    assert store.status().occupied == worker.resources
    with pytest.raises(ConfigError, match="every campaign phase"):
        store.complete(lease, AttemptResult(status="succeeded", artifact=artifact))
    store.advance(lease, *PHASES[:3])
    store.admit_action(lease)
    store.advance(lease, *PHASES[3:])
    store.complete(lease, AttemptResult(status="succeeded", artifact=artifact))
    store.complete(lease, AttemptResult(status="succeeded", artifact=artifact))
    assert store.status().occupied == Resources()
    conflicting = AttemptResult(status="invalid", reason="conflicting_receipt")
    with pytest.raises(LeaseLost):
        store.complete(lease, conflicting)
    next_lease = store.claim(worker)
    assert next_lease is not None and next_lease.rollout_id != lease.rollout_id
    assert [event.kind for event in store.audit()].count("succeeded") == 1


def test_clock_rollback_recovers_old_fence_and_preserves_admitted_action(tmp_path):
    clock = _Clock()
    store, worker, artifact = _campaign(tmp_path, clock=clock, budget=Usage(actions=2))
    lost = store.claim(worker)
    assert lost is not None
    clock.ns += 20_000_000
    store.advance(lost, *PHASES[:3])
    store.admit_action(lost)
    clock.ns -= 10_000_000
    with pytest.raises(LeaseLost):
        store.check(lost)
    # The observed reversal permanently fenced the grant even when time catches up.
    clock.ns += 15_000_000
    with pytest.raises(LeaseLost):
        store.check(lost)
    replacement = store.claim(worker)
    assert replacement is not None
    assert replacement.generation == 2 and replacement.attempt_id != lost.attempt_id
    assert replacement.rollout_id == lost.rollout_id
    store.advance(replacement, *PHASES[:3])
    store.admit_action(replacement)
    store.advance(replacement, *PHASES[3:])
    store.complete(replacement, AttemptResult(status="succeeded", artifact=artifact))
    assert store.status().spent == Usage(actions=2)
    assert store.status().unresolved == Usage()
    assert store.audit()[-1].rollout_id == lost.rollout_id


def test_claim_refuses_a_lease_expired_during_plan_verification(tmp_path, monkeypatch):
    clock = _Clock()
    store, worker, _ = _campaign(tmp_path, clock=clock)
    read = store.store.get_blob
    delayed = False

    def read_after_lease_expiry(ref):
        nonlocal delayed
        if not delayed:
            delayed = True
            clock.ns += 50_000_000
        return read(ref)

    monkeypatch.setattr(store.store, "get_blob", read_after_lease_expiry)
    lease = store.claim(worker)
    assert lease is not None and lease.generation == 2
    assert store.status().attempts == 2
    assert sum(event.kind == "lease_expired" for event in store.audit()) == 1


def test_total_only_overage_is_preserved_and_prevents_success(tmp_path):
    allowance = Usage(model_requests=1, input_tokens=25, output_tokens=15)
    store, worker, artifact = _campaign(tmp_path, usage=allowance)
    lease = store.claim(worker)
    assert lease is not None
    store.advance(lease, *PHASES[:3])
    ticket = store.admit_provider(
        lease,
        ProviderAdmission(
            client_request_id="request-01",
            model="fixture/model-v1",
            input_tokens=25,
            output_tokens=15,
        ),
    )
    overage = ProviderSettlement(status="over_budget", reported_total_tokens=60)
    store.settle_provider(ticket, overage)
    store.settle_provider(ticket, overage)
    store.advance(lease, *PHASES[3:])
    with pytest.raises(BudgetExceeded):
        store.complete(lease, AttemptResult(status="succeeded", artifact=artifact))
    store.complete(lease, AttemptResult(status="failed", reason="budget_exceeded"))
    status = store.status()
    assert status.unattributed_tokens == 60
    assert status.spent == Usage(model_requests=1)
    assert status.unresolved == Usage(input_tokens=25, output_tokens=15)
    assert status.provider_overage
    assert sum(event.kind == "provider_settled" for event in store.audit()) == 1


def test_audit_detects_inconsistent_mutable_job_projection(tmp_path):
    store, worker, artifact = _campaign(tmp_path)
    lease = store.claim(worker)
    assert lease is not None
    store.advance(lease, *PHASES)
    store.complete(lease, AttemptResult(status="succeeded", artifact=artifact))
    assert store.audit()[-1].kind == "succeeded"
    with sqlite3.connect(tmp_path / "campaign.sqlite3") as connection:
        connection.execute("UPDATE jobs SET state='queued'")
    with pytest.raises(ArtifactIntegrityError, match="job index diverges"):
        store.audit()


def test_plan_substitution_is_refused_before_a_worker_runs(tmp_path):
    store, worker, _ = _campaign(tmp_path)
    substitute = store.store.put_blob(b"different valid plan")
    with sqlite3.connect(tmp_path / "campaign.sqlite3") as connection:
        (data,) = connection.execute("SELECT spec FROM jobs").fetchone()
        changed = decode_record(CampaignJob, data).model_copy(update={"plan": substitute})
        connection.execute("UPDATE jobs SET spec=?", (encode_record(changed),))

    def cannot_run(_):
        pytest.fail("a substituted plan reached the executor")

    with pytest.raises(ArtifactIntegrityError, match="immutable queued plan"):
        store.run(worker, cannot_run)
    assert store.status().attempts == 0


def test_expired_deadline_after_scratch_cleanup_cannot_commit(tmp_path, monkeypatch):
    now = [0.0]
    monkeypatch.setattr(execution_protocols, "monotonic", lambda: now[0])
    temporary = campaign_runner.TemporaryDirectory

    class SlowCleanup(temporary):
        def __exit__(self, *exc):
            super().__exit__(*exc)
            now[0] = 1.0

    monkeypatch.setattr(campaign_runner, "TemporaryDirectory", SlowCleanup)
    store, worker, artifact = _campaign(tmp_path, timeout_ms=100)

    def complete(attempt):
        for phase in PHASES:
            attempt.phase(phase)
            if phase == "running":
                attempt.admit_action()
        return AttemptResult(status="succeeded", artifact=artifact)

    status = store.run(worker, complete)
    assert status.cancelled == 1 and status.succeeded == 0
    assert status.spent == Usage(actions=1)
    (observed,) = store.results()
    assert observed.result.reason == "operation_timeout"
    assert store.audit()[-1].kind == "cancelled"


def test_attempt_guard_checks_deadline_after_waiting_for_the_fence(tmp_path, monkeypatch):
    now = [0.0]
    monkeypatch.setattr(execution_protocols, "monotonic", lambda: now[0])
    store, worker, _ = _campaign(tmp_path, timeout_ms=100)
    lease = store.claim(worker)
    assert lease is not None
    check = store.check

    def slow_check(current):
        check(current)
        now[0] = 1.0

    monkeypatch.setattr(store, "check", slow_check)
    with pytest.raises(JobCancelled, match="deadline expired"):
        Attempt(store, lease, tmp_path, lease_ms=30_000).check()


def test_expiry_inside_success_transaction_rolls_back_the_result(tmp_path, monkeypatch):
    now = [0.0]
    monkeypatch.setattr(execution_protocols, "monotonic", lambda: now[0])
    store, worker, artifact = _campaign(tmp_path)
    lease = store.claim(worker)
    assert lease is not None
    store.advance(lease, *PHASES)
    finish = store._finish

    def slow_finish(*args, **kwargs):
        finish(*args, **kwargs)
        now[0] = 1.0

    monkeypatch.setattr(store, "_finish", slow_finish)
    with pytest.raises(JobCancelled, match="deadline expired"):
        store.complete(
            lease,
            AttemptResult(status="succeeded", artifact=artifact),
            deadline=Deadline.after(0.1),
        )
    assert store.results() == () and store.status().active == 1
    assert store.audit()[-1].kind == "committing"
    store.complete(lease, AttemptResult(status="cancelled", reason="operation_timeout"))
    assert store.audit()[-1].kind == "cancelled"


def test_previous_journal_ceiling_cannot_block_cancellation_and_reporting(tmp_path):
    allowance = Usage(model_requests=1, input_tokens=2, output_tokens=3)
    store, worker, _ = _campaign(tmp_path, usage=allowance)
    lease = store.claim(worker)
    assert lease is not None
    store.advance(lease, *PHASES[:3])
    ticket = store.admit_provider(
        lease,
        ProviderAdmission(
            client_request_id="at_ceiling",
            model="offline/mock",
            input_tokens=2,
            output_tokens=3,
        ),
    )
    # Raise the SQLite sequence high-water mark without materializing 300,000 fixture events.
    with sqlite3.connect(tmp_path / "campaign.sqlite3") as connection:
        connection.execute("""UPDATE events SET sequence=300000
                              WHERE sequence=(SELECT max(sequence) FROM events)""")
    store.cancel()
    store.complete(lease, AttemptResult(status="cancelled", reason="operator_cancelled"))
    store.settle_provider(
        ticket, ProviderSettlement(status="complete", input_tokens=1, output_tokens=2)
    )
    status = store.status()
    assert status.cancelled == 1 and status.active == 0
    assert status.spent == Usage(model_requests=1, input_tokens=1, output_tokens=2)
    assert status.reserved == status.unresolved == Usage()
    with pytest.raises(ArtifactIntegrityError, match="event chain diverged"):
        store.audit()
