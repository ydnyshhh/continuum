"""Durable local fixture scheduling, execution, and artifact-backed audit."""

import os
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Event, Thread
from typing import Annotated

from pydantic import Field

from .artifacts import ArtifactRef, staged_output
from .attempt_storage import ownership, reclaim
from .backends.logical import LogicalBackend
from .backends.workspace import WorkspaceBackend
from .checkpoints import CheckpointManifest, CheckpointStore, RestoreEvidence
from .comparison import Arm, BranchPhase, ComparisonPlan, Outcome, rollout_identity, run_branch
from .config import RunConfig
from .core.canonical import decode, digest, encode, identity
from .core.errors import (
    ArtifactIntegrityError,
    ArtifactWriteError,
    JobCancelled,
    LeaseLost,
)
from .core.models import Budget, Digest, FrozenTerminalState, Transcript, VersionedRecord
from .core.protocols import StateBackend
from .fixture import ReportEvaluator, ScriptedPolicy
from .jobs import CommittedJob, JobRegistry, JobSpec, Lease, QueuePolicy, QueueStatus
from .report import Report, summarize
from .run import (
    HistoricalResult,
    ResolvedConfig,
    fixture_source_ledger,
    prepare_fixture_comparison,
    verify_fixture_history,
    verify_fixture_outcome,
)


class PreparedComparison(VersionedRecord):
    config: ArtifactRef
    plan: ArtifactRef
    historical: ArtifactRef
    source_events_digest: Digest
    queue_policy: QueuePolicy


class QueueOptions(VersionedRecord):
    action_cap: Annotated[int, Field(ge=1, le=640_000_000)] | None = None
    max_attempts: Annotated[int, Field(ge=1, le=8)] = 2
    lease_ms: Annotated[int, Field(ge=200, le=600_000)] = 30_000
    retry_ms: Annotated[int, Field(ge=0, le=60_000)] = 100
    workers: Annotated[int, Field(ge=1, le=32)] = 4


class IncompleteComparison(ArtifactIntegrityError):
    pass


@dataclass(frozen=True, slots=True)
class Campaign:
    store: CheckpointStore
    registry: JobRegistry
    prepared: PreparedComparison
    prepared_bytes: bytes
    config: ResolvedConfig
    plan: ComparisonPlan
    snapshot: CheckpointManifest
    historical: HistoricalResult
    budget: Budget
    prefix: Transcript
    jobs: tuple[JobSpec, ...]


def _jobs(plan: ComparisonPlan, budget: Budget) -> tuple[JobSpec, ...]:
    return tuple(
        JobSpec(
            ordinal=index * plan.repeats + repeat,
            rollout_id=rollout_identity(plan, arm, repeat),
            arm=arm.name,
            repeat=repeat,
            action_allowance=budget.remaining_actions,
        )
        for index, arm in enumerate(plan.arms)
        for repeat in range(plan.repeats)
    )


def schedule(output: Path, settings: RunConfig, options: QueueOptions) -> QueueStatus:
    """Prepare one immutable offline fixture plan and publish its durable job registry."""
    output = Path(os.path.abspath(output))
    with staged_output(output) as stage:
        store = CheckpointStore(stage)
        with TemporaryDirectory(prefix="continuum-admission-", dir=stage) as scratch:
            backend: StateBackend = (
                WorkspaceBackend(Path(scratch))
                if settings.backend == "workspace"
                else LogicalBackend()
            )
            config, plan, historical, ledger = prepare_fixture_comparison(store, settings, backend)
        manifest = store.read_checkpoint(plan.checkpoint_id)
        budget = store.get(Budget, manifest.budget)
        jobs = _jobs(plan, budget)
        policy = QueuePolicy(
            action_cap=options.action_cap
            if options.action_cap is not None
            else len(jobs) * budget.remaining_actions * options.max_attempts,
            max_attempts=options.max_attempts,
            lease_ms=options.lease_ms,
            retry_ms=options.retry_ms,
            workers=options.workers,
        )
        events = ledger.encode()
        prepared = PreparedComparison(
            config=store.put(config),
            plan=store.put(plan),
            historical=historical,
            source_events_digest=digest(events),
            queue_policy=policy,
        )
        store.write_named("prepared.json", data=encode(prepared))
        store.write_named("plans", "comparison.json", data=encode(plan))
        store.write_named("source-events.jsonl", data=events)
        JobRegistry(stage).initialize(identity(prepared), policy, jobs)
        _load(stage)
    return JobRegistry(output).status()


def _load(root: Path) -> Campaign:
    store = CheckpointStore(root)
    prepared_bytes = store.read_named("prepared.json")
    prepared = decode(PreparedComparison, prepared_bytes)
    config = store.get(ResolvedConfig, prepared.config)
    plan = store.get(ComparisonPlan, prepared.plan)
    if store.read_named("plans", "comparison.json") != encode(plan):
        raise ArtifactIntegrityError("named comparison plan differs from prepared input")
    manifest = store.read_checkpoint(plan.checkpoint_id)
    decision, prefix, budget, historical, suffix = verify_fixture_history(
        store, config, manifest, plan, prepared.historical
    )
    ledger = fixture_source_ledger(
        manifest, prefix, suffix, decision, plan, historical.terminal, prepared.historical
    )
    data = store.read_named("source-events.jsonl")
    if digest(data) != prepared.source_events_digest or ledger.encode() != data:
        raise ArtifactIntegrityError("prepared source event ledger differs")
    registry = JobRegistry(root)
    if registry.policy(identity(prepared)) != prepared.queue_policy:
        raise ArtifactIntegrityError("registry policy differs from the prepared run")
    return Campaign(
        store=store,
        registry=registry,
        prepared=prepared,
        prepared_bytes=prepared_bytes,
        config=config,
        plan=plan,
        snapshot=manifest,
        historical=historical,
        budget=budget,
        prefix=prefix,
        jobs=_jobs(plan, budget),
    )


def _arm(campaign: Campaign, lease: Lease) -> Arm:
    index = lease.job.ordinal
    if index >= len(campaign.jobs) or campaign.jobs[index] != lease.job:
        raise ArtifactIntegrityError("admitted job differs from the frozen plan")
    return campaign.plan.arms[index // campaign.plan.repeats]


def _promote(
    campaign: Campaign, attempt_store: CheckpointStore, lease: Lease, outcome: Outcome
) -> ArtifactRef:
    evidence, terminal = outcome.restore_evidence, outcome.terminal
    if evidence is not None:
        if campaign.store.put(attempt_store.get(RestoreEvidence, evidence)) != evidence:
            raise ArtifactIntegrityError("promoted restore evidence changed its identity")
    if terminal is not None:
        frozen = attempt_store.get(FrozenTerminalState, terminal)
        promoted = (
            campaign.store.cas.put_terminal(frozen, pin_id=lease.pin)
            if frozen.environment.kind == "workspace"
            else campaign.store.put(frozen)
        )
        if promoted != terminal:
            raise ArtifactIntegrityError("promoted terminal changed its identity")
    return campaign.store.put(outcome)


@contextmanager
def _scratch(registry: JobRegistry, lease: Lease, attempts: Path, held: bool) -> Iterator[str]:
    if not held:
        raise LeaseLost("attempt scratch ownership is already held")
    registry.check(lease)
    with TemporaryDirectory(prefix=f"{lease.attempt_id}-", dir=attempts) as temporary:
        yield temporary


def _execute(campaign: Campaign, lease: Lease) -> None:
    arm = _arm(campaign, lease)
    charged = 0
    usage_known = False
    committed = False
    done = Event()
    heartbeat_failure: list[ArtifactWriteError | JobCancelled | LeaseLost] = []

    def heartbeat() -> None:
        while not done.wait(campaign.prepared.queue_policy.lease_ms / 3_000):
            try:
                campaign.registry.heartbeat(lease)
            except (JobCancelled, LeaseLost, ArtifactWriteError) as error:
                heartbeat_failure.append(error)
                return

    def boundary(phase: BranchPhase | None, used: int) -> None:
        nonlocal charged, usage_known
        charged = used
        usage_known = True
        if heartbeat_failure:
            raise heartbeat_failure[0]
        if phase is None:
            campaign.registry.check(lease)
        else:
            campaign.registry.advance(lease, phase)
        # A subsequent I/O failure is uncertain until the next safe boundary.
        usage_known = False

    pulse = Thread(target=heartbeat, name="continuum-lease-heartbeat", daemon=True)
    pulse.start()
    try:
        attempts = campaign.store.root / "attempt-scratch"
        with (
            ownership(attempts, lease.attempt_id) as held,
            _scratch(campaign.registry, lease, attempts, held) as temporary,
        ):
            scratch = Path(temporary)
            attempt_store = CheckpointStore(scratch)
            backend: StateBackend = (
                WorkspaceBackend(scratch)
                if campaign.snapshot.backend.components == ("workspace",)
                else LogicalBackend()
            )
            evaluator = ReportEvaluator()
            outcome = run_branch(
                campaign.store,
                campaign.plan,
                arm,
                lease.job.repeat,
                campaign.budget,
                backend,
                ScriptedPolicy(),
                evaluator,
                attempt_id=lease.attempt_id,
                results=attempt_store,
                checkpoint=boundary,
            )
            charged = outcome.charged_actions
            usage_known = True
            verify_fixture_outcome(
                attempt_store,
                campaign.snapshot,
                arm,
                outcome,
                campaign.prefix,
                campaign.budget,
                evaluator,
            )
            if outcome.rollout_id != lease.job.rollout_id or outcome.attempt_id != lease.attempt_id:
                raise ArtifactIntegrityError("outcome does not match its rollout lease")
            campaign.registry.commit(
                lease,
                charged=charged,
                invalid=outcome.invalid_reason is not None,
                promote=lambda: _promote(campaign, attempt_store, lease, outcome),
            )
            committed = True
    except JobCancelled:
        try:
            campaign.registry.settle_cancelled(lease, charged=charged)
        except LeaseLost:
            pass
    except LeaseLost:
        # The next lease holder accounts for the expired reservation.
        pass
    except (ArtifactWriteError, OSError) as error:
        if committed:
            campaign.registry.record_cleanup_incident(lease)
            raise ArtifactWriteError("committed attempt left private scratch data") from error
        try:
            campaign.registry.fail(lease, charged=charged if usage_known else None)
        except LeaseLost:
            pass
    finally:
        done.set()
        pulse.join()


def _reclaim_failed_pins(campaign: Campaign) -> None:
    if campaign.snapshot.backend.components == ("workspace",):
        for pin in campaign.registry.failed_pins():
            campaign.store.cas.release_pin(pin)


def resume(root: Path) -> QueueStatus:
    """Drive the bounded local pool until completion or a budget-blocked queue."""
    campaign = _load(root)
    interrupted = Event()

    def worker() -> None:
        while not interrupted.is_set():
            lease = campaign.registry.claim()
            if lease is not None:
                _execute(campaign, lease)
                continue
            delay = campaign.registry.pending_delay()
            if delay is None:
                return
            interrupted.wait(min(0.25, max(0.025, delay)))

    with ThreadPoolExecutor(max_workers=campaign.prepared.queue_policy.workers) as pool:
        completions = [pool.submit(worker) for _ in range(campaign.prepared.queue_policy.workers)]
        try:
            for future in completions:
                future.result()
        finally:
            interrupted.set()
    _reclaim_failed_pins(campaign)
    reclaim(campaign.store.root / "attempt-scratch", campaign.registry.settled_attempts())
    return campaign.registry.status()


def cancel(root: Path) -> QueueStatus:
    registry = JobRegistry(root)
    registry.cancel()
    return registry.status()


def status(root: Path) -> QueueStatus:
    return JobRegistry(root).status()


@dataclass(frozen=True, slots=True)
class VerifiedScheduledRun:
    campaign: Campaign
    entries: tuple[CommittedJob, ...]
    outcomes: tuple[Outcome, ...]
    report: Report


def audit(root: Path) -> Report:
    """Rebuild scores from independently verified committed attempts and frozen state."""
    return verify_scheduled_run(root).report


def verify_scheduled_run(root: Path) -> VerifiedScheduledRun:
    """Return the verified scheduled inputs and the report rebuilt from them."""
    campaign = _load(root)
    status = campaign.registry.status()
    if status.completed + status.invalid != len(campaign.jobs):
        raise IncompleteComparison("comparison needs one committed outcome per frozen rollout")
    events = campaign.registry.verify_events()
    commits = [event for event in events if event.kind in ("completed", "invalid")]
    expected = {
        (event.rollout_id, event.attempt_id, event.result, event.charged, event.kind)
        for event in commits
    }
    if (
        len(commits) != len(campaign.jobs)
        or sum(event.charged for event in events) != status.spent_actions
        or sum(event.unresolved for event in events) != status.unresolved_actions
        or status.spent_actions + status.unresolved_actions > status.action_cap
        or status.reserved_actions != 0
    ):
        raise ArtifactIntegrityError("registry transitions disagree with the settled job ledger")
    outcomes: list[Outcome] = []
    evaluator = ReportEvaluator()
    entries = campaign.registry.committed()
    if len(entries) != len(campaign.jobs):
        raise ArtifactIntegrityError("committed job inventory disagrees with the plan")
    for job, entry in zip(campaign.jobs, entries, strict=True):
        if (
            entry.job != job
            or (
                job.rollout_id,
                entry.attempt_id,
                entry.result.digest,
                entry.charged,
                entry.disposition.casefold(),
            )
            not in expected
        ):
            raise ArtifactIntegrityError("committed job does not match its plan and event")
        outcome = campaign.store.get(Outcome, entry.result)
        if (
            outcome.attempt_id != entry.attempt_id
            or outcome.charged_actions != entry.charged
            or (outcome.invalid_reason is None) != (entry.disposition == "COMPLETED")
        ):
            raise ArtifactIntegrityError("outcome lifetime or charges differ from its registry row")
        pin = None
        if outcome.terminal is not None and campaign.snapshot.backend.components == ("workspace",):
            pin = "pin_" + outcome.attempt_id.removeprefix("att_")
        verify_fixture_outcome(
            campaign.store,
            campaign.snapshot,
            campaign.plan.arms[job.ordinal // campaign.plan.repeats],
            outcome,
            campaign.prefix,
            campaign.budget,
            evaluator,
            terminal_pin=pin,
        )
        outcomes.append(outcome)
    verified_outcomes = tuple(outcomes)
    report = summarize(campaign.plan, verified_outcomes, campaign.historical.reward)
    return VerifiedScheduledRun(campaign, entries, verified_outcomes, report)
