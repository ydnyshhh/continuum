"""Project verified local execution artifacts onto the M8 analysis protocol."""

from dataclasses import dataclass
from pathlib import Path
from typing import Literal

from ..artifacts import ArtifactRef
from ..checkpoints import CheckpointManifest, CheckpointStore, EnvironmentSnapshot
from ..comparison import ComparisonPlan, Outcome
from ..core.canonical import decode, digest, identity, json_bytes
from ..core.errors import ArtifactIntegrityError
from ..jobs import JobRegistry
from ..orchestration import PreparedComparison, audit
from ..report import Report, summarize
from ..run import Experiment, ResolvedConfig, verify_run
from .models import FixedDesign, FixedSample, RawOutcome, Treatment


@dataclass(frozen=True, slots=True)
class AuditedExecution:
    store: CheckpointStore
    checkpoint: CheckpointManifest
    plan: ComparisonPlan
    outcomes: tuple[Outcome, ...]
    report: Report
    config: ResolvedConfig
    historical: ArtifactRef
    source_id: str


def _read_serial(store: CheckpointStore, experiment_id: str | None) -> AuditedExecution:
    header_bytes = store.read_named("experiment.json")
    header = decode(Experiment, header_bytes)
    plan_bytes = store.read_named("plans", "comparison.json")
    outcome_bytes = store.read_named("outcomes.jsonl")
    config_bytes = store.read_named("resolved_config.json")
    if (
        digest(plan_bytes) != header.plan_id
        or digest(outcome_bytes) != header.outcomes_digest
        or digest(config_bytes) != header.config_digest
        or not outcome_bytes.endswith(b"\n")
    ):
        raise ArtifactIntegrityError("serial report inputs do not match the experiment inventory")
    report = verify_run(store.root, experiment_id or header.experiment_id)
    if header_bytes != store.read_named("experiment.json"):
        raise ArtifactIntegrityError("experiment inventory changed during analysis audit")
    rows = tuple(decode(Outcome, line) for line in outcome_bytes[:-1].split(b"\n"))
    return AuditedExecution(
        store,
        store.read_checkpoint(header.checkpoint_id),
        decode(ComparisonPlan, plan_bytes),
        rows,
        report,
        decode(ResolvedConfig, config_bytes),
        header.historical,
        digest(header_bytes),
    )


def _read_scheduled(store: CheckpointStore, experiment_id: str | None) -> AuditedExecution:
    data = store.read_named("prepared.json")
    prepared = decode(PreparedComparison, data)
    plan = store.get(ComparisonPlan, prepared.plan)
    config = store.get(ResolvedConfig, prepared.config)
    registry = JobRegistry(store.root)
    entries = registry.committed()
    report = audit(store.root)
    if experiment_id is not None and experiment_id != report.experiment_id:
        raise ArtifactIntegrityError("requested experiment differs from the audited scheduled run")
    if data != store.read_named("prepared.json") or entries != registry.committed():
        raise ArtifactIntegrityError("scheduled result inventory changed during analysis audit")
    return AuditedExecution(
        store,
        store.read_checkpoint(plan.checkpoint_id),
        plan,
        tuple(store.get(Outcome, entry.result) for entry in entries),
        report,
        config,
        prepared.historical,
        digest(json_bytes((digest(data), tuple(entry.result.digest for entry in entries)))),
    )


def load_audited_execution(
    root: Path,
    *,
    source: Literal["serial", "scheduled"] = "serial",
    experiment_id: str | None = None,
) -> AuditedExecution:
    """Audit a finished fixed execution and bind its raw outcome inventory."""
    store = CheckpointStore(root)
    match source:
        case "serial":
            reader = _read_serial
        case "scheduled":
            reader = _read_scheduled
        case _:
            raise ValueError("unsupported analysis source")
    execution = reader(store, experiment_id)
    if (
        summarize(execution.plan, execution.outcomes, execution.report.historical_original_score)
        != execution.report
    ):
        raise ArtifactIntegrityError("raw analysis outcomes differ from the audited report")
    return execution


def load_audited_sample(
    root: Path,
    *,
    source: Literal["serial", "scheduled"] = "serial",
    experiment_id: str | None = None,
    root_id: str | None = None,
) -> FixedSample:
    """Read raw outcomes and audit every referenced fixture artifact before analysis."""
    execution = load_audited_execution(root, source=source, experiment_id=experiment_id)
    return project_sample(execution, root_id=root_id)


def project_sample(execution: AuditedExecution, *, root_id: str | None = None) -> FixedSample:
    store, checkpoint = execution.store, execution.checkpoint
    plan, outcomes, report, config = (
        execution.plan,
        execution.outcomes,
        execution.report,
        execution.config,
    )
    environment = store.get(EnvironmentSnapshot, checkpoint.environment)
    state_id = digest(
        json_bytes(
            (
                "declared_checkpoint_state",
                identity(environment),
                checkpoint.transcript.digest,
                checkpoint.budget.digest,
                checkpoint.decision.digest,
                checkpoint.backend.model_dump(mode="json"),
                checkpoint.required,
            )
        )
    )
    design = FixedDesign(
        root_id=root_id or digest(json_bytes(("fixture_root", config.settings.fixture))),
        state_id=state_id,
        protocol_id=digest(
            json_bytes(
                (
                    "audited_runtime_protocol_v1",
                    config.model_dump(mode="json", exclude={"settings": {"repeats"}}),
                    plan.policy.model_dump(mode="json"),
                    plan.evaluator.model_dump(mode="json"),
                    plan.budget_policy,
                    plan.validity,
                    plan.treatment_visibility,
                )
            )
        ),
        source_plan_id=identity(plan),
        sample_namespace=identity(plan),
        sampling="deterministic",
        evidence_scope="audited_fixture",
        arms=tuple(
            Treatment(name=a.name, kind=a.kind, intervention_id=identity(a)) for a in plan.arms
        ),
        repeats=plan.repeats,
        historical_reward=report.historical_original_score,
    )
    design_id = identity(design)
    return FixedSample(
        design=design,
        outcomes=tuple(
            RawOutcome(
                design_id=design_id,
                arm=row.arm,
                repeat=row.repeat,
                rollout_id=row.rollout_id,
                attempt_id=row.attempt_id,
                outcome_id=identity(row),
                reward=row.reward,
                invalid_reason=row.invalid_reason,
                terminal_id=row.terminal.digest if row.terminal is not None else None,
                charged_actions=row.charged_actions,
            )
            for row in outcomes
        ),
    )
