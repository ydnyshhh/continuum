"""Project verified local execution artifacts onto the M8 analysis protocol."""

from dataclasses import dataclass
from pathlib import Path
from typing import Literal

from ..artifacts import ArtifactRef
from ..checkpoints import CheckpointManifest, CheckpointStore, EnvironmentSnapshot
from ..comparison import ComparisonPlan, Outcome
from ..core.canonical import digest, identity, json_bytes
from ..core.errors import ArtifactIntegrityError
from ..orchestration import verify_scheduled_run
from ..report import Report
from ..run import ResolvedConfig, verify_serial_run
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
    verified = verify_serial_run(store, experiment_id or None)
    if verified.header_bytes != store.read_named("experiment.json"):
        raise ArtifactIntegrityError("experiment inventory changed during analysis audit")
    return AuditedExecution(
        store=store,
        checkpoint=verified.checkpoint,
        plan=verified.plan,
        outcomes=verified.outcomes,
        report=verified.report,
        config=verified.config,
        historical=verified.experiment.historical,
        source_id=digest(verified.header_bytes),
    )


def _read_scheduled(root: Path, experiment_id: str | None) -> AuditedExecution:
    verified = verify_scheduled_run(root)
    campaign = verified.campaign
    if experiment_id is not None and experiment_id != verified.report.experiment_id:
        raise ArtifactIntegrityError("requested experiment differs from the audited scheduled run")
    if (
        campaign.prepared_bytes != campaign.store.read_named("prepared.json")
        or verified.entries != campaign.registry.committed()
    ):
        raise ArtifactIntegrityError("scheduled result inventory changed during analysis audit")
    result_digests = tuple(entry.result.digest for entry in verified.entries)
    return AuditedExecution(
        store=campaign.store,
        checkpoint=campaign.snapshot,
        plan=campaign.plan,
        outcomes=verified.outcomes,
        report=verified.report,
        config=campaign.config,
        historical=campaign.prepared.historical,
        source_id=digest(json_bytes((digest(campaign.prepared_bytes), result_digests))),
    )


def load_audited_execution(
    root: Path,
    *,
    source: Literal["serial", "scheduled"] = "serial",
    experiment_id: str | None = None,
) -> AuditedExecution:
    """Audit a finished fixed execution and bind its raw outcome inventory."""
    match source:
        case "serial":
            return _read_serial(CheckpointStore(root), experiment_id)
        case "scheduled":
            return _read_scheduled(root, experiment_id)
        case _:
            raise ValueError("unsupported analysis source")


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
