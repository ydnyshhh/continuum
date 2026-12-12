"""Project the audited logical report-repair fixture and its validated evaluation cut."""

from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path
from statistics import variance
from typing import Literal

from ..artifacts import ArtifactRef, ArtifactStore, staged_output
from ..backends.logical import QUANTITIES, LogicalBackend
from ..checkpoints import CheckpointStore, EnvironmentSnapshot
from ..comparison import ComparisonPlan
from ..core.canonical import encode, identity
from ..core.errors import ArtifactIntegrityError, CapabilityError
from ..core.models import (
    Budget,
    Digest,
    LogicalFragment,
    PolicyView,
    Transcript,
    VersionedRecord,
)
from ..fixture import ReportEvaluator, ScriptedPolicy
from ..integrations.open_state import (
    OpenStateTaskset,
    export_open_state,
    read_taskset,
    write_taskset,
)
from ..run import verify_fixture_outcome, verify_run
from ..validation import (
    ProbeEvidence,
    ProbePlan,
    ValidatedExecution,
    probe_restore,
    read_validated_execution,
)
from ..validation.history import fixture_probe_plan, load_fixture_history
from .models import (
    REPORT_ORIGINAL,
    REPORT_PREFIX,
    REPORT_ROOT_ASSIGNMENT,
    Estimate,
    ExportManifest,
    ExportSource,
    RawRecord,
    SourceDigest,
    StateLineage,
)
from .storage import (
    read_manifest,
    verify_datasets,
    verify_lineage,
    write_dataset,
)


@dataclass(frozen=True, slots=True)
class _ValidatedReport:
    source: ExportSource
    lineage: StateLineage
    execution: ValidatedExecution
    comparison: ComparisonPlan
    probe: ProbePlan
    view: PolicyView


class OpenStateBinding(VersionedRecord):
    lineage: StateLineage
    taskset_id: Digest
    probe_evidence: ArtifactRef
    forced_prefix_actions: Literal[0] = 0
    continuation: Literal["one_fresh_policy_action"] = "one_fresh_policy_action"
    training_export: Literal[False] = False


def _audit_report(path: Path, execution_id: str) -> _ValidatedReport:
    store = CheckpointStore(path)
    history = load_fixture_history(path)
    manifest = history.manifest
    if manifest.backend != LogicalBackend.capabilities:
        raise CapabilityError("report export supports only the authorized logical fixture")
    verify_run(path, history.experiment.experiment_id)
    execution = read_validated_execution(store, execution_id)
    comparison = store.get(ComparisonPlan, execution.comparison_plan)
    probe = store.get(ProbePlan, execution.probe_plan)
    if (
        comparison.checkpoint_id != history.experiment.checkpoint_id
        or comparison.config_digest != history.experiment.config_digest
        or comparison.policy != ScriptedPolicy.identity
        or comparison.evaluator != ReportEvaluator.identity
        or comparison.arms[0].action != REPORT_ORIGINAL
        or probe != fixture_probe_plan(store, history)
    ):
        raise ArtifactIntegrityError(
            "validation does not use the original cut and fixture protocol"
        )
    snapshot = store.get(EnvironmentSnapshot, manifest.environment)
    prefix = store.get(Transcript, manifest.transcript)
    budget = store.get(Budget, manifest.budget)
    if (
        snapshot.fragment
        != LogicalFragment(backend=manifest.backend.backend, quantities=QUANTITIES)
        or prefix != REPORT_PREFIX
    ):
        raise CapabilityError("report cut contains unsupported or unauthorized policy context")
    arms = {arm.name: arm for arm in comparison.arms}
    evaluator = ReportEvaluator()
    for result in execution.outcomes:
        row = result.outcome
        verify_fixture_outcome(store, manifest, arms[row.arm], row, prefix, budget, evaluator)
    source = ExportSource(
        protocol="report_validated_v1",
        experiment_id=identity(history.experiment),
        protocol_id=identity(probe),
        policy=comparison.policy,
        evaluator=comparison.evaluator,
        digests=(
            SourceDigest(role="config", digest=comparison.config_digest),
            SourceDigest(role="serial_plan", digest=history.experiment.plan_id),
            SourceDigest(role="validated_plan", digest=identity(comparison)),
            SourceDigest(role="validation", digest=execution_id),
            SourceDigest(role="historical_events", digest=history.experiment.events_digest),
        ),
        roots=(REPORT_ROOT_ASSIGNMENT,),
    )
    return _ValidatedReport(
        source=source,
        lineage=StateLineage(
            source_id=identity(source),
            root=REPORT_ROOT_ASSIGNMENT,
            checkpoint_id=comparison.checkpoint_id,
            evaluator=source.evaluator,
            policy=source.policy,
        ),
        execution=execution,
        comparison=comparison,
        probe=probe,
        view=PolicyView(transcript=prefix, budget=budget),
    )


def _raw(source: _ValidatedReport) -> Iterator[RawRecord]:
    comparison = source.comparison
    for arm in comparison.arms:
        results = tuple(item for item in source.execution.outcomes if item.outcome.arm == arm.name)
        rewards = tuple(
            result.outcome.reward for result in results if result.outcome.reward is not None
        )
        uncertainty = Estimate(
            valid_n=len(rewards),
            planned_n=comparison.repeats,
            mean=sum(rewards) / len(rewards) if rewards else None,
            sample_variance=variance(rewards) if len(rewards) > 1 else None,
            interval=None,
        )
        for result in results:
            row = result.outcome
            first = row.receipts[0] if row.receipts else None
            attribution: Literal["externally_intervened", "policy_selected", "not_committed"]
            if first is None:
                attribution = "not_committed"
            elif first.origin == "policy_selected":
                attribution = "policy_selected"
            else:
                attribution = "externally_intervened"
            yield RawRecord(
                lineage=source.lineage,
                cohort="fixed",
                context=source.view,
                plan_id=row.plan_id,
                arm=arm.name,
                arm_kind=arm.kind,
                repeat=row.repeat,
                rollout_id=row.rollout_id,
                attempt_id=row.attempt_id,
                outcome_id=identity(row),
                terminal_id=row.terminal.digest if row.terminal is not None else None,
                probe_id=result.evidence.digest,
                original_action=REPORT_ORIGINAL,
                action=arm.action if first is None else first.action,
                candidate_source=arm.candidate_source,
                attribution=attribution,
                reward=row.reward,
                invalid_reason=row.invalid_reason,
                uncertainty=uncertainty,
            )


def export_report_raw(source_dir: Path, execution_id: str, output: Path) -> ExportManifest:
    """Export verified report-repair audit rows, including typed invalidity."""
    report = _audit_report(source_dir, execution_id)
    with staged_output(output) as stage:
        store = ArtifactStore(stage)
        manifest = ExportManifest(
            source=report.source,
            datasets=(write_dataset(store, "raw", "eval", _raw(report)),),
            limitations=(
                "Held-out logical report fixture, including known-good diagnostic interventions.",
                "Deterministic fixture repetitions have descriptive uncertainty only.",
            ),
        )
        store.write_named("manifest.json", data=encode(manifest))
        verify_datasets(stage, manifest)
    return manifest


def export_validated_open_state(
    source_dir: Path, execution_id: str, output: Path, *, training: bool = False
) -> ExportManifest:
    """Publish a fresh, probe-positive logical cut for evaluation through Verifiers."""
    if training:
        raise CapabilityError("no trainer verifies Continuum's externally intervened action mask")
    report = _audit_report(source_dir, execution_id)
    if report.view.budget.remaining_actions != 1:
        raise CapabilityError("open-state evaluation supports exactly one remaining action")
    if any(row.outcome.invalid_reason is not None for row in report.execution.outcomes):
        raise CapabilityError("open-state evaluation requires a fully valid comparison source")
    store = CheckpointStore(source_dir)
    probes = probe_restore(store, report.probe, LogicalBackend(), ScriptedPolicy())
    if not probes.passed:
        raise CapabilityError("open-state cut failed the fresh required fidelity probe")
    task = export_open_state(
        store,
        report.lineage.checkpoint_id,
        dataset="report-repair",
        sample_id="report-cut",
        split="eval",
    )
    with staged_output(output) as stage:
        target = ArtifactStore(stage)
        write_taskset(stage / "open-state", (task,))
        binding = OpenStateBinding(
            lineage=report.lineage,
            taskset_id=identity(OpenStateTaskset(tasks=(task,))),
            probe_evidence=target.put(probes),
        )
        manifest = ExportManifest(
            source=report.source,
            datasets=(),
            open_state=target.put(binding),
            limitations=(
                "One fresh action from a held-out report cut through the evaluation adapter.",
                "No trainer token mask or Prime RL integration is verified.",
            ),
        )
        target.write_named("manifest.json", data=encode(manifest))
        read_open_state(stage, expected_id=identity(manifest))
    return manifest


def read_open_state(path: Path, *, expected_id: str | None = None) -> OpenStateTaskset:
    """Verify the derived taskset, fresh probe evidence, and held-out source binding."""
    manifest = read_manifest(path, expected_id)
    if manifest.open_state is None:
        raise CapabilityError("this export has no validated open-state evaluation taskset")
    store = ArtifactStore(path)
    binding = store.get(OpenStateBinding, manifest.open_state)
    probes = store.get(ProbeEvidence, binding.probe_evidence)
    taskset = read_taskset(path / "open-state")
    verify_lineage(manifest, binding.lineage, "eval")
    if identity(taskset) != binding.taskset_id or len(taskset.tasks) != 1:
        raise ArtifactIntegrityError(
            "open-state partition differs from its derived taskset binding"
        )
    task = taskset.tasks[0]
    expected = (
        ("integrity", task.checkpoint_id),
        ("environment", task.checkpoint.environment.digest),
        ("agent_context", task.checkpoint.transcript.digest),
        ("budget", task.checkpoint.budget.digest),
    )
    if (
        task.split != "eval"
        or task.root_id != binding.lineage.root.source_root_id
        or task.checkpoint_id != binding.lineage.checkpoint_id
        or task.checkpoint.evaluator != binding.lineage.evaluator
        or task.checkpoint.policy != binding.lineage.policy
        or not probes.passed
        or probes.attempt_id is not None
        or probes.checkpoint_id != task.checkpoint_id
        or probes.probe_plan_id != manifest.source.protocol_id
        or probes.capabilities != task.checkpoint.backend
        or probes.policy != task.checkpoint.policy
        or probes.required != task.checkpoint.required
        or probes.transition_observed is None
        or probes.transition_observed.action != task.decision.action
        or tuple((check.layer, check.expected) for check in probes.checks)
        != (*expected, ("transition", identity(probes.transition_observed)))
    ):
        raise ArtifactIntegrityError(
            "open-state task is outside its validated checkpoint and split"
        )
    return taskset
