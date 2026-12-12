"""Read the recorded fixture source without evaluating or running it."""

from dataclasses import dataclass
from pathlib import Path

from ..artifacts import ArtifactRef
from ..checkpoints import CheckpointManifest, CheckpointStore, EnvironmentSnapshot
from ..comparison import ComparisonPlan, verify_plan
from ..core.canonical import decode, digest, identity
from ..core.errors import ArtifactIntegrityError, CapabilityError, ConfigError
from ..core.models import (
    Budget,
    Decision,
    FrozenTerminalState,
    Receipt,
    Transcript,
    VersionedRecord,
)
from ..events import read_ledger
from ..fixture import TASK, ReportEvaluator, ScriptedPolicy
from ..run import (
    Experiment,
    HistoricalResult,
    ResolvedConfig,
    fixture_source_ledger,
    verify_fixture_terminal,
)
from .models import ProbePlan, TransitionAnchor
from .probes import plan_for_checkpoint


@dataclass(frozen=True, slots=True)
class RecordedStep:
    sequence: int
    receipt: Receipt


@dataclass(frozen=True, slots=True)
class FixtureHistory:
    experiment: Experiment
    manifest: CheckpointManifest
    decision: Decision
    terminal_ref: ArtifactRef
    terminal: FrozenTerminalState
    terminal_sequence: int
    steps: tuple[RecordedStep, ...]


def _bound_record[T: VersionedRecord](
    store: CheckpointStore, schema: type[T], expected: str, *path: str
) -> T:
    data = store.read_named(*path)
    if digest(data) != expected:
        raise ArtifactIntegrityError("historical source artifact digest mismatch")
    return decode(schema, data)


def load_fixture_history(root: Path, experiment_id: str | None = None) -> FixtureHistory:
    """Verify the committed serial source prefix and its recorded terminal anchor."""
    store = CheckpointStore(root)
    experiment = decode(Experiment, store.read_named("experiment.json"))
    if experiment_id is not None and experiment.experiment_id != experiment_id:
        raise ConfigError("requested experiment differs from the recorded fixture")
    manifest = store.read_checkpoint(experiment.checkpoint_id)
    config = _bound_record(store, ResolvedConfig, experiment.config_digest, "resolved_config.json")
    plan = _bound_record(store, ComparisonPlan, experiment.plan_id, "plans", "comparison.json")
    verify_plan(store, manifest, plan)
    decision = store.get(Decision, manifest.decision)
    prefix = store.get(Transcript, manifest.transcript)
    budget = store.get(Budget, manifest.budget)
    historical = store.get(HistoricalResult, experiment.historical)
    terminal = store.get(FrozenTerminalState, historical.terminal)
    verify_fixture_terminal(terminal, manifest, prefix, budget)
    receipts = terminal.transcript.receipts[len(prefix.receipts) :]
    if (
        plan.experiment_id != experiment.experiment_id
        or plan.config_digest != identity(config)
        or plan.policy != ScriptedPolicy.identity
        or plan.evaluator != ReportEvaluator.identity
        or plan.repeats != config.settings.repeats
        or manifest.backend.components != (config.settings.backend,)
        or historical.experiment_id != plan.experiment_id
        or historical.checkpoint_id != plan.checkpoint_id
        or historical.policy != plan.policy
        or historical.evaluator != plan.evaluator
        or prefix.instruction != TASK
        or len(prefix.receipts) != 1
        or prefix.receipts[0].action.kind != "inspect"
        or budget.remaining_actions + len(prefix.receipts) != config.settings.max_actions
        or not receipts
        or receipts[0].action != decision.action
        or any(receipt.origin != "policy_selected" for receipt in terminal.transcript.receipts)
    ):
        raise ArtifactIntegrityError("historical source does not match the declared fixture")
    data = store.read_named("events.jsonl")
    if digest(data) != experiment.events_digest:
        raise ArtifactIntegrityError("historical source event digest mismatch")
    timeline = read_ledger(data, experiment.experiment_id)
    expected = fixture_source_ledger(
        manifest, prefix, receipts, decision, plan, historical.terminal, experiment.historical
    ).encode()
    if not data.startswith(expected):
        raise ArtifactIntegrityError("historical source event order differs from the recorded cut")
    cut = next(event.sequence for event in timeline if event.kind == "checkpoint.committed")
    anchor = next(event.sequence for event in timeline if event.kind == "terminal.frozen")
    steps = tuple(
        RecordedStep(event.sequence, receipt)
        for event, receipt in zip(timeline[cut + 1 : anchor], receipts, strict=True)
    )
    return FixtureHistory(
        experiment, manifest, decision, historical.terminal, terminal, anchor, steps
    )


def fixture_probe_plan(store: CheckpointStore, history: FixtureHistory) -> ProbePlan:
    """Use the prior real receipt and terminal environment as a fixture transition anchor."""
    first = history.steps[0].receipt
    if any(step.receipt.action.kind == "write_report" for step in history.steps[1:]):
        raise CapabilityError("the fixture source does not anchor the first transition state")
    return plan_for_checkpoint(
        store,
        history.experiment.checkpoint_id,
        transition=TransitionAnchor(
            action=first.action,
            observation=first.observation,
            environment_after=identity(EnvironmentSnapshot(fragment=history.terminal.environment)),
        ),
    )
