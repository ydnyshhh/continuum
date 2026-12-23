"""Build and audit the committed report-repair experiment."""

import platform
from dataclasses import dataclass
from pathlib import Path
from typing import Literal
from uuid import uuid4

from . import __version__
from .artifacts import ArtifactRef, staged_output
from .backends.logical import LogicalBackend
from .backends.workspace import WorkspaceBackend, checked_tree
from .checkpoints import CheckpointManifest, CheckpointStore, RestoreEvidence, capture
from .comparison import (
    Arm,
    ComparisonPlan,
    Outcome,
    create_plan,
    execute_plan,
    record_outcome_events,
    verify_plan,
)
from .config import RunConfig
from .core.canonical import decode, digest, encode, identity, json_bytes
from .core.errors import ArtifactIntegrityError, ConfigError, IsolationError
from .core.models import (
    Action,
    Budget,
    CaptureRequest,
    Decision,
    Digest,
    FrozenTerminalState,
    Identity,
    PolicyView,
    Receipt,
    Reward,
    RunId,
    Transcript,
    VersionedRecord,
    WorkspaceFragment,
)
from .core.protocols import StateBackend
from .evaluation import score
from .events import Ledger, read_ledger
from .fixture import TASK, ReportEvaluator, ScriptedPolicy
from .report import Report, summarize
from .runtime import Session


class ResolvedConfig(VersionedRecord):
    settings: RunConfig
    continuum_version: str
    python_version: str
    platform: str
    source_digest: Digest
    dependency_lock_digest: Digest


class HistoricalResult(VersionedRecord):
    mode: Literal["historical_observation"] = "historical_observation"
    experiment_id: RunId
    checkpoint_id: Digest
    evaluator: Identity
    policy: Identity
    terminal: ArtifactRef
    reward: Reward


class Experiment(VersionedRecord):
    experiment_id: RunId
    fixture: Literal["report-repair-v1"] = "report-repair-v1"
    config_digest: Digest
    checkpoint_id: Digest
    plan_id: Digest
    historical: ArtifactRef
    events_digest: Digest
    outcomes_digest: Digest
    report_digest: Digest


def _resolve(settings: RunConfig) -> ResolvedConfig:
    package = Path(__file__).parent
    lock = package / "_uv.lock"
    if not lock.is_file():
        lock = package.parents[1] / "uv.lock"
    source = [
        (path.relative_to(package).as_posix(), digest(path.read_bytes()))
        for path in sorted(package.rglob("*.py"))
    ]
    return ResolvedConfig(
        settings=settings,
        continuum_version=__version__,
        python_version=platform.python_version(),
        platform=platform.platform(),
        source_digest=digest(json_bytes(source)),
        dependency_lock_digest=digest(lock.read_bytes()),
    )


def prepare_fixture_comparison(
    store: CheckpointStore, settings: RunConfig, backend: StateBackend
) -> tuple[ResolvedConfig, ComparisonPlan, ArtifactRef, Ledger]:
    """Record the historical fixture and freeze the comparison before admitting branches."""
    config = _resolve(settings)
    config_digest = identity(config)
    experiment_id = "exp_" + uuid4().hex
    ledger = Ledger(experiment_id)
    ledger.append("experiment.started", config_digest)
    policy, evaluator = ScriptedPolicy(), ReportEvaluator()
    view = PolicyView(
        transcript=Transcript(instruction=TASK),
        budget=Budget(remaining_actions=settings.max_actions),
    )
    with Session(backend.prepare(), policy, view) as source:
        inspected = source.step(source.propose())
        ledger.append("action.committed", identity(inspected))
        proposed = source.propose()
        proposal_event = ledger.append("decision.proposed", identity(proposed))
        required = CaptureRequest(required=(settings.backend, "agent_context", "budget"))
        manifest = capture(
            store,
            source,
            proposed,
            backend,
            required,
            experiment_id=experiment_id,
            proposal_event=proposal_event,
            config_digest=config_digest,
            evaluator=evaluator.identity,
        )
        checkpoint_id = identity(manifest)
        ledger.append("checkpoint.committed", checkpoint_id)
        source.step(proposed)
        historical_terminal = source.continue_to_terminal()
    for receipt in historical_terminal.transcript.receipts[1:]:
        ledger.append("action.committed", identity(receipt))
    terminal_ref = store.put(historical_terminal)
    ledger.append("terminal.frozen", terminal_ref.digest)
    historical = HistoricalResult(
        experiment_id=experiment_id,
        checkpoint_id=checkpoint_id,
        evaluator=evaluator.identity,
        policy=policy.identity,
        terminal=terminal_ref,
        reward=score(evaluator, store.get(FrozenTerminalState, terminal_ref)),
    )
    historical_ref = store.put(historical)
    ledger.append("outcome.committed", historical_ref.digest)
    arms = (
        Arm(
            name="original",
            kind="original",
            action=proposed.action,
            candidate_source="recorded_proposal",
        ),
        Arm(
            name="sum",
            kind="alternative",
            action=Action(kind="write_report", method="sum"),
            candidate_source="known_good_fixture",
        ),
        Arm(name="open", kind="open_control", candidate_source="policy_resample"),
        Arm(
            name="noop",
            kind="noop_control",
            action=Action(kind="noop"),
            candidate_source="no_effect_control",
        ),
    )
    plan = create_plan(store, checkpoint_id, arms, settings.repeats)
    ledger.append("comparison.planned", identity(plan))
    return config, plan, historical_ref, ledger


def _build_run(stage: Path, settings: RunConfig) -> Report:
    store = CheckpointStore(stage)
    scratch = stage / "scratch"
    scratch.mkdir()
    backend: StateBackend = (
        WorkspaceBackend(scratch) if settings.backend == "workspace" else LogicalBackend()
    )
    config, plan, historical_ref, ledger = prepare_fixture_comparison(store, settings, backend)
    experiment_id = plan.experiment_id
    config_digest = identity(config)
    historical = store.get(HistoricalResult, historical_ref)
    policy, evaluator = ScriptedPolicy(), ReportEvaluator()
    outcomes = execute_plan(store, plan, backend, policy, evaluator, ledger)
    try:
        scratch.rmdir()
    except OSError as error:
        raise IsolationError("run still owns a writable workspace after cleanup") from error
    report = summarize(plan, outcomes, historical.reward)
    event_data = ledger.encode()
    outcome_data = b"".join(encode(outcome) + b"\n" for outcome in outcomes)
    experiment = Experiment(
        experiment_id=experiment_id,
        config_digest=config_digest,
        checkpoint_id=plan.checkpoint_id,
        plan_id=identity(plan),
        historical=historical_ref,
        events_digest=digest(event_data),
        outcomes_digest=digest(outcome_data),
        report_digest=identity(report),
    )
    store.write_named("resolved_config.json", data=encode(config))
    store.write_named("plans", "comparison.json", data=encode(plan))
    store.write_named("events.jsonl", data=event_data)
    store.write_named("outcomes.jsonl", data=outcome_data)
    store.write_named("report.json", data=encode(report))
    store.write_named("experiment.json", data=encode(experiment))
    return report


def run_demo(output: Path, settings: RunConfig) -> Report:
    """Build, validate and publish a fresh run directory in one local transaction."""
    with staged_output(output) as stage:
        report = _build_run(stage, settings)
        if verify_run(stage, report.experiment_id) != report:
            raise ArtifactIntegrityError("staged run did not reproduce its report")
    return report


def _read_digest(store: CheckpointStore, expected: str, *path: str) -> bytes:
    data = store.read_named(*path)
    if digest(data) != expected:
        raise ArtifactIntegrityError(f"run artifact digest mismatch for {path[-1]}")
    return data


def verify_fixture_terminal(
    terminal: FrozenTerminalState, manifest: CheckpointManifest, prefix: Transcript, budget: Budget
) -> None:
    receipts = terminal.transcript.receipts
    if (
        terminal.environment.backend != manifest.backend.backend
        or terminal.environment.kind not in manifest.backend.components
        or terminal.transcript.instruction != prefix.instruction
        or receipts[: len(prefix.receipts)] != prefix.receipts
        or budget.remaining_actions - (len(receipts) - len(prefix.receipts))
        != terminal.budget.remaining_actions
    ):
        raise ArtifactIntegrityError("terminal backend, transcript or budget differs from the cut")
    if isinstance(terminal.environment, WorkspaceFragment):
        try:
            checked_tree(terminal.environment)
        except IsolationError as error:
            raise ArtifactIntegrityError("terminal workspace tree failed validation") from error


def verify_fixture_outcome(
    store: CheckpointStore,
    manifest: CheckpointManifest,
    arm: Arm,
    outcome: Outcome,
    prefix: Transcript,
    budget: Budget,
    evaluator: ReportEvaluator,
    *,
    terminal_pin: str | None = None,
) -> None:
    if outcome.restore_evidence is not None:
        evidence = store.get(RestoreEvidence, outcome.restore_evidence)
        if (
            evidence.checkpoint_id != outcome.checkpoint_id
            or evidence.backend != manifest.backend.backend
            or evidence.required != manifest.required
            or evidence.environment_digest != manifest.environment.digest
            or evidence.transcript_digest != manifest.transcript.digest
            or evidence.budget_digest != manifest.budget.digest
        ):
            raise ArtifactIntegrityError("restore evidence differs from the checkpoint")
    if outcome.charged_actions > budget.remaining_actions:
        raise ArtifactIntegrityError("attempt exceeded the restored action budget")
    if outcome.receipts:
        first, *remainder = outcome.receipts
        origins = {
            "original": "forced_original",
            "alternative": "forced_alternative",
            "open_control": "policy_selected",
            "noop_control": "forced_noop",
        }
        if (
            first.origin != origins[arm.kind]
            or (arm.action is not None and first.action != arm.action)
            or any(receipt.origin != "policy_selected" for receipt in remainder)
        ):
            raise ArtifactIntegrityError("outcome action provenance differs from its treatment")
    elif outcome.reward is not None:
        raise ArtifactIntegrityError("scored attempt is missing its treatment action")
    if outcome.terminal is not None:
        terminal = (
            store.get(FrozenTerminalState, outcome.terminal)
            if terminal_pin is None
            else store.cas.get_terminal(outcome.terminal, pin_id=terminal_pin)
        )
        verify_fixture_terminal(terminal, manifest, prefix, budget)
        if terminal.transcript.receipts[
            len(prefix.receipts) :
        ] != outcome.receipts or outcome.charged_actions != len(outcome.receipts):
            raise ArtifactIntegrityError("outcome receipts or usage differ from the frozen state")
        if outcome.reward is not None and score(evaluator, terminal) != outcome.reward:
            raise ArtifactIntegrityError("stored reward disagrees with the registered evaluator")


def verify_fixture_history(
    store: CheckpointStore,
    config: ResolvedConfig,
    manifest: CheckpointManifest,
    plan: ComparisonPlan,
    historical_ref: ArtifactRef,
) -> tuple[Decision, Transcript, Budget, HistoricalResult, tuple[Receipt, ...]]:
    verify_plan(store, manifest, plan)
    policy, evaluator = ScriptedPolicy(), ReportEvaluator()
    if (
        plan.config_digest != identity(config)
        or plan.policy != policy.identity
        or plan.evaluator != evaluator.identity
        or plan.repeats != config.settings.repeats
        or manifest.backend.components != (config.settings.backend,)
    ):
        raise ArtifactIntegrityError("experiment configuration differs from the checkpoint or plan")
    decision = store.get(Decision, manifest.decision)
    prefix = store.get(Transcript, manifest.transcript)
    budget = store.get(Budget, manifest.budget)
    historical = store.get(HistoricalResult, historical_ref)
    terminal = store.get(FrozenTerminalState, historical.terminal)
    verify_fixture_terminal(terminal, manifest, prefix, budget)
    suffix = terminal.transcript.receipts[len(prefix.receipts) :]
    if (
        historical.experiment_id != plan.experiment_id
        or historical.checkpoint_id != plan.checkpoint_id
        or historical.policy != plan.policy
        or historical.evaluator != plan.evaluator
        or historical.reward != score(evaluator, terminal)
        or budget.remaining_actions + len(prefix.receipts) != config.settings.max_actions
        or prefix.instruction != TASK
        or len(prefix.receipts) != 1
        or prefix.receipts[0].action.kind != "inspect"
        or not suffix
        or suffix[0].action != decision.action
        or any(receipt.origin != "policy_selected" for receipt in terminal.transcript.receipts)
    ):
        raise ArtifactIntegrityError("historical result does not describe the recorded original")
    return decision, prefix, budget, historical, suffix


@dataclass(frozen=True, slots=True)
class VerifiedSerialRun:
    experiment: Experiment
    header_bytes: bytes
    checkpoint: CheckpointManifest
    plan: ComparisonPlan
    config: ResolvedConfig
    outcomes: tuple[Outcome, ...]
    report: Report


def verify_run(root: Path, experiment_id: str) -> Report:
    """Read a complete v1 fixture run and rebuild its report from verified raw artifacts."""
    return verify_serial_run(CheckpointStore(root), experiment_id).report


def verify_serial_run(
    store: CheckpointStore, experiment_id: str | None = None
) -> VerifiedSerialRun:
    """Return the verified inputs together with the report rebuilt from them."""
    header_bytes = store.read_named("experiment.json")
    experiment = decode(Experiment, header_bytes)
    if experiment_id is not None and experiment.experiment_id != experiment_id:
        raise ConfigError("requested experiment ID does not match the run directory")
    config = decode(
        ResolvedConfig, _read_digest(store, experiment.config_digest, "resolved_config.json")
    )
    manifest = store.read_checkpoint(experiment.checkpoint_id)
    plan = decode(
        ComparisonPlan, _read_digest(store, experiment.plan_id, "plans", "comparison.json")
    )
    if plan.experiment_id != experiment.experiment_id:
        raise ArtifactIntegrityError("experiment and plan identities differ")
    decision, prefix, budget, historical, suffix = verify_fixture_history(
        store, config, manifest, plan, experiment.historical
    )
    data = _read_digest(store, experiment.outcomes_digest, "outcomes.jsonl")
    if not data.endswith(b"\n"):
        raise ArtifactIntegrityError("outcome ledger is truncated")
    outcomes = tuple(decode(Outcome, line) for line in data[:-1].split(b"\n"))
    report = summarize(plan, outcomes, historical.reward)
    _verify_run_events(
        store,
        experiment,
        manifest,
        prefix,
        suffix,
        decision,
        outcomes,
        plan,
        historical,
        budget,
        ReportEvaluator(),
    )
    report_bytes = _read_digest(store, experiment.report_digest, "report.json")
    if encode(report) != report_bytes:
        raise ArtifactIntegrityError("stored report cannot be reproduced from verified outcomes")
    return VerifiedSerialRun(
        experiment=experiment,
        header_bytes=header_bytes,
        checkpoint=manifest,
        plan=plan,
        config=config,
        outcomes=outcomes,
        report=report,
    )


def _verify_run_events(
    store: CheckpointStore,
    experiment: Experiment,
    manifest: CheckpointManifest,
    prefix: Transcript,
    suffix: tuple[Receipt, ...],
    decision: Decision,
    outcomes: tuple[Outcome, ...],
    plan: ComparisonPlan,
    historical: HistoricalResult,
    budget: Budget,
    evaluator: ReportEvaluator,
) -> None:
    event_data = _read_digest(store, experiment.events_digest, "events.jsonl")
    read_ledger(event_data, experiment.experiment_id)
    rebuilt = fixture_source_ledger(
        manifest, prefix, suffix, decision, plan, historical.terminal, experiment.historical
    )
    for index, outcome in enumerate(outcomes):
        verify_fixture_outcome(
            store, manifest, plan.arms[index // plan.repeats], outcome, prefix, budget, evaluator
        )
        record_outcome_events(rebuilt, outcome)
    if rebuilt.encode() != event_data:
        raise ArtifactIntegrityError(
            "ledger does not match the audited experiment and attempt history"
        )


def fixture_source_ledger(
    manifest: CheckpointManifest,
    prefix: Transcript,
    suffix: tuple[Receipt, ...],
    decision: Decision,
    plan: ComparisonPlan,
    historical_terminal: ArtifactRef,
    historical_ref: ArtifactRef,
) -> Ledger:
    rebuilt = Ledger(plan.experiment_id)
    rebuilt.append("experiment.started", plan.config_digest)
    for receipt in prefix.receipts:
        rebuilt.append("action.committed", identity(receipt))
    if rebuilt.append("decision.proposed", identity(decision)) != manifest.proposal_event:
        raise ArtifactIntegrityError("checkpoint proposal does not match the source event ledger")
    rebuilt.append("checkpoint.committed", plan.checkpoint_id)
    for receipt in suffix:
        rebuilt.append("action.committed", identity(receipt))
    rebuilt.append("terminal.frozen", historical_terminal.digest)
    rebuilt.append("outcome.committed", historical_ref.digest)
    rebuilt.append("comparison.planned", identity(plan))
    return rebuilt
