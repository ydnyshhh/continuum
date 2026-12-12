"""Fixed offline treatment plans and serial execution."""

from collections import Counter
from collections.abc import Callable
from typing import Annotated, Literal, Self
from uuid import uuid4

from pydantic import Field, model_validator

from .artifacts import ArtifactRef
from .checkpoints import CheckpointManifest, CheckpointStore, RestoreEvidence, restore
from .core.canonical import digest, identity, json_bytes
from .core.errors import (
    ArtifactIntegrityError,
    ArtifactWriteError,
    CapabilityError,
    ConfigError,
    ContinuumError,
    EvaluationError,
    InvalidBoundaryError,
    IsolationError,
    JobCancelled,
    LeaseLost,
)
from .core.models import (
    Action,
    AttemptId,
    Budget,
    Decision,
    Digest,
    FrozenTerminalState,
    Identity,
    Name,
    Receipt,
    Reward,
    RunId,
    VersionedRecord,
)
from .core.protocols import Evaluator, Policy, StateBackend
from .evaluation import score
from .events import Ledger

ArmKind = Literal["original", "alternative", "open_control", "noop_control"]
InvalidReason = Literal["restore_failed", "execution_failed", "cleanup_failed", "evaluation_failed"]
BranchPhase = Literal["RESTORING", "VALIDATING", "INTERVENING", "RUNNING", "FREEZING", "EVALUATING"]


class Arm(VersionedRecord):
    name: Name
    kind: ArmKind
    action: Action | None = None
    candidate_source: Literal[
        "recorded_proposal",
        "known_good_fixture",
        "prespecified",
        "policy_resample",
        "no_effect_control",
    ]

    @model_validator(mode="after")
    def check_arm(self) -> Self:
        match self.kind:
            case "original":
                valid = self.action is not None and self.candidate_source == "recorded_proposal"
            case "alternative":
                valid = (
                    self.action is not None
                    and self.action.kind != "noop"
                    and self.candidate_source in ("known_good_fixture", "prespecified")
                )
            case "open_control":
                valid = self.action is None and self.candidate_source == "policy_resample"
            case "noop_control":
                valid = (
                    self.action is not None
                    and self.action.kind == "noop"
                    and self.candidate_source == "no_effect_control"
                )
        if not valid:
            raise ValueError("comparison arm has incompatible action or candidate provenance")
        return self


class ComparisonPlan(VersionedRecord):
    experiment_id: RunId
    checkpoint_id: Digest
    config_digest: Digest
    policy: Identity
    evaluator: Identity
    arms: Annotated[tuple[Arm, ...], Field(min_length=2, max_length=8)]
    repeats: Annotated[int, Field(ge=2, le=32)]
    budget_policy: Literal["remaining_original"] = "remaining_original"
    metric: Literal["mean_terminal_reward"] = "mean_terminal_reward"
    validity: Literal["verified_restore_and_frozen_score"] = "verified_restore_and_frozen_score"
    stop_rule: Literal["fixed_repeats"] = "fixed_repeats"
    sampling: Literal["deterministic_repeat_index"] = "deterministic_repeat_index"
    treatment_visibility: Literal["typed_receipt_origin"] = "typed_receipt_origin"

    @model_validator(mode="after")
    def check_arms(self) -> Self:
        counts = Counter(arm.kind for arm in self.arms)
        if self.arms[0].kind != "original" or counts["original"] != 1 or not counts["alternative"]:
            raise ValueError(
                "a comparison requires one original followed by alternatives or controls"
            )
        if counts["open_control"] > 1 or counts["noop_control"] > 1:
            raise ValueError("each control kind may occur at most once")
        if len({arm.name for arm in self.arms}) != len(self.arms):
            raise ValueError("comparison arm names must be unique")
        actions = [identity(arm.action) for arm in self.arms if arm.action is not None]
        if len(set(actions)) != len(actions):
            raise ValueError("forced arms must apply distinct actions")
        return self


class Outcome(VersionedRecord):
    experiment_id: RunId
    plan_id: Digest
    checkpoint_id: Digest
    arm: Name
    repeat: Annotated[int, Field(ge=0, lt=32)]
    rollout_id: Digest
    attempt_id: AttemptId
    evaluator: Identity
    policy: Identity
    restore_evidence: ArtifactRef | None
    terminal: ArtifactRef | None
    charged_actions: Annotated[int, Field(ge=0, le=64)]
    receipts: Annotated[tuple[Receipt, ...], Field(max_length=64)]
    reward: Reward | None
    invalid_reason: InvalidReason | None

    @model_validator(mode="after")
    def check_outcome(self) -> Self:
        if self.invalid_reason is None:
            if (
                self.reward is None
                or self.restore_evidence is None
                or self.terminal is None
                or self.charged_actions != len(self.receipts)
            ):
                raise ValueError(
                    "scored outcome requires complete validated state and action usage"
                )
        elif self.reward is not None:
            raise ValueError("invalid outcome cannot contain a reward")
        if (
            len(self.receipts) > self.charged_actions
            or self.charged_actions - len(self.receipts) > 1
        ):
            raise ValueError("fixture charges must account for committed and failed actions")
        if self.restore_evidence is None and (
            self.terminal is not None
            or self.charged_actions
            or self.invalid_reason != "restore_failed"
        ):
            raise ValueError("restore failure is required for missing restore evidence")
        if self.invalid_reason == "restore_failed" and self.restore_evidence is not None:
            raise ValueError("a failed restore cannot have success evidence")
        if self.invalid_reason == "evaluation_failed" and self.terminal is None:
            raise ValueError("evaluation failure requires frozen state")
        return self


def create_plan(
    store: CheckpointStore, checkpoint_id: str, arms: tuple[Arm, ...], repeats: int
) -> ComparisonPlan:
    manifest = store.read_checkpoint(checkpoint_id)
    plan = ComparisonPlan(
        experiment_id=manifest.experiment_id,
        checkpoint_id=checkpoint_id,
        config_digest=manifest.config_digest,
        policy=manifest.policy,
        evaluator=manifest.evaluator,
        arms=arms,
        repeats=repeats,
    )
    verify_plan(store, manifest, plan)
    return plan


def verify_plan(store: CheckpointStore, manifest: CheckpointManifest, plan: ComparisonPlan) -> None:
    if (
        identity(manifest) != plan.checkpoint_id
        or manifest.experiment_id != plan.experiment_id
        or manifest.config_digest != plan.config_digest
        or manifest.policy != plan.policy
        or manifest.evaluator != plan.evaluator
    ):
        raise ArtifactIntegrityError("comparison plan does not bind to its checkpoint")
    decision = store.get(Decision, manifest.decision)
    if decision.boundary != "before_action":
        raise InvalidBoundaryError("action substitution requires a before-action checkpoint")
    if plan.arms[0].action != decision.action:
        raise ConfigError("original treatment differs from the checkpoint proposal")


def rollout_identity(plan: ComparisonPlan, arm: Arm, repeat: int) -> str:
    return digest(
        json_bytes(
            {
                "schema_version": 1,
                "plan_id": identity(plan),
                "experiment_id": plan.experiment_id,
                "arm": arm.name,
                "repeat": repeat,
            }
        )
    )


def run_branch(
    store: CheckpointStore,
    plan: ComparisonPlan,
    arm: Arm,
    repeat: int,
    budget: Budget,
    backend: StateBackend,
    policy: Policy,
    evaluator: Evaluator,
    *,
    attempt_id: str | None = None,
    results: CheckpointStore | None = None,
    checkpoint: Callable[[BranchPhase | None, int], None] | None = None,
    before_restore: Callable[[str], None] | None = None,
) -> Outcome:
    """Execute one treatment using isolated state and an optional fenced controller."""
    rollout_id = rollout_identity(plan, arm, repeat)
    attempt_id = attempt_id or "att_" + uuid4().hex
    result_store = store if results is None else results
    evidence: RestoreEvidence | None = None
    terminal: FrozenTerminalState | None = None
    receipts: tuple[Receipt, ...] = ()
    charged = 0
    reason: InvalidReason | None = None
    reward = None
    if checkpoint is not None:
        checkpoint("RESTORING", 0)
    try:
        if before_restore is not None:
            before_restore(attempt_id)
        branch = restore(store, plan.checkpoint_id, backend, policy)
    except ArtifactWriteError:
        raise
    except (ContinuumError, OSError):
        reason = "restore_failed"
    else:
        evidence = branch.evidence
        session = branch.session
        prefix_size = len(session.view.transcript.receipts)

        def boundary(phase: BranchPhase | None) -> None:
            if checkpoint is not None:
                checkpoint(
                    phase, budget.remaining_actions - session.progress.budget.remaining_actions
                )

        try:
            boundary("VALIDATING")
            if arm.action is not None:
                boundary("INTERVENING")
                match arm.kind:
                    case "original":
                        session.force(arm.action, "forced_original")
                    case "alternative":
                        session.force(arm.action, "forced_alternative")
                    case "noop_control":
                        session.force(arm.action, "forced_noop")
                    case "open_control":
                        raise ConfigError("open control cannot force an action")
            boundary("RUNNING")
            terminal = session.continue_to_terminal(
                before_action=lambda: boundary(None),
                before_freeze=lambda: boundary("FREEZING"),
            )
        except (ArtifactWriteError, JobCancelled, LeaseLost):
            raise
        except (ContinuumError, OSError):
            reason = "execution_failed"
        finally:
            progress = session.progress
            charged = budget.remaining_actions - progress.budget.remaining_actions
            receipts = progress.transcript.receipts[prefix_size:]
            try:
                branch.close()
            except (IsolationError, OSError):
                reason = "cleanup_failed"
    if checkpoint is not None:
        checkpoint("EVALUATING" if terminal is not None and reason is None else None, charged)
    evidence_ref = result_store.put(evidence) if evidence is not None else None
    terminal_ref = result_store.put(terminal) if terminal is not None else None
    if terminal_ref is not None and reason is None:
        try:
            reward = score(evaluator, result_store.get(FrozenTerminalState, terminal_ref))
        except EvaluationError:
            reason = "evaluation_failed"
    return Outcome(
        experiment_id=plan.experiment_id,
        plan_id=identity(plan),
        checkpoint_id=plan.checkpoint_id,
        arm=arm.name,
        repeat=repeat,
        rollout_id=rollout_id,
        attempt_id=attempt_id,
        evaluator=plan.evaluator,
        policy=plan.policy,
        restore_evidence=evidence_ref,
        terminal=terminal_ref,
        reward=reward,
        invalid_reason=reason,
        receipts=receipts,
        charged_actions=charged,
    )


def record_outcome_events(ledger: Ledger, outcome: Outcome) -> None:
    rollout = outcome.rollout_id
    attempt = outcome.attempt_id
    ledger.append("rollout.started", rollout, rollout_id=rollout, attempt_id=attempt)
    if outcome.restore_evidence is not None:
        ledger.append(
            "restore.verified",
            outcome.restore_evidence.digest,
            rollout_id=rollout,
            attempt_id=attempt,
        )
    for receipt in outcome.receipts:
        ledger.append("action.committed", identity(receipt), rollout_id=rollout, attempt_id=attempt)
    if outcome.terminal is not None:
        ledger.append(
            "terminal.frozen", outcome.terminal.digest, rollout_id=rollout, attempt_id=attempt
        )
    ledger.append("outcome.committed", identity(outcome), rollout_id=rollout, attempt_id=attempt)


def execute_plan(
    store: CheckpointStore,
    plan: ComparisonPlan,
    backend: StateBackend,
    policy: Policy,
    evaluator: Evaluator,
    ledger: Ledger,
    *,
    before_restore: Callable[[str], None] | None = None,
) -> tuple[Outcome, ...]:
    manifest = store.read_checkpoint(plan.checkpoint_id)
    verify_plan(store, manifest, plan)
    if backend.capabilities != manifest.backend or policy.identity != plan.policy:
        raise CapabilityError("execution cannot provide the checkpoint backend and policy")
    if evaluator.identity != plan.evaluator or ledger.experiment_id != plan.experiment_id:
        raise ConfigError("execution evaluator or ledger does not match the frozen plan")
    budget = store.get(Budget, manifest.budget)
    outcomes: list[Outcome] = []
    for arm in plan.arms:
        for repeat in range(plan.repeats):
            outcome = run_branch(
                store,
                plan,
                arm,
                repeat,
                budget,
                backend,
                policy,
                evaluator,
                before_restore=before_restore,
            )
            record_outcome_events(ledger, outcome)
            outcomes.append(outcome)
    return tuple(outcomes)
