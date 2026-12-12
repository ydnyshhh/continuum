"""Descriptive statistics for the fixed deterministic offline protocol."""

from collections import Counter
from typing import Literal

from .comparison import ArmKind, ComparisonPlan, InvalidReason, Outcome, rollout_identity
from .core.canonical import identity
from .core.errors import ArtifactIntegrityError
from .core.models import Digest, Identity, Name, Reward, RunId, VersionedRecord

LIMITATIONS = (
    "Deterministic scripted fixture and diagnostic known-good alternative",
    "Small fixed repeat counts and descriptive statistics",
    "Declared logical values or workspace file bytes and paths",
    "Process state and external state are outside the capture boundary",
)


class InvalidCount(VersionedRecord):
    reason: InvalidReason
    count: int


class ArmSummary(VersionedRecord):
    name: Name
    kind: ArmKind
    n_attempted: int
    n_valid: int
    n_invalid: int
    invalid_by_reason: tuple[InvalidCount, ...]
    mean_reward: float | None
    delta_from_original: float | None


class Report(VersionedRecord):
    experiment_id: RunId
    checkpoint_id: Digest
    plan_id: Digest
    evaluator: Identity
    policy: Identity
    historical_original_score: Reward
    original_continuation_mean: float | None
    tested_regret: float | None
    n_valid: int
    n_invalid: int
    arms: tuple[ArmSummary, ...]
    estimate: Literal["mean_over_valid_fixed_continuations"] = "mean_over_valid_fixed_continuations"
    limitations: tuple[str, ...] = LIMITATIONS


def summarize(plan: ComparisonPlan, outcomes: tuple[Outcome, ...], historical: Reward) -> Report:
    """
    Reconstruct descriptive metrics for a full fixed plan.

    Disk callers must verify referenced evidence before calling this pure function.
    """
    expected = [(arm, repeat) for arm in plan.arms for repeat in range(plan.repeats)]
    if len(expected) != len(outcomes):
        raise ArtifactIntegrityError("outcomes do not cover the complete fixed plan")
    plan_id = identity(plan)
    attempt_ids: set[str] = set()
    for (arm, repeat), outcome in zip(expected, outcomes, strict=True):
        if (
            outcome.experiment_id != plan.experiment_id
            or outcome.plan_id != plan_id
            or outcome.checkpoint_id != plan.checkpoint_id
            or outcome.evaluator != plan.evaluator
            or outcome.policy != plan.policy
            or outcome.arm != arm.name
            or outcome.repeat != repeat
            or outcome.rollout_id != rollout_identity(plan, arm, repeat)
            or outcome.attempt_id in attempt_ids
        ):
            raise ArtifactIntegrityError(
                "outcome lineage or attempt identity does not match the plan"
            )
        attempt_ids.add(outcome.attempt_id)

    summaries: list[ArmSummary] = []
    original: float | None = None
    decision_means: list[float] = []
    complete_decision_arms = True
    for index, arm in enumerate(plan.arms):
        group = outcomes[index * plan.repeats : (index + 1) * plan.repeats]
        values = [outcome.reward for outcome in group if outcome.reward is not None]
        reasons: Counter[InvalidReason] = Counter()
        for outcome in group:
            if outcome.invalid_reason is not None:
                reasons[outcome.invalid_reason] += 1
        mean = sum(values) / len(values) if values else None
        if arm.kind == "original":
            original = mean
        if arm.kind in ("original", "alternative"):
            if mean is None or len(values) != plan.repeats:
                complete_decision_arms = False
            else:
                decision_means.append(mean)
        summaries.append(
            ArmSummary(
                name=arm.name,
                kind=arm.kind,
                n_attempted=len(group),
                n_valid=len(values),
                n_invalid=len(group) - len(values),
                invalid_by_reason=tuple(
                    InvalidCount(reason=reason, count=count)
                    for reason, count in sorted(reasons.items())
                ),
                mean_reward=mean,
                delta_from_original=mean - original
                if mean is not None and original is not None
                else None,
            )
        )
    regret = (
        max(decision_means) - original if complete_decision_arms and original is not None else None
    )
    return Report(
        experiment_id=plan.experiment_id,
        checkpoint_id=plan.checkpoint_id,
        plan_id=plan_id,
        evaluator=plan.evaluator,
        policy=plan.policy,
        historical_original_score=historical,
        original_continuation_mean=original,
        tested_regret=regret,
        arms=tuple(summaries),
        n_valid=sum(arm.n_valid for arm in summaries),
        n_invalid=sum(arm.n_invalid for arm in summaries),
    )
