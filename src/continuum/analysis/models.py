"""Immutable inputs and outputs for the fixed binary-reward estimator."""

from collections import Counter
from typing import Annotated, Literal, Self

from pydantic import Field, model_validator

from ..comparison import ArmKind
from ..core.canonical import identity
from ..core.models import AttemptId, Digest, Name, Record, Reward, VersionedRecord

Sampling = Literal["deterministic", "independent", "paired"]
Cohort = Literal["fixed", "discovery", "confirmation"]
EvidenceScope = Literal["audited_fixture", "synthetic_fixture", "declared_sample"]
RepeatCount = Annotated[int, Field(ge=1, le=256)]
Confidence = Annotated[float, Field(ge=0.5, le=0.999, allow_inf_nan=False)]


class Treatment(Record):
    name: Name
    kind: ArmKind
    intervention_id: Digest


class FixedDesign(VersionedRecord):
    root_id: Digest
    state_id: Digest
    protocol_id: Digest
    source_plan_id: Digest
    sample_namespace: Digest
    cohort: Cohort = "fixed"
    sampling: Sampling
    evidence_scope: EvidenceScope = "declared_sample"
    arms: Annotated[tuple[Treatment, ...], Field(min_length=2, max_length=8)]
    repeats: RepeatCount
    historical_reward: Reward | None = None
    selection_id: Digest | None = None

    @model_validator(mode="after")
    def validate_arms_and_cohort(self) -> Self:
        kinds = Counter(arm.kind for arm in self.arms)
        if self.arms[0].kind != "original" or kinds["original"] != 1 or not kinds["alternative"]:
            raise ValueError(
                "fixed design requires one leading original and at least one alternative"
            )
        if len({arm.name for arm in self.arms}) != len(self.arms):
            raise ValueError("treatment names must be unique")
        if len({arm.intervention_id for arm in self.arms}) != len(self.arms):
            raise ValueError("treatment identities must be unique")
        if self.cohort == "confirmation":
            if self.selection_id is None or len(self.arms) != 2 or self.sampling == "deterministic":
                raise ValueError("confirmation requires a frozen selection and two sampled arms")
        elif self.selection_id is not None:
            raise ValueError("only confirmation may reference a selection")
        return self


class RawOutcome(VersionedRecord):
    design_id: Digest
    arm: Name
    repeat: Annotated[int, Field(ge=0, lt=256)]
    rollout_id: Digest
    attempt_id: AttemptId
    outcome_id: Digest
    reward: Reward | None
    invalid_reason: Name | None = None
    terminal_id: Digest | None = None
    charged_actions: Annotated[int, Field(ge=0)] = 0

    @model_validator(mode="after")
    def validate_reward(self) -> Self:
        if (self.reward is None) != (self.invalid_reason is not None):
            raise ValueError("provide a reward or an invalidity reason")
        if self.reward is not None and self.terminal_id is None:
            raise ValueError("scored outcomes require terminal evidence")
        return self


class FixedSample(VersionedRecord):
    design: FixedDesign
    outcomes: tuple[RawOutcome, ...]

    @model_validator(mode="after")
    def validate_outcomes(self) -> Self:
        design_id = identity(self.design)
        arms = {arm.name for arm in self.design.arms}
        slots: set[tuple[str, int]] = set()
        rollouts: set[str] = set()
        attempts: set[str] = set()
        outcomes: set[str] = set()
        for row in self.outcomes:
            slot = (row.arm, row.repeat)
            if (
                row.design_id != design_id
                or row.arm not in arms
                or row.repeat >= self.design.repeats
            ):
                raise ValueError("outcome does not match its frozen design slot")
            if (
                slot in slots
                or row.rollout_id in rollouts
                or row.attempt_id in attempts
                or row.outcome_id in outcomes
            ):
                raise ValueError("outcome slots and provenance identities must be unique")
            slots.add(slot)
            rollouts.add(row.rollout_id)
            attempts.add(row.attempt_id)
            outcomes.add(row.outcome_id)
        return self


class Interval(Record):
    lower: float
    upper: float


class ConfidenceInterval(Interval):
    confidence: Confidence
    method: Literal[
        "exact_binomial",
        "bonferroni_binomial_difference",
        "bonferroni_paired_win_loss",
        "root_cluster_percentile",
    ]


class InvalidCount(Record):
    reason: Name
    count: int


class ArmEstimate(Record):
    treatment: Treatment
    n_planned: int
    n_attempted: int
    n_completed: int
    n_valid: int
    n_invalid: int
    n_missing: int
    invalid_reasons: tuple[InvalidCount, ...]
    rewards: tuple[Reward, ...]
    successes: int
    score_range: tuple[Reward, Reward] | None
    q: float | None
    standard_deviation: float | None
    standard_error: float | None
    interval: ConfidenceInterval | None
    attrition_bounds: Interval


class PairCoverage(Record):
    planned: int
    complete: int
    original_only: int
    alternative_only: int
    neither: int
    wins: int
    losses: int
    ties: int
    complete_repeats: tuple[int, ...]


class EffectEstimate(Record):
    alternative: Name
    difference_of_arm_means: float | None
    effect: float | None
    standard_error: float | None
    interval: ConfidenceInterval | None
    attrition_bounds: Interval
    pairs: PairCoverage | None


class AnalysisReport(VersionedRecord):
    design_id: Digest
    sample_id: Digest
    cohort: Cohort
    sampling: Sampling
    evidence_scope: EvidenceScope
    historical_reward: Reward | None
    original_q: float | None
    arms: tuple[ArmEstimate, ...]
    effects: tuple[EffectEstimate, ...]
    tested_regret: float | None
    selected_from_sample: Name | None
    limitations: tuple[str, ...]


class Selection(VersionedRecord):
    discovery_design_id: Digest
    discovery_sample_id: Digest
    chosen: Name
    confirmation_namespace: Digest
    confirmation_repeats: RepeatCount
    confidence: Confidence


class ConfirmationReport(VersionedRecord):
    selection_id: Digest
    confirmation_sample_id: Digest
    effect: EffectEstimate
    positive_effect: bool
    interpretation: Literal["held_out_effect_of_selected_action"] = (
        "held_out_effect_of_selected_action"
    )


class RootValue(Record):
    root_id: Digest
    states_included: int
    effect: float


class ClusterReport(VersionedRecord):
    alternative: Name
    sampling: Sampling
    evidence_scope: EvidenceScope
    weighting: Literal["equal_roots_equal_states_within_root"] = (
        "equal_roots_equal_states_within_root"
    )
    n_roots_total: int
    n_roots_included: int
    n_states_total: int
    n_states_included: int
    effect: float | None
    standard_error: float | None
    interval: ConfidenceInterval | None
    roots: tuple[RootValue, ...]
    bootstrap_seed: int
    bootstrap_draws: int
    interval_note: str
