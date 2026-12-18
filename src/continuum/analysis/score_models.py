"""Typed designs, observations and results for bounded-score experiments."""

from math import isfinite
from typing import Annotated, Literal, Self, cast

from pydantic import Field, SerializerFunctionWrapHandler, model_serializer, model_validator

from ..execution import ActionHorizon, BranchSpec, Intervention, Lineage, Outcome
from ..v2 import (
    MAX_RECORD_BYTES,
    BlobRef,
    DomainPayload,
    Evaluation,
    EvaluatorDescriptor,
    ImplementationRef,
    MetricDescriptor,
    ScalarDescriptor,
    Scored,
    bytes_identity,
    record_identity,
)
from ..v2.canonical import model_bytes
from ..v2.records import Digest, Name, V2Record
from .models import Cohort, Confidence, RepeatCount, Sampling

_MAX_REPLICATE = 2**31 - 1
type Replicate = Annotated[int, Field(ge=0, le=_MAX_REPLICATE)]


class ScoreTreatment(DomainPayload):
    """A named, exact execution intervention and visibility contract."""

    name: Name
    kind: Literal["original", "alternative", "open", "no_op"]
    intervention_id: Digest

    @classmethod
    def from_intervention(cls, name: str, intervention: Intervention) -> Self:
        value = Intervention.model_validate(intervention)
        return cls(
            name=name,
            kind=value.kind,
            intervention_id=bytes_identity(model_bytes(value, max_bytes=MAX_RECORD_BYTES)),
        )


class ScoreEstimand(V2Record):
    """Bind an outcome measure to the continuation and declared sampling protocol.

    The context and resource digests identify caller-declared configurations. A
    pairing fingerprint identifies a protocol that controls the random streams.
    """

    record_kind: Literal["score-estimand"] = "score-estimand"
    domain: ImplementationRef
    policy: ImplementationRef
    harness: ImplementationRef
    context_id: Digest
    resource_budget_id: Digest
    evaluator: EvaluatorDescriptor
    measure_name: Name
    sampling: Sampling
    score_family: Literal["bounded_numeric", "binary"] = "bounded_numeric"
    pairing_id: Digest | None = None

    @property
    def measure(self) -> ScalarDescriptor | MetricDescriptor:
        if self.evaluator.scalar.name == self.measure_name:
            return self.evaluator.scalar
        for metric in self.evaluator.metrics:
            if metric.name == self.measure_name:
                return metric
        raise ValueError("the selected measure is not declared by the evaluator")

    @property
    def bounds(self) -> tuple[float, float]:
        measure = self.measure
        if measure.lower is None or measure.upper is None:
            raise ValueError("analysis requires both bounds of the selected measure")
        return measure.lower, measure.upper

    @model_validator(mode="after")
    def validate_protocol(self) -> Self:
        lower, upper = self.bounds
        if not isfinite(upper - lower):
            raise ValueError("the selected measure must have a representable finite span")
        if self.score_family == "binary" and (lower, upper) != (0.0, 1.0):
            raise ValueError("binary analysis requires [0, 1] bounds")
        if (self.sampling == "paired") != (self.pairing_id is not None):
            raise ValueError("paired sampling requires an explicit pairing protocol")
        return self


class ScoreDesign(V2Record):
    """Prespecify all slots of a single root and state contrast."""

    record_kind: Literal["score-design"] = "score-design"
    estimand: ScoreEstimand
    root_id: Digest
    state_id: Digest
    cut: BlobRef
    sample_namespace: Digest
    arms: Annotated[tuple[ScoreTreatment, ...], Field(min_length=2, max_length=8)]
    repeats: RepeatCount
    first_repeat: Replicate = 0
    cohort: Cohort = "fixed"
    selection_id: Digest | None = None
    action_horizon: ActionHorizon | None = None

    @model_serializer(mode="wrap")
    def _serialize_horizon(self, serialize: SerializerFunctionWrapHandler) -> dict[str, object]:
        value = cast(dict[str, object], serialize(self))
        if self.action_horizon is None:
            value.pop("action_horizon", None)
        return value

    @property
    def repeat_indices(self) -> range:
        return range(self.first_repeat, self.first_repeat + self.repeats)

    @model_validator(mode="after")
    def validate_slots(self) -> Self:
        if (
            self.arms[0].kind != "original"
            or any(arm.kind == "original" for arm in self.arms[1:])
            or not any(arm.kind == "alternative" for arm in self.arms)
        ):
            raise ValueError("a score design needs one leading original and an alternative")
        if len({arm.name for arm in self.arms}) != len(self.arms) or len(
            {arm.intervention_id for arm in self.arms}
        ) != len(self.arms):
            raise ValueError("treatment names and identities must be distinct")
        if self.repeat_indices[-1] > _MAX_REPLICATE:
            raise ValueError("planned repeats exceed the branch replicate range")
        if self.cohort == "confirmation":
            if len(self.arms) != 2 or self.selection_id is None:
                raise ValueError("confirmation requires two arms and a frozen selection")
        elif self.selection_id is not None:
            raise ValueError("only a confirmation design may bind a selection")
        if self.cohort != "fixed" and self.estimand.sampling == "deterministic":
            raise ValueError("discovery and confirmation require declared sampling")
        return self


class _ScoreSlot(DomainPayload):
    design_id: Digest
    arm: Name
    repeat: Replicate
    branch: BranchSpec


class ScoreObservation(_ScoreSlot):
    """One retained branch outcome for one planned treatment and repeat."""

    outcome: Outcome


class ScorePendingAttempt(_ScoreSlot):
    """One recorded branch attempt without a committed outcome."""

    lineage: Lineage


def selected_value(estimand: ScoreEstimand, observation: Evaluation) -> float | None:
    """Validate the evaluator binding and return the selected measured value."""
    if observation.evaluator != estimand.evaluator:
        raise ValueError("outcome evaluator differs from the score estimand")
    if not isinstance(observation.result, Scored):
        return None
    if estimand.measure_name == estimand.evaluator.scalar.name:
        value = observation.result.scalar
    else:
        value = next(
            (
                metric.value
                for metric in observation.result.metrics
                if metric.name == estimand.measure_name
            ),
            None,
        )
    if estimand.score_family == "binary" and value is not None and value not in (0.0, 1.0):
        raise ValueError("a declared binary measure contains a nonbinary score")
    return value


class ScoreSample(V2Record):
    """Validate planned slot and lineage uniqueness for supplied branch outcomes."""

    record_kind: Literal["score-sample"] = "score-sample"
    design: ScoreDesign
    observations: tuple[ScoreObservation, ...]
    pending: tuple[ScorePendingAttempt, ...] = ()
    historical: Evaluation | None = None
    uncapped_source_horizon: ActionHorizon | None = None

    @property
    def action_horizon(self) -> ActionHorizon | None:
        return self.design.action_horizon or self.uncapped_source_horizon

    @model_serializer(mode="wrap")
    def _serialize_horizon(self, serialize: SerializerFunctionWrapHandler) -> dict[str, object]:
        value = cast(dict[str, object], serialize(self))
        if self.uncapped_source_horizon is None:
            value.pop("uncapped_source_horizon", None)
        return value

    @model_validator(mode="after")
    def validate_observations(self) -> Self:
        design = self.design
        horizon = self.action_horizon
        if self.uncapped_source_horizon is not None and (
            design.action_horizon is not None
            or self.uncapped_source_horizon.declared_limit is not None
        ):
            raise ValueError("a source-inferred horizon requires a legacy uncapped design")
        design_id = record_identity(design)
        arms = {arm.name: arm for arm in design.arms}
        slots: set[tuple[str, int]] = set()
        branches: set[str] = set()
        attempts: set[str] = set()
        trajectories: set[str] = set()
        experiment_id: str | None = None
        for row in (*self.observations, *self.pending):
            outcome = row.outcome if isinstance(row, ScoreObservation) else None
            lineage = row.outcome.lineage if isinstance(row, ScoreObservation) else row.lineage
            slot = (row.arm, row.repeat)
            branch = row.branch
            branch_id = record_identity(branch)
            treatment = ScoreTreatment.from_intervention(row.arm, branch.intervention)
            if (
                row.design_id != design_id
                or treatment != arms.get(row.arm)
                or row.repeat not in design.repeat_indices
                or row.repeat != branch.replicate
                or branch.parent_cut != design.cut
                or branch.policy != design.estimand.policy
                or branch.evaluator != design.estimand.evaluator.identity
                or branch.experiment_id != lineage.experiment_id
                or lineage.branch_id != branch_id
                or (experiment_id is not None and branch.experiment_id != experiment_id)
            ):
                raise ValueError("branch outcome does not match its frozen design slot")
            if branch.action_limit != (horizon.declared_limit if horizon else None):
                raise ValueError("branch action limit differs from the frozen score horizon")
            if (
                slot in slots
                or branch_id in branches
                or lineage.attempt_id in attempts
                or lineage.trajectory_id in trajectories
            ):
                raise ValueError("score slots and execution identities must be unique")
            if outcome is not None:
                if outcome.parent_cut != design.cut:
                    raise ValueError("branch outcome does not match its frozen design cut")
                if horizon is not None and outcome.remaining_actions > horizon.effective_actions:
                    raise ValueError("branch outcome exceeds its frozen score horizon")
                if (
                    isinstance(outcome.evaluation.result, Scored)
                    and outcome.restore_receipt is None
                ):
                    raise ValueError("a scored branch requires a successful restore receipt")
                selected_value(design.estimand, outcome.evaluation)
            experiment_id = branch.experiment_id
            slots.add(slot)
            branches.add(branch_id)
            attempts.add(lineage.attempt_id)
            trajectories.add(lineage.trajectory_id)
        if self.historical is not None:
            selected_value(design.estimand, self.historical)
        return self


class ScoreBounds(DomainPayload):
    lower: float
    upper: float

    @model_validator(mode="after")
    def ordered(self) -> Self:
        if self.lower > self.upper:
            raise ValueError("score bounds must be ordered")
        return self


class ScoreInterval(ScoreBounds):
    confidence: Confidence
    method: Literal[
        "exact_binomial",
        "bonferroni_binomial_difference",
        "bonferroni_paired_win_loss",
        "arm_percentile",
        "unpaired_percentile",
        "paired_percentile",
        "root_cluster_percentile",
    ]


class ScoreInvalidCount(DomainPayload):
    reason: Name
    count: int


class ArmScore(DomainPayload):
    treatment: ScoreTreatment
    n_planned: int
    n_attempted: int
    n_scored: int
    n_valid: int
    n_invalid: int
    n_missing_measure: int
    n_pending: int
    n_missing: int
    invalid_reasons: tuple[ScoreInvalidCount, ...]
    mean: float | None
    standard_error: float | None
    interval: ScoreInterval | None
    attrition_bounds: ScoreBounds


class ScorePairCoverage(DomainPayload):
    planned: int
    complete: int
    original_only: int
    alternative_only: int
    neither: int


class ScoreEffect(DomainPayload):
    contrast: Name
    difference_of_arm_means: float | None
    effect: float | None
    standard_error: float | None
    interval: ScoreInterval | None
    attrition_bounds: ScoreBounds
    pairs: ScorePairCoverage | None


class ScoreReport(V2Record):
    record_kind: Literal["score-report"] = "score-report"
    design_id: Digest
    sample_id: Digest
    estimand: ScoreEstimand
    historical_value: float | None
    arms: tuple[ArmScore, ...]
    effects: tuple[ScoreEffect, ...]
    selected_from_sample: Name | None
    tested_regret: float | None
    bootstrap_seed: int
    bootstrap_draws: int
    limitations: tuple[str, ...]


class ScoreSelection(V2Record):
    record_kind: Literal["score-selection"] = "score-selection"
    discovery_design_id: Digest
    discovery_sample_id: Digest
    chosen: Name
    confirmation_namespace: Digest
    confirmation_repeats: RepeatCount
    confidence: Confidence
    bootstrap_seed: int
    bootstrap_draws: int


class ScoreConfirmation(V2Record):
    record_kind: Literal["score-confirmation"] = "score-confirmation"
    selection_id: Digest
    confirmation_sample_id: Digest
    effect: ScoreEffect
    confirms_improvement: bool


class RootScore(DomainPayload):
    root_id: Digest
    n_planned_states: int
    n_complete_states: int
    effect: float | None
    attrition_bounds: ScoreBounds


class ClusterScoreReport(V2Record):
    record_kind: Literal["cluster-score-report"] = "cluster-score-report"
    estimand: ScoreEstimand
    contrast: Name
    roots: tuple[RootScore, ...]
    n_roots_total: int
    n_roots_included: int
    n_states_total: int
    n_states_included: int
    effect: float | None
    standard_error: float | None
    interval: ScoreInterval | None
    attrition_bounds: ScoreBounds
    bootstrap_seed: int
    bootstrap_draws: int
