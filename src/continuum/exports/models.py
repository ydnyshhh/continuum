"""Versioned dataset records for the supported offline export protocols."""

from typing import Annotated, Literal, Self

from pydantic import Field, field_validator, model_validator

from ..analysis.models import ConfidenceInterval
from ..artifacts import MAX_ARTIFACT_BYTES, ArtifactRef
from ..backends.logical import QUANTITIES
from ..comparison import ArmKind, InvalidReason
from ..core.canonical import digest, json_bytes
from ..core.models import (
    Action,
    AttemptId,
    Digest,
    Identity,
    Name,
    PolicyView,
    Positive,
    Receipt,
    Record,
    Reward,
    Transcript,
    VersionedRecord,
    strict_integer,
)
from ..fixture import TASK, ReportEvaluator, ScriptedPolicy

Split = Literal["train", "eval"]
R0Action = Literal["original", "alternative", "noop", "equivalent"]
DecisionAction = Literal["original", "alternative"]
Rejection = Literal["held_out_root", "incomplete_confirmation", "weak_effect", "weak_interval"]
Count = Annotated[int, Field(ge=0)]
Probability = Annotated[float, Field(ge=0, le=1, allow_inf_nan=False)]
Effect = Annotated[float, Field(ge=-1, le=1, allow_inf_nan=False)]
R0_POLICY = Identity(name="r0-fixed-two-stage-policy", version=1)
R0_EVALUATOR = Identity(name="r0-binary-terminal-evaluator", version=1)
R0_SOURCE_ROLES = ("protocol", "cuts", "plans", "outcomes", "confirmations")
REPORT_SOURCE_ROLES = ("config", "serial_plan", "validated_plan", "validation", "historical_events")
REPORT_ROOT = digest(json_bytes(("report-repair-root-v1", QUANTITIES)))
REPORT_ORIGINAL = Action(kind="write_report", method="count")
REPORT_PREFIX = Transcript(
    instruction=TASK,
    receipts=(
        Receipt(
            action=Action(kind="inspect"),
            origin="policy_selected",
            observation="Order quantities: " + ", ".join(map(str, QUANTITIES)),
        ),
    ),
)
ROWS_PER_SHARD = 512


class RootAssignment(Record):
    source_root_id: Digest
    split_root_id: Digest
    split: Split


REPORT_ROOT_ASSIGNMENT = RootAssignment(
    source_root_id=REPORT_ROOT, split_root_id=REPORT_ROOT, split="eval"
)


def r0_split(index: int) -> tuple[str, Split]:
    return digest(json_bytes(("r0-export-root-v1", index))), "eval" if index % 4 == 3 else "train"


class SourceDigest(Record):
    role: Name
    digest: Digest


class ExportSource(VersionedRecord):
    protocol: Literal["r0_paired_v1", "report_validated_v1"]
    experiment_id: Digest
    protocol_id: Digest
    policy: Identity
    evaluator: Identity
    digests: tuple[SourceDigest, ...]
    roots: Annotated[tuple[RootAssignment, ...], Field(min_length=1, max_length=50)]

    @model_validator(mode="after")
    def validate_inventory(self) -> Self:
        roles = tuple(e.role for e in self.digests)
        if len({r.source_root_id for r in self.roots}) != len(self.roots) or len(
            {r.split_root_id for r in self.roots}
        ) != len(self.roots):
            raise ValueError("source root assignments must be unique")
        if self.protocol == "r0_paired_v1":
            if (
                roles != R0_SOURCE_ROLES
                or self.protocol_id != self.digests[0].digest
                or self.policy != R0_POLICY
                or self.evaluator != R0_EVALUATOR
                or self.experiment_id
                != digest(
                    json_bytes(
                        (
                            "r0-export-source-v1",
                            *(part.digest for part in self.digests),
                        )
                    )
                )
            ):
                raise ValueError("R0 source evidence differs from its registered protocol")
            if any(
                (root.split_root_id, root.split) != r0_split(index)
                for index, root in enumerate(self.roots)
            ):
                raise ValueError("R0 roots differ from the registered split roster")
        elif (
            roles != REPORT_SOURCE_ROLES
            or self.policy != ScriptedPolicy.identity
            or self.evaluator != ReportEvaluator.identity
            or self.roots != (REPORT_ROOT_ASSIGNMENT,)
        ):
            raise ValueError(
                "logical report evidence differs from the registered evaluation source"
            )
        return self


class StateLineage(Record):
    source_id: Digest
    root: RootAssignment
    checkpoint_id: Digest
    policy: Identity
    evaluator: Identity


class R0Context(Record):
    objective: Literal["Complete the two-stage synthetic decision task."] = (
        "Complete the two-stage synthetic decision task."
    )
    stage: Literal["initial_decision"] = "initial_decision"
    remaining_actions: Literal[2] = 2
    decision_actions: tuple[Literal["original"], Literal["alternative"]] = (
        "original",
        "alternative",
    )


class Estimate(Record):
    valid_n: Count
    planned_n: Positive
    mean: Probability | None
    sample_variance: Probability | None
    interval: ConfidenceInterval | None

    @model_validator(mode="after")
    def validate_count(self) -> Self:
        if (
            self.valid_n > self.planned_n
            or (self.valid_n == 0) != (self.mean is None)
            or (self.valid_n < 2) != (self.sample_variance is None)
        ):
            raise ValueError("uncertainty fields disagree with the number of valid scores")
        if self.interval is not None and (
            self.mean is None
            or not 0 <= self.interval.lower <= self.mean <= self.interval.upper <= 1
        ):
            raise ValueError("reward interval must contain its estimate within the reward range")
        return self


class RawRecord(VersionedRecord):
    lineage: StateLineage
    cohort: Literal["discovery", "confirmation", "fixed"]
    context: R0Context | PolicyView
    plan_id: Digest
    arm: Name
    arm_kind: ArmKind
    repeat: Count
    rollout_id: Digest
    attempt_id: AttemptId
    outcome_id: Digest
    terminal_id: Digest | None
    probe_id: Digest | None
    original_action: DecisionAction | Action
    action: R0Action | Action | None
    candidate_source: Literal[
        "prespecified_fixture",
        "recorded_proposal",
        "known_good_fixture",
        "prespecified",
        "policy_resample",
        "no_effect_control",
    ]
    attribution: Literal["externally_intervened", "policy_selected", "not_committed"]
    reward: Reward | None
    invalid_reason: InvalidReason | None
    uncertainty: Estimate
    usage: Literal["analysis_only"] = "analysis_only"

    @model_validator(mode="after")
    def validate_outcome(self) -> Self:
        if (self.reward is None) != (self.invalid_reason is not None):
            raise ValueError("raw record requires a reward or typed invalidity")
        if self.reward is not None and (
            self.terminal_id is None or self.attribution == "not_committed"
        ):
            raise ValueError("valid reward requires executed action and a frozen terminal")
        return self


class InterventionLabel(Record):
    action: DecisionAction
    attribution: Literal["externally_intervened"] = "externally_intervened"
    action_span_loss_mask: Literal[0] = 0

    @field_validator("action_span_loss_mask", mode="before")
    @classmethod
    def strict_mask(cls, value: object) -> int:
        return strict_integer(value)


class EligibilityPolicy(VersionedRecord):
    minimum_effect: Annotated[float, Field(ge=0.10, le=1, allow_inf_nan=False)] = 0.10
    minimum_interval_lower: Annotated[float, Field(ge=0.05, le=1, allow_inf_nan=False)] = 0.05
    minimum_repeats: Annotated[int, Field(ge=16, le=64)] = 16
    confidence: Annotated[float, Field(ge=0.95, le=0.95)] = 0.95


class PreferenceRecord(VersionedRecord):
    lineage: StateLineage
    context: R0Context
    chosen: InterventionLabel
    rejected: InterventionLabel
    candidate_source: Literal["prespecified_fixture"] = "prespecified_fixture"
    discovery_plan_id: Digest
    discovery_sample_id: Digest
    selection_id: Digest
    confirmation_plan_id: Digest
    confirmation_sample_id: Digest
    confirmation_report_id: Digest
    effect: Effect
    interval: ConfidenceInterval
    n_complete_pairs: Positive

    @model_validator(mode="after")
    def validate_pair(self) -> Self:
        if (
            self.lineage.root.split != "train"
            or (self.chosen.action, self.rejected.action) != ("alternative", "original")
            or self.discovery_plan_id == self.confirmation_plan_id
            or self.discovery_sample_id == self.confirmation_sample_id
            or self.interval.method != "bonferroni_paired_win_loss"
            or not 0 < self.interval.lower <= self.effect <= self.interval.upper <= 1
        ):
            raise ValueError("preference requires a confirmed improvement in the training split")
        return self


class CriticRecord(VersionedRecord):
    lineage: StateLineage
    context: R0Context
    action: InterventionLabel
    candidate_source: Literal["prespecified_fixture"] = "prespecified_fixture"
    plan_id: Digest
    sample_id: Digest
    value: Estimate
    context_availability: Literal["partial"] = "partial"
    evaluator_scope: Literal["synthetic_binary_terminal_reward"] = (
        "synthetic_binary_terminal_reward"
    )

    @model_validator(mode="after")
    def validate_value(self) -> Self:
        if (
            self.lineage.root.split != "train"
            or self.value.valid_n != self.value.planned_n
            or self.value.interval is None
            or self.value.interval.method != "exact_binomial"
        ):
            raise ValueError("critic estimate requires complete sampled training evidence")
        return self


class Shard(Record):
    digest: Digest
    bytes: Annotated[int, Field(ge=1, le=MAX_ARTIFACT_BYTES)]
    rows: Annotated[int, Field(ge=1, le=ROWS_PER_SHARD)]


class Dataset(Record):
    format: Literal["raw", "preference", "critic"]
    partition: Split
    shards: Annotated[tuple[Shard, ...], Field(max_length=128)]
    records: Count

    @model_validator(mode="after")
    def validate_count(self) -> Self:
        if sum(s.rows for s in self.shards) != self.records:
            raise ValueError("JSONL shard counts disagree with dataset size")
        if any(shard.rows != ROWS_PER_SHARD for shard in self.shards[:-1]):
            raise ValueError("only the final JSONL shard may be short")
        return self


class Rejected(Record):
    reason: Rejection
    records: Positive


class ExportManifest(VersionedRecord):
    transformation: Literal["continuum_export_v1"] = "continuum_export_v1"
    source: ExportSource
    datasets: tuple[Dataset, ...]
    policy: EligibilityPolicy | None = None
    rejected_preferences: tuple[Rejected, ...] = ()
    open_state: ArtifactRef | None = None
    access: Literal["local_synthetic_only"] = "local_synthetic_only"
    license: Literal["no_public_redistribution_authorized"] = "no_public_redistribution_authorized"
    limitations: tuple[str, ...]

    @model_validator(mode="after")
    def validate_formats(self) -> Self:
        shapes = tuple((d.format, d.partition) for d in self.datasets)
        if self.source.protocol == "r0_paired_v1":
            if (
                shapes != (("raw", "train"), ("preference", "train"), ("critic", "train"))
                or self.policy is None
                or self.open_state is not None
            ):
                raise ValueError("R0 requires split-bound raw, preference and critic datasets")
        elif (
            (shapes, self.open_state is None) not in (((("raw", "eval"),), True), ((), False))
            or self.policy is not None
            or self.rejected_preferences
        ):
            raise ValueError(
                "validated report exports support diagnostics or open-state evaluation"
            )
        if len({r.reason for r in self.rejected_preferences}) != len(self.rejected_preferences):
            raise ValueError("preference rejection reasons must be unique")
        return self
