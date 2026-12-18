"""Persisted checkpoint, branch, and event records for local execution."""

from typing import Annotated, Literal, Self, cast

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    SerializerFunctionWrapHandler,
    StringConstraints,
    model_serializer,
    model_validator,
)

from ..v2.records import (
    BlobRef,
    ComponentRef,
    Digest,
    Evaluation,
    EvaluatorDescriptor,
    ImplementationRef,
    InvalidReason,
    InvocationId,
    Name,
    Payload,
    PolicySpec,
    V2Record,
)
from .protocols import ComponentSlot

MAX_SESSION_ACTIONS = 1024
MAX_PROBES = 32

ExperimentId = Annotated[str, StringConstraints(pattern=r"^exp_[0-9a-f]{32}$")]
TrajectoryId = Annotated[str, StringConstraints(pattern=r"^trj_[0-9a-f]{32}$")]
AttemptId = Annotated[str, StringConstraints(pattern=r"^att_[0-9a-f]{32}$")]
EventKind = Literal[
    "record_started",
    "proposed",
    "checkpoint",
    "managed_plan",
    "branch_created",
    "restore_succeeded",
    "action_admitted",
    "observation",
    "frozen",
    "outcome",
    "failed",
    "closed",
]
TreatmentVisibility = Literal["controller_visible", "audit_only"]
TurnVisibility = Literal["policy_selected", "controller_visible", "audit_only"]
RemainingActions = Annotated[int, Field(ge=0, le=MAX_SESSION_ACTIONS)]
PositiveActions = Annotated[int, Field(ge=1, le=MAX_SESSION_ACTIONS)]
EventSequence = Annotated[int, Field(ge=1, le=100_000)]
ComponentSet = Annotated[tuple[ComponentRef, ...], Field(min_length=1, max_length=32)]


class _Value(BaseModel):
    model_config = ConfigDict(
        allow_inf_nan=False, extra="forbid", frozen=True, revalidate_instances="always", strict=True
    )


class Lineage(_Value):
    """Execution scope for one root recording or one attempt to run a branch."""

    experiment_id: ExperimentId
    trajectory_id: TrajectoryId
    branch_id: Digest | None
    attempt_id: AttemptId


class RuntimeEvent(V2Record):
    """A sequence-numbered publication in one experiment's authoritative journal."""

    record_kind: Literal["execution-event"] = "execution-event"
    sequence: EventSequence
    previous: Digest | None
    kind: EventKind
    lineage: Lineage
    subject: BlobRef | None = None
    invocation_id: InvocationId | None = None

    @model_validator(mode="after")
    def check_previous(self) -> Self:
        if (self.sequence == 1) != (self.previous is None):
            raise ValueError("only the first event may omit its previous digest")
        return self


class ProbeReading(_Value):
    """A named, domain-defined behavioral observation reduced to a digest."""

    name: Name
    digest: Digest


ProbeSet = Annotated[tuple[ProbeReading, ...], Field(min_length=1, max_length=MAX_PROBES)]


def _require_unique_components(components: ComponentSet) -> None:
    if len({component.component_id for component in components}) != len(components):
        raise ValueError("duplicate component ID")


def _require_unique_probes(probes: ProbeSet) -> None:
    if len({reading.name for reading in probes}) != len(probes):
        raise ValueError("duplicate probe name")


class CheckpointManifest(V2Record):
    """A complete manifest for a quiescent before-action cut."""

    record_kind: Literal["execution-checkpoint"] = "execution-checkpoint"
    lineage: Lineage
    parent_cut: BlobRef | None
    proposal_event: Digest
    proposal_sequence: EventSequence
    proposal: BlobRef
    history_head: BlobRef | None
    components: ComponentSet
    policy: PolicySpec
    evaluator: EvaluatorDescriptor
    domain: ImplementationRef
    remaining_actions: RemainingActions
    probes: ProbeSet

    @model_validator(mode="after")
    def complete_cut(self) -> Self:
        _require_unique_components(self.components)
        _require_unique_probes(self.probes)
        if self.lineage.branch_id is not None and self.parent_cut is None:
            raise ValueError("branch checkpoints require their source cut")
        if self.remaining_actions == 0:
            raise ValueError("a before-action cut requires a remaining action")
        return self


class Intervention(_Value):
    """The prespecified replacement or control and its policy-visible disclosure."""

    kind: Literal["original", "alternative", "open", "no_op"]
    payload: Payload | None = None
    visibility: TreatmentVisibility = "controller_visible"

    @model_validator(mode="after")
    def alternative_payload(self) -> Self:
        if (self.kind == "alternative") != (self.payload is not None):
            raise ValueError("only an alternative requires an intervention payload")
        if self.payload is not None and self.payload.kind != "action":
            raise ValueError("the intervention payload must contain an action")
        return self


class ActionHorizon(_Value):
    """The action budget declared for a branch at a particular source cut."""

    declared_limit: PositiveActions | None
    source_remaining_actions: PositiveActions
    effective_actions: PositiveActions

    @model_validator(mode="after")
    def consistent_budget(self) -> Self:
        available = self.source_remaining_actions
        if self.declared_limit is not None:
            available = min(available, self.declared_limit)
        if self.effective_actions != available:
            raise ValueError("effective action horizon differs from the declared limit and cut")
        return self


class BranchSpec(V2Record):
    """The immutable plan whose content identity is the branch ID."""

    record_kind: Literal["execution-branch"] = "execution-branch"
    experiment_id: ExperimentId
    parent_cut: BlobRef
    intervention: Intervention
    policy: ImplementationRef
    evaluator: ImplementationRef
    replicate: Annotated[int, Field(ge=0, le=(2**31 - 1))] = 0
    action_limit: PositiveActions | None = None

    @model_serializer(mode="wrap")
    def _serialize_limit(self, serializer: SerializerFunctionWrapHandler) -> dict[str, object]:
        value = cast(dict[str, object], serializer(self))
        if self.action_limit is None:
            value.pop("action_limit", None)
        return value

    def action_budget(self, available: int) -> int:
        return available if self.action_limit is None else min(available, self.action_limit)

    def action_horizon(self, source_remaining_actions: int) -> ActionHorizon:
        """Resolve this plan's declared limit against its source checkpoint."""
        return ActionHorizon(
            declared_limit=self.action_limit,
            source_remaining_actions=source_remaining_actions,
            effective_actions=self.action_budget(source_remaining_actions),
        )


class AttemptStart(V2Record):
    """The initial policy, evaluator, domain and budget of a recording."""

    record_kind: Literal["execution-start"] = "execution-start"
    domain: ImplementationRef
    policy: PolicySpec
    evaluator: EvaluatorDescriptor
    remaining_actions: Annotated[int, Field(ge=1, le=MAX_SESSION_ACTIONS)]
    slots: Annotated[tuple[ComponentSlot, ...], Field(min_length=1, max_length=32)]

    @model_validator(mode="after")
    def unique_slots(self) -> Self:
        names = {slot.component_id for slot in self.slots}
        policy_slot = self.policy.capabilities.context_component_id
        if len(names) != len(self.slots) or policy_slot in names:
            raise ValueError("attempt component and policy slots must be unique")
        if len(names) + int(policy_slot is not None) > 32:
            raise ValueError("attempt exceeds its component bound")
        return self


class Turn(V2Record):
    """A committed action/observation pair linking back to its immutable prefix."""

    record_kind: Literal["execution-turn"] = "execution-turn"
    lineage: Lineage
    previous: BlobRef | None
    action: BlobRef
    observation: BlobRef
    visibility: TurnVisibility


class RestoreReceipt(V2Record):
    """Verified component and independent probe evidence from a restore."""

    record_kind: Literal["execution-restore"] = "execution-restore"
    cut: BlobRef
    components: ComponentSet
    probes: ProbeSet

    @model_validator(mode="after")
    def complete_receipt(self) -> Self:
        _require_unique_components(self.components)
        _require_unique_probes(self.probes)
        return self


class FrozenState(V2Record):
    """The content-addressed state and history made available for evaluation."""

    record_kind: Literal["execution-frozen-state"] = "execution-frozen-state"
    components: ComponentSet
    history_head: BlobRef | None

    @model_validator(mode="after")
    def complete_state(self) -> Self:
        _require_unique_components(self.components)
        return self


class Outcome(V2Record):
    """A durable evaluation or typed invalidity for one execution attempt."""

    record_kind: Literal["execution-outcome"] = "execution-outcome"
    lineage: Lineage
    parent_cut: BlobRef | None
    history_head: BlobRef | None
    evaluation: Evaluation
    remaining_actions: RemainingActions
    restore_receipt: BlobRef | None = None


class Failure(V2Record):
    """Typed operational failure evidence for an execution event."""

    record_kind: Literal["execution-failure"] = "execution-failure"
    reason: InvalidReason
