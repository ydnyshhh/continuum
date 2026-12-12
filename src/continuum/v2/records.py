"""Domain-independent records for actions, observations, components and scoring."""

from enum import StrEnum
from typing import Annotated, Literal, Self

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    StringConstraints,
    field_validator,
    model_validator,
)

from ..core.errors import CapabilityError, ConsistencyError
from ._json import MAX_PAYLOAD_BYTES, read_canonical_object

Name = Annotated[str, StringConstraints(pattern=r"^[a-z][a-z0-9_-]{0,63}$")]
Digest = Annotated[str, StringConstraints(pattern=r"^sha256:[0-9a-f]{64}$")]
InvocationId = Annotated[str, StringConstraints(pattern=r"^inv_[0-9a-f]{32}$")]
PayloadKind = Literal["action", "observation", "component"]
ActionOrigin = Literal["policy_selected", "forced_original", "forced_alternative", "forced_noop"]
ObservationStatus = Literal["ok", "rejected", "error"]
Direction = Literal["maximize", "minimize"]


class _Value(BaseModel):
    model_config = ConfigDict(
        allow_inf_nan=False, extra="forbid", frozen=True, revalidate_instances="always", strict=True
    )


class DomainPayload(_Value):
    """Base for an explicitly registered action, observation or component schema."""


class V2Record(_Value):
    """Common wire version of the top-level v2 contracts."""

    schema_version: Literal[2] = 2

    @field_validator("schema_version", mode="before")
    @classmethod
    def integer_schema_version(cls, value: object) -> object:
        if type(value) is not int:
            raise ValueError("schema_version must be an integer")
        return value


class SchemaRef(_Value):
    """A named domain schema version inside a caller-controlled namespace."""

    namespace: Annotated[
        str, StringConstraints(max_length=128, pattern=r"^[a-z][a-z0-9-]*(\.[a-z][a-z0-9-]*)+$")
    ]
    name: Name
    version: Annotated[int, Field(ge=1, le=(2**31 - 1))]

    @field_validator("version", mode="before")
    @classmethod
    def integer_version(cls, value: object) -> object:
        if type(value) is not int:
            raise ValueError("version must be an integer")
        return value


class Payload(_Value):
    """An immutable canonical JSON object. Resolve its schema through a registry before use."""

    kind: PayloadKind
    schema_ref: SchemaRef
    json_text: Annotated[str, StringConstraints(min_length=2, max_length=MAX_PAYLOAD_BYTES)]

    @field_validator("json_text")
    @classmethod
    def bounded_canonical_object(cls, value: str) -> str:
        read_canonical_object(value.encode("utf-8"), max_bytes=MAX_PAYLOAD_BYTES)
        return value


class ActionEnvelope(V2Record):
    """A typed proposed or forced action bound to one invocation."""

    record_kind: Literal["action"] = "action"
    invocation_id: InvocationId
    origin: ActionOrigin
    payload: Payload

    @model_validator(mode="after")
    def action_payload(self) -> Self:
        if self.payload.kind != "action":
            raise ValueError("action envelope requires an action payload")
        return self


class ObservationEnvelope(V2Record):
    """A typed tool observation paired to its invocation by ID."""

    record_kind: Literal["observation"] = "observation"
    invocation_id: InvocationId
    status: ObservationStatus
    payload: Payload

    @model_validator(mode="after")
    def observation_payload(self) -> Self:
        if self.payload.kind != "observation":
            raise ValueError("observation envelope requires an observation payload")
        return self


def require_observation_for(action: ActionEnvelope, observation: ObservationEnvelope) -> None:
    """Check that the declared observation belongs to this action invocation."""
    parsed_action = ActionEnvelope.model_validate(action)
    parsed_observation = ObservationEnvelope.model_validate(observation)
    if parsed_action.invocation_id != parsed_observation.invocation_id:
        raise ConsistencyError("action and observation invocation IDs differ")


class BlobRef(_Value):
    """Digest and declared byte length of opaque immutable content."""

    digest: Digest
    size: Annotated[int, Field(ge=0, le=(2**63 - 1))]


class ComponentRef(V2Record):
    """A named component bound to a schema, stored bytes and backend identity."""

    record_kind: Literal["component"] = "component"
    component_id: Name
    schema_ref: SchemaRef
    artifact: BlobRef
    backend_fingerprint: Digest


class ImplementationRef(_Value):
    """Versioned implementation and resolved configuration identity."""

    implementation: SchemaRef
    configuration_digest: Digest


class PolicyCapability(_Value):
    """An affirmative declaration of checkpoint and instance-reuse semantics."""

    checkpoint: Literal["stateless", "checkpointed", "unsupported"]
    context_component_id: Name | None = None
    context_schema: SchemaRef | None = None
    context_backend_fingerprint: Digest | None = None
    allow_instance_reuse: bool = False

    @model_validator(mode="after")
    def checkpoint_declaration(self) -> Self:
        context = (self.context_component_id, self.context_schema, self.context_backend_fingerprint)
        if self.checkpoint == "checkpointed":
            if any(item is None for item in context):
                raise ValueError(
                    "checkpointed policy requires a context slot, schema and fingerprint"
                )
        elif any(item is not None for item in context):
            raise ValueError("context declaration requires checkpointed policy")
        if self.allow_instance_reuse and self.checkpoint != "stateless":
            raise ValueError("policy instance reuse requires explicit statelessness")
        return self


class PolicySpec(V2Record):
    """The identity and checkpoint capabilities of the declared continuation policy."""

    record_kind: Literal["policy"] = "policy"
    identity: ImplementationRef
    capabilities: PolicyCapability


def require_policy_checkpoint(
    policy: PolicySpec | None, *, context: ComponentRef | None = None, sharing: bool = False
) -> None:
    """Refuse absent or incompatible policy checkpoint declarations before use."""
    if policy is None:
        raise CapabilityError("policy checkpoint capability is undeclared")
    declared = PolicySpec.model_validate(policy).capabilities
    if declared.checkpoint == "unsupported":
        raise CapabilityError("policy declares checkpointing unsupported")
    if sharing and not declared.allow_instance_reuse:
        raise CapabilityError("policy does not allow sharing a continuation instance")
    if declared.checkpoint == "stateless":
        if context is not None:
            raise CapabilityError("stateless policy does not accept checkpoint context")
        return
    if context is None:
        raise CapabilityError("checkpointed policy requires a context component")
    parsed_context = ComponentRef.model_validate(context)
    if parsed_context.component_id != declared.context_component_id:
        raise CapabilityError("policy context component ID is incompatible")
    if parsed_context.schema_ref != declared.context_schema:
        raise CapabilityError("policy context schema is incompatible")
    if parsed_context.backend_fingerprint != declared.context_backend_fingerprint:
        raise CapabilityError("policy context backend fingerprint is incompatible")


class _Measure(_Value):
    name: Name
    unit: Annotated[str, StringConstraints(min_length=1, max_length=32)]
    direction: Direction


class ScalarDescriptor(_Measure):
    """Meaning and inclusive finite bounds of the primary score."""

    lower: float
    upper: float

    @model_validator(mode="after")
    def ordered_bounds(self) -> Self:
        if self.lower > self.upper:
            raise ValueError("scalar lower bound must not exceed its upper bound")
        return self


class MetricDescriptor(_Measure):
    """Meaning, presence requirement and optional inclusive bounds of a named metric."""

    lower: float | None = None
    upper: float | None = None
    required: bool = False

    @model_validator(mode="after")
    def ordered_bounds(self) -> Self:
        if self.lower is not None and self.upper is not None and self.lower > self.upper:
            raise ValueError("metric lower bound must not exceed its upper bound")
        return self


class EvaluatorDescriptor(_Value):
    """The evaluator identity and its declared primary and secondary measures."""

    identity: ImplementationRef
    scalar: ScalarDescriptor
    metrics: Annotated[tuple[MetricDescriptor, ...], Field(max_length=32)] = ()

    @model_validator(mode="after")
    def unique_names(self) -> Self:
        names = {self.scalar.name, *(item.name for item in self.metrics)}
        if len(names) != 1 + len(self.metrics):
            raise ValueError("evaluator measure names must be unique")
        return self


class MetricValue(_Value):
    """A finite reading for one declared metric."""

    name: Name
    value: float


class Scored(_Value):
    """A task result eligible for validation under a specific evaluator descriptor."""

    kind: Literal["scored"] = "scored"
    scalar: float
    metrics: Annotated[tuple[MetricValue, ...], Field(max_length=32)] = ()
    success: bool | None = None


class InvalidReason(StrEnum):
    """Typed reasons for an evaluation with no task score."""

    INVALID_ARTIFACT = "invalid_artifact"
    INCOMPATIBLE_STATE = "incompatible_state"
    UNSUPPORTED_CAPABILITY = "unsupported_capability"
    EXECUTION_ERROR = "execution_error"
    EVALUATOR_ERROR = "evaluator_error"
    CANCELLED = "cancelled"


class Invalid(_Value):
    """An invalid evaluation with no scalar, metric or success fields."""

    kind: Literal["invalid"] = "invalid"
    reason: InvalidReason
    detail: Annotated[str, StringConstraints(min_length=1, max_length=512)] | None = None


type EvaluationResult = Annotated[Scored | Invalid, Field(discriminator="kind")]


class Evaluation(V2Record):
    """An evaluator-bound score or typed invalid reason for a frozen terminal reference."""

    record_kind: Literal["evaluation"] = "evaluation"
    evaluator: EvaluatorDescriptor
    terminal: ComponentRef | None
    result: EvaluationResult

    @model_validator(mode="after")
    def validate_score(self) -> Self:
        if isinstance(self.result, Invalid):
            return self
        if self.terminal is None:
            raise ValueError("scored evaluation requires a terminal component")
        if not self.evaluator.scalar.lower <= self.result.scalar <= self.evaluator.scalar.upper:
            raise ValueError("scalar is outside the evaluator bounds")
        definitions = {metric.name: metric for metric in self.evaluator.metrics}
        readings: set[str] = set()
        for reading in self.result.metrics:
            if reading.name in readings:
                raise ValueError(f"duplicate metric reading: {reading.name}")
            readings.add(reading.name)
            if (definition := definitions.get(reading.name)) is None:
                raise ValueError(f"metric is not declared: {reading.name}")
            if (definition.lower is not None and reading.value < definition.lower) or (
                definition.upper is not None and reading.value > definition.upper
            ):
                raise ValueError(f"metric is outside the evaluator bounds: {reading.name}")
        if any(metric.required and metric.name not in readings for metric in definitions.values()):
            raise ValueError("a required metric reading is missing")
        return self
