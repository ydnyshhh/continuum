"""Bounded records for the registered-tool provider profile."""

from typing import Annotated, Literal, Self, cast

from pydantic import (
    BaseModel,
    Field,
    SerializerFunctionWrapHandler,
    StringConstraints,
    field_validator,
    model_serializer,
    model_validator,
)

from ..core.canonical import json_bytes
from ..execution import MAX_SESSION_ACTIONS, Lineage
from ..inference import TokenUsage
from ..v2 import DomainPayload, ImplementationRef, Payload, bytes_identity
from ..v2._json import check_size, read_canonical_object
from ..v2.records import Digest, InvocationId, V2Record

MAX_REQUEST_BYTES = 128 * 1024
MAX_ARGUMENT_BYTES = 16 * 1024
MAX_HISTORY_TURNS = 64
ProviderID = Annotated[str, StringConstraints(pattern=r"^[A-Za-z0-9_.:-]{1,200}$")]
ProviderModel = Annotated[str, StringConstraints(pattern=r"^[A-Za-z0-9_./:-]{1,200}$")]
ToolName = Annotated[str, StringConstraints(pattern=r"^[A-Za-z0-9_-]{1,64}$")]
ProviderText = Annotated[str, StringConstraints(max_length=16_384)]
CompletionLimit = Annotated[int, Field(ge=1, le=65_536)]
ProviderTokenCount = Annotated[int, Field(ge=0, le=10_000_000)]
ProviderWireProfile = Literal["prime-chat-v1"]
ProviderStatus = Literal[
    "admitted", "complete", "missing", "unknown", "not_dispatched", "over_budget"
]
PrimeErrorCode = Literal[
    "invalid_request_error",
    "invalid_request",
    "unsupported_parameter",
    "invalid_value",
    "insufficient_funds",
    "rate_limit_exceeded",
    "server_error",
    "service_unavailable",
]
PrimeErrorParameter = Literal[
    "model",
    "messages",
    "tools",
    "tool_choice",
    "max_tokens",
    "max_completion_tokens",
    "reasoning_effort",
    "reasoning_content",
    "stream",
    "usage",
    "temperature",
    "top_p",
]


class PrimeHTTPErrorEvidence(DomainPayload):
    """Bounded diagnostics from a non-success response with uncertain usage."""

    code: PrimeErrorCode | None = None
    parameter: PrimeErrorParameter | None = None
    body_limit_exceeded: bool = False


def _omit_absent(
    value: BaseModel, handler: SerializerFunctionWrapHandler, *fields: str
) -> dict[str, object]:
    serialized = cast(dict[str, object], handler(value))
    for field in fields:
        if serialized.get(field) is None:
            serialized.pop(field, None)
    return serialized


class ToolSelection(DomainPayload):
    """An assistant tool call whose arguments retain their original provider spelling."""

    call_id: ProviderID
    name: ToolName
    arguments: Annotated[str, StringConstraints(min_length=2, max_length=MAX_ARGUMENT_BYTES)]
    assistant_text: ProviderText | None = None
    reasoning_content: ProviderText | None = Field(default=None, repr=False)

    @field_validator("arguments")
    @classmethod
    def bound_arguments(cls, value: str) -> str:
        check_size(value.encode("utf-8"), MAX_ARGUMENT_BYTES)
        return value

    @field_validator("reasoning_content")
    @classmethod
    def bound_continuation(cls, value: str | None) -> str | None:
        if value is not None:
            check_size(value.encode("utf-8"), MAX_ARGUMENT_BYTES)
        return value

    @model_serializer(mode="wrap")
    def preserve_legacy_wire(self, handler: SerializerFunctionWrapHandler) -> dict[str, object]:
        return _omit_absent(self, handler, "reasoning_content")


class ProviderMetering(DomainPayload):
    """Supplementary receipt fields; cache and reasoning counts are subsets of totals."""

    raw_response_digest: Digest
    raw_usage_digest: Digest | None
    finish_reason: ProviderID | None
    cached_input_tokens: ProviderTokenCount | None = None
    cache_write_input_tokens: ProviderTokenCount | None = None
    reasoning_output_tokens: ProviderTokenCount | None = None
    reported_cost_microusd: Annotated[int, Field(ge=0, le=2**63 - 1)] | None = None
    response_revision: ProviderID | None = None
    unknown_reason: (
        Literal[
            "missing_usage", "partial_usage", "cache_detail_unavailable", "unverified_cost_format"
        ]
        | None
    ) = None

    def check_subsets(self, usage: TokenUsage | None) -> None:
        inputs = usage.prompt_tokens if usage is not None else None
        outputs = usage.completion_tokens if usage is not None else None
        if self.cached_input_tokens is not None or self.cache_write_input_tokens is not None:
            if (
                inputs is None
                or (self.cached_input_tokens or 0) + (self.cache_write_input_tokens or 0) > inputs
            ):
                raise ValueError("provider cache categories exceed observed prompt tokens")
        if self.reasoning_output_tokens is not None and (
            outputs is None or self.reasoning_output_tokens > outputs
        ):
            raise ValueError("provider reasoning tokens exceed observed output tokens")


class ProviderCompletion(DomainPayload):
    response_id: ProviderID
    model: ProviderModel
    selection: ToolSelection
    action: Payload
    usage: TokenUsage | None = None
    metering: ProviderMetering | None = None

    @model_validator(mode="after")
    def require_action(self) -> Self:
        if self.action.kind != "action":
            raise ValueError("provider completion must bind a typed action")
        if self.metering is not None:
            self.metering.check_subsets(self.usage)
        return self

    @model_serializer(mode="wrap")
    def preserve_legacy_wire(self, handler: SerializerFunctionWrapHandler) -> dict[str, object]:
        return _omit_absent(self, handler, "metering")


class ProviderReportedUsage(DomainPayload):
    """Validated metadata from a reply that could not propose an action."""

    response_id: ProviderID
    model: ProviderModel
    usage: TokenUsage
    metering: ProviderMetering | None = None

    @model_validator(mode="after")
    def require_subsets(self) -> Self:
        if self.metering is not None:
            self.metering.check_subsets(self.usage)
        return self

    @model_serializer(mode="wrap")
    def preserve_legacy_wire(self, handler: SerializerFunctionWrapHandler) -> dict[str, object]:
        return _omit_absent(self, handler, "metering")


class ProviderActionRejected(ValueError):
    def __init__(self, report: ProviderReportedUsage) -> None:
        super().__init__("provider reply has usage but no accepted tool selection")
        self.report = report


class ProviderRequest(V2Record):
    """Immutable provider wire and its separate control-plane provenance."""

    record_kind: Literal["structured-provider-request"] = "structured-provider-request"
    lineage: Lineage
    policy: ImplementationRef
    context_digest: Digest
    remaining_actions: Annotated[int, Field(ge=1, le=MAX_SESSION_ACTIONS)]
    model: ProviderModel
    max_completion_tokens: CompletionLimit
    wire_json: Annotated[str, StringConstraints(max_length=MAX_REQUEST_BYTES)] = Field(repr=False)
    wire_profile: ProviderWireProfile | None = None

    @model_validator(mode="after")
    def check_wire(self) -> Self:
        wire = read_canonical_object(self.wire, max_bytes=MAX_REQUEST_BYTES)
        limit_field = (
            "max_tokens" if self.wire_profile == "prime-chat-v1" else "max_completion_tokens"
        )
        if (
            wire.get("model") != self.model
            or type(wire.get(limit_field)) is not int
            or wire.get(limit_field) != self.max_completion_tokens
            or (self.wire_profile == "prime-chat-v1" and "max_completion_tokens" in wire)
        ):
            raise ValueError("provider wire does not match its model or completion limit")
        return self

    @model_serializer(mode="wrap")
    def preserve_legacy_wire(self, handler: SerializerFunctionWrapHandler) -> dict[str, object]:
        return _omit_absent(self, handler, "wire_profile")

    @property
    def wire(self) -> bytes:
        return self.wire_json.encode("utf-8")

    @property
    def operation(self) -> str:
        """Fence reuse to one attempt and one admitted decision boundary."""
        return bytes_identity(
            json_bytes(
                [self.lineage.model_dump(mode="json"), self.context_digest, self.remaining_actions]
            )
        )


class ProviderReceipt(V2Record):
    """Durable dispatch evidence with conservative unknown exposure."""

    record_kind: Literal["structured-provider-receipt"] = "structured-provider-receipt"
    client_request_id: ProviderID
    provider_request_id: ProviderID | None = None
    transport: ImplementationRef
    request: ProviderRequest
    operation: Digest
    wire_digest: Digest
    status: ProviderStatus = "admitted"
    token_reservation: Annotated[int, Field(ge=1, le=10_000_000)]
    completion: ProviderCompletion | None = None
    rejected_usage: ProviderReportedUsage | None = None
    monetary_coverage: Literal["not_observed"] = "not_observed"
    transport_elapsed_ns: Annotated[int, Field(ge=0, le=2**63 - 1)] | None = None
    http_status: Annotated[int, Field(ge=100, le=599)] | None = None
    http_error: PrimeHTTPErrorEvidence | None = None

    @model_validator(mode="after")
    def check_evidence(self) -> Self:
        if self.http_status is not None and self.transport_elapsed_ns is None:
            raise ValueError("provider HTTP status lacks transport timing evidence")
        if self.http_error is not None and (
            self.status != "unknown" or self.http_status in (None, 200)
        ):
            raise ValueError("provider HTTP error lacks a non-success status and unknown usage")
        if self.transport_elapsed_ns is not None and (
            self.request.wire_profile is None or self.status == "admitted"
        ):
            raise ValueError("unexpected provider transport observation")
        if self.operation != self.request.operation or self.wire_digest != bytes_identity(
            self.request.wire
        ):
            raise ValueError("provider receipt operation or wire binding differs")
        if (
            self.completion is not None
            and self.status not in ("complete", "missing", "over_budget")
        ) or (self.status in ("complete", "missing") and self.completion is None):
            raise ValueError("provider receipt status and completion disagree")
        if self.rejected_usage is not None and (
            self.completion is not None
            or self.status not in ("unknown", "over_budget")
            or self.rejected_usage.model != self.request.model
        ):
            raise ValueError("provider receipt has inconsistent rejected usage")
        if self.status == "over_budget" and self.completion is None and self.rejected_usage is None:
            raise ValueError("provider overage lacks reported usage")
        if self.completion is not None:
            if self.completion.model != self.request.model:
                raise ValueError("provider receipt reports an unexpected model")
            if self.request.wire_profile is None and (
                self.completion.metering is not None
                or self.completion.selection.reasoning_content is not None
            ):
                raise ValueError("legacy provider receipt includes newer dialect evidence")
            usage = self.completion.usage
            if self.status != "over_budget" and (self.status == "complete") != (
                usage is not None and usage.complete
            ):
                raise ValueError("provider receipt status and usage completeness disagree")
        return self

    @model_serializer(mode="wrap")
    def preserve_legacy_wire(self, handler: SerializerFunctionWrapHandler) -> dict[str, object]:
        return _omit_absent(self, handler, "transport_elapsed_ns", "http_status", "http_error")

    @property
    def token_exposure(self) -> int:
        if self.completion is not None:
            usage = self.completion.usage
        else:
            usage = self.rejected_usage.usage if self.rejected_usage is not None else None
        if self.status == "complete" and usage is not None and usage.total_tokens is not None:
            return usage.total_tokens
        if self.status in ("missing", "unknown", "over_budget") and usage is not None:
            return max(
                self.token_reservation,
                usage.total_tokens or 0,
                (usage.prompt_tokens or 0) + (usage.completion_tokens or 0),
            )
        return 0 if self.status == "not_dispatched" else self.token_reservation


class ProviderAcceptance(V2Record):
    """Join a settled provider request to one observed runtime invocation."""

    record_kind: Literal["structured-provider-acceptance"] = "structured-provider-acceptance"
    invocation_id: InvocationId
    lineage: Lineage
    operation: Digest
    client_request_id: ProviderID
    receipt_digest: Digest
    action_digest: Digest
    observation_digest: Digest
