"""A registered-tool continuation policy that restores declared public context."""

from collections.abc import Callable
from dataclasses import dataclass
from typing import Annotated, Literal, Protocol, Self

from pydantic import BaseModel, ConfigDict, Field, StringConstraints, model_validator

from ..core.errors import ArtifactIntegrityError, CapabilityError, ConfigError
from ..execution import Deadline, Lineage, PolicyView, VisibleTurn
from ..inference import MAX_WIRE_BYTES, TokenUsage, TransportReply
from ..v2 import (
    ActionEnvelope,
    CodecRegistry,
    DomainPayload,
    ImplementationRef,
    ObservationEnvelope,
    Payload,
    PayloadCodec,
    PolicyCapability,
    PolicySpec,
    SchemaRef,
    bytes_identity,
    decode_record,
    encode_record,
    record_identity,
    require_observation_for,
)
from ..v2._json import check_size, read_canonical_object, read_json_object, write_canonical_object
from ..v2.records import Digest, V2Record
from ._structured_gateway import MockToolTransport, StructuredProviderGateway, StructuredTransport
from ._structured_records import (
    MAX_ARGUMENT_BYTES,
    MAX_HISTORY_TURNS,
    MAX_REQUEST_BYTES,
    CompletionLimit,
    ProviderActionRejected,
    ProviderCompletion,
    ProviderID,
    ProviderModel,
    ProviderReceipt,
    ProviderReportedUsage,
    ProviderRequest,
    ProviderText,
    ProviderWireProfile,
    ToolName,
    ToolSelection,
)

_MAX_CONTEXT_BYTES = 256 * 1024
_MAX_TOOLS = 32
_IMPLEMENTATION = SchemaRef(namespace="continuum.provider", name="registered-tools", version=1)
_CONTEXT = SchemaRef(namespace="continuum.provider", name="public-context", version=1)
_DIALECT_IMPLEMENTATION = SchemaRef(
    namespace="continuum.provider", name="registered-tools", version=2
)
_DIALECT_CONTEXT = SchemaRef(
    namespace="continuum.provider", name="accepted-provider-context", version=1
)
_CONTEXT_SLOT = "agent_context"

__all__ = [
    "MockToolTransport",
    "ProviderReceipt",
    "ProviderRequest",
    "StructuredProviderFactory",
    "StructuredProviderGateway",
    "StructuredProviderPolicy",
    "StructuredTransport",
    "StructuredWireDialect",
    "ToolRegistry",
    "TransportReply",
]


class StructuredWireDialect(Protocol):
    """Serialize accepted tool history for one registered model and response contract."""

    @property
    def model(self) -> str: ...

    @property
    def wire_profile(self) -> ProviderWireProfile: ...

    @property
    def identity(self) -> ImplementationRef: ...

    def wire(
        self,
        messages: list[dict[str, object]],
        tools: list[dict[str, object]],
        max_output_tokens: int,
    ) -> str: ...

    def decode(
        self, data: bytes, resolve: Callable[[ToolSelection], Payload]
    ) -> ProviderCompletion: ...


@dataclass(frozen=True, slots=True)
class _Tool:
    name: str
    schema: SchemaRef
    declaration: str
    decode: Callable[[str], Payload]


class _Registration(DomainPayload):
    name: ToolName
    description: Annotated[str, StringConstraints(max_length=1024)]


class ToolRegistry:
    """Map provider tool names to explicitly registered v2 action codecs."""

    def __init__(self, codecs: CodecRegistry) -> None:
        self._codecs = codecs
        self._tools: dict[str, _Tool] = {}

    def register[T: DomainPayload](
        self, name: str, codec: PayloadCodec[T], *, description: str = ""
    ) -> None:
        registration = _Registration(name=name, description=description)
        if not self._codecs.owns(codec):
            raise ConfigError("provider tool codec is not registered in this registry")
        if len(self._tools) >= _MAX_TOOLS or name in self._tools:
            raise ConfigError("provider tool registration is duplicate or exceeds its bounds")
        if codec.kind != "action" or any(
            tool.schema == codec.schema for tool in self._tools.values()
        ):
            raise ConfigError("a provider tool requires a distinct action codec")
        declaration = write_canonical_object(
            {
                "type": "function",
                "function": {
                    "name": registration.name,
                    "description": registration.description,
                    "parameters": codec.model.model_json_schema(mode="validation"),
                },
            },
            max_bytes=MAX_ARGUMENT_BYTES,
        ).decode("utf-8")

        def decode(arguments: str) -> Payload:
            data = arguments.encode("utf-8")
            # Validate duplicate keys and numeric constants before the pinned codec reads JSON.
            read_json_object(data, max_bytes=MAX_ARGUMENT_BYTES)
            return self._codecs.pack(codec, codec.model.model_validate_json(data, strict=True))

        self._tools[name] = _Tool(registration.name, codec.schema, declaration, decode)

    def snapshot(self) -> tuple[_Tool, ...]:
        """Return stable tool bindings in provider wire order."""
        if not self._tools:
            raise ConfigError("a provider policy needs at least one registered tool")
        return tuple(self._tools[name] for name in sorted(self._tools))


class _WireObject(BaseModel):
    model_config = ConfigDict(strict=True, extra="ignore")


class _WireFunction(_WireObject):
    name: ToolName
    arguments: Annotated[str, StringConstraints(min_length=2, max_length=MAX_ARGUMENT_BYTES)]


class _WireCall(_WireObject):
    id: ProviderID
    type: Literal["function"]
    function: _WireFunction


class _WireMessage(_WireObject):
    role: Literal["assistant"]
    content: ProviderText | None = None
    tool_calls: Annotated[list[_WireCall], Field(min_length=1, max_length=1)]


class _WireChoice(_WireObject):
    index: Literal[0]
    finish_reason: Literal["tool_calls"]
    message: _WireMessage


class _WireUsage(_WireObject):
    prompt_tokens: int | None = None
    completion_tokens: int | None = None
    total_tokens: int | None = None


class _WireReport(_WireObject):
    id: ProviderID
    model: ProviderModel
    usage: _WireUsage | None = None


class _WireResponse(_WireReport):
    choices: Annotated[list[_WireChoice], Field(min_length=1, max_length=1)]


class _Settings(DomainPayload):
    model: ProviderModel
    instruction: Annotated[str, StringConstraints(min_length=1, max_length=16_384)]
    max_completion_tokens: CompletionLimit


class _ReceiptRef(DomainPayload):
    operation: Digest
    client_request_id: ProviderID
    digest: Digest


class _Turn(DomainPayload):
    action: ActionEnvelope | None
    observation: ObservationEnvelope
    selection: ToolSelection | None = None
    receipt: _ReceiptRef | None = None

    @model_validator(mode="after")
    def check_pair(self) -> Self:
        if self.action is not None:
            require_observation_for(self.action, self.observation)
        picked = self.action is not None and self.action.origin == "policy_selected"
        if picked != (self.selection is not None) or picked != (self.receipt is not None):
            raise ValueError("accepted provider turns require exact selection provenance")
        return self


class _Context(V2Record):
    record_kind: Literal["structured-provider-context"] = "structured-provider-context"
    policy_digest: Digest
    model: ProviderModel
    instruction: Annotated[str, StringConstraints(min_length=1, max_length=16_384)]
    turns: Annotated[tuple[_Turn, ...], Field(max_length=MAX_HISTORY_TURNS)] = ()


def _object(data: str, limit: int) -> dict[str, object]:
    return read_canonical_object(data.encode("utf-8"), max_bytes=limit)


def _text(value: object) -> str:
    return write_canonical_object(value, max_bytes=MAX_REQUEST_BYTES).decode("utf-8")


def _encode_context(context: _Context) -> bytes:
    encoded = encode_record(context)
    check_size(encoded, _MAX_CONTEXT_BYTES)
    return encoded


def _selection(tools: dict[str, _Tool], selection: ToolSelection) -> Payload:
    tool = tools.get(selection.name)
    if tool is None:
        raise ArtifactIntegrityError("provider selected an unregistered tool")
    return tool.decode(selection.arguments)


def _message_observation(observation: ObservationEnvelope) -> dict[str, object]:
    return {
        "status": observation.status,
        "schema": observation.payload.schema_ref.model_dump(mode="json"),
        "payload": _object(observation.payload.json_text, MAX_REQUEST_BYTES),
    }


def _messages(context: _Context, *, disclose_origin: bool) -> list[dict[str, object]]:
    messages: list[dict[str, object]] = [{"role": "user", "content": context.instruction}]
    for turn in context.turns:
        observed = _message_observation(turn.observation)
        if turn.selection is not None:
            selection = turn.selection
            assistant: dict[str, object] = {
                "role": "assistant",
                "content": selection.assistant_text,
                "tool_calls": [
                    {
                        "id": selection.call_id,
                        "type": "function",
                        "function": {"name": selection.name, "arguments": selection.arguments},
                    }
                ],
            }
            if selection.reasoning_content is not None:
                assistant["reasoning_content"] = selection.reasoning_content
            messages.append(assistant)
            messages.append(
                {"role": "tool", "tool_call_id": selection.call_id, "content": _text(observed)}
            )
        elif turn.action is None:
            messages.append({"role": "user", "content": _text({"observation": observed})})
        else:
            messages.append(
                {
                    "role": "user",
                    "content": _text(
                        {
                            "controller_intervention": turn.action.origin
                            if disclose_origin
                            else "forced",
                            "action": {
                                "schema": turn.action.payload.schema_ref.model_dump(mode="json"),
                                "arguments": _object(
                                    turn.action.payload.json_text, MAX_REQUEST_BYTES
                                ),
                            },
                            "observation": observed,
                        }
                    ),
                }
            )
    return messages


def _wire(
    settings: _Settings,
    tools: dict[str, _Tool],
    context: _Context,
    dialect: StructuredWireDialect | None,
) -> str:
    messages = _messages(context, disclose_origin=dialect is None)
    declarations = [_object(tool.declaration, MAX_ARGUMENT_BYTES) for tool in tools.values()]
    if dialect is not None:
        return dialect.wire(messages, declarations, settings.max_completion_tokens)
    return _text(
        {
            "model": settings.model,
            "max_completion_tokens": settings.max_completion_tokens,
            "messages": messages,
            "tools": declarations,
            "tool_choice": "required",
            "n": 1,
            "parallel_tool_calls": False,
        }
    )


class StructuredProviderFactory:
    """Open a fresh policy from the accepted public prefix and exact adapter settings."""

    def __init__(
        self,
        gateway: StructuredProviderGateway,
        tools: ToolRegistry,
        *,
        model: str,
        instruction: str,
        max_completion_tokens: int = 100,
        cancelled: Callable[[], bool] | None = None,
        dialect: StructuredWireDialect | None = None,
    ) -> None:
        self._gateway = gateway
        self._settings = _Settings(
            model=model, instruction=instruction, max_completion_tokens=max_completion_tokens
        )
        self._tools = {tool.name: tool for tool in tools.snapshot()}
        self._cancelled = cancelled
        self._dialect = dialect
        self._dialect_identity = dialect.identity if dialect is not None else None
        self._transport = ImplementationRef.model_validate(gateway.transport.identity)
        if dialect is not None and dialect.model != model:
            raise ConfigError("provider dialect model differs from the registered policy")
        implementation = _IMPLEMENTATION if dialect is None else _DIALECT_IMPLEMENTATION
        context_schema = _CONTEXT if dialect is None else _DIALECT_CONTEXT
        configuration: dict[str, object] = {
            "implementation": implementation.model_dump(mode="json"),
            "context": context_schema.model_dump(mode="json"),
            "settings": self._settings.model_dump(mode="json"),
            "transport": self._transport.model_dump(mode="json"),
            "limits": gateway.limits.model_dump(mode="json"),
            "tools": [
                {
                    "schema": tool.schema.model_dump(mode="json"),
                    "declaration": _object(tool.declaration, MAX_ARGUMENT_BYTES),
                }
                for tool in self._tools.values()
            ],
        }
        if self._dialect_identity is not None:
            configuration["dialect"] = self._dialect_identity.model_dump(mode="json")
        binding = bytes_identity(_text(configuration).encode("utf-8"))
        self.spec = PolicySpec(
            identity=ImplementationRef(implementation=implementation, configuration_digest=binding),
            capabilities=PolicyCapability(
                checkpoint="checkpointed",
                context_component_id=_CONTEXT_SLOT,
                context_schema=context_schema,
                context_backend_fingerprint=binding,
            ),
        )

    def create(self, context: bytes | None, deadline: Deadline, /) -> "StructuredProviderPolicy":
        deadline.check()
        if self._gateway.transport.identity != self._transport:
            raise CapabilityError("provider transport identity changed after policy registration")
        if self._dialect is not None and self._dialect.identity != self._dialect_identity:
            raise CapabilityError("provider dialect identity changed after policy registration")
        if context is None:
            accepted = _Context(
                policy_digest=self.spec.identity.configuration_digest,
                model=self._settings.model,
                instruction=self._settings.instruction,
            )
        else:
            check_size(context, _MAX_CONTEXT_BYTES)
            accepted = decode_record(_Context, context)
            if (
                accepted.policy_digest != self.spec.identity.configuration_digest
                or accepted.model != self._settings.model
                or accepted.instruction != self._settings.instruction
            ):
                raise CapabilityError("provider context has incompatible adapter or model settings")
            self._require_history(accepted, deadline)
        deadline.check()
        return StructuredProviderPolicy(
            self._gateway,
            self._settings,
            self._tools,
            self.spec.identity,
            accepted,
            self._cancelled,
            self._dialect,
        )

    @property
    def gateway(self) -> StructuredProviderGateway:
        """Expose this registered policy's ledger for local reconciliation."""
        return self._gateway

    def _require_history(self, context: _Context, deadline: Deadline) -> None:
        calls: set[str] = set()
        invocations: set[str] = set()
        for index, turn in enumerate(context.turns):
            deadline.check()
            invocation = turn.observation.invocation_id
            if invocation in invocations:
                raise ArtifactIntegrityError("provider context repeated an invocation")
            invocations.add(invocation)
            selection = turn.selection
            if selection is None:
                continue
            action, ref = turn.action, turn.receipt
            if action is None or ref is None or selection.call_id in calls:
                raise ArtifactIntegrityError("provider context has an invalid tool pairing")
            retained = tuple(
                item
                for item in self._gateway.records(ref.operation)
                if item.client_request_id == ref.client_request_id
            )
            if len(retained) != 1:
                raise ArtifactIntegrityError("provider context lacks its settled usage receipt")
            (receipt,) = retained
            completion = receipt.completion
            prefix = context.model_copy(update={"turns": context.turns[:index]})
            if (
                receipt.status not in ("complete", "missing")
                or completion is None
                or receipt.request.policy != self.spec.identity
                or receipt.request.wire_json
                != _wire(self._settings, self._tools, prefix, self._dialect)
                or receipt.request.context_digest != bytes_identity(_encode_context(prefix))
                or record_identity(receipt) != ref.digest
                or completion.selection != selection
                or completion.action != action.payload
                or _selection(self._tools, selection) != action.payload
            ):
                raise ArtifactIntegrityError("provider context has an incompatible tool receipt")
            self._gateway.verify_acceptance(receipt, action, turn.observation)
            calls.add(selection.call_id)


class StructuredProviderPolicy:
    """Reconstruct model-visible history without retaining opaque provider session state."""

    def __init__(
        self,
        gateway: StructuredProviderGateway,
        settings: _Settings,
        tools: dict[str, _Tool],
        identity: ImplementationRef,
        context: _Context,
        cancelled: Callable[[], bool] | None,
        dialect: StructuredWireDialect | None = None,
    ) -> None:
        self._gateway = gateway
        self._settings = settings
        self._tools = tools
        self._identity = identity
        self._context = context
        self._context_bytes = _encode_context(context)
        self._cancelled = cancelled
        self._dialect = dialect
        self._lineage: Lineage | None = None
        self._pending: ProviderReceipt | None = None
        self._closed = False

    def _require_open(self) -> None:
        if self._closed:
            raise CapabilityError("provider policy is closed")

    def _decode_completion(self, data: bytes) -> ProviderCompletion:
        if self._dialect is not None:
            return self._dialect.decode(data, self._resolve_selection)
        fields = read_json_object(data, max_bytes=MAX_WIRE_BYTES)
        report = _WireReport.model_validate(fields)
        if report.model != self._settings.model:
            raise ValueError("provider response model differs from the registered model")
        usage = (
            TokenUsage.model_validate(report.usage.model_dump())
            if report.usage is not None
            else None
        )
        try:
            message = _WireResponse.model_validate(fields).choices[0].message
            call = message.tool_calls[0]
            selection = ToolSelection(
                call_id=call.id,
                name=call.function.name,
                arguments=call.function.arguments,
                assistant_text=message.content,
            )
            action = self._resolve_selection(selection)
        except (ArtifactIntegrityError, ValueError, RecursionError) as error:
            if usage is None:
                raise
            raise ProviderActionRejected(
                ProviderReportedUsage(
                    response_id=report.id,
                    model=report.model,
                    usage=usage,
                )
            ) from error
        return ProviderCompletion(
            response_id=report.id,
            model=report.model,
            selection=selection,
            action=action,
            usage=usage,
        )

    def _resolve_selection(self, selection: ToolSelection) -> Payload:
        if any(
            turn.selection is not None and turn.selection.call_id == selection.call_id
            for turn in self._context.turns
        ):
            raise ValueError("provider reused an accepted tool call ID")
        return _selection(self._tools, selection)

    def propose(self, view: PolicyView, /) -> Payload:
        self._require_open()
        if view.lineage is None or view.deadline is None:
            raise CapabilityError(
                "provider policy requires an attempt lineage and proposal deadline"
            )
        if self._lineage is not None and self._lineage != view.lineage:
            raise ArtifactIntegrityError("provider policy cannot cross execution attempts")
        if view.history != tuple(
            VisibleTurn(turn.observation, turn.action) for turn in self._context.turns
        ):
            raise ArtifactIntegrityError(
                "provider public context differs from the execution prefix"
            )
        if len(self._context.turns) >= MAX_HISTORY_TURNS:
            raise CapabilityError("provider context has reached its accepted-turn bound")
        request = ProviderRequest(
            lineage=view.lineage,
            policy=self._identity,
            context_digest=bytes_identity(self._context_bytes),
            remaining_actions=view.remaining_actions,
            model=self._settings.model,
            max_completion_tokens=self._settings.max_completion_tokens,
            wire_json=_wire(self._settings, self._tools, self._context, self._dialect),
            wire_profile=self._dialect.wire_profile if self._dialect is not None else None,
        )
        self._lineage = view.lineage
        receipt = self._gateway.infer(
            request, view.deadline, self._decode_completion, cancelled=self._cancelled
        )
        completion = receipt.completion
        if completion is None or _selection(self._tools, completion.selection) != completion.action:
            raise ArtifactIntegrityError(
                "settled provider evidence has no matching registered action"
            )
        self._pending = receipt
        return completion.action

    def observe(self, turn: VisibleTurn, /) -> None:
        self._require_open()
        action = turn.action
        pending = self._pending
        selection = None
        ref = None
        if action is not None and action.origin == "policy_selected":
            if (
                pending is None
                or pending.completion is None
                or pending.completion.action != action.payload
            ):
                raise ArtifactIntegrityError("observation lacks its settled provider selection")
            selection = pending.completion.selection
            ref = _ReceiptRef(
                operation=pending.operation,
                client_request_id=pending.client_request_id,
                digest=record_identity(pending),
            )
        elif pending is not None:
            raise ArtifactIntegrityError(
                "controller observation conflicts with a provider proposal"
            )
        if any(
            old.observation.invocation_id == turn.observation.invocation_id
            for old in self._context.turns
        ):
            raise ArtifactIntegrityError("provider observed a repeated runtime invocation")
        accepted = _Context(
            policy_digest=self._context.policy_digest,
            model=self._context.model,
            instruction=self._context.instruction,
            turns=(
                *self._context.turns,
                _Turn(
                    action=action, observation=turn.observation, selection=selection, receipt=ref
                ),
            ),
        )
        encoded = _encode_context(accepted)
        if pending is not None and action is not None:
            self._gateway.accept(pending, action, turn.observation)
        self._context = accepted
        self._context_bytes = encoded
        self._pending = None

    def capture_context(self, deadline: Deadline, /) -> bytes:
        self._require_open()
        deadline.check()
        return self._context_bytes

    def close(self) -> None:
        self._pending = None
        self._closed = True
