"""Exact Prime model negotiation, wire format, and accepted response evidence."""

import json
from collections.abc import Callable
from datetime import UTC, datetime
from decimal import Decimal, InvalidOperation
from typing import Annotated, Literal, Self, cast

from pydantic import Field, StringConstraints, field_validator, model_validator

from ..core.errors import ArtifactIntegrityError, BudgetExceeded, CapabilityError, ConfigError
from ..inference import MAX_WIRE_BYTES, TokenUsage
from ..v2 import (
    DomainPayload,
    ImplementationRef,
    Payload,
    SchemaRef,
    bytes_identity,
    record_identity,
)
from ..v2._json import read_canonical_object, read_json_object, write_canonical_object
from ..v2.records import Digest, Name, V2Record
from ._structured_records import (
    MAX_HISTORY_TURNS,
    MAX_REQUEST_BYTES,
    ProviderActionRejected,
    ProviderCompletion,
    ProviderID,
    ProviderMetering,
    ProviderReportedUsage,
    ProviderWireProfile,
    ToolSelection,
)

CATALOG_URL = "https://api.pinference.ai/api/v1/models"
_DEEPSEEK_1017 = "deepseek/deepseek-v4.1-flash-1017"
MODELS = ("moonshotai/kimi-k3", "z-ai/glm-5.4", _DEEPSEEK_1017)
type ModelID = Literal["moonshotai/kimi-k3", "z-ai/glm-5.4", "deepseek/deepseek-v4.1-flash-1017"]
type Source = Literal["authenticated-catalog", "offline-fixture"]
type BillingScope = Literal["personal", "team"]
_PositiveTokenCount = Annotated[int, Field(ge=1, le=10_000_000)]
_Rate = Annotated[int, Field(ge=0, le=10**12)]
_Parameter = Annotated[str, StringConstraints(pattern=r"^[a-z][a-z0-9_]{0,63}$")]
_REQUIRED_PARAMETERS = frozenset(("max_tokens", "tools", "tool_choice"))
_WIRE_IMPLEMENTATION = SchemaRef(namespace="continuum.provider", name="prime-chat-v1", version=1)


class PrimeTariff(DomainPayload):
    currency: Literal["USD"] = "USD"
    input_microusd_per_million: _Rate
    output_microusd_per_million: _Rate
    cache_read_microusd_per_million: _Rate | None
    cache_write_microusd_per_million: _Rate | None
    effective_at: Annotated[str, StringConstraints(max_length=64)] | None = None


class PrimeProtocolEvidence(DomainPayload):
    """Evidence for the model-specific contract the catalog alone cannot establish."""

    digest: Digest
    source: Literal["offline-fixture", "provider-confirmed"]
    context_mode: Literal["public-tool-pairs", "required-reasoning-content"]
    tool_choice: Literal["required", "auto"]
    max_tokens_includes_all_billed_output: Literal[True]
    # This margin is only usable with a documented UTF-8 byte upper bound for the
    # actual tokenizer, serialized tool schema, and implicit server-side template.
    utf8_upper_bound_verified: Literal[True]
    prompt_overhead_tokens: Annotated[int, Field(ge=0, le=10_000_000)]
    additional_microusd_per_request: _Rate
    response_cost_unit: Literal["USD"] | None = None


class ProviderProfile(V2Record):
    """Redacted identity, tariff and capability evidence for one exact catalog entry."""

    record_kind: Literal["prime-inference-provider-profile"] = "prime-inference-provider-profile"
    model: ModelID
    serving: Literal["hosted"] = "hosted"
    tier: Literal["catalog-default"] = "catalog-default"
    source: Source
    catalog_url: Literal["https://api.pinference.ai/api/v1/models"] = CATALOG_URL
    catalog_sha256: Digest
    observed_at_utc: Annotated[str, StringConstraints(max_length=40)]
    billing_alias: Name
    billing_scope: BillingScope
    inference_write_evidence: Digest | None = None
    model_revision: ProviderID | None = None
    tariff: PrimeTariff
    context_window: _PositiveTokenCount
    max_output_tokens: _PositiveTokenCount
    supported_parameters: Annotated[tuple[_Parameter, ...], Field(max_length=128)]
    reasoning_efforts: Annotated[tuple[_Parameter, ...], Field(max_length=16)] = ()
    default_reasoning_effort: _Parameter | None = None
    reasoning_default_enabled: bool | None = None
    reasoning_mandatory: bool | None = None
    protocol: PrimeProtocolEvidence | None = None

    @field_validator("observed_at_utc")
    @classmethod
    def check_utc(cls, value: str) -> str:
        observed = datetime.fromisoformat(value)
        if observed.utcoffset() is None:
            raise ValueError("catalog observation must identify its UTC offset")
        return observed.astimezone(UTC).isoformat().replace("+00:00", "Z")

    @model_validator(mode="after")
    def require_hosted_contract(self) -> Self:
        if not _REQUIRED_PARAMETERS.issubset(self.supported_parameters):
            raise ValueError("Prime model lacks required structured tool parameters")
        if len(set(self.supported_parameters)) != len(self.supported_parameters):
            raise ValueError("Prime model metadata repeats a supported parameter")
        if self.max_output_tokens > self.context_window:
            raise ValueError("Prime model output limit exceeds its context")
        if self.default_reasoning_effort is not None and (
            self.default_reasoning_effort not in self.reasoning_efforts
        ):
            raise ValueError("Prime catalog default reasoning effort is not supported")
        if self.protocol is not None and (
            (self.source == "offline-fixture") != (self.protocol.source == "offline-fixture")
        ):
            raise ValueError("Prime catalog and protocol belong to different evidence modes")
        if (
            self.model == _DEEPSEEK_1017
            and self.protocol is not None
            and (
                self.protocol.context_mode != "required-reasoning-content"
                or self.protocol.tool_choice != "auto"
            )
        ):
            raise ValueError("DeepSeek 1017 requires retained reasoning and automatic tool choice")
        return self

    @property
    def identity(self) -> str:
        return record_identity(self)

    def require_protocol(self) -> PrimeProtocolEvidence:
        if self.protocol is None:
            raise CapabilityError("Prime context, prompt bound and billed output are unverified")
        return self.protocol

    def require_live_contract(self) -> None:
        self.require_protocol()
        if self.source != "authenticated-catalog" or self.inference_write_evidence is None:
            raise CapabilityError("Prime Hosted inference account access is unverified")

    def require_current(self, fresh: "ProviderProfile") -> None:
        """Compare fresh facts against the frozen contract while retaining both observations."""
        ignored = {"observed_at_utc", "catalog_sha256"}
        if datetime.fromisoformat(fresh.observed_at_utc) < datetime.fromisoformat(
            self.observed_at_utc
        ):
            raise CapabilityError("Prime catalog recheck predates the frozen profile")
        if self.model_dump(exclude=ignored) != fresh.model_dump(exclude=ignored):
            raise CapabilityError("Prime profile facts changed after the plan was frozen")


def _objects(value: object, *, maximum: int) -> list[dict[str, object]]:
    if not isinstance(value, list):
        raise ValueError("expected a bounded array of objects")
    candidates = cast(list[object], value)
    if len(candidates) > maximum:
        raise ValueError("expected a bounded array of objects")
    result: list[dict[str, object]] = []
    for item in candidates:
        if not isinstance(item, dict):
            raise ValueError("expected an object in the array")
        result.append(cast(dict[str, object], item))
    return result


def _object(value: object) -> dict[str, object]:
    if not isinstance(value, dict):
        raise ValueError("expected an object")
    return cast(dict[str, object], value)


def _consistent_positive_int(*values: object) -> int:
    known = [value for value in values if value is not None]
    if (
        not known
        or any(type(value) is not int for value in known)
        or any(value != known[0] for value in known)
        or cast(int, known[0]) <= 0
    ):
        raise ValueError("catalog limit is absent or inconsistent")
    return cast(int, known[0])


def _microusd(value: object, *, round_up: bool = False) -> int:
    if type(value) not in (int, float, str, Decimal):
        raise ValueError("Prime monetary field requires an exact decimal value")
    try:
        decimal = Decimal(str(value))
    except InvalidOperation as error:
        raise ValueError("Prime monetary field is not a decimal") from error
    exponent = decimal.as_tuple().exponent
    if not isinstance(exponent, int) or abs(exponent) > 24 or decimal < 0 or decimal > 10**12:
        raise ValueError("Prime monetary field exceeds its bounds")
    numerator, denominator = decimal.as_integer_ratio()
    microusd, remainder = divmod(numerator * 1_000_000, denominator)
    if not round_up and remainder:
        raise ValueError("Prime tariff is finer than one microunit per million tokens")
    return microusd + int(bool(remainder))


def _tariff(row: dict[str, object]) -> PrimeTariff:
    price = _object(row.get("pricing"))
    return PrimeTariff.model_validate(
        {
            "input_microusd_per_million": _microusd(price.get("input_usd_per_mtok")),
            "output_microusd_per_million": _microusd(price.get("output_usd_per_mtok")),
            "cache_read_microusd_per_million": (
                _microusd(price["cache_read_usd_per_mtok"])
                if price.get("cache_read_usd_per_mtok") is not None
                else None
            ),
            "cache_write_microusd_per_million": (
                _microusd(price["cache_write_usd_per_mtok"])
                if price.get("cache_write_usd_per_mtok") is not None
                else None
            ),
            "effective_at": price.get("effective_at"),
        }
    )


def _supported(value: object) -> tuple[str, ...]:
    if not isinstance(value, list) or not all(
        isinstance(item, str) for item in cast(list[object], value)
    ):
        raise ValueError("Prime supported parameter metadata must be a string array")
    parameters = tuple(sorted(cast(list[str], value)))
    if len(set(parameters)) != len(parameters):
        raise ValueError("Prime supported parameter metadata repeats a value")
    return parameters


def profile_from_catalog(
    catalog: bytes,
    model: str,
    *,
    observed_at_utc: str,
    billing_alias: str,
    billing_scope: BillingScope = "personal",
    source: Source = "authenticated-catalog",
    inference_write_evidence: str | None = None,
    protocol: PrimeProtocolEvidence | None = None,
) -> ProviderProfile:
    """Read an authenticated catalog or explicit fixture without requesting a completion."""
    if model not in MODELS:
        raise CapabilityError("Prime model is outside the exact model allowlist")
    try:
        read_json_object(catalog, max_bytes=4 * 1024 * 1024)
        listing = _object(json.loads(catalog, parse_float=Decimal))
        entries = _objects(listing.get("data"), maximum=2048)
        matches = [row for row in entries if row.get("id") == model]
        if len(matches) != 1:
            raise CapabilityError("exact Prime model is absent or ambiguous in the catalog")
        (row,) = matches
        if row.get("serving") != "hosted":
            raise CapabilityError("exact catalog model is not offered through Prime Hosted")
        if any(row.get(key) is not None for key in ("tier", "region")):
            raise CapabilityError("catalog declares a tier or region outside this default route")
        specs = _object(row["specs"]) if row.get("specs") is not None else {}
        parameters = _supported(row.get("supported_parameters"))
        if row.get("supported_sampling_parameters") is not None and (
            parameters != _supported(row["supported_sampling_parameters"])
        ):
            raise ValueError("Prime catalog parameter projections disagree")
        reasoning = _object(row["reasoning"]) if row.get("reasoning") is not None else {}
        return ProviderProfile.model_validate(
            {
                "model": model,
                "source": source,
                "observed_at_utc": observed_at_utc,
                "catalog_sha256": bytes_identity(catalog),
                "billing_alias": billing_alias,
                "billing_scope": billing_scope,
                "inference_write_evidence": inference_write_evidence,
                "model_revision": row.get("model_revision"),
                "tariff": _tariff(row),
                "context_window": _consistent_positive_int(
                    row.get("context_window"),
                    row.get("context_length"),
                    specs.get("context_window"),
                ),
                "max_output_tokens": _consistent_positive_int(
                    row.get("max_output_tokens"),
                    row.get("max_output_length"),
                    specs.get("max_output_tokens"),
                ),
                "supported_parameters": parameters,
                "reasoning_efforts": _supported(reasoning.get("supported_efforts", [])),
                "default_reasoning_effort": reasoning.get("default_effort"),
                "reasoning_default_enabled": reasoning.get("default_enabled"),
                "reasoning_mandatory": reasoning.get("mandatory"),
                "protocol": protocol,
            }
        )
    except (ValueError, OverflowError, RecursionError):
        raise ConfigError(
            "Prime catalog entry has invalid or inconsistent model metadata"
        ) from None


class PrimeSampling(DomainPayload):
    """Unset settings remain omitted on the provider wire."""

    temperature: Annotated[float, Field(ge=0, le=2)] | None = None
    top_p: Annotated[float, Field(gt=0, le=1)] | None = None
    reasoning_effort: _Parameter | None = None


class PrimeChatDialect:
    def __init__(self, profile: ProviderProfile, sampling: PrimeSampling) -> None:
        self._profile = ProviderProfile.model_validate(profile)
        self._protocol = self._profile.require_protocol()
        sampling = PrimeSampling.model_validate(sampling)
        self._settings: dict[str, object] = sampling.model_dump(mode="json", exclude_none=True)
        if not self._settings.keys() <= set(profile.supported_parameters) or (
            sampling.reasoning_effort is not None
            and sampling.reasoning_effort not in profile.reasoning_efforts
        ):
            raise CapabilityError("Prime profile does not support the requested sampling settings")
        if profile.model == _DEEPSEEK_1017 and (
            self._settings.keys() != {"reasoning_effort"}
            or sampling.reasoning_effort not in ("low", "high", "max")
        ):
            raise CapabilityError("DeepSeek 1017 requires an explicit thinking effort alone")
        self._identity = ImplementationRef(
            implementation=_WIRE_IMPLEMENTATION,
            configuration_digest=bytes_identity(
                write_canonical_object(
                    {"profile": profile.identity, "sampling": self._settings},
                    max_bytes=MAX_REQUEST_BYTES,
                )
            ),
        )

    @property
    def model(self) -> ModelID:
        return self._profile.model

    @property
    def wire_profile(self) -> ProviderWireProfile:
        return "prime-chat-v1"

    @property
    def identity(self) -> ImplementationRef:
        return self._identity

    def wire(
        self,
        messages: list[dict[str, object]],
        tools: list[dict[str, object]],
        max_output_tokens: int,
    ) -> str:
        if type(max_output_tokens) is not int or not 1 <= max_output_tokens <= min(
            65_536, self._profile.max_output_tokens
        ):
            raise BudgetExceeded("output tokens exceed the Prime profile limit")
        if not messages or len(messages) > 2 * MAX_HISTORY_TURNS + 1 or not 1 <= len(tools) <= 32:
            raise CapabilityError("Prime text and tool history exceeds its bounds")
        declarations: set[str] = set()
        for tool in tools:
            function = _object(tool.get("function"))
            name = function.get("name")
            if (
                tool.keys() != {"type", "function"}
                or tool.get("type") != "function"
                or function.keys() != {"name", "description", "parameters"}
                or not isinstance(name, str)
                or name in declarations
            ):
                raise CapabilityError(
                    "Prime accepts only distinct registered function declarations"
                )
            declarations.add(name)
        self._check_text_history(messages, declarations)
        return write_canonical_object(
            {
                "model": self.model,
                "messages": messages,
                "tools": tools,
                "tool_choice": self._protocol.tool_choice,
                "max_tokens": max_output_tokens,
                "usage": {"include": True},
                **self._settings,
            },
            max_bytes=MAX_REQUEST_BYTES,
        ).decode("utf-8")

    def _check_text_history(
        self, messages: list[dict[str, object]], declarations: set[str]
    ) -> None:
        if messages[0].get("role") != "user":
            raise CapabilityError("Prime history requires the original text instruction")
        seen: set[str] = set()
        pending: str | None = None
        assistant_fields = {"role", "content", "tool_calls"}
        if self._protocol.context_mode == "required-reasoning-content":
            assistant_fields.add("reasoning_content")
        for message in messages:
            role = message.get("role")
            if pending is not None:
                if (
                    role != "tool"
                    or message.keys() != {"role", "content", "tool_call_id"}
                    or message.get("tool_call_id") != pending
                    or not isinstance(message.get("content"), str)
                ):
                    raise CapabilityError("Prime tool call lacks its paired text observation")
                pending = None
            elif role == "user":
                if message.keys() != {"role", "content"} or not isinstance(message["content"], str):
                    raise CapabilityError(
                        "Prime user instructions and controller messages must be text"
                    )
            elif role == "assistant" and message.keys() == assistant_fields:
                selection = self._selection(
                    {"index": 0, "finish_reason": "tool_calls", "message": message}
                )
                if selection.call_id in seen or selection.name not in declarations:
                    raise CapabilityError("Prime history contains an unknown or repeated tool call")
                pending = selection.call_id
                seen.add(pending)
            else:
                raise CapabilityError("Prime history contains unsupported message fields or roles")
        if pending is not None:
            raise CapabilityError("Prime history ends in an unpaired tool call")

    def validate_wire(self, wire: bytes) -> int:
        body = read_canonical_object(wire, max_bytes=MAX_REQUEST_BYTES)
        max_output = body.get("max_tokens")
        if type(max_output) is not int or wire != self.wire(
            _objects(body.get("messages"), maximum=2 * MAX_HISTORY_TURNS + 1),
            _objects(body.get("tools"), maximum=32),
            max_output,
        ).encode("utf-8"):
            raise CapabilityError("Prime request differs from its negotiated wire profile")
        return max_output

    def validate_request(self, wire: bytes, prompt_tokens: int) -> None:
        max_output = self.validate_wire(wire)
        if (
            type(prompt_tokens) is not int
            or len(wire) + self._protocol.prompt_overhead_tokens > prompt_tokens
            or prompt_tokens + max_output > self._profile.context_window
        ):
            raise BudgetExceeded("Prime request exceeds its evidenced prompt envelope")

    def decode(
        self, data: bytes, resolve: Callable[[ToolSelection], Payload]
    ) -> ProviderCompletion:
        fields = read_json_object(data, max_bytes=MAX_WIRE_BYTES)
        revision = fields.get("system_fingerprint")
        if (
            fields.get("model") != self.model
            or fields.get("serving", "hosted") != "hosted"
            or (
                self._profile.model_revision is not None
                and revision != self._profile.model_revision
            )
        ):
            raise ValueError("Prime response model, serving route or revision differs")
        raw_choices = fields.get("choices")
        choices = cast(list[object], raw_choices) if isinstance(raw_choices, list) else []
        choice = (
            cast(dict[str, object], choices[0])
            if (len(choices) == 1 and isinstance(choices[0], dict))
            else {}
        )
        usage, metering = self._metering(fields, choice.get("finish_reason"), data)
        report = ProviderReportedUsage.model_validate(
            {
                "response_id": fields.get("id"),
                "model": self.model,
                "usage": usage or TokenUsage(),
                "metering": metering,
            }
        )
        try:
            selection = self._selection(choice)
            action = resolve(selection)
        except (ArtifactIntegrityError, ValueError, RecursionError):
            raise ProviderActionRejected(report) from None
        return ProviderCompletion(
            response_id=report.response_id,
            model=self.model,
            selection=selection,
            action=action,
            usage=usage,
            metering=metering,
        )

    def _selection(self, choice: dict[str, object]) -> ToolSelection:
        if (
            type(choice.get("index")) is not int
            or choice["index"] != 0
            or choice.get("finish_reason") != "tool_calls"
        ):
            raise ValueError("Prime did not select a single tool")
        message = _object(choice.get("message"))
        if message.get("role") != "assistant" or message.get("refusal") is not None:
            raise ValueError("Prime assistant refused the requested tool turn")
        calls = _objects(message.get("tool_calls"), maximum=1)
        if len(calls) != 1 or calls[0].get("type") != "function":
            raise ValueError("Prime chose an unsupported or repeated tool")
        call = calls[0]
        function = _object(call.get("function"))
        # The sole call's ordinal is implicit in the restored message array.
        ordinal = call.get("index", 0)
        if self.model == _DEEPSEEK_1017 and (
            call.keys() - {"id", "type", "function", "index"}
            or type(ordinal) is not int
            or ordinal != 0
            or function.keys() != {"name", "arguments"}
            or message.get("server_tool_calls") not in (None, [])
        ):
            raise ValueError("DeepSeek 1017 selected an unsupported tool call shape")
        reasoning = None
        if self._protocol.context_mode == "required-reasoning-content":
            reasoning = message.get("reasoning_content")
            if not isinstance(reasoning, str) or not reasoning:
                raise ValueError("Prime tool turn lacks required continuation content")
        return ToolSelection.model_validate(
            {
                "call_id": call.get("id"),
                "name": function.get("name"),
                "arguments": function.get("arguments"),
                "assistant_text": message.get("content"),
                "reasoning_content": reasoning,
            }
        )

    def _metering(
        self, fields: dict[str, object], finish: object, data: bytes
    ) -> tuple[TokenUsage | None, ProviderMetering]:
        details: dict[str, object] = {
            "raw_usage_digest": None,
            "raw_response_digest": bytes_identity(data),
            "finish_reason": finish,
            "response_revision": fields.get("system_fingerprint"),
        }
        raw = fields.get("usage")
        if raw is None:
            details["unknown_reason"] = "missing_usage"
            return None, ProviderMetering.model_validate(details)
        usage_object = _object(raw)
        usage = TokenUsage.model_validate(
            {name: usage_object.get(name) for name in TokenUsage.model_fields}
        )
        prompt_details = usage_object.get("prompt_tokens_details")
        completion_details = usage_object.get("completion_tokens_details")
        prompt = _object(prompt_details) if prompt_details is not None else {}
        completion = _object(completion_details) if completion_details is not None else {}
        cached = prompt.get("cached_tokens")
        details.update(
            raw_usage_digest=bytes_identity(
                write_canonical_object(usage_object, max_bytes=MAX_WIRE_BYTES)
            ),
            cached_input_tokens=cached,
            cache_write_input_tokens=prompt.get("cache_write_tokens"),
            reasoning_output_tokens=completion.get("reasoning_tokens"),
        )
        cost = usage_object.get("cost")
        if cost is not None and self._protocol.response_cost_unit == "USD":
            exact_fields = _object(json.loads(data, parse_float=Decimal))
            exact_cost = _object(exact_fields.get("usage")).get("cost")
            details["reported_cost_microusd"] = _microusd(exact_cost, round_up=True)
        if not usage.complete:
            details["unknown_reason"] = "partial_usage"
        elif cost is not None and self._protocol.response_cost_unit is None:
            details["unknown_reason"] = "unverified_cost_format"
        elif cached is None:
            details["unknown_reason"] = "cache_detail_unavailable"
        return usage, ProviderMetering.model_validate(details)
