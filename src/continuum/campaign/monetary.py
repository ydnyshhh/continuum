"""Versioned USD contracts for the existing local campaign authority."""

from typing import Annotated, Literal, Self

from pydantic import Field, StringConstraints, model_validator

from ..v2 import DomainPayload, record_identity
from ..v2.records import Digest, Name, V2Record

type Microusd = Annotated[int, Field(ge=0, le=10**15)]
type Rate = Annotated[int, Field(ge=0, le=10**12)]
type TokenCount = Annotated[int, Field(ge=0, le=10**9)]
type Timestamp = Annotated[int, Field(ge=0, le=2**63 - 1)]
type ModelId = Annotated[str, StringConstraints(pattern=r"^[a-zA-Z0-9_./:-]{1,200}$")]

_MICROS_PER_DOLLAR = 1_000_000


class Tariff(V2Record):
    """Exact microdollars per million tokens, with an explicit additional per-call charge."""

    record_kind: Literal["campaign-provider-tariff"] = "campaign-provider-tariff"
    currency: Literal["USD"] = "USD"
    evidence_digest: Digest
    input_microusd_per_million: Rate
    output_microusd_per_million: Rate
    cache_read_microusd_per_million: Rate | None = None
    cache_write_microusd_per_million: Rate | None = None
    additional_microusd_per_request: Rate = 0

    @property
    def identity(self) -> str:
        return record_identity(self)

    @property
    def maximum_input_rate(self) -> int:
        return max(
            self.input_microusd_per_million,
            self.cache_read_microusd_per_million or 0,
            self.cache_write_microusd_per_million or 0,
        )

    def quote(self, input_tokens: int, output_tokens: int) -> int:
        """Reserve against the highest input category without assuming cache savings."""
        return self._price(
            input_tokens * self.maximum_input_rate
            + output_tokens * self.output_microusd_per_million
        )

    def observed(
        self,
        input_tokens: int,
        output_tokens: int,
        cache_read_tokens: int | None,
        cache_write_tokens: int | None,
    ) -> int:
        """Price observed totals with an upper rate for any unclassified cache category."""
        read = cache_read_tokens or 0
        write = cache_write_tokens or 0
        if (
            read + write > input_tokens
            or (read and self.cache_read_microusd_per_million is None)
            or (write and self.cache_write_microusd_per_million is None)
        ):
            raise ValueError("provider usage has an unsupported or inconsistent cache category")
        unknown_read = (
            cache_read_tokens is None and self.cache_read_microusd_per_million is not None
        )
        unknown_write = (
            cache_write_tokens is None and self.cache_write_microusd_per_million is not None
        )
        input_rate = (
            self.maximum_input_rate
            if unknown_read or unknown_write
            else self.input_microusd_per_million
        )
        return self._price(
            (input_tokens - read - write) * input_rate
            + read * (self.cache_read_microusd_per_million or 0)
            + write * (self.cache_write_microusd_per_million or 0)
            + output_tokens * self.output_microusd_per_million
        )

    def _price(self, numerator: int) -> int:
        return (
            numerator + _MICROS_PER_DOLLAR - 1
        ) // _MICROS_PER_DOLLAR + self.additional_microusd_per_request


class MonetaryModelLimit(DomainPayload):
    model: ModelId
    profile_digest: Digest
    tariff: Tariff
    cap_microusd: Annotated[int, Field(ge=1, le=10**15)]
    max_requests: Annotated[int, Field(ge=1, le=50_000)]
    max_input_tokens: Annotated[int, Field(ge=1, le=10**9)]
    max_output_tokens: Annotated[int, Field(ge=1, le=10**9)]
    max_in_flight: Annotated[int, Field(ge=1, le=32)] = 1


class MonetaryPolicy(DomainPayload):
    """One approved local run and stage with a distinct authority and per-model limits."""

    version: Literal[1] = 1
    stage: Name
    run_id: Name
    plan_digest: Digest
    approval_digest: Digest
    billing_alias: Name
    cap_microusd: Annotated[int, Field(ge=1, le=10**15)]
    max_requests: Annotated[int, Field(ge=1, le=50_000)]
    not_before_utc_ns: Timestamp = 0
    expires_utc_ns: Timestamp
    models: Annotated[tuple[MonetaryModelLimit, ...], Field(min_length=1, max_length=16)]

    @model_validator(mode="after")
    def check_scope(self) -> Self:
        if self.not_before_utc_ns >= self.expires_utc_ns or len(
            {limit.model for limit in self.models}
        ) != len(self.models):
            raise ValueError("monetary approval requires a valid time window and distinct models")
        return self


class MonetaryRequest(DomainPayload):
    version: Literal[1] = 1
    operation: Digest
    wire_digest: Digest
    profile_digest: Digest
    tariff_digest: Digest
    plan_digest: Digest
    approval_digest: Digest


class MonetaryEvidence(DomainPayload):
    version: Literal[1] = 1
    raw_usage_digest: Digest | None = None
    raw_response_digest: Digest | None = None
    cache_write_tokens: TokenCount | None = None
    reported_cost_microusd: Microusd | None = None
    transport_elapsed_ns: Timestamp | None = None
    http_status: Annotated[int, Field(ge=100, le=599)] | None = None
    unverified_cost_format: bool = False


class MonetaryTotal(DomainPayload):
    admissions: int = 0
    settled_microusd: int = 0
    reserved_microusd: int = 0
    unresolved_microusd: int = 0
    in_flight: int = 0

    @property
    def exposed_microusd(self) -> int:
        return self.settled_microusd + self.reserved_microusd + self.unresolved_microusd


class MonetaryStatus(MonetaryTotal):
    stage: Name
    run_id: Name
    blocked: bool
    models: dict[str, MonetaryTotal]
