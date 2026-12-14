"""Typed plans, local capacity and durable attempt accounting."""

from dataclasses import dataclass
from typing import Annotated, Literal, Self, cast

from pydantic import (
    Field,
    SerializerFunctionWrapHandler,
    StringConstraints,
    model_serializer,
    model_validator,
)

from ..core.canonical import json_bytes
from ..v2 import BlobRef, DomainPayload, ImplementationRef, bytes_identity, record_identity
from ..v2.records import Digest, Name, V2Record
from ._canary import CanaryAuthority
from .monetary import MonetaryEvidence, MonetaryPolicy, MonetaryRequest

type Count = Annotated[int, Field(ge=0, le=2**62)]
type Tokens = Annotated[int, Field(ge=0, le=10**9)]
type AttemptId = Annotated[str, StringConstraints(pattern=r"^att_[0-9a-f]{32}$")]
type RequestId = Annotated[str, StringConstraints(pattern=r"^[a-zA-Z0-9._:-]{1,200}$")]
type ProviderModel = Annotated[str, StringConstraints(pattern=r"^[a-zA-Z0-9_./:-]{1,200}$")]
type Phase = Literal[
    "restoring", "validating", "running", "freezing", "evaluating", "cleanup", "committing"
]
type Disposition = Literal["succeeded", "invalid", "failed", "evaluator_failed", "cancelled"]
type ProviderStatus = Literal["complete", "partial", "unknown", "not_dispatched", "over_budget"]

PHASES: tuple[Phase, ...] = (
    "restoring",
    "validating",
    "running",
    "freezing",
    "evaluating",
    "cleanup",
    "committing",
)


class _Vector(DomainPayload):
    def _value(self, name: str) -> int:
        return cast(int, getattr(self, name))

    def __add__(self, other: Self) -> Self:
        return type(self).model_validate(
            {name: self._value(name) + other._value(name) for name in type(self).model_fields}
        )

    def __sub__(self, other: Self) -> Self:
        return type(self).model_validate(
            {name: self._value(name) - other._value(name) for name in type(self).model_fields}
        )

    def fits(self, limit: Self) -> bool:
        return all(self._value(name) <= limit._value(name) for name in type(self).model_fields)

    def values(self) -> tuple[int, ...]:
        return tuple(self._value(name) for name in type(self).model_fields)


class Resources(_Vector):
    """Simultaneously occupied capacity released when an attempt settles."""

    cpu: Count = 0
    memory_bytes: Count = 0
    disk_bytes: Count = 0
    environment_slots: Count = 0
    provider_slots: Count = 0


class Usage(_Vector):
    """Cumulative local usage and upper bounds for uncertain provider exposure."""

    actions: Count = 0
    model_requests: Count = 0
    input_tokens: Count = 0
    output_tokens: Count = 0
    active_ms: Count = 0
    environment_ms: Count = 0


class _MonetaryRecord(V2Record):
    @model_serializer(mode="wrap")
    def _serialize_money(self, serializer: SerializerFunctionWrapHandler) -> dict[str, object]:
        value = cast(dict[str, object], serializer(self))
        if value.get("money") is None:
            value.pop("money", None)
        if value.get("canary") is None:
            value.pop("canary", None)
        return value


class CampaignPolicy(_MonetaryRecord):
    record_kind: Literal["campaign-policy"] = "campaign-policy"
    budget: Usage
    namespace: Name = "local"
    capacity: Resources = Resources()
    workers: Annotated[int, Field(ge=1, le=32)] = 4
    lease_ms: Annotated[int, Field(ge=50, le=600_000)] = 30_000
    retry_ms: Annotated[int, Field(ge=0, le=60_000)] = 0
    max_attempts: Annotated[int, Field(ge=1, le=8)] = 2
    money: MonetaryPolicy | None = None
    canary: CanaryAuthority | None = None

    @model_validator(mode="after")
    def planning_bounds(self) -> Self:
        if any(value > 10**15 for value in (*self.budget.values(), *self.capacity.values())):
            raise ValueError("campaign planning dimensions cannot exceed 10**15")
        if self.canary is not None and self.money is None:
            raise ValueError("offline canary slots require a scoped campaign money ledger")
        return self


class CampaignJob(V2Record):
    """A stable named rollout slot with an immutable, explicitly bound plan."""

    record_kind: Literal["campaign-job"] = "campaign-job"
    slot: Name
    plan: BlobRef
    implementation: ImplementationRef
    allowance: Usage
    resources: Resources = Resources()
    timeout_ms: Annotated[int, Field(ge=1, le=600_000)] = 30_000

    @property
    def identity(self) -> str:
        return record_identity(self)


class WorkerProfile(DomainPayload):
    implementations: Annotated[tuple[ImplementationRef, ...], Field(min_length=1, max_length=32)]
    resources: Resources = Resources()

    @model_validator(mode="after")
    def unique_implementations(self) -> Self:
        if len(set(self.implementations)) != len(self.implementations):
            raise ValueError("worker implementations must be unique")
        return self


class WorkerClaimScope(DomainPayload):
    """Coordinator-owned limits and eligible plans for an independently located worker."""

    owner: Name
    workers: Annotated[int, Field(ge=1, le=32)]
    plans: Annotated[frozenset[BlobRef], Field(min_length=1, max_length=10_000)]


@dataclass(frozen=True, slots=True)
class Lease:
    campaign_id: str
    job: CampaignJob
    attempt_id: str
    generation: int

    @property
    def rollout_id(self) -> str:
        return rollout_identity(self.campaign_id, self.job)


def rollout_identity(campaign_id: str, job: CampaignJob) -> str:
    return bytes_identity(json_bytes([campaign_id, job.identity]))


class AttemptResult(V2Record):
    record_kind: Literal["campaign-result"] = "campaign-result"
    status: Disposition
    artifact: BlobRef | None = None
    reason: Name | None = None
    retryable: bool = False

    @model_validator(mode="after")
    def disposition_is_explicit(self) -> Self:
        if self.status == "succeeded":
            if self.artifact is None or self.reason is not None:
                raise ValueError("success requires immutable evidence and no failure reason")
        elif self.reason is None:
            raise ValueError("a non-success result requires an explicit reason")
        if self.retryable and self.status != "failed":
            raise ValueError("only an infrastructure failure may request a retry")
        return self


class ProviderAdmission(_MonetaryRecord):
    """Reserve tokens and, when explicitly metered, bind a monetary request."""

    record_kind: Literal["campaign-provider-admission"] = "campaign-provider-admission"
    client_request_id: RequestId
    model: ProviderModel
    endpoint_class: Literal["offline_mock", "hosted_metered"] = "offline_mock"
    input_tokens: Tokens
    output_tokens: Tokens
    money: MonetaryRequest | None = None

    @model_validator(mode="after")
    def check_endpoint(self) -> Self:
        if (self.endpoint_class == "hosted_metered") != (self.money is not None):
            raise ValueError("metered endpoint and monetary request must be declared together")
        return self

    @property
    def exposure(self) -> Usage:
        return Usage(
            model_requests=1, input_tokens=self.input_tokens, output_tokens=self.output_tokens
        )


class ProviderTicket(DomainPayload):
    campaign_id: Digest
    attempt_id: AttemptId
    client_request_id: RequestId
    admission_digest: Digest


class ProviderSettlement(_MonetaryRecord):
    record_kind: Literal["campaign-provider-settlement"] = "campaign-provider-settlement"
    status: ProviderStatus
    provider_request_id: RequestId | None = None
    input_tokens: Tokens | None = None
    output_tokens: Tokens | None = None
    reported_total_tokens: Tokens | None = None
    cached_tokens: Tokens | None = None
    reasoning_tokens: Tokens | None = None
    billing: Literal["offline_no_billing", "tariff_estimate"] = "offline_no_billing"
    money: MonetaryEvidence | None = None

    @model_validator(mode="after")
    def coverage_matches_status(self) -> Self:
        if self.money is not None and self.billing != "tariff_estimate":
            raise ValueError("offline settlement cannot carry monetary evidence")
        if (
            self.money is not None
            and self.money.cache_write_tokens is not None
            and (
                self.input_tokens is None
                or self.money.cache_write_tokens + (self.cached_tokens or 0) > self.input_tokens
            )
        ):
            raise ValueError("cache-write tokens must be included in observed input tokens")
        if self.status in ("unknown", "not_dispatched") and (
            self.input_tokens is not None
            or self.output_tokens is not None
            or self.reported_total_tokens is not None
        ):
            raise ValueError("unobserved provider event cannot carry measured token usage")
        if self.status == "complete" and (self.input_tokens is None or self.output_tokens is None):
            raise ValueError("complete provider usage requires both token counts")
        if (
            self.status == "partial"
            and self.input_tokens is not None
            and self.output_tokens is not None
            and (self.money is None or not self.money.unverified_cost_format)
        ):
            raise ValueError("partial provider usage must have missing token coverage")
        if (
            self.money is not None
            and self.money.unverified_cost_format
            and (
                self.status not in ("unknown", "partial", "over_budget")
                or self.money.reported_cost_microusd is not None
            )
        ):
            raise ValueError("unverified provider cost must remain unresolved")
        if self.status == "not_dispatched" and self.provider_request_id is not None:
            raise ValueError("non-dispatch cannot have a provider-side request identity")
        if self.cached_tokens is not None and (
            self.input_tokens is None or self.cached_tokens > self.input_tokens
        ):
            raise ValueError("cached tokens must be included in observed input tokens")
        if self.reasoning_tokens is not None and (
            self.output_tokens is None or self.reasoning_tokens > self.output_tokens
        ):
            raise ValueError("reasoning tokens must be included in observed output tokens")
        if (
            self.reported_total_tokens is not None
            and self.input_tokens is not None
            and self.output_tokens is not None
            and self.reported_total_tokens != self.input_tokens + self.output_tokens
        ):
            raise ValueError("provider token totals disagree with observed components")
        return self


class CampaignEvent(V2Record):
    record_kind: Literal["campaign-event"] = "campaign-event"
    campaign_id: Digest
    sequence: Count
    previous: Digest | None
    kind: Name
    at_ns: Annotated[int, Field(ge=0, le=2**63 - 1)]
    slot: Name | None = None
    attempt_id: AttemptId | None = None
    generation: Count | None = None
    rollout_id: Digest | None = None
    subject: Digest | None = None
    usage: Usage | None = None
    provider_request: RequestId | None = None
    settlement: ProviderSettlement | None = None


class CampaignStatus(V2Record):
    record_kind: Literal["campaign-status"] = "campaign-status"
    campaign_id: Digest
    planned: Count
    queued: Count
    active: Count
    succeeded: Count
    invalid: Count
    failed: Count
    evaluator_failed: Count
    cancelled: Count
    attempts: Count
    cancellation_requested: bool
    provider_overage: bool
    budget: Usage
    spent: Usage
    reserved: Usage
    unresolved: Usage
    occupied: Resources
    unattributed_tokens: Count


class AcceptedResult(DomainPayload):
    job: CampaignJob
    attempt_id: AttemptId
    generation: Count
    result: AttemptResult


@dataclass(frozen=True, slots=True)
class TransactionTiming:
    write: bool
    wait_ns: int
    held_ns: int
