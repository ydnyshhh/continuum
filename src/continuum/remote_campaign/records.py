"""Canonical, capability-scoped control messages for trusted remote campaigns."""

from typing import Annotated, Literal

from pydantic import Field, StringConstraints

from ..campaign import AttemptResult, CampaignJob, Lease, Phase, ProviderAdmission
from ..campaign.records import AttemptId, ProviderSettlement, ProviderTicket
from ..execution.sdk import ProfileSpec
from ..v2 import BlobRef, DomainPayload
from ..v2.records import Digest, V2Record
from .artifacts import AttemptBundle

type GrantToken = Annotated[str, StringConstraints(pattern=r"^att_[0-9a-f]{32}\.[0-9a-f]{64}$")]
type DurationNs = Annotated[int, Field(ge=0, le=600_000_000_000)]


class RuntimeBuild(DomainPayload):
    """Provisioned runtime identity expected by both the coordinator and the worker."""

    revision: Annotated[str, StringConstraints(pattern=r"^[0-9a-f]{40}$")]
    wheel: Digest
    lock: Digest
    version: Annotated[str, StringConstraints(min_length=1, max_length=40)]


class WorkerRegistration(V2Record):
    record_kind: Literal["remote-registration"] = "remote-registration"
    build: RuntimeBuild
    profile: ProfileSpec
    boot: Digest


class Grant(DomainPayload):
    campaign_id: Digest
    attempt_id: AttemptId
    generation: Annotated[int, Field(ge=1, le=8)]
    job: CampaignJob
    source: BlobRef
    token: GrantToken
    lease_ms: Annotated[int, Field(ge=50, le=600_000)]

    def lease(self) -> Lease:
        return Lease(self.campaign_id, self.job, self.attempt_id, self.generation)


class ClaimReply(V2Record):
    record_kind: Literal["remote-claim"] = "remote-claim"
    grant: Grant | None = None


class _Scoped(V2Record):
    token: GrantToken


class Fence(_Scoped):
    record_kind: Literal["remote-fence"] = "remote-fence"


class Advance(_Scoped):
    record_kind: Literal["remote-advance"] = "remote-advance"
    phase: Phase


class AdmitProvider(_Scoped):
    record_kind: Literal["remote-provider-admit"] = "remote-provider-admit"
    admission: ProviderAdmission


class SettleProvider(_Scoped):
    record_kind: Literal["remote-provider-settle"] = "remote-provider-settle"
    ticket: ProviderTicket
    settlement: ProviderSettlement


class Stage(_Scoped):
    record_kind: Literal["remote-stage"] = "remote-stage"
    bundle: AttemptBundle


class Complete(_Scoped):
    record_kind: Literal["remote-complete"] = "remote-complete"
    result: AttemptResult


class Ack(V2Record):
    record_kind: Literal["remote-ack"] = "remote-ack"
    remaining_ns: DurationNs | None = None


class ProviderGrant(V2Record):
    record_kind: Literal["remote-provider-ticket"] = "remote-provider-ticket"
    ticket: ProviderTicket
    remaining_ns: DurationNs
