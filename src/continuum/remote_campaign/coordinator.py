"""Coordinator authority for enrolled workers and immutable remote attempt evidence."""

from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from hmac import compare_digest, digest
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Annotated

from pydantic import Field

from ..campaign import (
    AcceptedResult,
    AttemptResult,
    Campaign,
    Lease,
    WorkerClaimScope,
    WorkerProfile,
)
from ..campaign.runtime import RUNTIME_IMPLEMENTATION
from ..core.canonical import json_bytes
from ..core.errors import ArtifactIntegrityError, CapabilityError, ConfigError, LeaseLost
from ..execution import BranchSpec, CheckpointManifest, LocalStore, Outcome, ProfileSpec
from ..streaming_io import BinarySource, CancelCheck
from ..v2 import BlobRef, DomainPayload, Scored, bytes_identity, decode_record, encode_record
from .artifacts import ArtifactCache, AttemptBundle, SourceBundle, materialize_attempt
from .records import (
    Ack,
    AdmitProvider,
    Advance,
    ClaimReply,
    Complete,
    Fence,
    Grant,
    ProviderGrant,
    RuntimeBuild,
    SettleProvider,
    Stage,
    WorkerRegistration,
)


class WorkerCapacity(DomainPayload):
    """Configured capability and aggregate limits for an authenticated principal."""

    profile: WorkerProfile
    workers: Annotated[int, Field(ge=1, le=32)]


class JobSource(DomainPayload):
    bundle: BlobRef
    profile: ProfileSpec


class Coordinator:
    """Adapt authenticated requests to the existing durable campaign ledger."""

    def __init__(
        self,
        campaign: Campaign,
        artifacts: ArtifactCache,
        *,
        build: RuntimeBuild,
        secret: bytes,
        workers: Mapping[str, WorkerCapacity],
        sources: Mapping[BlobRef, JobSource],
    ) -> None:
        if type(secret) is not bytes or len(secret) < 32 or len(secret) > 64:
            raise ConfigError("remote grant key requires 32–64 secret bytes")
        if not workers or not sources:
            raise ConfigError("remote coordinator requires enrolled workers and prepared plans")
        self.campaign = campaign
        self.artifacts = artifacts
        self._campaign_id = campaign.status().campaign_id
        self._build = RuntimeBuild.model_validate(build)
        self._secret = secret
        self._workers = dict(workers)
        self._sources = dict(sources)
        self._bundles: dict[BlobRef, SourceBundle] = {}
        seeded: set[BlobRef] = set()
        for plan, source in self._sources.items():
            bundle = campaign.store.get(SourceBundle, source.bundle)
            cut = campaign.store.get(CheckpointManifest, bundle.cut)
            branch = campaign.store.get(BranchSpec, plan)
            profile = source.profile
            observed = tuple(
                (item.component_id, item.schema_ref, item.backend_fingerprint)
                for item in cut.components
                if item.component_id != cut.policy.capabilities.context_component_id
            )
            declared = tuple(
                (item.component_id, item.schema_ref, item.backend_fingerprint)
                for item in profile.components
            )
            if (
                bundle.plan != plan
                or branch.parent_cut != bundle.cut
                or branch.experiment_id != cut.lineage.experiment_id
                or (branch.policy, branch.evaluator)
                != (cut.policy.identity, cut.evaluator.identity)
                or (cut.domain, cut.policy, cut.evaluator)
                != (profile.domain, profile.policy, profile.evaluator)
                or observed != declared
            ):
                raise ConfigError("remote source does not match its declared plan and profile")
            self._bundles[plan] = bundle
            for ref in (source.bundle, *bundle.objects):
                if ref not in seeded:
                    artifacts.seed(campaign.store, ref)
                    seeded.add(ref)

    def _token(self, principal: str, attempt_id: str) -> str:
        scope = json_bytes(
            [
                "continuum-remote-v1",
                principal,
                self._campaign_id,
                attempt_id,
                self._build.revision,
                self._build.wheel,
                self._build.lock,
                self._build.version,
            ]
        )
        signature = digest(self._secret, scope, "sha256").hex()
        return f"{attempt_id}.{signature}"

    def _assignment(self, principal: str, token: str) -> tuple[Lease, int]:
        attempt_id, separator, signature = token.partition(".")
        if (
            principal not in self._workers
            or not separator
            or len(token) != 101
            or not token.isascii()
            or len(signature) != 64
            or not compare_digest(self._token(principal, attempt_id), token)
        ):
            raise CapabilityError("remote grant does not belong to this worker")
        assigned = self.campaign.worker_assignment(principal, attempt_id)
        if assigned is None or assigned[0].job.plan not in self._sources:
            raise CapabilityError("remote grant has no enrolled campaign assignment")
        return assigned

    def _negotiate(self, principal: str, registration: WorkerRegistration) -> WorkerClaimScope:
        capacity = self._workers.get(principal)
        if capacity is None or registration.build != self._build:
            raise CapabilityError("remote worker is not enrolled for this exact runtime build")
        plans = frozenset(
            plan for plan, source in self._sources.items() if registration.profile == source.profile
        )
        if not plans or RUNTIME_IMPLEMENTATION not in capacity.profile.implementations:
            raise CapabilityError("remote worker does not provide the exact execution profile")
        return WorkerClaimScope(owner=principal, workers=capacity.workers, plans=plans)

    def _claim(self, principal: str, registration: WorkerRegistration) -> ClaimReply:
        scope = self._negotiate(principal, registration)
        capacity = self._workers[principal]
        # This service executes only the generic runtime binding.
        profile = WorkerProfile(
            implementations=(RUNTIME_IMPLEMENTATION,), resources=capacity.profile.resources
        )
        lease = self.campaign.claim(profile, scope=scope)
        if lease is None:
            return ClaimReply()
        return ClaimReply(
            grant=Grant(
                campaign_id=lease.campaign_id,
                attempt_id=lease.attempt_id,
                generation=lease.generation,
                job=lease.job,
                token=self._token(principal, lease.attempt_id),
                source=self._sources[lease.job.plan].bundle,
                lease_ms=self.campaign.policy().lease_ms,
            )
        )

    def _ack(self, lease: Lease) -> Ack:
        return Ack(remaining_ns=self.campaign.authorization_remaining(lease))

    def _checked(self, lease: Lease, *, phase: str | None = None) -> bool:
        self.campaign.authorization_remaining(lease, phase=phase)
        return False

    def _stage(self, lease: Lease, bundle: AttemptBundle) -> None:
        self.campaign.authorization_remaining(lease, phase="committing")
        if (
            bundle.source != self._sources[lease.job.plan].bundle
            or not bundle.events
            or any(
                event.lineage.attempt_id != lease.attempt_id
                or event.lineage.branch_id != lease.job.plan.digest
                for event in bundle.events
            )
        ):
            raise ArtifactIntegrityError("result inventory is outside the granted attempt scope")
        encoded = encode_record(bundle)
        expected = BlobRef(digest=bytes_identity(encoded), size=len(encoded))
        existing = self.campaign.worker_result(lease)
        if existing is not None and existing != expected:
            raise ArtifactIntegrityError("worker attempt already staged a different result")
        self.campaign.stage_worker_result(lease, self.campaign.store.put_blob(encoded))

    def _complete(self, lease: Lease, result: AttemptResult) -> None:
        if result.status != "succeeded":
            if result.artifact is not None or result.retryable:
                raise CapabilityError(
                    "worker failure cannot publish evidence or choose retry policy"
                )
            self.campaign.complete(lease, result)
            return
        if result.artifact != self.campaign.worker_result(lease) or result.artifact is None:
            raise ArtifactIntegrityError("remote commit differs from its exact staged inventory")
        if self.campaign.acknowledges(lease, result):
            return
        try:
            self.campaign.authorization_remaining(lease, phase="committing")
            bundle = self.campaign.store.get(AttemptBundle, result.artifact)
            self._proof(lease, bundle, cancelled=lambda: self._checked(lease, phase="committing"))
            actions = sum(event.kind == "action_admitted" for event in bundle.events)
            self.campaign.complete(lease, result, expected_actions=actions)
        except LeaseLost:
            if not self.campaign.acknowledges(lease, result):
                raise

    def _proof(
        self, lease: Lease, bundle: AttemptBundle, *, cancelled: CancelCheck | None = None
    ) -> Outcome:
        source_ref = self._sources[lease.job.plan].bundle
        source = self._bundles[lease.job.plan]
        with TemporaryDirectory(
            prefix="continuum-remote-proof-", dir=self.campaign.path
        ) as directory:
            proof = LocalStore(Path(directory))
            for ref in dict.fromkeys((source_ref, *source.objects, *bundle.objects)):
                if not self.artifacts.materialize(proof, ref, cancelled=cancelled):
                    raise ArtifactIntegrityError("remote result references a missing staged object")
            outcome = materialize_attempt(proof, source_ref, bundle, attempt_id=lease.attempt_id)
        if not isinstance(outcome.evaluation.result, Scored):
            raise ArtifactIntegrityError("remote evidence does not have a verified scored result")
        return outcome

    def audit_outcome(self, accepted: AcceptedResult) -> Outcome:
        """Reconstruct a scored attempt from a durable campaign receipt and retained objects."""
        lease = Lease(self._campaign_id, accepted.job, accepted.attempt_id, accepted.generation)
        result = accepted.result
        if (
            result.status != "succeeded"
            or result.artifact is None
            or not self.campaign.acknowledges(lease, result)
        ):
            raise ArtifactIntegrityError("accepted result does not name a completed remote score")
        return self._proof(lease, self.campaign.store.get(AttemptBundle, result.artifact))

    def dispatch(self, principal: str, route: str, body: bytes) -> bytes:
        """Handle one canonical message from an already authenticated worker."""
        match route:
            case "register":
                self._negotiate(principal, decode_record(WorkerRegistration, body))
                return encode_record(Ack())
            case "claim":
                return encode_record(
                    self._claim(principal, decode_record(WorkerRegistration, body))
                )
            case "phase":
                phase = decode_record(Advance, body)
                lease, _ = self._assignment(principal, phase.token)
                try:
                    self.campaign.advance(lease, phase.phase)
                except ConfigError as error:
                    raise LeaseLost("remote attempt tried to repeat or skip a phase") from error
            case "admit-provider":
                admission = decode_record(AdmitProvider, body)
                if admission.admission.money is not None:
                    raise CapabilityError("metered provider dispatch requires the local controller")
                lease, _ = self._assignment(principal, admission.token)
                ticket = self.campaign.admit_provider(lease, admission.admission)
                return encode_record(
                    ProviderGrant(
                        ticket=ticket, remaining_ns=self.campaign.authorization_remaining(lease)
                    )
                )
            case "settle-provider":
                settlement = decode_record(SettleProvider, body)
                if settlement.settlement.billing != "offline_no_billing":
                    raise CapabilityError(
                        "metered provider settlement requires the local controller"
                    )
                lease, _ = self._assignment(principal, settlement.token)
                if (settlement.ticket.attempt_id, settlement.ticket.campaign_id) != (
                    lease.attempt_id,
                    lease.campaign_id,
                ):
                    raise CapabilityError("provider ticket differs from the granted attempt")
                self.campaign.settle_provider(settlement.ticket, settlement.settlement)
                return encode_record(Ack())
            case "stage":
                stage = decode_record(Stage, body)
                lease, _ = self._assignment(principal, stage.token)
                self._stage(lease, stage.bundle)
            case "complete":
                completion = decode_record(Complete, body)
                lease, _ = self._assignment(principal, completion.token)
                self._complete(lease, completion.result)
                return encode_record(Ack())
            case "check" | "heartbeat" | "admit-action":
                lease, deadline = self._assignment(principal, decode_record(Fence, body).token)
                if route == "heartbeat":
                    self.campaign.heartbeat(lease, maximum_expiry_ns=deadline)
                elif route == "admit-action":
                    self.campaign.admit_action(lease)
            case _:
                raise ConfigError("unknown campaign control route")
        return encode_record(self._ack(lease))

    @contextmanager
    def open_download(self, principal: str, token: str, ref: BlobRef) -> Iterator[BinarySource]:
        lease, _ = self._assignment(principal, token)
        source = self._sources[lease.job.plan]
        if ref != source.bundle and ref not in self._bundles[lease.job.plan].objects:
            raise CapabilityError("object is outside the granted source inventory")
        self.campaign.check(lease)
        with self.artifacts.open(ref, cancelled=lambda: self._checked(lease)) as handle:
            yield handle

    def receive_upload(
        self, principal: str, token: str, ref: BlobRef, source: BinarySource
    ) -> None:
        lease, _ = self._assignment(principal, token)
        self.campaign.authorization_remaining(lease, phase="committing")
        staged = self.campaign.worker_result(lease)
        if staged is None or ref not in self.campaign.store.get(AttemptBundle, staged).objects:
            raise CapabilityError("object is outside the granted result inventory")
        self.artifacts.receive(
            ref, source, cancelled=lambda: self._checked(lease, phase="committing")
        )
