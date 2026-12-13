"""Run registered generic branches in private scratch under a remote campaign grant."""

import time
from contextlib import AbstractContextManager
from dataclasses import dataclass
from io import BytesIO
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Protocol

from ..artifacts import check_directory
from ..campaign import (
    AttemptResult,
    Lease,
    Phase,
    ProviderAdmission,
    ProviderSettlement,
    ProviderTicket,
)
from ..campaign.runner import classify_execution_error
from ..campaign.runtime import execute_runtime_attempt
from ..core.errors import (
    ArtifactIntegrityError,
    ArtifactWriteError,
    CapabilityError,
    JobCancelled,
    LeaseLost,
)
from ..execution import BranchSpec, Deadline, Experiment, LocalStore, ProfileRegistry
from ..streaming_io import BinarySource
from ..v2 import BlobRef, decode_record, encode_record
from ..v2.records import V2Record
from .artifacts import ArtifactCache, AttemptBundle, SourceBundle, materialize_source, pack_attempt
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


class Transport(Protocol):
    """Bounded authenticated transport used by a single worker.

    Each artifact request authenticates the principal and checks the grant's
    assignment, current lease, cancellation, and object inventory. Downloads
    enforce the grant while preparing verified content. Uploads require the
    committing phase and enforce the grant through verified publication.
    """

    def request(self, route: str, body: bytes) -> bytes: ...
    def download(self, token: str, ref: BlobRef) -> AbstractContextManager[BinarySource]: ...
    def upload(self, token: str, ref: BlobRef, source: BinarySource) -> None: ...


class _RemoteAttempt:
    def __init__(self, transport: Transport, grant: Grant, store: LocalStore) -> None:
        self.transport = transport
        self.grant = grant
        self.lease: Lease = grant.lease()
        self.store = store
        self.deadline = Deadline.after(grant.job.timeout_ms / 1000)
        self._renew_ns = grant.lease_ms * 1_000_000 // 3
        self._last_renewal = time.monotonic_ns()
        self._restore_started: int | None = None
        self.restoration_ns: int = 0

    def _timely(self, started: int, remaining_ns: int | None) -> None:
        self.deadline.check()
        if remaining_ns is None or time.monotonic_ns() - started >= remaining_ns:
            raise LeaseLost("remote authorization was absent or expired in transit")

    def _checked_ack(self, route: str, record: V2Record) -> None:
        self.deadline.check()
        started = time.monotonic_ns()
        reply = decode_record(Ack, self.transport.request(route, encode_record(record)))
        self._timely(started, reply.remaining_ns)

    def renew_if_due(self) -> bool:
        self.deadline.check()
        now = time.monotonic_ns()
        if now - self._last_renewal < self._renew_ns:
            return False
        self._checked_ack("heartbeat", Fence(token=self.grant.token))
        self._last_renewal = now
        return True

    def check(self) -> None:
        if not self.renew_if_due():
            self._checked_ack("check", Fence(token=self.grant.token))

    def phase(self, name: Phase) -> None:
        self.renew_if_due()
        self._checked_ack("phase", Advance(token=self.grant.token, phase=name))
        now = time.perf_counter_ns()
        if name == "restoring":
            self._restore_started = now
        elif name == "running" and self._restore_started is not None:
            self.restoration_ns = now - self._restore_started

    def admit_action(self) -> None:
        self.renew_if_due()
        self._checked_ack("admit-action", Fence(token=self.grant.token))

    def admit_provider(self, admission: ProviderAdmission) -> ProviderTicket:
        self.renew_if_due()
        started = time.monotonic_ns()
        record = AdmitProvider(token=self.grant.token, admission=admission)
        reply = decode_record(
            ProviderGrant, self.transport.request("admit-provider", encode_record(record))
        )
        try:
            self._timely(started, reply.remaining_ns)
        except (LeaseLost, JobCancelled):
            self.settle_provider(reply.ticket, ProviderSettlement(status="not_dispatched"))
            raise
        return reply.ticket

    def settle_provider(self, ticket: ProviderTicket, settlement: ProviderSettlement) -> None:
        if (ticket.attempt_id, ticket.campaign_id) != (
            self.lease.attempt_id,
            self.lease.campaign_id,
        ):
            raise ArtifactIntegrityError("provider ticket differs from its leased attempt")
        record = SettleProvider(token=self.grant.token, ticket=ticket, settlement=settlement)
        decode_record(Ack, self.transport.request("settle-provider", encode_record(record)))

    def local_deadline(self) -> bool:
        self.deadline.check()
        return False

    def stage(self, bundle: AttemptBundle) -> None:
        self._checked_ack("stage", Stage(token=self.grant.token, bundle=bundle))


@dataclass(slots=True)
class _MeasuredReader:
    inner: BinarySource
    bytes_read: int = 0

    def read(self, size: int, /) -> bytes:
        data = self.inner.read(size)
        self.bytes_read += len(data)
        return data


@dataclass(slots=True)
class _TransferCounters:
    hit: int = 0
    miss: int = 0
    downloaded_bytes: int = 0
    uploaded_bytes: int = 0
    download_ns: int = 0
    upload_ns: int = 0
    source_materialization_ns: int = 0
    branch_ns: int = 0


@dataclass(frozen=True, slots=True)
class WorkerExecution:
    grant: Grant
    result: AttemptResult
    hits: int
    misses: int
    downloaded_bytes: int
    uploaded_bytes: int
    download_ns: int
    upload_ns: int
    source_materialization_ns: int
    restoration_ns: int
    branch_ns: int
    elapsed_ns: int


class Worker:
    """An enrolled runtime that creates one scratch tree per granted attempt."""

    def __init__(
        self,
        transport: Transport,
        cache: ArtifactCache,
        scratch: Path,
        *,
        build: RuntimeBuild,
        registry: ProfileRegistry,
        boot: str,
    ) -> None:
        self.transport = transport
        self.cache = cache
        self.scratch = scratch
        self.registry = registry
        self.build = RuntimeBuild.model_validate(build)
        self.boot = boot

    def _registration(self, profile: str) -> WorkerRegistration:
        return WorkerRegistration(
            build=self.build, profile=self.registry.describe(profile), boot=self.boot
        )

    def register(self, profile: str) -> None:
        record = self._registration(profile)
        decode_record(Ack, self.transport.request("register", encode_record(record)))

    def claim(self, profile: str) -> Grant | None:
        record = self._registration(profile)
        return decode_record(
            ClaimReply, self.transport.request("claim", encode_record(record))
        ).grant

    def complete(self, grant: Grant, result: AttemptResult) -> None:
        """Publish or repeat one exact result receipt, without starting the attempt again."""
        record = Complete(token=grant.token, result=result)
        decode_record(Ack, self.transport.request("complete", encode_record(record)))

    def _fetch(self, attempt: _RemoteAttempt, ref: BlobRef, counts: _TransferCounters) -> None:
        if self.cache.materialize(attempt.store, ref, cancelled=attempt.local_deadline):
            counts.hit += 1
            return
        counts.miss += 1
        attempt.renew_if_due()
        started = time.perf_counter_ns()
        with self.transport.download(attempt.grant.token, ref) as source:
            measured = _MeasuredReader(source)
            try:
                self.cache.receive(ref, measured, cancelled=attempt.local_deadline)
            finally:
                counts.downloaded_bytes += measured.bytes_read
                counts.download_ns += time.perf_counter_ns() - started
        if not self.cache.materialize(attempt.store, ref, cancelled=attempt.local_deadline):
            raise ArtifactIntegrityError("verified transfer was not retained in the worker cache")

    def _execute(
        self, attempt: _RemoteAttempt, profile: str, directory: Path, counts: _TransferCounters
    ) -> AttemptResult:
        grant = attempt.grant
        attempt.check()
        self._fetch(attempt, grant.source, counts)
        source = attempt.store.get(SourceBundle, grant.source)
        if source.plan != grant.job.plan:
            raise ArtifactIntegrityError("source inventory does not bind the granted branch plan")
        for ref in source.objects:
            self._fetch(attempt, ref, counts)
        started = time.perf_counter_ns()
        materialize_source(attempt.store, source)
        counts.source_materialization_ns = time.perf_counter_ns() - started
        plan = attempt.store.get(BranchSpec, grant.job.plan)
        binding = self.registry.create(profile, directory / "workspace")
        experiment = Experiment(
            attempt.store,
            binding.domain,
            binding.policy,
            binding.evaluator,
            experiment_id=plan.experiment_id,
        )
        declared = self.registry.describe(profile)
        if (
            experiment.domain_identity,
            experiment.policy_spec,
            experiment.evaluator_descriptor,
            experiment.component_slots,
        ) != (declared.domain, declared.policy, declared.evaluator, declared.components):
            raise CapabilityError("worker runtime bindings differ from registered declarations")
        started = time.perf_counter_ns()
        result = execute_runtime_attempt(attempt, experiment)
        counts.branch_ns = time.perf_counter_ns() - started
        if result.status != "succeeded":
            return result
        if result.artifact is None:
            raise ArtifactIntegrityError("scored runtime attempt lacks its exact outcome reference")
        reference, bundle = pack_attempt(
            attempt.store, grant.source, grant.attempt_id, result.artifact
        )
        attempt.stage(bundle)
        for ref in bundle.objects:
            reader = _MeasuredReader(BytesIO(attempt.store.get_blob(ref)))
            attempt.renew_if_due()
            started = time.perf_counter_ns()
            try:
                self.transport.upload(grant.token, ref, reader)
            finally:
                counts.uploaded_bytes += reader.bytes_read
                counts.upload_ns += time.perf_counter_ns() - started
        return AttemptResult(status="succeeded", artifact=reference)

    def execute(self, grant: Grant, profile: str) -> WorkerExecution:
        """Restore in isolation, stage verified evidence, and submit the exact campaign result."""
        started = time.perf_counter_ns()
        counts = _TransferCounters()
        restoration_ns = 0
        check_directory(self.scratch, create=True)
        try:
            with TemporaryDirectory(prefix=f"{grant.attempt_id}-", dir=self.scratch) as scratch:
                directory = Path(scratch)
                attempt = _RemoteAttempt(self.transport, grant, LocalStore(directory))
                result = self._execute(attempt, profile, directory, counts)
                restoration_ns = attempt.restoration_ns
            if result.status != "cancelled":
                attempt.check()
        except (LeaseLost, ArtifactWriteError, OSError):
            # Transport or I/O interruption has no winner acknowledgement. The coordinator
            # expires the grant and makes the only retry decision against its retained usage.
            raise
        except Exception as error:
            result = classify_execution_error(error)
        self.complete(grant, result)
        return WorkerExecution(
            grant,
            result,
            counts.hit,
            counts.miss,
            counts.downloaded_bytes,
            counts.uploaded_bytes,
            counts.download_ns,
            counts.upload_ns,
            counts.source_materialization_ns,
            restoration_ns,
            counts.branch_ns,
            time.perf_counter_ns() - started,
        )
