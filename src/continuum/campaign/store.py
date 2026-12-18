"""Single-host campaign transactions, lease fences and immutable admission evidence."""

import hashlib
import sqlite3
import time
from collections.abc import Callable, Iterable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, cast
from uuid import uuid4

from ..artifacts import check_directory
from ..attempt_storage import reclaim
from ..core.canonical import json_bytes
from ..core.errors import (
    ArtifactIntegrityError,
    ArtifactWriteError,
    BudgetExceeded,
    ConfigError,
    JobCancelled,
    LeaseLost,
)
from ..execution import Deadline, LocalStore
from ..local_sqlite import private_sqlite_file
from ..v2 import (
    BlobRef,
    ImplementationRef,
    Payload,
    bytes_identity,
    decode_record,
    encode_record,
    record_identity,
)
from . import _canary, _money
from ._canary import (
    CanaryAudit,
    CanaryBinding,
    CanaryMissingSource,
    CanaryRequestBinding,
    CanarySlot,
)
from .monetary import MonetaryPolicy, MonetaryStatus
from .records import (
    PHASES,
    AcceptedResult,
    AttemptResult,
    CampaignEvent,
    CampaignJob,
    CampaignPolicy,
    CampaignStatus,
    Lease,
    Phase,
    ProviderAdmission,
    ProviderSettlement,
    ProviderTicket,
    Resources,
    TransactionTiming,
    Usage,
    WorkerClaimScope,
    WorkerProfile,
    rollout_identity,
)

if TYPE_CHECKING:
    from .runner import Execute

_ACTIVE = ("leased", *PHASES)
_STATES = (
    "queued",
    "retry",
    *_ACTIVE,
    "succeeded",
    "invalid",
    "failed",
    "evaluator_failed",
    "cancelled",
)
_MAX_JOBS = 10_000
_MAX_REQUESTS_PER_ATTEMPT = 512
_MONETARY_DEFERRED = AttemptResult(
    status="failed", reason="monetary_admission_paused", retryable=True
)
_WORKER_LEASES = """
CREATE TABLE IF NOT EXISTS worker_leases (
    attempt TEXT PRIMARY KEY REFERENCES attempts(id),
    owner TEXT NOT NULL,
    deadline INTEGER NOT NULL CHECK (deadline >= 0),
    staged_result BLOB
) STRICT;
"""
_SCHEMA = """
CREATE TABLE campaign (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
    id TEXT NOT NULL,
    policy BLOB NOT NULL,
    policy_hash TEXT NOT NULL,
    reserved TEXT NOT NULL,
    spent TEXT NOT NULL,
    unresolved TEXT NOT NULL,
    unattributed INTEGER NOT NULL DEFAULT 0 CHECK (unattributed >= 0),
    cancelled INTEGER NOT NULL DEFAULT 0,
    overage INTEGER NOT NULL DEFAULT 0,
    last_clock INTEGER NOT NULL CHECK (last_clock >= 0)
) STRICT;
CREATE TABLE jobs (
    ordinal INTEGER PRIMARY KEY,
    slot TEXT NOT NULL UNIQUE,
    implementation TEXT NOT NULL,
    spec BLOB NOT NULL,
    state TEXT NOT NULL,
    generation INTEGER NOT NULL DEFAULT 0,
    attempt TEXT,
    expires INTEGER NOT NULL DEFAULT 0,
    ready INTEGER NOT NULL DEFAULT 0
) STRICT;
CREATE INDEX jobs_ready ON jobs(ready, ordinal) WHERE state IN ('queued','retry');
CREATE INDEX jobs_active ON jobs(expires) WHERE expires > 0;
CREATE TABLE attempts (
    id TEXT PRIMARY KEY,
    slot TEXT NOT NULL REFERENCES jobs(slot),
    generation INTEGER NOT NULL,
    active INTEGER NOT NULL DEFAULT 1 CHECK (active IN (0,1,2)),
    local_usage TEXT NOT NULL,
    result BLOB,
    UNIQUE(slot, generation)
) STRICT;
CREATE UNIQUE INDEX accepted_slots ON attempts(slot) WHERE result IS NOT NULL AND active = 2;
CREATE TABLE provider (
    attempt TEXT NOT NULL REFERENCES attempts(id),
    request TEXT NOT NULL,
    admission BLOB NOT NULL,
    settlement BLOB,
    PRIMARY KEY(attempt, request)
) STRICT;
CREATE TABLE events (
    sequence INTEGER PRIMARY KEY CHECK (sequence > 0),
    hash TEXT NOT NULL,
    body BLOB NOT NULL
) STRICT;
PRAGMA user_version = 1;
"""


class _ClockReversed(LeaseLost):
    """An observed reversal requires a durable fence before returning to the worker."""


@dataclass(frozen=True, slots=True)
class _Settings:
    campaign_id: str
    policy: CampaignPolicy
    reserved: Usage
    spent: Usage
    unresolved: Usage
    unattributed: int
    cancelled: bool
    overage: bool
    last_clock: int


@dataclass(frozen=True, slots=True)
class _Exposure:
    spent: Usage = Usage()
    unresolved: Usage = Usage()
    unattributed: int = 0

    def __add__(self, other: "_Exposure") -> "_Exposure":
        return _Exposure(
            self.spent + other.spent,
            self.unresolved + other.unresolved,
            self.unattributed + other.unattributed,
        )


def _provider_accounting(
    admission: ProviderAdmission,
    settlement: ProviderSettlement | None,
) -> _Exposure:
    if settlement is None or settlement.status == "unknown":
        return _Exposure(unresolved=admission.exposure)
    if settlement.status == "not_dispatched":
        return _Exposure()
    input_tokens, output_tokens = settlement.input_tokens, settlement.output_tokens
    known = Usage(
        model_requests=1, input_tokens=input_tokens or 0, output_tokens=output_tokens or 0
    )
    missing = Usage(
        input_tokens=admission.input_tokens if input_tokens is None else 0,
        output_tokens=admission.output_tokens if output_tokens is None else 0,
    )
    extra = max(
        0, (settlement.reported_total_tokens or 0) - known.input_tokens - known.output_tokens
    )
    return _Exposure(known, missing, extra)


def _implementation(value: ImplementationRef) -> str:
    return bytes_identity(json_bytes(value.model_dump(mode="json")))


def _usage_identity(usage: Usage) -> str:
    return bytes_identity(json_bytes(usage.model_dump(mode="json")))


def _require_uninitialized(db: sqlite3.Connection) -> None:
    version = db.execute("PRAGMA user_version").fetchone()
    first_object = db.execute("SELECT name FROM sqlite_master LIMIT 1").fetchone()
    if version != (0,) or first_object is not None:
        raise ConfigError("campaign registry already exists or contains foreign data")


def _initialize_wal(db: sqlite3.Connection) -> None:
    # A journal-mode transition can fail before SQLite runs its busy handler.
    deadline = time.monotonic() + 30
    while True:
        try:
            _require_uninitialized(db)
            if db.execute("PRAGMA journal_mode").fetchone() != ("wal",):
                if db.execute("PRAGMA journal_mode=WAL").fetchone() != ("wal",):
                    raise ArtifactIntegrityError("campaign registry requires SQLite WAL")
            return
        except sqlite3.OperationalError as error:
            code = error.sqlite_errorcode & 0xFF
            if code not in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED):
                raise
            if time.monotonic() >= deadline:
                raise
            time.sleep(0.01)


class Campaign:
    """One trusted local campaign. The registry grants authority, the store holds its evidence."""

    def __init__(
        self,
        path: Path,
        *,
        clock_ns: Callable[[], int] = time.monotonic_ns,
        on_transaction: Callable[[TransactionTiming], None] | None = None,
    ) -> None:
        self.path = path.absolute()
        self.store = LocalStore(self.path)
        self._database = self.path / "campaign.sqlite3"
        self._clock = clock_ns
        self._on_transaction = on_transaction

    @contextmanager
    def _transaction(
        self,
        *,
        write: bool = True,
        create: bool = False,
    ) -> Iterator[sqlite3.Connection]:
        check_directory(self.path, create=create)
        for suffix in ("", "-wal", "-shm", "-journal"):
            path = self._database.with_name(self._database.name + suffix)
            if not private_sqlite_file(path) and not suffix and not create:
                raise ConfigError("campaign registry is missing")
        wait_started = lock_acquired = lock_released = 0
        try:
            mode = "rwc" if create else "rw"
            connection = sqlite3.connect(
                f"{self._database.as_uri()}?mode={mode}",
                uri=True,
                isolation_level=None,
                timeout=30,
            )
            try:
                if create:
                    _initialize_wal(connection)
                connection.execute("PRAGMA foreign_keys=ON")
                connection.execute("PRAGMA synchronous=FULL")
                connection.execute("PRAGMA wal_autocheckpoint=0")
                if connection.execute("PRAGMA journal_mode").fetchone() != ("wal",):
                    raise ArtifactIntegrityError("campaign registry requires SQLite WAL")
                wait_started = time.perf_counter_ns()
                connection.execute("BEGIN IMMEDIATE" if write else "BEGIN")
                lock_acquired = time.perf_counter_ns()
                if create:
                    _require_uninitialized(connection)
                elif connection.execute("PRAGMA user_version").fetchone() != (1,):
                    raise ArtifactIntegrityError("unsupported campaign registry schema")
                yield connection
                connection.commit()
                lock_released = time.perf_counter_ns()
            finally:
                if lock_acquired and not lock_released:
                    connection.rollback()
                    lock_released = time.perf_counter_ns()
                connection.close()
        except _ClockReversed:
            with self._transaction() as recovery:
                self._expire(recovery, force=True)
            raise
        except sqlite3.IntegrityError as error:
            raise ArtifactIntegrityError("campaign registry constraint failed") from error
        except sqlite3.Error as error:
            raise ArtifactWriteError("campaign registry transaction failed") from error
        finally:
            if self._on_transaction is not None and lock_acquired and lock_released:
                timing = TransactionTiming(
                    write, lock_acquired - wait_started, lock_released - lock_acquired
                )
                try:
                    self._on_transaction(timing)
                except Exception:
                    # Telemetry cannot change a committed decision or prevent a rollback.
                    pass

    @classmethod
    def create(
        cls,
        path: Path,
        policy: CampaignPolicy,
        jobs: Iterable[CampaignJob],
        *,
        clock_ns: Callable[[], int] = time.monotonic_ns,
        on_transaction: Callable[[TransactionTiming], None] | None = None,
    ) -> "Campaign":
        campaign = cls(path, clock_ns=clock_ns, on_transaction=on_transaction)
        policy = CampaignPolicy.model_validate(policy)
        policy_data = encode_record(policy)
        data = hashlib.sha256(policy_data)
        eligible: list[CampaignJob] = []
        slots: set[str] = set()
        verified: dict[str, BlobRef] = {}
        required = Usage()
        for candidate in jobs:
            job = CampaignJob.model_validate(candidate)
            if (
                len(eligible) == _MAX_JOBS
                or job.slot in slots
                or not job.resources.fits(policy.capacity)
            ):
                raise ConfigError(
                    "campaign contains too many jobs, duplicate slots, or excess capacity"
                )
            required += job.allowance
            if not required.fits(policy.budget):
                raise ConfigError("campaign budget cannot admit its complete initial plan")
            if job.plan.digest not in verified:
                campaign.store.get_blob(job.plan)
                verified[job.plan.digest] = job.plan
            elif job.plan != verified[job.plan.digest]:
                raise ArtifactIntegrityError("campaign plan references disagree")
            slots.add(job.slot)
            eligible.append(job)
            data.update(job.identity.encode("ascii"))
        if not eligible:
            raise ConfigError("campaign plan must contain at least one job")
        if policy.canary is not None:
            _canary.check_roster(campaign.store, policy, tuple(eligible))
        empty = Usage().model_dump_json()
        with campaign._transaction(create=True) as db:
            for statement in _SCHEMA.split(";"):
                if statement.strip():
                    db.execute(statement)
            if policy.money is not None:
                db.execute(_money.SCHEMA)
                db.execute(_money.INDEX)
            if policy.canary is not None:
                db.execute(_canary.SCHEMA)
            db.execute(
                """INSERT INTO campaign(singleton,id,policy,policy_hash,reserved,spent,unresolved,
                                        last_clock) VALUES (1,?,?,?,?,?,?,?)""",
                (
                    "sha256:" + data.hexdigest(),
                    policy_data,
                    bytes_identity(policy_data),
                    empty,
                    empty,
                    empty,
                    campaign._clock(),
                ),
            )
            for ordinal, job in enumerate(eligible):
                db.execute(
                    """INSERT INTO jobs(ordinal,slot,implementation,spec,state)
                       VALUES (?,?,?,?, 'queued')""",
                    (ordinal, job.slot, _implementation(job.implementation), encode_record(job)),
                )
                campaign._append(db, kind="queued", job=job, subject=job.identity)
        return campaign

    @staticmethod
    def _settings(db: sqlite3.Connection) -> _Settings:
        row = cast(
            tuple[str, bytes, str, str, str, int, int, int, int, str],
            db.execute(
                """SELECT id,policy,reserved,spent,unresolved,unattributed,
                          cancelled,overage,last_clock,policy_hash FROM campaign"""
            ).fetchone(),
        )
        if bytes_identity(row[1]) != row[9]:
            raise ArtifactIntegrityError("campaign policy differs from its committed identity")
        return _Settings(
            row[0],
            decode_record(CampaignPolicy, row[1]),
            Usage.model_validate_json(row[2]),
            Usage.model_validate_json(row[3]),
            Usage.model_validate_json(row[4]),
            row[5],
            bool(row[6]),
            bool(row[7]),
            row[8],
        )

    def _append(
        self,
        db: sqlite3.Connection,
        *,
        kind: str,
        lease: Lease | None = None,
        job: CampaignJob | None = None,
        subject: str | None = None,
        usage: Usage | None = None,
        provider_request: str | None = None,
        settlement: ProviderSettlement | None = None,
    ) -> None:
        (campaign_id,) = cast(tuple[str], db.execute("SELECT id FROM campaign").fetchone())
        head = cast(
            tuple[int, str] | None,
            db.execute(
                "SELECT sequence,hash FROM events ORDER BY sequence DESC LIMIT 1"
            ).fetchone(),
        )
        slot_job = lease.job if lease is not None else job
        event = CampaignEvent(
            campaign_id=campaign_id,
            sequence=head[0] + 1 if head else 1,
            previous=head[1] if head else None,
            kind=kind,
            at_ns=self._clock(),
            slot=slot_job.slot if slot_job else None,
            attempt_id=lease.attempt_id if lease else None,
            generation=lease.generation if lease else None,
            rollout_id=rollout_identity(campaign_id, slot_job) if slot_job else None,
            subject=subject,
            usage=usage,
            provider_request=provider_request,
            settlement=settlement,
        )
        content = encode_record(event)
        db.execute(
            "INSERT INTO events VALUES (?,?,?)", (event.sequence, bytes_identity(content), content)
        )

    @staticmethod
    def _occupied(db: sqlite3.Connection) -> tuple[int, Resources]:
        active = cast(
            list[tuple[bytes]], db.execute("SELECT spec FROM jobs WHERE expires > 0").fetchall()
        )
        occupied = Resources()
        for (spec,) in active:
            occupied += decode_record(CampaignJob, spec).resources
        return len(active), occupied

    def claim(
        self, worker: WorkerProfile, *, scope: WorkerClaimScope | None = None
    ) -> Lease | None:
        """Reserve enough capacity for one compatible job before it can execute."""
        worker = WorkerProfile.model_validate(worker)
        if scope is not None:
            scope = WorkerClaimScope.model_validate(scope)
            if self.policy().money is not None:
                raise ConfigError("metered campaigns require the local controller")
        while (lease := self._claim_compatible(worker, scope)) is not None:
            try:
                self.store.get_blob(lease.job.plan)
            except (OSError, ArtifactIntegrityError):
                try:
                    self.complete(lease, AttemptResult(status="invalid", reason="plan_invalid"))
                except (JobCancelled, LeaseLost):
                    return None
            else:
                try:
                    self.check(lease)
                except JobCancelled:
                    try:
                        self.complete(
                            lease,
                            AttemptResult(
                                status="cancelled",
                                reason="campaign_cancelled",
                            ),
                        )
                    except LeaseLost:
                        pass
                    return None
                except LeaseLost:
                    continue
                return lease
        return None

    @staticmethod
    def _worker_occupied(db: sqlite3.Connection, owner: str) -> tuple[int, Resources]:
        db.execute(_WORKER_LEASES)
        rows = cast(
            list[tuple[bytes]],
            db.execute(
                """SELECT jobs.spec FROM jobs
                   JOIN worker_leases ON jobs.attempt=worker_leases.attempt
                   WHERE jobs.expires > 0 AND worker_leases.owner=?""",
                (owner,),
            ).fetchall(),
        )
        occupied = Resources()
        for (spec,) in rows:
            occupied += decode_record(CampaignJob, spec).resources
        return len(rows), occupied

    def _claim_compatible(
        self, worker: WorkerProfile, scope: WorkerClaimScope | None
    ) -> Lease | None:
        with self._transaction() as db:
            self._expire(db)
            settings = self._settings(db)
            active, occupied = self._occupied(db)
            if settings.cancelled or settings.overage or active >= settings.policy.workers:
                return None
            committed = settings.spent + settings.unresolved + settings.reserved
            if not committed.fits(settings.policy.budget):
                return None
            monetary_blocked = self._monetary_blocked(db, settings)
            per_worker = Resources()
            if scope is not None:
                count, per_worker = self._worker_occupied(db, scope.owner)
                if count >= scope.workers:
                    return None
            implementations = tuple(_implementation(item) for item in worker.implementations)
            placeholders = ",".join("?" for _ in implementations)
            rows = db.execute(
                f"""SELECT spec,generation,ordinal FROM jobs WHERE state IN ('queued','retry')
                    AND ready <= ? AND implementation IN ({placeholders})
                    ORDER BY ready, ordinal""",
                (settings.last_clock, *implementations),
            )
            for spec, generation, ordinal in cast(Iterable[tuple[bytes, int, int]], rows):
                job = decode_record(CampaignJob, spec)
                if (
                    job.implementation in worker.implementations
                    and not (monetary_blocked and job.allowance.model_requests)
                    and self._canary_ready(db, settings, job)
                    and job.resources.fits(worker.resources)
                    and (
                        scope is None
                        or (
                            job.plan in scope.plans
                            and (per_worker + job.resources).fits(worker.resources)
                        )
                    )
                    and (occupied + job.resources).fits(settings.policy.capacity)
                    and (committed + job.allowance).fits(settings.policy.budget)
                ):
                    self._verify_queued(db, settings.campaign_id, job, ordinal)
                    return self._claim(db, settings, job, generation, scope)
            return None

    @staticmethod
    def _monetary_blocked(db: sqlite3.Connection, settings: _Settings) -> bool:
        policy = settings.policy.money
        return policy is not None and (
            not _money.window_open(policy) or _money.status(db, policy, blocked=False).blocked
        )

    def _canary_ready(self, db: sqlite3.Connection, settings: _Settings, job: CampaignJob) -> bool:
        if settings.policy.canary is None:
            return True
        slot = self.store.get(CanarySlot, job.plan)
        return slot.arm is None or self._read_canary_binding(db, settings, slot.source) is not None

    def _resolve_missing_canary_sources(self, db: sqlite3.Connection) -> None:
        settings = self._settings(db)
        if settings.policy.canary is None or settings.cancelled:
            return
        missing: dict[str, str] = {}
        dependents: list[tuple[CampaignJob, str, int]] = []
        for encoded, state, ordinal, result in cast(
            list[tuple[bytes, str, int, bytes | None]],
            db.execute(
                """SELECT j.spec,j.state,j.ordinal,a.result FROM jobs j
                   LEFT JOIN attempts a ON j.slot=a.slot AND a.active=2
                   WHERE j.state='queued' OR a.active=2 ORDER BY j.ordinal"""
            ).fetchall(),
        ):
            job = decode_record(CampaignJob, encoded)
            slot = self.store.get(CanarySlot, job.plan)
            if state == "queued" and slot.arm is not None:
                dependents.append((job, slot.source, ordinal))
            elif slot.arm is None and result is not None:
                terminal = decode_record(AttemptResult, result)
                if terminal.status != "succeeded":
                    missing[slot.source] = record_identity(terminal)
        for job, source, ordinal in dependents:
            if source not in missing:
                continue
            self._verify_queued(db, settings.campaign_id, job, ordinal)
            changed = db.execute(
                """UPDATE jobs SET state='invalid',ready=0
                   WHERE slot=? AND state='queued' AND generation=0 AND attempt IS NULL""",
                (job.slot,),
            )
            if changed.rowcount != 1:
                raise ArtifactIntegrityError("canary missing-source slot was already leased")
            self._append(db, kind="canary_missing_source", job=job, subject=missing[source])

    @staticmethod
    def _read_canary_binding(
        db: sqlite3.Connection, settings: _Settings, source: str
    ) -> CanaryBinding | None:
        row = cast(
            tuple[bytes, int, str, bytes] | None,
            db.execute(
                """SELECT b.body,b.event,e.hash,e.body FROM canary_bindings b
                   JOIN events e ON b.event=e.sequence WHERE b.source=?""",
                (source,),
            ).fetchone(),
        )
        if row is None:
            return None
        encoded, sequence, event_hash, raw_event = row
        binding = decode_record(CanaryBinding, encoded)
        event = decode_record(CampaignEvent, raw_event)
        if (
            binding.source != source
            or event.sequence != sequence
            or event.campaign_id != settings.campaign_id
            or event.kind != "canary_source_bound"
            or event.subject != bytes_identity(encoded)
            or bytes_identity(raw_event) != event_hash
        ):
            raise ArtifactIntegrityError("canary source binding differs from its campaign event")
        return binding

    def canary_execution_plan(self, lease: Lease) -> tuple[CanarySlot | None, BlobRef | None]:
        """Read the already committed runtime plan for one fenced lease."""
        with self._transaction(write=False) as db:
            self._require(db, lease)
            settings = self._settings(db)
            if settings.policy.canary is None:
                return None, lease.job.plan
            slot = self.store.get(CanarySlot, lease.job.plan)
            if slot.arm is None:
                return slot, slot.source_plan
            binding = self._read_canary_binding(db, settings, slot.source)
            if binding is None:
                raise ConfigError("canary branch has no accepted source binding")
            return slot, binding.branch(slot.arm)

    def bind_canary_source(
        self, source_sample: str, *, cut: BlobRef | None, alternative: Payload | None = None
    ) -> CanaryBinding:
        """Bind this source's planned siblings once after its exact result is accepted."""
        if cut is None and alternative is not None:
            raise ConfigError("an alternative requires the source cut")
        try:
            job_name = _canary.slot_name(source_sample)
        except ValueError as error:
            raise ConfigError("invalid reviewed source identity") from error
        with self._transaction() as db:
            settings = self._settings(db)
            if settings.policy.canary is None or settings.cancelled or settings.overage:
                raise ConfigError("campaign is not available for offline canary bindings")
            row = cast(
                tuple[bytes, str, bytes] | None,
                db.execute(
                    """SELECT j.spec,a.id,a.result FROM jobs j
                       JOIN attempts a ON j.slot=a.slot
                       WHERE j.slot=? AND a.active=2""",
                    (job_name,),
                ).fetchone(),
            )
            if row is None:
                raise ConfigError("canary source must have an accepted campaign result")
            spec, attempt_id, result_data = row
            job = decode_record(CampaignJob, spec)
            source = self.store.get(CanarySlot, job.plan)
            result = decode_record(AttemptResult, result_data)
            if source.arm is not None or source.sample != source_sample:
                raise ConfigError("canary binding needs an exact source slot")
            if result.status != "succeeded" or result.artifact is None:
                raise ConfigError("canary source lacks an accepted scored outcome")
            proof = _canary.source_cut(self.store, source, attempt_id, result.artifact, cut)
            marker = original = alternative_branch = None
            if cut is not None and proof is not None:
                manifest, marker = proof
                original = self.store.put(_canary.construct_branch(self.store, cut, manifest, None))
                if alternative is not None:
                    alternative_branch = self.store.put(
                        _canary.construct_branch(self.store, cut, manifest, alternative)
                    )
            binding = CanaryBinding(
                source=source.source,
                source_attempt=attempt_id,
                outcome=result.artifact,
                cut=cut,
                checkpoint_event=marker,
                original=original,
                alternative=alternative_branch,
            )
            previous = self._read_canary_binding(db, settings, source.source)
            if previous is not None:
                if previous != binding:
                    raise ArtifactIntegrityError("canary source was already bound differently")
                return previous
            self._append(db, kind="canary_source_bound", job=job, subject=record_identity(binding))
            db.execute(
                """INSERT INTO canary_bindings(source,event,body)
                   VALUES (?,(SELECT MAX(sequence) FROM events),?)""",
                (source.source, encode_record(binding)),
            )
            return binding

    def canary_bindings(self) -> tuple[CanaryBinding, ...]:
        """Return every anchored binding in campaign publication order."""
        with self._transaction(write=False) as db:
            settings = self._settings(db)
            if settings.policy.canary is None:
                return ()
            sources = cast(
                list[tuple[str]],
                db.execute("SELECT source FROM canary_bindings ORDER BY event").fetchall(),
            )
            bindings: list[CanaryBinding] = []
            for (source,) in sources:
                binding = self._read_canary_binding(db, settings, source)
                if binding is None:
                    raise ArtifactIntegrityError("canary binding has no campaign event")
                bindings.append(binding)
            return tuple(bindings)

    def canary_sources(self) -> tuple[CanarySlot, ...]:
        """Read the immutable recording jobs in the reviewed roster."""
        with self._transaction(write=False) as db:
            settings = self._settings(db)
            if settings.policy.canary is None:
                raise ConfigError("campaign does not have a reviewed canary roster")
            rows = cast(
                list[tuple[int, bytes]],
                db.execute("SELECT ordinal,spec FROM jobs ORDER BY ordinal").fetchall(),
            )
            jobs = tuple(decode_record(CampaignJob, body) for _, body in rows)
            for (ordinal, _), job in zip(rows, jobs, strict=True):
                self._verify_queued(db, settings.campaign_id, job, ordinal)
            slots = _canary.check_roster(self.store, settings.policy, jobs)
            return tuple(slot for slot in slots.values() if slot.arm is None)

    @staticmethod
    def _verify_queued(
        db: sqlite3.Connection,
        campaign_id: str,
        job: CampaignJob,
        ordinal: int,
    ) -> None:
        row = cast(
            tuple[str, bytes] | None,
            db.execute("SELECT hash,body FROM events WHERE sequence=?", (ordinal + 1,)).fetchone(),
        )
        if row is None or bytes_identity(row[1]) != row[0]:
            raise ArtifactIntegrityError("queued campaign event is absent or corrupt")
        event = decode_record(CampaignEvent, row[1])
        if (
            event.kind != "queued"
            or event.sequence != ordinal + 1
            or event.campaign_id != campaign_id
            or event.slot != job.slot
            or event.subject != job.identity
            or event.rollout_id != rollout_identity(campaign_id, job)
        ):
            raise ArtifactIntegrityError("job differs from its immutable queued plan")

    def _claim(
        self,
        db: sqlite3.Connection,
        settings: _Settings,
        job: CampaignJob,
        generation: int,
        scope: WorkerClaimScope | None,
    ) -> Lease:
        lease = Lease(settings.campaign_id, job, "att_" + uuid4().hex, generation + 1)
        expires = settings.last_clock + settings.policy.lease_ms * 1_000_000
        deadline = settings.last_clock + job.timeout_ms * 1_000_000
        db.execute(
            "UPDATE jobs SET state='leased',generation=?,attempt=?,expires=? WHERE slot=?",
            (
                lease.generation,
                lease.attempt_id,
                min(expires, deadline) if scope is not None else expires,
                job.slot,
            ),
        )
        db.execute(
            "INSERT INTO attempts(id,slot,generation,local_usage) VALUES (?,?,?,?)",
            (lease.attempt_id, job.slot, lease.generation, Usage().model_dump_json()),
        )
        if scope is not None:
            db.execute(
                "INSERT INTO worker_leases(attempt,owner,deadline) VALUES (?,?,?)",
                (lease.attempt_id, scope.owner, deadline),
            )
        db.execute(
            "UPDATE campaign SET reserved=?",
            ((settings.reserved + job.allowance).model_dump_json(),),
        )
        self._append(db, kind="leased", lease=lease, subject=job.identity)
        return lease

    def _require(
        self,
        db: sqlite3.Connection,
        lease: Lease,
        *,
        allow_cancel: bool = False,
        update_clock: bool = True,
    ) -> str:
        row = cast(
            tuple[bytes, str, int, str, int, int, int] | None,
            db.execute(
                """SELECT spec,state,expires,campaign.id,campaign.cancelled,
                          campaign.overage,last_clock
                   FROM jobs CROSS JOIN campaign WHERE slot=? AND attempt=? AND generation=?""",
                (lease.job.slot, lease.attempt_id, lease.generation),
            ).fetchone(),
        )
        now = self._clock()
        if (
            row is None
            or row[1] not in _ACTIVE
            or row[0] != encode_record(lease.job)
            or row[3] != lease.campaign_id
        ):
            raise LeaseLost("campaign attempt lost its lease or plan binding")
        if now < row[6]:
            raise _ClockReversed("campaign lease clock reversed and prior grants were fenced")
        if now >= row[2]:
            raise LeaseLost("campaign attempt lease has expired")
        if row[4] and not allow_cancel:
            raise JobCancelled("campaign cancellation is requested")
        if update_clock:
            db.execute("UPDATE campaign SET last_clock=?", (now,))
        return row[1]

    def check(self, lease: Lease) -> None:
        with self._transaction(write=False) as db:
            self._require(db, lease, update_clock=False)

    def worker_assignment(self, owner: str, attempt_id: str) -> tuple[Lease, int] | None:
        """Look up a trusted worker's durable grant, including after acknowledgement loss."""
        with self._transaction(write=False) as db:
            if (
                db.execute("SELECT 1 FROM sqlite_master WHERE name='worker_leases'").fetchone()
                is None
            ):
                return None
            row = cast(
                tuple[str, bytes, int, int, int] | None,
                db.execute(
                    """SELECT campaign.id,jobs.spec,attempts.generation,jobs.ordinal,
                              worker_leases.deadline
                       FROM attempts JOIN jobs ON jobs.slot = attempts.slot
                       JOIN worker_leases ON worker_leases.attempt = attempts.id CROSS JOIN campaign
                       WHERE attempts.id=? AND worker_leases.owner=?""",
                    (attempt_id, owner),
                ).fetchone(),
            )
            if row is None:
                return None
            campaign_id, spec, generation, ordinal, deadline = row
            job = decode_record(CampaignJob, spec)
            self._verify_queued(db, campaign_id, job, ordinal)
            return Lease(campaign_id, job, attempt_id, generation), deadline

    def stage_worker_result(self, lease: Lease, artifact: BlobRef) -> None:
        """Bind one immutable result inventory to a worker assignment before transfer."""
        self.store.get_blob(artifact)
        recorded = artifact.model_dump_json().encode("utf-8")
        with self._transaction() as db:
            if self._require(db, lease) != "committing":
                raise ConfigError("result staging requires the committing phase")
            prior = db.execute(
                "SELECT staged_result FROM worker_leases WHERE attempt=?", (lease.attempt_id,)
            ).fetchone()
            if prior is None or (prior[0] is not None and prior[0] != recorded):
                raise ArtifactIntegrityError("worker attempt has another staged result")
            if prior[0] is None:
                db.execute(
                    "UPDATE worker_leases SET staged_result=? WHERE attempt=?",
                    (recorded, lease.attempt_id),
                )

    def worker_result(self, lease: Lease) -> BlobRef | None:
        """Get the exact staged object inventory for a granted remote attempt."""
        with self._transaction(write=False) as db:
            row = db.execute(
                "SELECT staged_result FROM worker_leases WHERE attempt=?", (lease.attempt_id,)
            ).fetchone()
            return BlobRef.model_validate_json(row[0]) if row is not None and row[0] else None

    def authorization_remaining(self, lease: Lease, *, phase: str | None = None) -> int:
        """Return remaining coordinator-relative authorization after checking the current fence."""
        with self._transaction(write=False) as db:
            state = self._require(db, lease, update_clock=False)
            if phase is not None and state != phase:
                raise ConfigError("operation requires the exact campaign phase")
            (expires,) = cast(
                tuple[int],
                db.execute("SELECT expires FROM jobs WHERE slot=?", (lease.job.slot,)).fetchone(),
            )
            remaining = expires - self._clock()
            if remaining <= 0:
                raise LeaseLost("campaign attempt lease has expired")
            return remaining

    def heartbeat(self, lease: Lease, *, maximum_expiry_ns: int | None = None) -> None:
        with self._transaction() as db:
            self._require(db, lease)
            settings = self._settings(db)
            expires = self._clock() + settings.policy.lease_ms * 1_000_000
            if maximum_expiry_ns is not None:
                expires = min(expires, maximum_expiry_ns)
            db.execute(
                "UPDATE jobs SET expires=? WHERE slot=?",
                (expires, lease.job.slot),
            )

    def policy(self) -> CampaignPolicy:
        with self._transaction(write=False) as db:
            return self._settings(db).policy

    def advance(self, lease: Lease, *phases: Phase, deadline: Deadline | None = None) -> None:
        if not phases:
            raise ConfigError("at least one campaign phase is required")
        with self._transaction() as db:
            current = self._require(db, lease)
            if deadline is not None:
                deadline.check()
            start = _ACTIVE.index(current) + 1
            if phases != _ACTIVE[start : start + len(phases)]:
                raise ConfigError("campaign phases cannot skip or repeat a boundary")
            for phase in phases:
                self._append(db, kind=phase, lease=lease)
            db.execute("UPDATE jobs SET state=? WHERE slot=?", (phases[-1], lease.job.slot))
            if deadline is not None:
                deadline.check()

    def admit_action(self, lease: Lease, *, deadline: Deadline | None = None) -> None:
        """Durably charge one action admission before allowing its external effect."""
        self._charge_local(
            lease,
            Usage(actions=1),
            kind="action_admitted",
            running=True,
            deadline=deadline,
        )

    def charge_runtime(self, lease: Lease, *, active_ms: int, environment_ms: int = 0) -> None:
        self._charge_local(
            lease,
            Usage(active_ms=active_ms, environment_ms=environment_ms),
            kind="runtime_charged",
        )

    def _charge_local(
        self,
        lease: Lease,
        charge: Usage,
        *,
        kind: str,
        running: bool = False,
        deadline: Deadline | None = None,
    ) -> None:
        with self._transaction() as db:
            phase = self._require(db, lease)
            if running and phase != "running":
                raise ConfigError("actions require the running phase")
            usage = self._local_usage(db, lease.attempt_id) + charge
            provider = self._provider_usage(db, lease.attempt_id)
            if self._settings(db).overage or not (
                usage + provider.spent + provider.unresolved
            ).fits(lease.job.allowance):
                raise BudgetExceeded("attempt usage exceeds its reservation")
            db.execute(
                "UPDATE attempts SET local_usage=? WHERE id=?",
                (usage.model_dump_json(), lease.attempt_id),
            )
            self._append(db, kind=kind, lease=lease, subject=_usage_identity(charge), usage=charge)
            if deadline is not None:
                deadline.check()

    @staticmethod
    def _local_usage(db: sqlite3.Connection, attempt_id: str) -> Usage:
        row = cast(
            tuple[str] | None,
            db.execute("SELECT local_usage FROM attempts WHERE id=?", (attempt_id,)).fetchone(),
        )
        if row is None:
            raise ArtifactIntegrityError("campaign attempt row is missing")
        return Usage.model_validate_json(row[0])

    def _provider_rows(
        self,
        db: sqlite3.Connection,
        attempt_id: str,
    ) -> tuple[tuple[ProviderAdmission, ProviderSettlement | None], ...]:
        rows = cast(
            list[tuple[str, bytes, bytes | None]],
            db.execute(
                """SELECT request, admission, settlement FROM provider WHERE attempt=?
                   ORDER BY request LIMIT ?""",
                (attempt_id, _MAX_REQUESTS_PER_ATTEMPT + 1),
            ).fetchall(),
        )
        if len(rows) > _MAX_REQUESTS_PER_ATTEMPT:
            raise ArtifactIntegrityError("campaign provider ledger exceeded its attempt bound")
        records: list[tuple[ProviderAdmission, ProviderSettlement | None]] = []
        for request, admission, settlement in rows:
            reserved = decode_record(ProviderAdmission, admission)
            if reserved.client_request_id != request:
                raise ArtifactIntegrityError(
                    "campaign provider request differs from its ledger key"
                )
            observed = decode_record(ProviderSettlement, settlement) if settlement else None
            records.append((reserved, observed))
        return tuple(records)

    def provider_records(
        self,
        attempt_id: str,
    ) -> tuple[tuple[ProviderAdmission, ProviderSettlement | None], ...]:
        with self._transaction(write=False) as db:
            return self._provider_rows(db, attempt_id)

    def _provider_usage(self, db: sqlite3.Connection, attempt_id: str) -> _Exposure:
        usage = _Exposure()
        for reserved, observed in self._provider_rows(db, attempt_id):
            usage += _provider_accounting(reserved, observed)
        return usage

    def admit_provider(
        self,
        lease: Lease,
        admission: ProviderAdmission,
        *,
        deadline: Deadline | None = None,
    ) -> ProviderTicket:
        """Reserve a single dispatch and fence further use of its client ID."""
        admission = ProviderAdmission.model_validate(admission)
        with self._transaction() as db:
            if self._require(db, lease) != "running":
                raise ConfigError("provider dispatch requires the running phase")
            settings = self._settings(db)
            monetary = settings.policy.money
            if (monetary is None) != (admission.money is None):
                raise ConfigError(
                    "provider admission requires its matching campaign billing policy"
                )
            rows = self._provider_rows(db, lease.attempt_id)
            if settings.overage or len(rows) >= _MAX_REQUESTS_PER_ATTEMPT:
                raise BudgetExceeded("campaign provider admissions are closed")
            if settings.policy.canary is not None:
                slot = self.store.get(CanarySlot, lease.job.plan)
                if slot.model != admission.model or len(rows) >= len(slot.request_admissions):
                    raise ConfigError("provider admission is outside its frozen canary slot")
                if slot.arm is not None:
                    binding = self._read_canary_binding(db, settings, slot.source)
                    if binding is None or binding.branch(slot.arm) is None:
                        raise ConfigError("canary branch has no authorized concrete plan")
            exposure = _Exposure(self._local_usage(db, lease.attempt_id))
            for prior, settled in rows:
                if prior.client_request_id == admission.client_request_id:
                    raise ArtifactIntegrityError(
                        "provider dispatch requires a fresh client request ID"
                    )
                exposure += _provider_accounting(prior, settled)
            if not (exposure.spent + exposure.unresolved + admission.exposure).fits(
                lease.job.allowance
            ):
                raise BudgetExceeded("provider request would exceed the attempt allowance")
            db.execute(
                "INSERT INTO provider(attempt,request,admission) VALUES (?,?,?)",
                (lease.attempt_id, admission.client_request_id, encode_record(admission)),
            )
            if monetary is not None:
                _money.admit(
                    db, monetary, _money.reserved_entry(monetary, lease.attempt_id, admission)
                )
            ticket = ProviderTicket(
                campaign_id=lease.campaign_id,
                attempt_id=lease.attempt_id,
                client_request_id=admission.client_request_id,
                admission_digest=record_identity(admission),
            )
            self._append(
                db,
                kind="provider_admitted",
                lease=lease,
                subject=ticket.admission_digest,
                provider_request=ticket.client_request_id,
                usage=admission.exposure,
            )
            if deadline is not None:
                deadline.check()
            return ticket

    def mark_provider_dispatch(self, lease: Lease, ticket: ProviderTicket) -> None:
        """Commit the one-shot effect marker before allowing metered transport I/O."""
        ticket = ProviderTicket.model_validate(ticket)
        with self._transaction() as db:
            if self._require(db, lease) != "running":
                raise ConfigError("provider dispatch requires the running phase")
            settings = self._settings(db)
            policy = settings.policy.money
            if policy is None:
                raise ConfigError("metered dispatch requires a local monetary policy")
            if (ticket.campaign_id, ticket.attempt_id) != (lease.campaign_id, lease.attempt_id):
                raise ArtifactIntegrityError("provider dispatch ticket crosses the attempt fence")
            row = cast(
                tuple[bytes] | None,
                db.execute(
                    "SELECT admission FROM provider WHERE attempt=? AND request=?",
                    (ticket.attempt_id, ticket.client_request_id),
                ).fetchone(),
            )
            if row is None or bytes_identity(row[0]) != ticket.admission_digest:
                raise ArtifactIntegrityError(
                    "provider dispatch ticket differs from its reservation"
                )
            _money.check_window(policy, lease.attempt_id)
            if settings.overage:
                raise BudgetExceeded("monetary dispatch is closed after an overage")
            if _money.status(db, policy, blocked=False).blocked:
                raise _money.MonetaryAdmissionPaused(
                    "monetary dispatch is blocked pending reconciliation", lease.attempt_id
                )
            projection = _money.entry(db, ticket.attempt_id, ticket.client_request_id)
            _money.update(db, _money.dispatched(projection))
            self._append(
                db,
                kind="provider_dispatch_attempted",
                lease=lease,
                subject=ticket.admission_digest,
                provider_request=ticket.client_request_id,
            )

    def monetary_status(self) -> MonetaryStatus:
        """Report settled estimates, active reservations, and unresolved USD exposure."""
        with self._transaction(write=False) as db:
            settings = self._settings(db)
            policy = settings.policy.money
            if policy is None:
                raise ConfigError("campaign has no monetary policy")
            blocked = settings.cancelled or settings.overage or not _money.window_open(policy)
            return _money.status(db, policy, blocked=blocked)

    def reconcile_expired_nondispatch(self, ticket: ProviderTicket) -> bool:
        """Release an expired metered admission whose dispatch permit was never committed."""
        ticket = ProviderTicket.model_validate(ticket)
        if self.policy().money is None:
            return False
        events = tuple(event for event in self.audit() if event.attempt_id == ticket.attempt_id)
        request = tuple(
            event for event in events if event.provider_request == ticket.client_request_id
        )
        if (
            not any(
                event.kind == "provider_admitted"
                and event.campaign_id == ticket.campaign_id
                and event.subject == ticket.admission_digest
                for event in request
            )
            or any(event.kind == "provider_dispatch_attempted" for event in request)
            or not any(event.kind == "lease_expired" for event in events)
            or not any(event.kind in ("failed", "cancelled", "retried") for event in events)
        ):
            return False
        # The committed expiry and terminal result fence subsequent markers. Settlement
        # also checks the current monetary projection and never replaces observed facts.
        self.settle_provider(
            ticket, ProviderSettlement(status="not_dispatched", billing="tariff_estimate")
        )
        return True

    def settle_provider(self, ticket: ProviderTicket, settlement: ProviderSettlement) -> None:
        """Account observed usage independently of eligibility to accept a result."""
        ticket = ProviderTicket.model_validate(ticket)
        settlement = ProviderSettlement.model_validate(settlement)
        with self._transaction() as db:
            settings = self._settings(db)
            row = cast(
                tuple[bytes, bytes | None, int, bytes, int] | None,
                db.execute(
                    """SELECT provider.admission,provider.settlement,attempts.active,
                              jobs.spec,attempts.generation
                       FROM provider JOIN attempts ON provider.attempt=attempts.id
                       JOIN jobs ON jobs.slot=attempts.slot
                       WHERE provider.attempt=? AND provider.request=?""",
                    (ticket.attempt_id, ticket.client_request_id),
                ).fetchone(),
            )
            if row is None or ticket.campaign_id != settings.campaign_id:
                raise ArtifactIntegrityError("provider ticket belongs to no admitted request")
            admission = decode_record(ProviderAdmission, row[0])
            if (
                admission.client_request_id != ticket.client_request_id
                or record_identity(admission) != ticket.admission_digest
            ):
                raise ArtifactIntegrityError("provider ticket does not bind admitted parameters")
            previous = decode_record(ProviderSettlement, row[1]) if row[1] else None
            if previous == settlement:
                return
            monetary = settings.policy.money
            _validate_settlement(admission, previous, settlement, monetary)
            if monetary is not None:
                projection = _money.entry(db, ticket.attempt_id, ticket.client_request_id)
                _money.update(db, _money.settled(monetary, admission, projection, settlement))
            db.execute(
                "UPDATE provider SET settlement=? WHERE attempt=? AND request=?",
                (encode_record(settlement), ticket.attempt_id, ticket.client_request_id),
            )
            if row[2] != 1:
                before = _provider_accounting(admission, previous)
                after = _provider_accounting(admission, settlement)
                db.execute(
                    "UPDATE campaign SET spent=?,unresolved=?,unattributed=?",
                    (
                        (settings.spent - before.spent + after.spent).model_dump_json(),
                        (
                            settings.unresolved - before.unresolved + after.unresolved
                        ).model_dump_json(),
                        settings.unattributed - before.unattributed + after.unattributed,
                    ),
                )
            if settlement.status == "over_budget":
                db.execute("UPDATE campaign SET overage=1")
            lease = Lease(
                settings.campaign_id, decode_record(CampaignJob, row[3]), ticket.attempt_id, row[4]
            )
            self._append(
                db,
                kind="provider_settled",
                lease=lease,
                subject=record_identity(settlement),
                provider_request=ticket.client_request_id,
                settlement=settlement,
            )

    def complete(
        self,
        lease: Lease,
        result: AttemptResult,
        *,
        deadline: Deadline | None = None,
        expected_actions: int | None = None,
    ) -> None:
        """Publish one immutable attempt result or an explicit terminal disposition."""
        result = AttemptResult.model_validate(result)
        if result.artifact is not None:
            self.store.get_blob(result.artifact)
        with self._transaction() as db:
            # An exact repeat can acknowledge the already completed attempt, never reapply it.
            if self._accepted(db, lease, result):
                return
            phase = self._require(db, lease, allow_cancel=result.status == "cancelled")
            if result.status == "succeeded" and phase != "committing":
                raise ConfigError("a successful result requires every campaign phase")
            if (
                expected_actions is not None
                and self._local_usage(db, lease.attempt_id).actions != expected_actions
            ):
                raise ArtifactIntegrityError(
                    "result journal does not match the durable action admissions"
                )
            if result.status == "succeeded" and deadline is not None:
                deadline.check()
            if result.status == "evaluator_failed" and phase not in (
                "evaluating",
                "cleanup",
                "committing",
            ):
                raise ConfigError("evaluator failure cannot precede evaluation")
            self._finish(db, lease, result)
            if result.status == "succeeded" and deadline is not None:
                deadline.check()

    def defer_monetary_attempt(self, lease: Lease, pause: _money.MonetaryAdmissionPaused) -> bool:
        """Requeue a paused attempt only when its ledger proves it had no effects."""
        if pause.attempt_id != lease.attempt_id:
            return False
        with self._transaction() as db:
            self._require(db, lease)
            settings = self._settings(db)
            if (
                settings.policy.money is None
                or settings.overage
                or (
                    settings.policy.canary is not None and self._provider_rows(db, lease.attempt_id)
                )
                or self._local_usage(db, lease.attempt_id) != Usage()
                or self._provider_usage(db, lease.attempt_id) != _Exposure()
            ):
                return False
            self._finish(db, lease, _MONETARY_DEFERRED, deferred=True)
            return True

    @staticmethod
    def _accepted(db: sqlite3.Connection, lease: Lease, result: AttemptResult) -> bool:
        prior = db.execute(
            """SELECT attempts.active,attempts.result,jobs.spec,attempts.generation,campaign.id
               FROM attempts JOIN jobs ON attempts.slot=jobs.slot
               CROSS JOIN campaign WHERE attempts.id=?""",
            (lease.attempt_id,),
        ).fetchone()
        return prior == (
            2,
            encode_record(result),
            encode_record(lease.job),
            lease.generation,
            lease.campaign_id,
        )

    def acknowledges(self, lease: Lease, result: AttemptResult) -> bool:
        """Verify an exact previously committed result without reapplying it."""
        if result.artifact is not None:
            self.store.get_blob(result.artifact)
        with self._transaction(write=False) as db:
            return self._accepted(db, lease, result)

    def _finish(
        self,
        db: sqlite3.Connection,
        lease: Lease,
        result: AttemptResult,
        *,
        expired: bool = False,
        deferred: bool = False,
    ) -> None:
        settings = self._settings(db)
        local = self._local_usage(db, lease.attempt_id)
        provider = self._provider_usage(db, lease.attempt_id)
        if result.status == "succeeded":
            if settings.policy.canary is not None:
                slot = self.store.get(CanarySlot, lease.job.plan)
                binding = (
                    None
                    if slot.arm is None
                    else self._read_canary_binding(db, settings, slot.source)
                )
                _canary.verify_result(self.store, slot, lease.attempt_id, result, binding)
            if settings.policy.money is not None:
                _money.require_settled(db, lease.attempt_id)
            overage = any(
                observed is not None and observed.status == "over_budget"
                for _, observed in self._provider_rows(db, lease.attempt_id)
            )
            if overage or not (local + provider.spent + provider.unresolved).fits(
                lease.job.allowance
            ):
                raise BudgetExceeded("over-budget usage cannot publish a successful result")
        retry = deferred or (
            result.retryable
            and not settings.cancelled
            and not settings.overage
            and self._attempts_toward_retry_limit(db, lease.job.slot) < settings.policy.max_attempts
            and provider.spent.model_requests == provider.unresolved.model_requests == 0
        )
        updated = db.execute(
            "UPDATE attempts SET active=?,result=? WHERE id=? AND active=1",
            (0 if retry else 2, encode_record(result), lease.attempt_id),
        )
        if updated.rowcount != 1:
            raise LeaseLost("attempt already settled")
        db.execute(
            "UPDATE jobs SET state=?,expires=0,ready=? WHERE slot=? AND attempt=? AND generation=?",
            (
                "retry" if retry else result.status,
                self._clock() + settings.policy.retry_ms * 1_000_000
                if retry and not deferred
                else 0,
                lease.job.slot,
                lease.attempt_id,
                lease.generation,
            ),
        )
        db.execute(
            "UPDATE campaign SET reserved=?,spent=?,unresolved=?,unattributed=?",
            (
                (settings.reserved - lease.job.allowance).model_dump_json(),
                (settings.spent + local + provider.spent).model_dump_json(),
                (settings.unresolved + provider.unresolved).model_dump_json(),
                settings.unattributed + provider.unattributed,
            ),
        )
        if expired:
            self._append(db, kind="lease_expired", lease=lease)
        self._append(
            db,
            kind="monetary_deferred" if deferred else ("retried" if retry else result.status),
            lease=lease,
            subject=record_identity(result),
        )
        if settings.policy.canary is not None and not retry and result.status != "succeeded":
            slot = self.store.get(CanarySlot, lease.job.plan)
            if slot.arm is None:
                self._resolve_missing_canary_sources(db)

    @staticmethod
    def _attempts_toward_retry_limit(db: sqlite3.Connection, slot: str) -> int:
        row = db.execute(
            """SELECT COUNT(*) FROM attempts WHERE slot=? AND (
                   result IS NULL OR result<>? OR NOT EXISTS (
                       SELECT 1 FROM events
                       WHERE json_extract(CAST(body AS TEXT), '$.kind')='monetary_deferred'
                       AND json_extract(CAST(body AS TEXT), '$.attempt_id')=attempts.id
                   )
               )""",
            (slot, encode_record(_MONETARY_DEFERRED)),
        ).fetchone()
        assert row is not None
        return cast(int, row[0])

    def _expire(self, db: sqlite3.Connection, *, force: bool = False) -> None:
        settings = self._settings(db)
        now = self._clock()
        # A backwards clock cannot prove old lease freshness. Conservatively settle its attempts.
        reversed_clock = force or now < settings.last_clock
        cutoff = 2**63 - 1 if reversed_clock else now
        db.execute("UPDATE campaign SET last_clock=?", (now,))
        if reversed_clock:
            db.execute(
                "UPDATE jobs SET ready=? WHERE state='retry' AND ready > ?",
                (now + settings.policy.retry_ms * 1_000_000, now),
            )
        rows = cast(
            list[tuple[bytes, str, int, int]],
            db.execute(
                """SELECT spec,attempt,generation,ordinal FROM jobs
                   WHERE expires > 0 AND expires <= ? ORDER BY ordinal""",
                (cutoff,),
            ).fetchall(),
        )
        for spec, attempt, generation, ordinal in rows:
            lease = Lease(
                settings.campaign_id, decode_record(CampaignJob, spec), attempt, generation
            )
            self._verify_queued(db, settings.campaign_id, lease.job, ordinal)
            status = "cancelled" if settings.cancelled else "failed"
            self._finish(
                db,
                lease,
                AttemptResult(
                    status=status, reason="lease_expired", retryable=not settings.cancelled
                ),
                expired=True,
            )

    def cancel(self) -> None:
        """Stop new admissions and request cooperative cancellation of active jobs."""
        with self._transaction() as db:
            if not self._settings(db).cancelled:
                self._resolve_missing_canary_sources(db)
                db.execute("UPDATE campaign SET cancelled=1")
                db.execute(
                    "UPDATE jobs SET state='cancelled',ready=0 WHERE state IN ('queued','retry')"
                )
                self._append(db, kind="cancellation_requested")
            self._expire(db)

    def recover(self) -> CampaignStatus:
        """Expire lost leases and reclaim only settled, unowned scratch."""
        with self._transaction() as db:
            self._expire(db)
            self._resolve_missing_canary_sources(db)
            names = frozenset(
                attempt
                for (attempt,) in cast(
                    list[tuple[str]],
                    db.execute("SELECT id FROM attempts WHERE active != 1").fetchall(),
                )
            )
        if names:
            reclaim(self.path / "attempts", names)
        return self.status()

    def status(self) -> CampaignStatus:
        with self._transaction(write=False) as db:
            settings = self._settings(db)
            counts = dict(
                cast(
                    list[tuple[str, int]],
                    db.execute("SELECT state,count(*) FROM jobs GROUP BY state").fetchall(),
                )
            )
            if counts.keys() - set(_STATES):
                raise ArtifactIntegrityError("campaign registry contains an unknown job state")
            (attempts,) = cast(tuple[int], db.execute("SELECT count(*) FROM attempts").fetchone())
            active, occupied = self._occupied(db)
            return CampaignStatus(
                campaign_id=settings.campaign_id,
                planned=sum(counts.values()),
                queued=counts.get("queued", 0) + counts.get("retry", 0),
                active=active,
                succeeded=counts.get("succeeded", 0),
                invalid=counts.get("invalid", 0),
                failed=counts.get("failed", 0),
                evaluator_failed=counts.get("evaluator_failed", 0),
                cancelled=counts.get("cancelled", 0),
                attempts=attempts,
                cancellation_requested=settings.cancelled,
                provider_overage=settings.overage,
                budget=settings.policy.budget,
                spent=settings.spent,
                reserved=settings.reserved,
                unresolved=settings.unresolved,
                occupied=occupied,
                unattributed_tokens=settings.unattributed,
            )

    def results(self) -> tuple[AcceptedResult, ...]:
        with self._transaction(write=False) as db:
            rows = cast(
                list[tuple[bytes, str, int, bytes]],
                db.execute(
                    """SELECT jobs.spec,attempts.id,attempts.generation,attempts.result
                       FROM attempts JOIN jobs ON attempts.slot=jobs.slot
                       WHERE attempts.active=2 ORDER BY jobs.ordinal"""
                ).fetchall(),
            )
        results: list[AcceptedResult] = []
        for spec, attempt, generation, result in rows:
            record = decode_record(AttemptResult, result)
            if record.artifact is not None:
                self.store.get_blob(record.artifact)
            results.append(
                AcceptedResult(
                    job=decode_record(CampaignJob, spec),
                    attempt_id=attempt,
                    generation=generation,
                    result=record,
                )
            )
        return tuple(results)

    def audit(self) -> tuple[CampaignEvent, ...]:
        """Verify the event chain, stable plan and independent accounting totals."""
        events, _ = self._audit()
        return events

    def canary_request_bindings(self) -> tuple[CanaryRequestBinding, ...]:
        """Audit and map admitted provider requests to the frozen review roster."""
        _, canary = self._audit()
        return canary.requests

    def canary_missing_sources(self) -> tuple[CanaryMissingSource, ...]:
        """Audit planned dependents and return their exact terminal source evidence."""
        _, canary = self._audit()
        return canary.missing_sources

    def _audit(self) -> tuple[tuple[CampaignEvent, ...], CanaryAudit]:
        with self._transaction(write=False) as db:
            settings = self._settings(db)
            raw_events = cast(
                list[tuple[int, str, bytes]],
                db.execute("SELECT sequence,hash,body FROM events ORDER BY sequence").fetchall(),
            )
            raw_jobs = cast(
                list[tuple[str, bytes, str, int, str | None, int]],
                db.execute(
                    "SELECT slot,spec,state,generation,attempt,expires FROM jobs ORDER BY ordinal"
                ).fetchall(),
            )
            raw_attempts = cast(
                list[tuple[str, str, int, int, str, bytes | None]],
                db.execute(
                    "SELECT id,slot,generation,active,local_usage,result FROM attempts"
                ).fetchall(),
            )
            raw_requests = cast(
                list[tuple[str, str, bytes, bytes | None]],
                db.execute("SELECT attempt,request,admission,settlement FROM provider").fetchall(),
            )
            monetary = settings.policy.money
            projections = _money.entries(db) if monetary is not None else None
            canary_bindings = (
                cast(
                    list[tuple[str, int, bytes]],
                    db.execute("SELECT source,event,body FROM canary_bindings").fetchall(),
                )
                if settings.policy.canary is not None
                else None
            )

        digest = hashlib.sha256(encode_record(settings.policy))
        plans: dict[str, CampaignJob] = {}
        verified_refs: set[BlobRef] = set()
        for slot, raw, _, _, _, _ in raw_jobs:
            job = decode_record(CampaignJob, raw)
            if job.slot != slot:
                raise ArtifactIntegrityError("campaign plan slot disagrees with its index")
            plans[slot] = job
            digest.update(job.identity.encode("ascii"))
            if job.plan not in verified_refs:
                self.store.get_blob(job.plan)
                verified_refs.add(job.plan)
        if "sha256:" + digest.hexdigest() != settings.campaign_id:
            raise ArtifactIntegrityError("campaign plan identity diverged")

        attempts = {row[0]: row for row in raw_attempts}
        requests = {
            (attempt, request): (decode_record(ProviderAdmission, admission), settlement)
            for attempt, request, admission, settlement in raw_requests
        }
        history: dict[tuple[str, str], ProviderSettlement | None] = {}
        local: dict[str, Usage] = {}
        phases: dict[str, str] = {}
        terminals: dict[str, CampaignEvent] = {}
        queued: set[str] = set()
        missing_sources: set[str] = set()
        events: list[CampaignEvent] = []
        previous = None
        for sequence, observed_hash, raw in raw_events:
            event = decode_record(CampaignEvent, raw)
            if (
                sequence != len(events) + 1
                or event.sequence != sequence
                or event.previous != previous
                or event.campaign_id != settings.campaign_id
                or bytes_identity(raw) != observed_hash
            ):
                raise ArtifactIntegrityError("campaign event chain diverged")
            if (
                event.kind in ("canary_source_bound", "canary_missing_source")
                and canary_bindings is not None
            ):
                if (
                    event.slot not in plans
                    or event.attempt_id is not None
                    or event.rollout_id != rollout_identity(event.campaign_id, plans[event.slot])
                    or event.generation is not None
                    or event.usage is not None
                    or event.provider_request is not None
                    or event.settlement is not None
                ):
                    raise ArtifactIntegrityError("invalid canary source event scope")
                if event.kind == "canary_missing_source":
                    if event.slot not in queued or event.slot in missing_sources:
                        raise ArtifactIntegrityError("duplicate or unknown missing-source slot")
                    missing_sources.add(event.slot)
            else:
                self._audit_event(
                    event,
                    plans,
                    attempts,
                    requests,
                    history,
                    local,
                    phases,
                    terminals,
                    queued,
                    monetary,
                )
            previous = observed_hash
            events.append(event)
        if (
            queued != plans.keys()
            or phases.keys() != attempts.keys()
            or history.keys() != requests.keys()
        ):
            raise ArtifactIntegrityError("campaign event indices are incomplete")

        provider: dict[str, _Exposure] = {}
        overage = False
        for key, (admission, encoded) in requests.items():
            settlement = history[key]
            if encoded != (encode_record(settlement) if settlement else None):
                raise ArtifactIntegrityError("provider ledger differs from settlement history")
            provider[key[0]] = provider.get(key[0], _Exposure()) + _provider_accounting(
                admission, settlement
            )
            overage |= settlement is not None and settlement.status == "over_budget"

        reserved = Usage()
        charged = _Exposure()
        latest: dict[str, tuple[int, str, str, bool]] = {}
        generations: dict[str, set[int]] = {}
        deferrals: dict[str, int] = {}
        for attempt, slot, generation, active, usage, result in raw_attempts:
            local_usage = local.get(attempt, Usage())
            if local_usage != Usage.model_validate_json(usage):
                raise ArtifactIntegrityError("attempt usage differs from admitted events")
            job = plans[slot]
            generations.setdefault(slot, set()).add(generation)
            if active == 1:
                reserved += job.allowance
                if attempt in terminals or result is not None:
                    raise ArtifactIntegrityError("active attempt contains a terminal result")
                if slot not in latest or generation > latest[slot][0]:
                    latest[slot] = (generation, attempt, phases[attempt], True)
                continue
            if result is None:
                raise ArtifactIntegrityError("settled attempt lacks a terminal result")
            record = decode_record(AttemptResult, result)
            if record.artifact is not None and record.artifact not in verified_refs:
                self.store.get_blob(record.artifact)
                verified_refs.add(record.artifact)
            receipt = terminals.get(attempt)
            if receipt is not None and receipt.kind == "monetary_deferred":
                if (
                    record != _MONETARY_DEFERRED
                    or active != 0
                    or monetary is None
                    or (settings.policy.canary is not None and attempt in provider)
                    or local_usage != Usage()
                    or provider.get(attempt, _Exposure()) != _Exposure()
                ):
                    raise ArtifactIntegrityError("monetary deferral disagrees with attempt usage")
                kind = "monetary_deferred"
                deferrals[slot] = deferrals.get(slot, 0) + 1
            else:
                kind = "retried" if active == 0 else record.status
            if (
                receipt is None
                or receipt.subject != record_identity(record)
                or receipt.kind != kind
            ):
                raise ArtifactIntegrityError("settled attempt differs from its terminal event")
            if record.status == "succeeded" and phases.get(attempt) != "committing":
                raise ArtifactIntegrityError("accepted outcome lacks its required phase evidence")
            if slot not in latest or generation > latest[slot][0]:
                state = (
                    "cancelled"
                    if active == 0 and settings.cancelled
                    else ("retry" if active == 0 else record.status)
                )
                latest[slot] = (generation, attempt, state, False)
            charged += _Exposure(local_usage) + provider.get(attempt, _Exposure())
        for slot, _, state, generation, attempt, expires in raw_jobs:
            projected = latest.get(slot)
            if projected is None:
                expected = (
                    "invalid"
                    if slot in missing_sources
                    else ("cancelled" if settings.cancelled else "queued")
                )
                if (state, generation, attempt, expires) != (expected, 0, None, 0):
                    raise ArtifactIntegrityError("unstarted job diverges from its campaign state")
            elif (
                slot in missing_sources
                or projected != (generation, attempt, state, expires > 0)
                or not 0 <= generation - deferrals.get(slot, 0) <= settings.policy.max_attempts
                or (expires > 0 and generation == deferrals.get(slot, 0))
                or generations[slot] != set(range(1, generation + 1))
            ):
                raise ArtifactIntegrityError("job index diverges from its attempt history")
        if (
            reserved != settings.reserved
            or charged.spent != settings.spent
            or charged.unresolved != settings.unresolved
            or charged.unattributed != settings.unattributed
            or settings.overage != overage
            or sum(event.kind == "cancellation_requested" for event in events) != settings.cancelled
        ):
            raise ArtifactIntegrityError("campaign budget does not reconcile with attempts")
        if monetary is not None and projections is not None:
            _money.audit(monetary, events, requests, projections)
        canary = CanaryAudit()
        if canary_bindings is not None:
            canary = _canary.audit(
                self.store,
                _canary.check_roster(self.store, settings.policy, tuple(plans.values())),
                canary_bindings,
                events,
                {
                    attempt: decode_record(AttemptResult, raw)
                    for attempt, _, _, _, _, raw in raw_attempts
                    if raw is not None
                },
                {key: request[0] for key, request in requests.items()},
            )
        return tuple(events), canary

    @staticmethod
    def _audit_event(
        event: CampaignEvent,
        plans: dict[str, CampaignJob],
        attempts: dict[str, tuple[str, str, int, int, str, bytes | None]],
        requests: dict[tuple[str, str], tuple[ProviderAdmission, bytes | None]],
        history: dict[tuple[str, str], ProviderSettlement | None],
        local: dict[str, Usage],
        phases: dict[str, str],
        terminals: dict[str, CampaignEvent],
        queued: set[str],
        monetary: MonetaryPolicy | None,
    ) -> None:
        attempt = event.attempt_id
        if attempt is None:
            if event.kind == "queued":
                if (
                    event.slot not in plans
                    or event.slot in queued
                    or event.subject != plans[event.slot].identity
                    or event.rollout_id != rollout_identity(event.campaign_id, plans[event.slot])
                ):
                    raise ArtifactIntegrityError("queued event does not bind a distinct plan slot")
                queued.add(event.slot)
            elif event.kind != "cancellation_requested":
                raise ArtifactIntegrityError("unexpected unscoped campaign event")
            return
        row = attempts.get(attempt)
        if (
            row is None
            or row[1:3] != (event.slot, event.generation)
            or event.rollout_id != rollout_identity(event.campaign_id, plans[row[1]])
        ):
            raise ArtifactIntegrityError("campaign event does not match its attempt")
        if event.kind == "leased":
            if attempt in phases or event.subject != plans[row[1]].identity:
                raise ArtifactIntegrityError("duplicate or mismatched lease evidence")
            phases[attempt] = "leased"
            return
        if attempt not in phases or (attempt in terminals and event.kind != "provider_settled"):
            raise ArtifactIntegrityError("campaign event crosses an attempt boundary")
        if event.kind in PHASES:
            index = _ACTIVE.index(phases[attempt]) + 1
            if index >= len(_ACTIVE) or _ACTIVE[index] != event.kind:
                raise ArtifactIntegrityError("campaign phase history is out of order")
            phases[attempt] = event.kind
        elif event.kind in ("action_admitted", "runtime_charged"):
            if event.usage is None or event.subject != _usage_identity(event.usage):
                raise ArtifactIntegrityError("campaign usage event lacks its charge")
            if event.kind == "action_admitted" and (
                event.usage != Usage(actions=1) or phases[attempt] != "running"
            ):
                raise ArtifactIntegrityError("action admission is outside its execution phase")
            local[attempt] = local.get(attempt, Usage()) + event.usage
        elif event.kind in ("provider_admitted", "provider_dispatch_attempted", "provider_settled"):
            key = (attempt, event.provider_request or "")
            if key not in requests:
                raise ArtifactIntegrityError("provider event has no admitted request")
            admission, _ = requests[key]
            if event.kind == "provider_admitted":
                if (
                    key in history
                    or event.subject != record_identity(admission)
                    or event.usage != admission.exposure
                ):
                    raise ArtifactIntegrityError("provider admission evidence differs")
                history[key] = None
            elif event.kind == "provider_dispatch_attempted":
                if (
                    monetary is None
                    or key not in history
                    or history[key] is not None
                    or phases[attempt] != "running"
                    or event.subject != record_identity(admission)
                ):
                    raise ArtifactIntegrityError(
                        "provider dispatch does not bind an active admission"
                    )
            else:
                settled = event.settlement
                if (
                    key not in history
                    or settled is None
                    or event.subject != record_identity(settled)
                ):
                    raise ArtifactIntegrityError("provider settlement evidence differs")
                _validate_settlement(admission, history[key], settled, monetary)
                history[key] = settled
        elif event.kind in (
            "succeeded",
            "invalid",
            "failed",
            "evaluator_failed",
            "cancelled",
            "retried",
            "monetary_deferred",
        ):
            terminals[attempt] = event
        elif event.kind != "lease_expired":
            raise ArtifactIntegrityError("unknown scoped campaign event")

    def next_claim_delay(self, worker: WorkerProfile) -> float | None:
        """Return a bounded wait for currently compatible queued work, if any."""
        with self._transaction(write=False) as db:
            settings = self._settings(db)
            if settings.cancelled or settings.overage:
                return None
            availability = settings.spent + settings.unresolved + settings.reserved
            monetary_blocked = self._monetary_blocked(db, settings)
            now = self._clock()
            for spec, ready in cast(
                list[tuple[bytes, int]],
                db.execute(
                    """SELECT spec,ready FROM jobs WHERE state IN ('queued','retry')
                       ORDER BY ready,ordinal"""
                ).fetchall(),
            ):
                job = decode_record(CampaignJob, spec)
                if (
                    job.implementation in worker.implementations
                    and not (monetary_blocked and job.allowance.model_requests)
                    and self._canary_ready(db, settings, job)
                    and job.resources.fits(worker.resources)
                    and (availability + job.allowance).fits(settings.policy.budget)
                ):
                    return max(0.005, min(0.05, (ready - now) / 1e9))
        return None

    def run(
        self,
        worker: WorkerProfile,
        execute: "Execute",
        *,
        workers: int = 1,
    ) -> CampaignStatus:
        from .runner import run

        return run(self, worker, execute, workers=workers)


def _validate_settlement(
    admission: ProviderAdmission,
    previous: ProviderSettlement | None,
    current: ProviderSettlement,
    monetary: MonetaryPolicy | None = None,
) -> None:
    if (admission.money is None) != (current.billing == "offline_no_billing"):
        raise ArtifactIntegrityError("provider settlement uses the wrong billing profile")
    if (monetary is None) != (admission.money is None):
        raise ArtifactIntegrityError("provider admission has the wrong campaign billing policy")
    overage = (
        (current.input_tokens or 0) > admission.input_tokens
        or (current.output_tokens or 0) > admission.output_tokens
        or (current.reported_total_tokens or 0) > admission.input_tokens + admission.output_tokens
    )
    if monetary is not None:
        overage |= _money.overage(monetary, admission, current)
    if overage != (current.status == "over_budget"):
        raise ConfigError("provider overage status disagrees with observed counts")
    if previous is None:
        return
    if (
        previous.money is not None
        and previous.money.unverified_cost_format
        and (
            current.money is None
            or (
                not current.money.unverified_cost_format
                and current.money.reported_cost_microusd is None
            )
        )
    ):
        raise ArtifactIntegrityError("unverified cost requires authoritative monetary evidence")
    if previous.money is not None and any(
        getattr(previous.money, field) is not None
        and getattr(previous.money, field) != getattr(current.money, field, None)
        for field in ("reported_cost_microusd", "cache_write_tokens")
    ):
        raise ArtifactIntegrityError(
            "provider reconciliation cannot replace observed monetary facts"
        )
    fields = (
        "provider_request_id",
        "input_tokens",
        "output_tokens",
        "reported_total_tokens",
        "cached_tokens",
        "reasoning_tokens",
    )
    if (
        previous.status not in ("unknown", "partial")
        or (previous.status == "partial" and current.status in ("unknown", "not_dispatched"))
        or any(
            getattr(previous, field) is not None
            and getattr(previous, field) != getattr(current, field)
            for field in fields
        )
    ):
        raise ArtifactIntegrityError(
            "provider reconciliation cannot replace previously observed facts"
        )
