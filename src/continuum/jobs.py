"""Fenced, durable jobs and action reservations for an offline comparison."""

import os
import sqlite3
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Annotated, Literal, cast
from uuid import uuid4

from pydantic import Field

from .artifacts import ArtifactRef, check_directory
from .boot_identity import current_boot_id
from .core.canonical import decode, digest, encode
from .core.errors import (
    ArtifactIntegrityError,
    ArtifactWriteError,
    ConfigError,
    JobCancelled,
    LeaseLost,
)
from .core.models import AttemptId, Digest, Name, Record, VersionedRecord
from .local_sqlite import private_sqlite_file

Phase = Literal["RESTORING", "VALIDATING", "INTERVENING", "RUNNING", "FREEZING", "EVALUATING"]
ACTIVE = ("LEASED", "RESTORING", "VALIDATING", "INTERVENING", "RUNNING", "FREEZING", "EVALUATING")
_PREDECESSORS: dict[Phase, tuple[str, ...]] = {
    "RESTORING": ("LEASED",),
    "VALIDATING": ("RESTORING",),
    "INTERVENING": ("VALIDATING",),
    "RUNNING": ("VALIDATING", "INTERVENING"),
    "FREEZING": ("RUNNING",),
    "EVALUATING": ("FREEZING",),
}
_LEASED_FILTER = (
    "state IN ('LEASED','RESTORING','VALIDATING','INTERVENING','RUNNING','FREEZING','EVALUATING')"
)
_SCHEMA = """
CREATE TABLE settings (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
    policy BLOB NOT NULL,
    campaign TEXT NOT NULL,
    cancelled INTEGER NOT NULL DEFAULT 0,
    reserved INTEGER NOT NULL DEFAULT 0 CHECK (reserved >= 0),
    spent INTEGER NOT NULL DEFAULT 0 CHECK (spent >= 0),
    unresolved INTEGER NOT NULL DEFAULT 0 CHECK (unresolved >= 0)
) STRICT;
CREATE TABLE jobs (
    ordinal INTEGER PRIMARY KEY,
    rollout_id TEXT NOT NULL UNIQUE,
    spec BLOB NOT NULL,
    allowance INTEGER NOT NULL CHECK (allowance > 0),
    state TEXT NOT NULL,
    generation INTEGER NOT NULL DEFAULT 0,
    attempt_id TEXT,
    expires_ns INTEGER NOT NULL DEFAULT 0,
    ready_ns INTEGER NOT NULL DEFAULT 0,
    result BLOB
) STRICT;
CREATE INDEX jobs_ready ON jobs(state, ready_ns, ordinal);
CREATE INDEX jobs_expiry ON jobs(expires_ns) WHERE expires_ns > 0;
CREATE TABLE attempts (
    id TEXT PRIMARY KEY,
    ordinal INTEGER NOT NULL REFERENCES jobs(ordinal),
    generation INTEGER NOT NULL,
    started_ns INTEGER NOT NULL,
    disposition TEXT NOT NULL DEFAULT 'ACTIVE',
    charged INTEGER NOT NULL DEFAULT 0 CHECK (charged >= 0),
    unresolved INTEGER NOT NULL DEFAULT 0 CHECK (unresolved >= 0),
    UNIQUE(ordinal, generation)
) STRICT;
CREATE TABLE events (
    sequence INTEGER PRIMARY KEY,
    data BLOB NOT NULL,
    digest TEXT NOT NULL
) STRICT;
"""
_CLOCK_SCHEMA = """
CREATE TABLE deadline_clock (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
    boot_id TEXT NOT NULL CHECK (length(boot_id) > 0)
) STRICT
"""


class QueuePolicy(VersionedRecord):
    action_cap: Annotated[int, Field(ge=1, le=640_000_000)]
    max_attempts: Annotated[int, Field(ge=1, le=8)] = 2
    lease_ms: Annotated[int, Field(ge=200, le=600_000)] = 30_000
    retry_ms: Annotated[int, Field(ge=0, le=60_000)] = 100
    workers: Annotated[int, Field(ge=1, le=32)] = 4
    model_calls: Literal[0] = 0
    cost_microusd: Literal[0] = 0


class JobSpec(VersionedRecord):
    ordinal: Annotated[int, Field(ge=0)]
    rollout_id: Digest
    arm: Name
    repeat: Annotated[int, Field(ge=0)]
    action_allowance: Annotated[int, Field(ge=1, le=64)]


@dataclass(frozen=True, slots=True)
class Lease:
    job: JobSpec
    attempt_id: str
    generation: int

    @property
    def pin(self) -> str:
        return "pin_" + self.attempt_id.removeprefix("att_")


class QueueEvent(VersionedRecord):
    campaign: Digest
    sequence: int
    previous: Digest | None
    kind: Name
    at_ns: int
    rollout_id: Digest | None = None
    attempt_id: AttemptId | None = None
    generation: int | None = None
    charged: int = 0
    unresolved: int = 0
    result: Digest | None = None


class QueueStatus(VersionedRecord):
    campaign: Digest
    cancelled: bool
    total: int
    queued: int
    active: int
    completed: int
    invalid: int
    failed: int
    cancelled_jobs: int
    action_cap: int
    spent_actions: int
    reserved_actions: int
    unresolved_actions: int
    attempts: int
    model_calls: Literal[0] = 0
    cost_microusd: Literal[0] = 0


class CommittedJob(Record):
    job: JobSpec
    attempt_id: AttemptId
    disposition: Literal["COMPLETED", "INVALID"]
    charged: int
    result: ArtifactRef


class JobRegistry:
    def __init__(
        self,
        directory: Path,
        *,
        clock_ns: Callable[[], int] = time.monotonic_ns,
        wall_clock_ns: Callable[[], int] = time.time_ns,
        boot_id: str | None = None,
    ) -> None:
        self.path = Path(os.path.abspath(directory)) / "jobs.sqlite3"
        self._clock = clock_ns
        self._wall_clock = wall_clock_ns
        self._boot_id = boot_id

    def _local_boot_id(self) -> str:
        return current_boot_id() if self._boot_id is None else self._boot_id

    @staticmethod
    def _schema_version(db: sqlite3.Connection) -> int:
        (version,) = cast(tuple[int], db.execute("PRAGMA user_version").fetchone())
        if version not in (1, 2):
            raise ArtifactIntegrityError("unsupported job registry schema version")
        return version

    def _stored_boot_id(self, db: sqlite3.Connection) -> str | None:
        if self._schema_version(db) == 1:
            return None
        row = cast(
            tuple[str] | None,
            db.execute("SELECT boot_id FROM deadline_clock WHERE singleton=1").fetchone(),
        )
        if row is None or not row[0]:
            raise ArtifactIntegrityError("job registry deadline clock is missing")
        return row[0]

    @contextmanager
    def _transaction(
        self, *, create: bool = False, write: bool = True
    ) -> Iterator[sqlite3.Connection]:
        check_directory(self.path.parent, create=False)
        for suffix in ("", "-wal", "-shm", "-journal"):
            path = self.path.with_name(self.path.name + suffix)
            if not private_sqlite_file(path) and not suffix and not create:
                raise ConfigError("this directory has no job registry")
        try:
            mode = "rwc" if create else "rw"
            connection = sqlite3.connect(
                f"{self.path.as_uri()}?mode={mode}", uri=True, isolation_level=None, timeout=30
            )
            try:
                connection.execute("PRAGMA foreign_keys=ON")
                connection.execute("PRAGMA synchronous=FULL")
                connection.execute("PRAGMA wal_autocheckpoint=0")
                if create:
                    connection.execute("PRAGMA journal_mode=WAL")
                (mode,) = cast(tuple[str], connection.execute("PRAGMA journal_mode").fetchone())
                if mode != "wal":
                    raise ArtifactIntegrityError("job registry must use SQLite WAL")
                connection.execute("BEGIN IMMEDIATE" if write else "BEGIN")
                if not create:
                    self._schema_version(connection)
                yield connection
                connection.commit()
            finally:
                connection.close()
        except sqlite3.IntegrityError as error:
            raise ArtifactIntegrityError("job registry constraint failed") from error
        except sqlite3.Error as error:
            raise ArtifactWriteError("job registry transaction failed") from error

    def initialize(self, campaign: str, policy: QueuePolicy, jobs: tuple[JobSpec, ...]) -> None:
        if self.path.exists():
            raise ConfigError("job registry already exists")
        if (
            not jobs
            or len({job.rollout_id for job in jobs}) != len(jobs)
            or any(index != job.ordinal for index, job in enumerate(jobs))
            or sum(job.action_allowance for job in jobs) > policy.action_cap
        ):
            raise ConfigError("job plan violates cardinality, identity, or minimum action budget")
        boot_id = self._local_boot_id()
        with self._transaction(create=True) as db:
            for statement in _SCHEMA.split(";"):
                if statement.strip():
                    db.execute(statement)
            db.execute(_CLOCK_SCHEMA)
            db.execute("INSERT INTO deadline_clock VALUES (1, ?)", (boot_id,))
            db.execute("PRAGMA user_version = 2")
            db.execute(
                "INSERT INTO settings(singleton, policy, campaign) VALUES (1, ?, ?)",
                (encode(policy), campaign),
            )
            for job in jobs:
                db.execute(
                    """INSERT INTO jobs(ordinal, rollout_id, spec, allowance, state)
                    VALUES (?, ?, ?, ?, 'QUEUED')""",
                    (job.ordinal, job.rollout_id, encode(job), job.action_allowance),
                )
                self._event(db, campaign, "plan_validated", job=job)
                self._event(db, campaign, "queued", job=job)

    @staticmethod
    def _settings(db: sqlite3.Connection) -> tuple[str, QueuePolicy, int, int]:
        row = cast(
            tuple[str, bytes, int, int] | None,
            db.execute(
                "SELECT campaign, policy, cancelled, reserved + spent + unresolved FROM settings"
            ).fetchone(),
        )
        if row is None:
            raise ArtifactIntegrityError("job registry campaign is missing")
        campaign, policy, cancelled, committed = row
        return campaign, decode(QueuePolicy, policy), cancelled, committed

    def policy(self, campaign: str | None = None) -> QueuePolicy:
        with self._transaction(write=False) as db:
            current, policy, _, _ = self._settings(db)
            if campaign is not None and current != campaign:
                raise ArtifactIntegrityError("job registry does not match the prepared comparison")
            return policy

    def _event(
        self,
        db: sqlite3.Connection,
        campaign: str,
        kind: str,
        *,
        job: JobSpec | None = None,
        lease: Lease | None = None,
        charged: int = 0,
        unresolved: int = 0,
        result: str | None = None,
    ) -> None:
        previous = cast(
            tuple[int, str] | None,
            db.execute(
                "SELECT sequence, digest FROM events ORDER BY sequence DESC LIMIT 1"
            ).fetchone(),
        )
        event = QueueEvent(
            campaign=campaign,
            sequence=previous[0] + 1 if previous else 0,
            previous=previous[1] if previous else None,
            kind=kind,
            at_ns=self._wall_clock(),
            rollout_id=lease.job.rollout_id if lease else job.rollout_id if job else None,
            attempt_id=lease.attempt_id if lease else None,
            generation=lease.generation if lease else None,
            charged=charged,
            unresolved=unresolved,
            result=result,
        )
        data = encode(event)
        db.execute("INSERT INTO events VALUES (?, ?, ?)", (event.sequence, data, digest(data)))

    def _settle(
        self,
        db: sqlite3.Connection,
        campaign: str,
        lease: Lease,
        state: str,
        *,
        charged: int = 0,
        unresolved: int = 0,
        ready: int = 0,
        result: ArtifactRef | None = None,
        event: str | None = None,
    ) -> None:
        allowance = lease.job.action_allowance
        if not (0 <= charged <= allowance and 0 <= unresolved <= allowance - charged):
            raise ArtifactIntegrityError("attempt amount exceeds the action reservation")
        updated = db.execute(
            """UPDATE jobs SET state=?, ready_ns=?, expires_ns=0, result=?
               WHERE ordinal=? AND generation=? AND attempt_id=?""",
            (
                state,
                ready,
                encode(_ResultRef(ref=result)) if result else None,
                lease.job.ordinal,
                lease.generation,
                lease.attempt_id,
            ),
        )
        if updated.rowcount != 1:
            raise LeaseLost("attempt lost its fencing token")
        updated = db.execute(
            """UPDATE attempts SET disposition=?, charged=?, unresolved=?
               WHERE id=? AND ordinal=? AND generation=? AND disposition='ACTIVE'""",
            (
                event or state.casefold(),
                charged,
                unresolved,
                lease.attempt_id,
                lease.job.ordinal,
                lease.generation,
            ),
        )
        if updated.rowcount != 1:
            raise LeaseLost("attempt usage has already been settled")
        db.execute(
            """UPDATE settings SET reserved=reserved-?, spent=spent+?,
               unresolved=unresolved+?""",
            (allowance, charged, unresolved),
        )
        self._event(
            db,
            campaign,
            event or state.casefold(),
            lease=lease,
            charged=charged,
            unresolved=unresolved,
            result=result.digest if result else None,
        )
        if event and state != event.upper():
            self._event(db, campaign, state.casefold(), lease=lease)

    def _expire(
        self,
        db: sqlite3.Connection,
        campaign: str,
        policy: QueuePolicy,
        cancelled: int,
        now: int,
        *,
        old_clock: bool = False,
    ) -> None:
        deadline_filter = "" if old_clock else " AND expires_ns > 0 AND expires_ns <= ?"
        rows = cast(
            list[tuple[bytes, str, int]],
            db.execute(
                f"""SELECT spec, attempt_id, generation FROM jobs
                WHERE {_LEASED_FILTER}{deadline_filter} ORDER BY ordinal""",
                () if old_clock else (now,),
            ).fetchall(),
        )
        for encoded, attempt, generation in rows:
            lease = Lease(decode(JobSpec, encoded), attempt, generation)
            state = (
                "CANCELLED"
                if cancelled
                else "RETRY_WAIT"
                if generation < policy.max_attempts
                else "INFRA_FAILED"
            )
            self._settle(
                db,
                campaign,
                lease,
                state,
                unresolved=lease.job.action_allowance,
                ready=0 if old_clock else now + policy.retry_ms * 1_000_000,
                event="lease_expired",
            )

    def _recover_clock(
        self, db: sqlite3.Connection, campaign: str, policy: QueuePolicy, cancelled: int, now: int
    ) -> None:
        boot_id = self._local_boot_id()
        previous = self._stored_boot_id(db)
        if previous == boot_id:
            return
        # An older clock cannot tell us when its leases or retry waits are due.
        self._expire(db, campaign, policy, cancelled, now, old_clock=True)
        db.execute("UPDATE jobs SET ready_ns=0 WHERE state='RETRY_WAIT'")
        if previous is None:
            db.execute(_CLOCK_SCHEMA)
            db.execute("INSERT INTO deadline_clock VALUES (1, ?)", (boot_id,))
            db.execute("PRAGMA user_version = 2")
        else:
            db.execute("UPDATE deadline_clock SET boot_id=? WHERE singleton=1", (boot_id,))

    def claim(self) -> Lease | None:
        with self._transaction() as db:
            now = self._clock()
            campaign, policy, cancelled, committed = self._settings(db)
            self._recover_clock(db, campaign, policy, cancelled, now)
            self._expire(db, campaign, policy, cancelled, now)
            if cancelled:
                return None
            (active,) = cast(
                tuple[int], db.execute("SELECT count(*) FROM jobs WHERE expires_ns > 0").fetchone()
            )
            if active >= policy.workers:
                return None
            row = cast(
                tuple[bytes, int, str] | None,
                db.execute(
                    """SELECT spec, generation, state FROM jobs
                       WHERE state IN ('QUEUED','RETRY_WAIT') AND ready_ns <= ? AND allowance <= ?
                       ORDER BY state, ready_ns, ordinal LIMIT 1""",
                    (now, policy.action_cap - committed),
                ).fetchone(),
            )
            if row is None:
                return None
            encoded, generation, previous = row
            job = decode(JobSpec, encoded)
            lease = Lease(job, "att_" + uuid4().hex, generation + 1)
            if previous == "RETRY_WAIT":
                self._event(db, campaign, "queued", job=job)
            db.execute(
                """UPDATE jobs SET state='LEASED', generation=?, attempt_id=?, expires_ns=?
                   WHERE ordinal=?""",
                (
                    lease.generation,
                    lease.attempt_id,
                    now + policy.lease_ms * 1_000_000,
                    job.ordinal,
                ),
            )
            db.execute(
                "INSERT INTO attempts(id, ordinal, generation, started_ns) VALUES (?, ?, ?, ?)",
                (lease.attempt_id, job.ordinal, lease.generation, self._wall_clock()),
            )
            db.execute("UPDATE settings SET reserved=reserved+?", (job.action_allowance,))
            self._event(db, campaign, "leased", lease=lease)
            return lease

    def _require(self, db: sqlite3.Connection, lease: Lease, *, allow_cancel: bool = False) -> str:
        if self._stored_boot_id(db) != self._local_boot_id():
            raise LeaseLost("attempt belongs to a previous registry clock")
        row = cast(
            tuple[str, int, bytes, int] | None,
            db.execute(
                """SELECT state, expires_ns, spec, (SELECT cancelled FROM settings)
                   FROM jobs WHERE ordinal=? AND generation=? AND attempt_id=?""",
                (lease.job.ordinal, lease.generation, lease.attempt_id),
            ).fetchone(),
        )
        if (
            row is None
            or row[0] not in ACTIVE
            or row[1] <= self._clock()
            or row[2] != encode(lease.job)
        ):
            raise LeaseLost("attempt is expired, superseded, or already settled")
        if row[3] and not allow_cancel:
            raise JobCancelled("campaign was cancelled")
        return row[0]

    def heartbeat(self, lease: Lease) -> None:
        with self._transaction() as db:
            self._require(db, lease)
            campaign, policy, _, _ = self._settings(db)
            db.execute(
                "UPDATE jobs SET expires_ns=? WHERE ordinal=?",
                (self._clock() + policy.lease_ms * 1_000_000, lease.job.ordinal),
            )
            self._event(db, campaign, "heartbeat", lease=lease)

    def check(self, lease: Lease) -> None:
        with self._transaction(write=False) as db:
            self._require(db, lease)

    def advance(self, lease: Lease, *phases: Phase) -> None:
        with self._transaction() as db:
            current = self._require(db, lease)
            campaign, _, _, _ = self._settings(db)
            for phase in phases:
                if current not in _PREDECESSORS[phase]:
                    raise ArtifactIntegrityError(
                        f"invalid job lifecycle transition {current} -> {phase}"
                    )
                current = phase
                self._event(db, campaign, phase.casefold(), lease=lease)
            db.execute("UPDATE jobs SET state=? WHERE ordinal=?", (current, lease.job.ordinal))

    def commit(
        self, lease: Lease, *, charged: int, invalid: bool, promote: Callable[[], ArtifactRef]
    ) -> None:
        with self._transaction() as db:
            current = self._require(db, lease)
            if not invalid and current != "EVALUATING":
                raise ArtifactIntegrityError("a scored job can commit only after evaluation")
            if not 0 <= charged <= lease.job.action_allowance:
                raise ArtifactIntegrityError("result charge exceeds the action reservation")
            campaign, _, _, _ = self._settings(db)
            self._event(db, campaign, "committing", lease=lease)
            result = promote()
            self._require(db, lease)
            self._settle(
                db,
                campaign,
                lease,
                "INVALID" if invalid else "COMPLETED",
                charged=charged,
                result=result,
            )

    def fail(self, lease: Lease, *, charged: int | None = None) -> None:
        with self._transaction() as db:
            self._require(db, lease, allow_cancel=True)
            campaign, policy, cancelled, _ = self._settings(db)
            state = (
                "CANCELLED"
                if cancelled
                else "RETRY_WAIT"
                if lease.generation < policy.max_attempts
                else "INFRA_FAILED"
            )
            self._settle(
                db,
                campaign,
                lease,
                state,
                charged=charged or 0,
                unresolved=lease.job.action_allowance if charged is None else 0,
                ready=self._clock() + policy.retry_ms * 1_000_000,
                event="infrastructure_failure",
            )

    def record_cleanup_incident(self, lease: Lease) -> None:
        with self._transaction() as db:
            row = db.execute(
                """SELECT 1 FROM jobs WHERE ordinal=? AND generation=? AND attempt_id=?
                   AND state IN ('COMPLETED','INVALID')""",
                (lease.job.ordinal, lease.generation, lease.attempt_id),
            ).fetchone()
            if row is None:
                raise LeaseLost("cleanup incident does not address a committed attempt")
            campaign, _, _, _ = self._settings(db)
            self._event(db, campaign, "cleanup_incident", lease=lease)

    def settle_cancelled(self, lease: Lease, *, charged: int) -> None:
        with self._transaction() as db:
            self._require(db, lease, allow_cancel=True)
            campaign, _, cancelled, _ = self._settings(db)
            if not cancelled:
                raise ConfigError("campaign must be cancelled before settling cancelled work")
            self._settle(db, campaign, lease, "CANCELLED", charged=charged)

    def cancel(self) -> None:
        with self._transaction() as db:
            campaign, policy, cancelled, _ = self._settings(db)
            if not cancelled:
                db.execute("UPDATE settings SET cancelled=1")
                self._event(db, campaign, "cancellation_requested")
            now = self._clock()
            self._recover_clock(db, campaign, policy, 1, now)
            self._expire(db, campaign, policy, 1, now)
            if cancelled:
                return
            rows = cast(
                list[tuple[bytes]],
                db.execute(
                    "SELECT spec FROM jobs WHERE state IN ('QUEUED','RETRY_WAIT')"
                ).fetchall(),
            )
            for (data,) in rows:
                job = decode(JobSpec, data)
                db.execute("UPDATE jobs SET state='CANCELLED' WHERE ordinal=?", (job.ordinal,))
                self._event(db, campaign, "cancelled", job=job)

    def status(self) -> QueueStatus:
        with self._transaction(write=False) as db:
            campaign, policy, cancelled, _ = self._settings(db)
            counts = dict(
                cast(
                    list[tuple[str, int]],
                    db.execute("SELECT state, count(*) FROM jobs GROUP BY state").fetchall(),
                )
            )
            reserved, spent, unresolved = cast(
                tuple[int, int, int],
                db.execute("SELECT reserved, spent, unresolved FROM settings").fetchone(),
            )
            (attempts,) = cast(tuple[int], db.execute("SELECT count(*) FROM attempts").fetchone())
            return QueueStatus(
                campaign=campaign,
                cancelled=bool(cancelled),
                total=sum(counts.values()),
                queued=counts.get("QUEUED", 0) + counts.get("RETRY_WAIT", 0),
                active=sum(counts.get(state, 0) for state in ACTIVE),
                completed=counts.get("COMPLETED", 0),
                invalid=counts.get("INVALID", 0),
                failed=counts.get("INFRA_FAILED", 0),
                cancelled_jobs=counts.get("CANCELLED", 0),
                action_cap=policy.action_cap,
                spent_actions=spent,
                reserved_actions=reserved,
                unresolved_actions=unresolved,
                attempts=attempts,
            )

    def pending_delay(self) -> float | None:
        """Return seconds until progress is possible, or None if the queue is quiescent."""
        with self._transaction(write=False) as db:
            _, policy, cancelled, committed = self._settings(db)
            (expiry,) = cast(
                tuple[int | None],
                db.execute(f"SELECT min(expires_ns) FROM jobs WHERE {_LEASED_FILTER}").fetchone(),
            )
            (ready,) = cast(
                tuple[int | None],
                db.execute(
                    """SELECT min(ready_ns) FROM jobs WHERE state IN ('QUEUED','RETRY_WAIT')
                   AND allowance <= ?""",
                    (0 if cancelled else policy.action_cap - committed,),
                ).fetchone(),
            )
            deadlines = [value for value in (expiry, ready) if value is not None]
            if not deadlines:
                return None
            if self._stored_boot_id(db) != self._local_boot_id():
                return 0.0
            return max(0, min(deadlines) - self._clock()) / 1_000_000_000

    def failed_pins(self) -> Iterator[str]:
        """Snapshot settled attempts whose artifact-promotion pins may be reclaimed."""
        with self._transaction(write=False) as db:
            rows = cast(
                list[tuple[str]],
                db.execute(
                    """SELECT id FROM attempts
                   WHERE disposition NOT IN ('ACTIVE','completed','invalid')"""
                ).fetchall(),
            )
        for (attempt,) in rows:
            yield "pin_" + attempt.removeprefix("att_")

    def settled_attempts(self) -> frozenset[str]:
        with self._transaction(write=False) as db:
            rows = cast(
                list[tuple[str]],
                db.execute("SELECT id FROM attempts WHERE disposition != 'ACTIVE'").fetchall(),
            )
        return frozenset(attempt for (attempt,) in rows)

    def committed(self) -> tuple[CommittedJob, ...]:
        with self._transaction(write=False) as db:
            rows = cast(
                list[tuple[bytes, str, Literal["COMPLETED", "INVALID"], int, bytes]],
                db.execute(
                    """SELECT spec, attempts.id, state, charged, result FROM jobs
                       JOIN attempts ON jobs.attempt_id=attempts.id
                       WHERE state IN ('COMPLETED','INVALID') ORDER BY jobs.ordinal"""
                ).fetchall(),
            )
        return tuple(
            CommittedJob(
                job=decode(JobSpec, spec),
                attempt_id=attempt,
                disposition=state,
                charged=charged,
                result=decode(_ResultRef, result).ref,
            )
            for spec, attempt, state, charged, result in rows
        )

    def verify_events(self) -> tuple[QueueEvent, ...]:
        with self._transaction(write=False) as db:
            campaign, _, _, _ = self._settings(db)
            rows = cast(
                list[tuple[int, bytes, str]],
                db.execute(
                    "SELECT sequence, data, digest FROM events ORDER BY sequence"
                ).fetchall(),
            )
        previous = None
        events: list[QueueEvent] = []
        for expected, (sequence, data, checksum) in enumerate(rows):
            event = decode(QueueEvent, data)
            if (
                sequence != expected
                or event.sequence != sequence
                or event.previous != previous
                or digest(data) != checksum
                or event.campaign != campaign
            ):
                raise ArtifactIntegrityError("transactional job event ledger was not reconstructed")
            events.append(event)
            previous = checksum
        if not events:
            raise ArtifactIntegrityError("transactional job event ledger is empty")
        return tuple(events)


class _ResultRef(VersionedRecord):
    ref: ArtifactRef
