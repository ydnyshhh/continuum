"""Verified local artifacts with an authoritative append-only execution journal."""

import sqlite3
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import cast

from pydantic import TypeAdapter, ValidationError

from ..artifacts import MAX_ARTIFACT_BYTES, ArtifactStore, check_directory, digest_leaf
from ..core.errors import ArtifactIntegrityError, ArtifactWriteError
from ..local_sqlite import private_sqlite_file
from ..v2.canonical import bytes_identity, decode_record, encode_record
from ..v2.records import ActionEnvelope, BlobRef, ComponentRef, Scored, V2Record
from .records import (
    AttemptId,
    BranchSpec,
    CheckpointManifest,
    EventKind,
    EventSequence,
    ExperimentId,
    FrozenState,
    Lineage,
    Outcome,
    RestoreReceipt,
    RuntimeEvent,
    Turn,
)

_JOURNAL_LOCK_TIMEOUT_SECONDS = 10
_MAX_EVENTS = 100_000
_MAX_EVENT_BYTES = 4096
_EXPERIMENT_ID = TypeAdapter[str](ExperimentId)
_ATTEMPT_ID = TypeAdapter[str](AttemptId)
_EVENT_SEQUENCE = TypeAdapter[int](EventSequence)
_EVENT_COLUMNS = (
    "sequence, digest, kind, subject_digest, attempt_id, "
    f"CASE WHEN length(body) <= {_MAX_EVENT_BYTES} THEN body END"
)
type _EventRow = tuple[int, str, str, str | None, str, bytes | None]

_EVENTS = f"""
CREATE TABLE events (
    experiment_id TEXT NOT NULL,
    sequence INTEGER NOT NULL CHECK (sequence BETWEEN 1 AND {_MAX_EVENTS}),
    digest TEXT NOT NULL CHECK (length(digest) = 71),
    kind TEXT NOT NULL,
    subject_digest TEXT,
    attempt_id TEXT NOT NULL,
    body BLOB NOT NULL CHECK (length(body) BETWEEN 1 AND {_MAX_EVENT_BYTES}),
    PRIMARY KEY (experiment_id, sequence)
) STRICT
"""
_SUBJECT_INDEX = """
CREATE INDEX events_by_subject ON events (experiment_id, kind, subject_digest, sequence)
"""
_ATTEMPT_INDEX = """
CREATE INDEX events_by_attempt ON events (experiment_id, attempt_id, kind, sequence)
"""


class AttemptAlreadyStarted(ArtifactIntegrityError):
    """A definite conflict with an existing execution start."""


def reference_blob(data: bytes) -> BlobRef:
    """Identify exactly the bytes the local execution store can retain."""
    if type(data) is not bytes or len(data) > MAX_ARTIFACT_BYTES:
        raise ArtifactIntegrityError("execution blob must be immutable bytes within the limit")
    return BlobRef(digest=bytes_identity(data), size=len(data))


class LocalStore:
    """Retain bounded blobs and committed roots on one trusted local filesystem.

    Blob writes stage immutable objects. Only a journal transaction makes an
    event visible as a committed root. Failed or interrupted writes can leave
    unreferenced blobs, which do not represent committed state. This storage
    profile has no garbage collection or power-loss guarantee.
    """

    def __init__(self, root: Path, *, read_only: bool = False) -> None:
        self._read_only = read_only
        self._artifacts = ArtifactStore(root / "execution")
        self._journal_path = self._artifacts.root / "journal.sqlite3"

    def shares_storage(self, other: "LocalStore", /) -> bool:
        """Check whether two handles address the same local artifact and journal paths."""
        return self._journal_path == other._journal_path

    def put_blob(self, data: bytes) -> BlobRef:
        """Stage one exact, immutable blob within the local byte limit."""
        if self._read_only:
            raise ArtifactWriteError("execution store is read-only")
        reference = reference_blob(data)
        leaf = digest_leaf(reference.digest)
        self._artifacts.write_named("objects", "sha256", leaf[:2], leaf, data=data)
        return reference

    def get_blob(self, ref: BlobRef) -> bytes:
        """Read exact bytes and refuse missing, oversized or mismatched content."""
        try:
            validated = BlobRef.model_validate(ref)
        except ValidationError as error:
            raise ArtifactIntegrityError("invalid execution blob reference") from error
        leaf = digest_leaf(validated.digest)
        data = self._artifacts.read_named("objects", "sha256", leaf[:2], leaf, limit=validated.size)
        if len(data) != validated.size or bytes_identity(data) != validated.digest:
            raise ArtifactIntegrityError("execution blob digest or size mismatch")
        return data

    def put(self, record: V2Record) -> BlobRef:
        """Stage a canonical v2 record without publishing it as a root."""
        return self.put_blob(encode_record(record))

    def get[T: V2Record](self, schema: type[T], ref: BlobRef) -> T:
        """Verify a record's exact bytes, wire kind and schema."""
        return decode_record(schema, self.get_blob(ref))

    @contextmanager
    def _journal(self, *, write: bool) -> Iterator[sqlite3.Connection | None]:
        if write and self._read_only:
            raise ArtifactWriteError("execution store is read-only")
        connection: sqlite3.Connection | None = None
        try:
            try:
                check_directory(self._journal_path.parent, create=write)
            except FileNotFoundError:
                if write:
                    raise
                yield None
                return
            exists = private_sqlite_file(self._journal_path)
            if not exists and not write:
                yield None
                return
            for suffix in ("-journal", "-wal", "-shm"):
                sidecar = self._journal_path.with_name(self._journal_path.name + suffix)
                if private_sqlite_file(sidecar) and self._read_only:
                    raise ArtifactIntegrityError(
                        "read-only execution audit requires a quiescent journal"
                    )
            # The normal audit can recover a hot rollback journal. Detached
            # consumers explicitly open read-only and require a quiescent source.
            mode = "rwc" if write else ("ro" if self._read_only else "rw")
            connection = sqlite3.connect(
                f"{self._journal_path.as_uri()}?mode={mode}",
                uri=True,
                timeout=_JOURNAL_LOCK_TIMEOUT_SECONDS,
                isolation_level=None,
            )
            if write:
                connection.execute("PRAGMA synchronous = FULL")
            # A rollback journal suffices for this single-host, bounded profile.
            mode_row = cast(tuple[str], connection.execute("PRAGMA journal_mode").fetchone())
            if mode_row != ("delete",):
                raise ArtifactIntegrityError("unsupported execution journal mode")
            connection.execute("BEGIN IMMEDIATE" if write else "BEGIN")
            (version,) = cast(tuple[int], connection.execute("PRAGMA user_version").fetchone())
            if version == 0:
                if not write:
                    yield None
                    return
                connection.execute(_EVENTS)
                connection.execute(_SUBJECT_INDEX)
                connection.execute(_ATTEMPT_INDEX)
                connection.execute("PRAGMA user_version = 1")
            elif version != 1:
                raise ArtifactIntegrityError("unsupported execution journal version")
            yield connection
            connection.commit()
        except (OSError, sqlite3.Error) as error:
            failure = ArtifactWriteError if write else ArtifactIntegrityError
            raise failure("could not access the local execution journal") from error
        finally:
            # Closing rolls back an incomplete transaction, including cancellation.
            if connection is not None:
                connection.close()

    @staticmethod
    def _read_event(row: _EventRow, experiment_id: str) -> RuntimeEvent:
        sequence, digest, kind, subject_digest, attempt_id, body = row
        if body is None or not 0 < len(body) <= _MAX_EVENT_BYTES or bytes_identity(body) != digest:
            raise ArtifactIntegrityError("execution journal event digest or size mismatch")
        event = decode_record(RuntimeEvent, body)
        if event.sequence != sequence or event.lineage.experiment_id != experiment_id:
            raise ArtifactIntegrityError("execution journal event scope or sequence mismatch")
        if (
            event.kind != kind
            or event.lineage.attempt_id != attempt_id
            or (event.subject.digest if event.subject else None) != subject_digest
        ):
            raise ArtifactIntegrityError("execution journal event index mismatch")
        return event

    @staticmethod
    def _row_at(
        connection: sqlite3.Connection, experiment_id: str, sequence: int
    ) -> _EventRow | None:
        return cast(
            _EventRow | None,
            connection.execute(
                f"SELECT {_EVENT_COLUMNS} FROM events WHERE experiment_id = ? AND sequence = ?",
                (experiment_id, sequence),
            ).fetchone(),
        )

    def _find_event(
        self,
        connection: sqlite3.Connection,
        experiment_id: str,
        kind: EventKind,
        subject: BlobRef,
        *,
        attempt_id: str | None = None,
    ) -> RuntimeEvent | None:
        row = cast(
            _EventRow | None,
            connection.execute(
                f"""
                SELECT {_EVENT_COLUMNS} FROM events
                WHERE experiment_id = ? AND kind = ? AND subject_digest = ?
                AND (? IS NULL OR attempt_id = ?)
                ORDER BY sequence LIMIT 1
                """,
                (experiment_id, kind, subject.digest, attempt_id, attempt_id),
            ).fetchone(),
        )
        if row is None:
            return None
        event = self._read_event(row, experiment_id)
        if (
            event.kind != kind
            or event.subject != subject
            or (attempt_id is not None and event.lineage.attempt_id != attempt_id)
        ):
            raise ArtifactIntegrityError("execution journal event index mismatch")
        return event

    def find_event(
        self,
        experiment_id: str,
        kind: EventKind,
        subject: BlobRef,
        *,
        attempt_id: str | None = None,
    ) -> RuntimeEvent | None:
        """Find a committed subject by its verified event in the named experiment."""
        experiment_id = _EXPERIMENT_ID.validate_python(experiment_id, strict=True)
        if attempt_id is not None:
            attempt_id = _ATTEMPT_ID.validate_python(attempt_id, strict=True)
        subject = BlobRef.model_validate(subject)
        with self._journal(write=False) as connection:
            if connection is None:
                return None
            return self._find_event(connection, experiment_id, kind, subject, attempt_id=attempt_id)

    def event_at(self, experiment_id: str, sequence: int) -> RuntimeEvent:
        """Read one indexed event, checking its digest and experiment scope."""
        experiment_id = _EXPERIMENT_ID.validate_python(experiment_id, strict=True)
        sequence = _EVENT_SEQUENCE.validate_python(sequence, strict=True)
        with self._journal(write=False) as connection:
            row = self._row_at(connection, experiment_id, sequence) if connection else None
            if row is None:
                raise ArtifactIntegrityError("execution journal event is missing")
            return self._read_event(row, experiment_id)

    def events(self, experiment_id: str, *, after: int = 0) -> tuple[RuntimeEvent, ...]:
        """Read the verified event chain after the cursor, rooted at its stored event.

        A cursor skips the earlier prefix. Consumers validating semantics from
        the beginning should use the default or retain a separately verified prefix.
        """
        experiment_id = _EXPERIMENT_ID.validate_python(experiment_id, strict=True)
        if type(after) is not int or not 0 <= after <= _MAX_EVENTS:
            raise ArtifactIntegrityError("invalid execution journal cursor")
        verified: list[RuntimeEvent] = []
        previous: str | None = None
        with self._journal(write=False) as connection:
            if after:
                prior = self._row_at(connection, experiment_id, after) if connection else None
                if prior is None:
                    raise ArtifactIntegrityError("execution journal cursor is missing")
                self._read_event(prior, experiment_id)
                previous = prior[1]
            if connection is None:
                return ()
            rows = cast(
                Iterator[_EventRow],
                connection.execute(
                    f"""
                    SELECT {_EVENT_COLUMNS} FROM events WHERE experiment_id = ? AND sequence > ?
                    ORDER BY sequence LIMIT ?
                    """,
                    (experiment_id, after, _MAX_EVENTS - after + 1),
                ),
            )
            for sequence, row in enumerate(rows, start=after + 1):
                if sequence > _MAX_EVENTS:
                    raise ArtifactIntegrityError("execution journal exceeds its event bound")
                event = self._read_event(row, experiment_id)
                if event.sequence != sequence or event.previous != previous:
                    raise ArtifactIntegrityError("execution journal chain diverged")
                previous = row[1]
                verified.append(event)
        return tuple(verified)

    def _verify_components(self, components: tuple[ComponentRef, ...]) -> None:
        for component in components:
            self.get_blob(component.artifact)

    def _attempt_event(
        self, connection: sqlite3.Connection, kind: EventKind, lineage: Lineage
    ) -> RuntimeEvent | None:
        row = cast(
            _EventRow | None,
            connection.execute(
                f"""
                SELECT {_EVENT_COLUMNS} FROM events
                WHERE experiment_id = ? AND attempt_id = ? AND kind = ?
                ORDER BY sequence DESC LIMIT 1
                """,
                (lineage.experiment_id, lineage.attempt_id, kind),
            ).fetchone(),
        )
        if row is None:
            return None
        event = self._read_event(row, lineage.experiment_id)
        if event.lineage != lineage:
            raise ArtifactIntegrityError("execution attempt crosses trajectory or branch scope")
        return event

    def _verify_cut_parent(
        self, connection: sqlite3.Connection, manifest: CheckpointManifest
    ) -> None:
        earlier = self._attempt_event(connection, "checkpoint", manifest.lineage)
        if earlier is not None:
            if (
                earlier.subject != manifest.parent_cut
                or earlier.sequence >= manifest.proposal_sequence
            ):
                raise ArtifactIntegrityError("checkpoint does not extend its latest prior cut")
        elif manifest.lineage.branch_id is not None:
            branch = self._attempt_event(connection, "branch_created", manifest.lineage)
            if (
                branch is None
                or branch.subject is None
                or branch.sequence >= manifest.proposal_sequence
            ):
                raise ArtifactIntegrityError("checkpoint does not follow its branch creation")
            plan = self.get(BranchSpec, branch.subject)
            if plan.parent_cut != manifest.parent_cut:
                raise ArtifactIntegrityError("checkpoint does not extend its branch source cut")
        elif manifest.parent_cut is not None:
            raise ArtifactIntegrityError("a first root checkpoint cannot bind a parent cut")
        if manifest.parent_cut is not None:
            self.get(CheckpointManifest, manifest.parent_cut)

    def _verify_checkpoint(
        self, connection: sqlite3.Connection, event: RuntimeEvent, data: bytes
    ) -> None:
        manifest = decode_record(CheckpointManifest, data)
        if manifest.lineage != event.lineage:
            raise ArtifactIntegrityError("checkpoint journal lineage differs from its manifest")
        experiment_id = event.lineage.experiment_id
        row = self._row_at(connection, experiment_id, manifest.proposal_sequence)
        if row is None or row[1] != manifest.proposal_event:
            raise ArtifactIntegrityError("checkpoint proposal event is absent or differs")
        linked = self._read_event(row, experiment_id)
        proposed = self.get(ActionEnvelope, manifest.proposal)
        if (
            linked.kind != "proposed"
            or linked.lineage != event.lineage
            or linked.subject != manifest.proposal
            or linked.invocation_id != proposed.invocation_id
        ):
            raise ArtifactIntegrityError("checkpoint does not bind its recorded proposal")
        self._verify_cut_parent(connection, manifest)
        if manifest.history_head is not None:
            self.get(Turn, manifest.history_head)
        self._verify_components(manifest.components)

    def _verify_publication(self, connection: sqlite3.Connection, event: RuntimeEvent) -> None:
        if event.kind in ("record_started", "branch_created"):
            started = connection.execute(
                """
                SELECT 1 FROM events
                WHERE experiment_id = ? AND attempt_id = ?
                    AND kind IN ('record_started', 'branch_created')
                LIMIT 1
                """,
                (event.lineage.experiment_id, event.lineage.attempt_id),
            ).fetchone()
            if started is not None:
                raise AttemptAlreadyStarted("execution attempt identity was already started")
        if event.subject is None:
            if event.kind in (
                "branch_created",
                "checkpoint",
                "frozen",
                "managed_plan",
                "outcome",
                "restore_succeeded",
            ):
                raise ArtifactIntegrityError("execution publication requires a subject")
            return
        data = self.get_blob(event.subject)
        if event.kind == "checkpoint":
            self._verify_checkpoint(connection, event, data)
        elif event.kind == "branch_created":
            plan = decode_record(BranchSpec, data)
            parent = self.get(CheckpointManifest, plan.parent_cut)
            if (
                plan.experiment_id != event.lineage.experiment_id
                or event.lineage.branch_id != event.subject.digest
                or parent.lineage.experiment_id != event.lineage.experiment_id
                or parent.lineage.trajectory_id == event.lineage.trajectory_id
                or parent.lineage.attempt_id == event.lineage.attempt_id
                or self._find_event(connection, plan.experiment_id, "checkpoint", plan.parent_cut)
                is None
            ):
                raise ArtifactIntegrityError(
                    "branch does not extend a published cut in its trajectory"
                )
        elif event.kind == "restore_succeeded":
            restore = decode_record(RestoreReceipt, data)
            branch = self._attempt_event(connection, "branch_created", event.lineage)
            if (
                branch is None
                or branch.subject is None
                or self.get(BranchSpec, branch.subject).parent_cut != restore.cut
            ):
                raise ArtifactIntegrityError("restore receipt does not bind its branch source cut")
            if (
                self._find_event(connection, event.lineage.experiment_id, "checkpoint", restore.cut)
                is None
            ):
                raise ArtifactIntegrityError("restore receipt points to an unpublished checkpoint")
            self._verify_components(restore.components)
        elif event.kind == "frozen":
            frozen = decode_record(FrozenState, data)
            if frozen.history_head is not None:
                self.get(Turn, frozen.history_head)
            self._verify_components(frozen.components)
        elif event.kind == "outcome":
            outcome = decode_record(Outcome, data)
            if outcome.lineage != event.lineage:
                raise ArtifactIntegrityError("outcome journal lineage differs from its record")
            if outcome.evaluation.terminal is not None:
                terminal = outcome.evaluation.terminal.artifact
                frozen = self.get(FrozenState, terminal)
                marker = self._attempt_event(connection, "frozen", event.lineage)
                if (
                    marker is None
                    or marker.subject != terminal
                    or frozen.history_head != outcome.history_head
                ):
                    raise ArtifactIntegrityError("outcome does not bind its own committed freeze")
            if outcome.lineage.branch_id is not None and isinstance(
                outcome.evaluation.result, Scored
            ):
                if outcome.restore_receipt is None:
                    raise ArtifactIntegrityError(
                        "a scored branch outcome requires verified restore"
                    )
            if outcome.restore_receipt is not None:
                restore = self.get(RestoreReceipt, outcome.restore_receipt)
                marker = self._attempt_event(connection, "restore_succeeded", event.lineage)
                if (
                    marker is None
                    or marker.subject != outcome.restore_receipt
                    or restore.cut != outcome.parent_cut
                ):
                    raise ArtifactIntegrityError("outcome does not bind its own verified restore")
            if outcome.history_head is not None:
                self.get(Turn, outcome.history_head)

    def append(
        self,
        kind: EventKind,
        lineage: Lineage,
        *,
        subject: BlobRef | None = None,
        invocation_id: str | None = None,
    ) -> RuntimeEvent:
        """Atomically append an event after its required staged references verify."""
        lineage = Lineage.model_validate(lineage)
        with self._journal(write=True) as connection:
            if connection is None:
                raise ArtifactWriteError("execution journal was not initialized")
            row = cast(
                _EventRow | None,
                connection.execute(
                    f"""
                    SELECT {_EVENT_COLUMNS} FROM events WHERE experiment_id = ?
                    ORDER BY sequence DESC LIMIT 1
                    """,
                    (lineage.experiment_id,),
                ).fetchone(),
            )
            head = self._read_event(row, lineage.experiment_id) if row is not None else None
            sequence = head.sequence + 1 if head is not None else 1
            if sequence > _MAX_EVENTS:
                raise ArtifactWriteError("execution journal exceeds its event bound")
            event = RuntimeEvent(
                sequence=sequence,
                previous=row[1] if row is not None else None,
                kind=kind,
                lineage=lineage,
                subject=subject,
                invocation_id=invocation_id,
            )
            self._verify_publication(connection, event)
            data = encode_record(event)
            connection.execute(
                """
                INSERT INTO events (
                    experiment_id, sequence, digest, kind, subject_digest, attempt_id, body
                ) VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    lineage.experiment_id,
                    event.sequence,
                    bytes_identity(data),
                    event.kind,
                    event.subject.digest if event.subject else None,
                    event.lineage.attempt_id,
                    data,
                ),
            )
            return event
