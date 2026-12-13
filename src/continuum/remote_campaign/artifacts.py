"""Bounded, verified transfers for detached generic execution journals."""

from collections.abc import Iterator
from contextlib import contextmanager
from io import BytesIO
from pathlib import Path
from tempfile import TemporaryFile
from typing import Annotated, Literal, Self

from pydantic import Field, model_validator

from ..artifacts import MAX_ARTIFACT_BYTES, check_directory
from ..core.errors import ArtifactIntegrityError
from ..execution.audit import JournalAudit
from ..execution.records import (
    AttemptStart,
    BranchSpec,
    CheckpointManifest,
    EventKind,
    Failure,
    FrozenState,
    Outcome,
    RestoreReceipt,
    RuntimeEvent,
    Turn,
)
from ..execution.store import LocalStore
from ..streaming_io import BinarySource, CancelCheck, check_cancel, copy_stream
from ..streaming_store import StreamingStore, WorkspaceProfile
from ..v2.canonical import decode_record
from ..v2.records import ActionEnvelope, BlobRef, ObservationEnvelope, V2Record

MAX_BUNDLE_EVENTS = 256
MAX_BUNDLE_OBJECTS = 512
MAX_BUNDLE_BYTES = 128 * 1024 * 1024

type BundleEvents = Annotated[
    tuple[RuntimeEvent, ...], Field(min_length=1, max_length=MAX_BUNDLE_EVENTS)
]
type BundleObjects = Annotated[
    tuple[BlobRef, ...], Field(min_length=1, max_length=MAX_BUNDLE_OBJECTS)
]
type ObjectSchema = type[V2Record] | None

_EVENT_SCHEMA: dict[EventKind, ObjectSchema] = {
    "record_started": AttemptStart,
    "branch_created": BranchSpec,
    "proposed": ActionEnvelope,
    "action_admitted": ActionEnvelope,
    "observation": Turn,
    "checkpoint": CheckpointManifest,
    "restore_succeeded": RestoreReceipt,
    "frozen": FrozenState,
    "outcome": Outcome,
    "failed": Failure,
    "closed": None,
    "managed_plan": None,
}


def _validate_objects(refs: tuple[BlobRef, ...]) -> None:
    identities = tuple(ref.digest for ref in refs)
    if identities != tuple(sorted(set(identities))):
        raise ValueError("bundle object identities must be unique and sorted")
    if any(ref.size > MAX_ARTIFACT_BYTES for ref in refs):
        raise ValueError("bundle object exceeds the existing execution byte limit")
    if sum(ref.size for ref in refs) > MAX_BUNDLE_BYTES:
        raise ValueError("bundle exceeds its total artifact byte limit")


class SourceBundle(V2Record):
    """One immutable plan and its exact published root checkpoint prefix."""

    record_kind: Literal["remote-execution-source"] = "remote-execution-source"
    plan: BlobRef
    cut: BlobRef
    events: BundleEvents
    objects: BundleObjects

    @model_validator(mode="after")
    def validate_scope(self) -> Self:
        _validate_objects(self.objects)
        start, cut = self.events[0], self.events[-1]
        if (
            start.kind != "record_started"
            or start.sequence != 1
            or start.lineage.branch_id is not None
            or cut.kind != "checkpoint"
            or cut.subject != self.cut
            or any(event.lineage != start.lineage for event in self.events)
            or self.plan not in self.objects
            or self.cut not in self.objects
        ):
            raise ValueError("source bundle must end at a published checkpoint in one recording")
        return self


class AttemptBundle(V2Record):
    """One closed branch suffix with the additional objects its outcome needs."""

    record_kind: Literal["remote-execution-attempt"] = "remote-execution-attempt"
    source: BlobRef
    outcome: BlobRef
    events: BundleEvents
    objects: BundleObjects

    @model_validator(mode="after")
    def validate_scope(self) -> Self:
        _validate_objects(self.objects)
        start, close = self.events[0], self.events[-1]
        if (
            start.kind != "branch_created"
            or start.lineage.branch_id is None
            or close.kind != "closed"
            or any(event.lineage != start.lineage for event in self.events)
            or [event.subject for event in self.events if event.kind == "outcome"] != [self.outcome]
            or self.outcome not in self.objects
        ):
            raise ValueError("attempt bundle must have one closed branch and its exact outcome")
        return self


class ArtifactCache:
    """Private experiment-lifetime CAS for verified transfer and cache reuse.

    Transfers spool into unlinked or delete-on-close files. Only local verified
    copies run under the existing streaming catalog writer. The owner removes
    the full private experiment directory after quiescence.
    """

    def __init__(self, root: Path) -> None:
        self._store = StreamingStore(
            root, profile=WorkspaceProfile(max_entry_bytes=MAX_ARTIFACT_BYTES)
        )
        self._scratch = self._store.root.parent

    @staticmethod
    def _checked(ref: BlobRef) -> BlobRef:
        ref = BlobRef.model_validate(ref)
        if ref.size > MAX_ARTIFACT_BYTES:
            raise ArtifactIntegrityError("transfer exceeds the execution artifact byte limit")
        return ref

    def receive(
        self, ref: BlobRef, source: BinarySource, *, cancelled: CancelCheck | None = None
    ) -> None:
        """Hash and spool transfer bytes before immutable catalog publication."""
        ref = self._checked(ref)
        check_cancel(cancelled)
        check_directory(self._scratch, create=True)
        with TemporaryFile(mode="w+b", dir=self._scratch) as stage:
            if copy_stream(source, stage, limit=ref.size, cancelled=cancelled) != ref:
                raise ArtifactIntegrityError("transferred object size or SHA-256 mismatch")
            stage.seek(0)
            if self._store.put_blob(stage, cancelled=cancelled) != ref:
                raise ArtifactIntegrityError("cache did not preserve the transferred identity")

    @contextmanager
    def open(self, ref: BlobRef, *, cancelled: CancelCheck | None = None) -> Iterator[BinarySource]:
        """Send verified stable bytes without holding the catalog across network I/O."""
        ref = self._checked(ref)
        check_cancel(cancelled)
        check_directory(self._scratch, create=False)
        with TemporaryFile(mode="w+b", dir=self._scratch) as staged:
            with self._store.open_blob(ref) as retained:
                if copy_stream(retained, staged, limit=ref.size, cancelled=cancelled) != ref:
                    raise ArtifactIntegrityError("cached object could not be verified for transfer")
            check_cancel(cancelled)
            staged.seek(0)
            yield staged

    def seed(self, store: LocalStore, ref: BlobRef) -> None:
        """Publish an existing execution object into the transport cache."""
        ref = self._checked(ref)
        self.receive(ref, BytesIO(store.get_blob(ref)))

    def materialize(
        self, store: LocalStore, ref: BlobRef, *, cancelled: CancelCheck | None = None
    ) -> bool:
        """Stage exact cached bytes. False denotes a cache miss."""
        ref = self._checked(ref)
        check_cancel(cancelled)
        if not self._store.contains_blob(ref):
            return False
        with self._store.open_blob(ref) as cached:
            data = cached.read(ref.size + 1)
        check_cancel(cancelled)
        if store.put_blob(data) != ref:
            raise ArtifactIntegrityError("materialized object differs from its cache identity")
        return True


def _children(record: V2Record) -> Iterator[tuple[BlobRef, ObjectSchema]]:
    if isinstance(record, BranchSpec):
        yield record.parent_cut, CheckpointManifest
    if isinstance(record, CheckpointManifest):
        yield record.proposal, ActionEnvelope
        if record.parent_cut is not None:
            yield record.parent_cut, CheckpointManifest
    if isinstance(record, RestoreReceipt):
        yield record.cut, CheckpointManifest
    if isinstance(record, CheckpointManifest | RestoreReceipt | FrozenState):
        for component in record.components:
            yield component.artifact, None
    if isinstance(record, CheckpointManifest | FrozenState | Outcome):
        if record.history_head is not None:
            yield record.history_head, Turn
    if isinstance(record, Turn):
        if record.previous is not None:
            yield record.previous, Turn
        yield record.action, ActionEnvelope
        yield record.observation, ObservationEnvelope
    if isinstance(record, Outcome):
        if record.parent_cut is not None:
            yield record.parent_cut, CheckpointManifest
        if record.restore_receipt is not None:
            yield record.restore_receipt, RestoreReceipt
        if record.evaluation.terminal is not None:
            yield record.evaluation.terminal.artifact, FrozenState


def _closure(
    store: LocalStore,
    events: tuple[RuntimeEvent, ...],
    *,
    plan: BlobRef,
    allowed: frozenset[BlobRef] | None = None,
    inherited: frozenset[BlobRef] = frozenset(),
) -> tuple[BlobRef, ...]:
    pending: list[tuple[BlobRef, ObjectSchema]] = [(plan, BranchSpec)]
    pending.extend(
        (event.subject, _EVENT_SCHEMA[event.kind]) for event in events if event.subject is not None
    )
    seen: set[tuple[BlobRef, ObjectSchema]] = set()
    object_bytes = 0
    found: dict[str, BlobRef] = {}
    while pending:
        ref, schema = pending.pop()
        if (ref, schema) in seen:
            continue
        if ref not in inherited:
            if allowed is not None and ref not in allowed:
                raise ArtifactIntegrityError(
                    "bundle dependency is out of its declared transfer scope"
                )
            prior = found.get(ref.digest)
            if prior is None:
                object_bytes += ref.size
                found[ref.digest] = ref
            elif prior != ref:
                raise ArtifactIntegrityError("bundle identity declares inconsistent byte lengths")
            if (
                len(found) > MAX_BUNDLE_OBJECTS
                or ref.size > MAX_ARTIFACT_BYTES
                or object_bytes > MAX_BUNDLE_BYTES
            ):
                raise ArtifactIntegrityError("detached execution closure exceeds its bounds")
        seen.add((ref, schema))
        data = store.get_blob(ref)
        if schema is not None:
            pending.extend(_children(decode_record(schema, data)))
    return tuple(found[digest] for digest in sorted(found))


def _verify_source(store: LocalStore, source: SourceBundle) -> tuple[BranchSpec, JournalAudit]:
    source = SourceBundle.model_validate(source)
    objects = _closure(store, source.events, plan=source.plan, allowed=frozenset(source.objects))
    if objects != source.objects:
        raise ArtifactIntegrityError("source inventory differs from its exact dependency closure")
    plan = store.get(BranchSpec, source.plan)
    if (
        plan.experiment_id != source.events[0].lineage.experiment_id
        or plan.parent_cut != source.cut
    ):
        raise ArtifactIntegrityError("source journal differs from the job's immutable branch plan")
    audit = JournalAudit(store, plan.experiment_id)
    audit.advance(source.events)
    cut = audit.cuts.get(source.cut)
    if cut is None or (plan.policy, plan.evaluator) != (
        cut.policy.identity,
        cut.evaluator.identity,
    ):
        raise ArtifactIntegrityError("source checkpoint does not bind the branch plan")
    return plan, audit


def _replay(store: LocalStore, events: tuple[RuntimeEvent, ...]) -> None:
    for event in events:
        if (
            store.append(
                event.kind,
                event.lineage,
                subject=event.subject,
                invocation_id=event.invocation_id,
            )
            != event
        ):
            raise ArtifactIntegrityError("detached execution journal changed while materializing")


def pack_source(store: LocalStore, plan: BlobRef) -> tuple[BlobRef, SourceBundle]:
    """Stage and audit the exact published root prefix for one immutable branch plan."""
    spec = store.get(BranchSpec, plan)
    marker = store.find_event(spec.experiment_id, "checkpoint", spec.parent_cut)
    if marker is None or marker.sequence > MAX_BUNDLE_EVENTS:
        raise ArtifactIntegrityError(
            "branch source is unpublished or exceeds the remote journal bound"
        )
    events = tuple(
        store.event_at(spec.experiment_id, sequence) for sequence in range(1, marker.sequence + 1)
    )
    bundle = SourceBundle(
        plan=plan, cut=spec.parent_cut, events=events, objects=_closure(store, events, plan=plan)
    )
    _verify_source(store, bundle)
    return store.put(bundle), bundle


def materialize_source(store: LocalStore, source: SourceBundle) -> None:
    """Rebuild an exact audited root journal from previously transferred objects."""
    plan, _ = _verify_source(store, source)
    if store.events(plan.experiment_id):
        raise ArtifactIntegrityError("detached destination already has this experiment journal")
    _replay(store, source.events)


def _verify_attempt(
    store: LocalStore,
    source: SourceBundle,
    source_ref: BlobRef,
    result: AttemptBundle,
    attempt_id: str,
) -> Outcome:
    result = AttemptBundle.model_validate(result)
    if (
        result.source != source_ref
        or result.events[0].lineage.attempt_id != attempt_id
        or result.events[0].subject != source.plan
    ):
        raise ArtifactIntegrityError("remote attempt evidence differs from the lease or source")
    inherited = frozenset(source.objects)
    if result.objects != _closure(
        store,
        result.events,
        plan=source.plan,
        allowed=frozenset(result.objects),
        inherited=inherited,
    ):
        raise ArtifactIntegrityError("attempt inventory differs from its exact dependency closure")
    _, audit = _verify_source(store, source)
    audit.advance(result.events)
    return store.get(Outcome, result.outcome)


def pack_attempt(
    store: LocalStore, source_ref: BlobRef, attempt_id: str, outcome: BlobRef
) -> tuple[BlobRef, AttemptBundle]:
    """Stage the independently audited result and exact private branch suffix."""
    source = store.get(SourceBundle, source_ref)
    experiment_id = source.events[0].lineage.experiment_id
    if store.event_at(experiment_id, len(source.events)) != source.events[-1]:
        raise ArtifactIntegrityError("detached runtime did not extend its authorized source")
    events = store.events(experiment_id, after=len(source.events))
    if len(events) > MAX_BUNDLE_EVENTS:
        raise ArtifactIntegrityError("attempt exceeds the remote journal bound")
    bundle = AttemptBundle(
        source=source_ref,
        outcome=outcome,
        events=events,
        objects=_closure(store, events, plan=source.plan, inherited=frozenset(source.objects)),
    )
    _verify_attempt(store, source, source_ref, bundle, attempt_id)
    return store.put(bundle), bundle


def materialize_attempt(
    store: LocalStore, source_ref: BlobRef, result: AttemptBundle, *, attempt_id: str
) -> Outcome:
    """Verify detached result evidence and rebuild it in a fresh coordinator journal."""
    source = store.get(SourceBundle, source_ref)
    outcome = _verify_attempt(store, source, source_ref, result, attempt_id)
    if store.events(outcome.lineage.experiment_id):
        raise ArtifactIntegrityError("detached destination already has this experiment journal")
    _replay(store, (*source.events, *result.events))
    return outcome
