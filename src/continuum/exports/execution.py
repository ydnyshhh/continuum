"""Portable metadata exports from a verified, completed execution journal."""

from collections import Counter, defaultdict
from dataclasses import dataclass
from pathlib import Path
from statistics import mean
from typing import Annotated, Literal, Self, cast

from pydantic import (
    Field,
    SerializerFunctionWrapHandler,
    TypeAdapter,
    model_serializer,
    model_validator,
)

from ..artifacts import MAX_ARTIFACT_BYTES, ArtifactStore, check_directory, staged_output
from ..core.canonical import json_bytes
from ..core.errors import ArtifactIntegrityError, ConfigError
from ..execution import (
    ActionHorizon,
    BranchSpec,
    CheckpointManifest,
    LocalStore,
    Outcome,
    RuntimeEvent,
    Turn,
)
from ..execution.audit import audit
from ..execution.records import (
    EventSequence,
    ExperimentId,
    Lineage,
    RemainingActions,
    TurnVisibility,
)
from ..v2 import (
    MAX_RECORD_BYTES,
    ActionEnvelope,
    ActionOrigin,
    BlobRef,
    Evaluation,
    EvaluatorDescriptor,
    Invalid,
    SchemaRef,
    Scored,
    bytes_identity,
    decode_record,
    encode_record,
    record_identity,
)
from ..v2.records import Digest, InvocationId, V2Record

type Split = Literal["train", "eval"]
type Control = Literal["historical", "original", "alternative", "open", "no_op"]
type Visibility = TurnVisibility | Literal["unobserved"]
type Count = Annotated[int, Field(ge=0, le=100_000)]

_MANIFEST = "manifest.json"
_ATTEMPTS = "attempts.jsonl"
_ACTIONS = "actions.jsonl"
_DIGEST = TypeAdapter[Digest](Digest)


def root_split(root: str) -> Split:
    """Map one declared ancestry key to its fixed split across exports."""
    key = _DIGEST.validate_python(root, strict=True)
    assignment = bytes_identity(b"continuum-execution-root-split-v1\0" + key.encode("ascii"))
    return "eval" if int(assignment[7:15], 16) % 5 == 0 else "train"


class ExecutionExport(V2Record):
    """Hashes and lengths for two bounded, domain-independent JSONL streams."""

    record_kind: Literal["portable-execution-manifest"] = "portable-execution-manifest"
    source_experiment: ExperimentId
    journal_head: Digest
    events: EventSequence
    root: Digest
    split: Split
    attempts: BlobRef
    actions: BlobRef
    attempt_count: Count
    action_count: Count

    @model_validator(mode="after")
    def valid_inventory(self) -> Self:
        if self.split != root_split(self.root):
            raise ValueError("portable execution split does not match root ancestry")
        if not 0 < self.attempt_count <= self.events or self.action_count > self.events:
            raise ValueError("portable execution counts exceed journal bounds")
        if any(ref.size > MAX_ARTIFACT_BYTES for ref in (self.attempts, self.actions)):
            raise ValueError("portable execution streams exceed the local byte bound")
        return self


class AttemptRow(V2Record):
    """One closed source attempt with its exact reference and score or typed invalidity."""

    record_kind: Literal["portable-execution-attempt"] = "portable-execution-attempt"
    sequence: EventSequence
    lineage: Lineage
    control: Control
    parent_cut: BlobRef | None
    outcome: BlobRef | None
    evaluation: Evaluation | None
    action_horizon: ActionHorizon | None = None
    admitted_actions: RemainingActions | None = None

    @model_serializer(mode="wrap")
    def _serialize_horizon(self, serialize: SerializerFunctionWrapHandler) -> dict[str, object]:
        value = cast(dict[str, object], serialize(self))
        if self.action_horizon is None:
            value.pop("action_horizon", None)
            value.pop("admitted_actions", None)
        return value

    @model_validator(mode="after")
    def consistent_evidence(self) -> Self:
        historical = self.control == "historical"
        if historical != (self.lineage.branch_id is None) or historical != (
            self.parent_cut is None
        ):
            raise ValueError("portable attempt control differs from its lineage")
        if (self.outcome is None) != (self.evaluation is None):
            raise ValueError("portable attempt outcome and evaluation must be paired")
        if (self.action_horizon is None) != (self.admitted_actions is None):
            raise ValueError("portable action horizon and admitted count must be paired")
        if self.action_horizon is not None and (
            historical
            or self.admitted_actions is None
            or self.admitted_actions > self.action_horizon.effective_actions
        ):
            raise ValueError("portable attempt contradicts its effective action horizon")
        if (
            self.evaluation is not None
            and isinstance(self.evaluation.result, Invalid)
            and self.evaluation.result.detail is not None
        ):
            raise ValueError("portable invalidity may only expose its reason code")
        return self


class ActionRow(V2Record):
    """Metadata for an admitted action without its payload, observation or tokens."""

    record_kind: Literal["portable-execution-action"] = "portable-execution-action"
    sequence: EventSequence
    lineage: Lineage
    invocation_id: InvocationId
    action: BlobRef
    schema_ref: SchemaRef
    origin: ActionOrigin
    visibility: Visibility
    action_loss_eligible: bool

    @model_validator(mode="after")
    def action_provenance(self) -> Self:
        if self.visibility != "unobserved" and (
            (self.origin == "policy_selected") != (self.visibility == "policy_selected")
        ):
            raise ValueError("portable action origin and visibility disagree")
        if self.action_loss_eligible and (
            self.origin != "policy_selected" or self.visibility != "policy_selected"
        ):
            raise ValueError("portable forced or unobserved actions cannot be loss eligible")
        return self


@dataclass(frozen=True, slots=True)
class ImportedExecution:
    manifest: ExecutionExport
    attempts: tuple[AttemptRow, ...]
    actions: tuple[ActionRow, ...]


class PortableMean(V2Record):
    """Descriptive score distribution for one evaluator/control cohort."""

    record_kind: Literal["portable-execution-mean"] = "portable-execution-mean"
    evaluator: EvaluatorDescriptor | None
    control: Control
    attempted: Count
    scored: Count
    invalid: Count
    without_outcome: Count
    mean: float | None
    action_horizon: ActionHorizon | None = None

    @model_serializer(mode="wrap")
    def _serialize_horizon(self, serialize: SerializerFunctionWrapHandler) -> dict[str, object]:
        value = cast(dict[str, object], serialize(self))
        if self.action_horizon is None:
            value.pop("action_horizon", None)
        return value


def _read_stream[T: V2Record](
    store: ArtifactStore, filename: str, ref: BlobRef, count: int, schema: type[T]
) -> tuple[T, ...]:
    data = store.read_named(filename, limit=ref.size)
    if len(data) != ref.size or bytes_identity(data) != ref.digest:
        raise ArtifactIntegrityError("portable execution stream differs from its manifest")
    if data.count(b"\n") != count or (data and not data.endswith(b"\n")):
        raise ArtifactIntegrityError("portable execution JSONL has incorrect framing or count")
    return tuple(decode_record(schema, line) for line in data.split(b"\n")[:-1])


def _eligible(
    split: Split, attempt: AttemptRow, origin: ActionOrigin, visibility: Visibility
) -> bool:
    return (
        split == "train"
        and attempt.evaluation is not None
        and isinstance(attempt.evaluation.result, Scored)
        and origin == "policy_selected"
        and visibility == "policy_selected"
    )


def import_execution(root: Path, *, expected_id: str | None = None) -> ImportedExecution:
    """Verify portable bytes, root split, provenance and the action-level loss mask."""

    check_directory(root.absolute(), create=False)
    if {entry.name for entry in root.iterdir()} != {_MANIFEST, _ATTEMPTS, _ACTIONS}:
        raise ArtifactIntegrityError("portable execution directory has an unexpected inventory")
    reader = ArtifactStore(root)
    raw = reader.read_named(_MANIFEST, limit=MAX_RECORD_BYTES)
    if expected_id is not None and bytes_identity(raw) != expected_id:
        raise ArtifactIntegrityError("portable execution manifest differs from the expected digest")
    manifest = decode_record(ExecutionExport, raw)
    attempts = _read_stream(
        reader, _ATTEMPTS, manifest.attempts, manifest.attempt_count, AttemptRow
    )
    actions = _read_stream(reader, _ACTIONS, manifest.actions, manifest.action_count, ActionRow)

    indexed: dict[str, AttemptRow] = {}
    available_by_cut: dict[BlobRef, int] = {}
    sequences: set[int] = set()
    last = 0
    for attempt in attempts:
        identity = attempt.lineage.attempt_id
        if (
            identity in indexed
            or attempt.lineage.experiment_id != manifest.source_experiment
            or not last < attempt.sequence <= manifest.events
        ):
            raise ArtifactIntegrityError("portable attempts differ from source scope or ordering")
        if attempt.action_horizon is not None and attempt.parent_cut is not None:
            available = attempt.action_horizon.source_remaining_actions
            if available_by_cut.setdefault(attempt.parent_cut, available) != available:
                raise ArtifactIntegrityError("portable attempts disagree on their source horizon")
        indexed[identity] = attempt
        sequences.add(attempt.sequence)
        last = attempt.sequence

    invocations: set[tuple[str, str]] = set()
    admitted: Counter[str] = Counter()
    last = 0
    for row in actions:
        attempt = indexed.get(row.lineage.attempt_id)
        invocation = (row.lineage.attempt_id, row.invocation_id)
        if (
            attempt is None
            or attempt.lineage != row.lineage
            or not max(last, attempt.sequence) < row.sequence <= manifest.events
            or row.sequence in sequences
            or invocation in invocations
            or row.action_loss_eligible
            != _eligible(manifest.split, attempt, row.origin, row.visibility)
        ):
            raise ArtifactIntegrityError(
                "portable action mask or source provenance is inconsistent"
            )
        invocations.add(invocation)
        admitted[row.lineage.attempt_id] += 1
        last = row.sequence

    if any(
        row.admitted_actions is not None
        and row.admitted_actions != admitted[row.lineage.attempt_id]
        for row in attempts
    ):
        raise ArtifactIntegrityError("portable admitted-action count differs from its stream")
    return ImportedExecution(manifest, attempts, actions)


def import_execution_collection(roots: tuple[Path, ...]) -> tuple[ImportedExecution, ...]:
    """Reject duplicate source experiments, including contradictory ancestry assignments."""

    if not 1 <= len(roots) <= 32:
        raise ConfigError("a portable collection requires one to 32 exports")
    sources: set[str] = set()
    archives: list[ImportedExecution] = []
    for root in roots:
        archive = import_execution(root)
        source = archive.manifest.source_experiment
        if source in sources:
            raise ArtifactIntegrityError("portable collection repeats a source experiment")
        sources.add(source)
        archives.append(archive)
    return tuple(archives)


def evaluate_execution(archive: ImportedExecution) -> tuple[PortableMean, ...]:
    """Consume a verified export and summarize its scored attempts by cohort."""

    cohorts: dict[tuple[str, Control, tuple[int, ...]], list[AttemptRow]] = defaultdict(list)
    for row in archive.attempts:
        evaluator = row.evaluation.evaluator if row.evaluation is not None else None
        descriptor = (
            bytes_identity(json_bytes(evaluator.model_dump(mode="json"))) if evaluator else ""
        )
        horizon = row.action_horizon
        budget = (
            ()
            if horizon is None
            else (
                horizon.source_remaining_actions,
                horizon.effective_actions,
                horizon.declared_limit or 0,
            )
        )
        cohorts[(descriptor, row.control, budget)].append(row)
    summaries: list[PortableMean] = []
    for (_, control, _), rows in sorted(cohorts.items()):
        values = [
            row.evaluation.result.scalar
            for row in rows
            if row.evaluation is not None and isinstance(row.evaluation.result, Scored)
        ]
        evaluations = [row.evaluation for row in rows if row.evaluation is not None]
        summaries.append(
            PortableMean(
                evaluator=evaluations[0].evaluator if evaluations else None,
                control=control,
                attempted=len(rows),
                scored=len(values),
                invalid=len(evaluations) - len(values),
                without_outcome=len(rows) - len(evaluations),
                mean=mean(values) if values else None,
                action_horizon=rows[0].action_horizon,
            )
        )
    return tuple(summaries)


def _subject(event: RuntimeEvent) -> BlobRef:
    if event.subject is None:
        raise ArtifactIntegrityError("audited execution event lacks its subject")
    return event.subject


def _attempts(store: LocalStore, events: tuple[RuntimeEvent, ...]) -> dict[str, AttemptRow]:
    starts = {
        event.lineage.attempt_id: event
        for event in events
        if event.kind in ("record_started", "branch_created")
    }
    closed = {event.lineage.attempt_id for event in events if event.kind == "closed"}
    if not starts or starts.keys() != closed:
        raise ArtifactIntegrityError("portable execution export requires a completed journal")
    outcomes = {
        event.lineage.attempt_id: _subject(event) for event in events if event.kind == "outcome"
    }
    cuts = {
        _subject(event): store.get(CheckpointManifest, _subject(event)).remaining_actions
        for event in events
        if event.kind == "checkpoint"
    }
    admitted = Counter(
        event.lineage.attempt_id for event in events if event.kind == "action_admitted"
    )
    result: dict[str, AttemptRow] = {}
    for identity, start in starts.items():
        branch = store.get(BranchSpec, _subject(start)) if start.kind == "branch_created" else None
        outcome = outcomes.get(identity)
        evaluation = store.get(Outcome, outcome).evaluation if outcome is not None else None
        if evaluation is not None and isinstance(evaluation.result, Invalid):
            evaluation = Evaluation(
                evaluator=evaluation.evaluator,
                terminal=evaluation.terminal,
                result=Invalid(reason=evaluation.result.reason),
            )
        result[identity] = AttemptRow(
            sequence=start.sequence,
            lineage=start.lineage,
            control=branch.intervention.kind if branch else "historical",
            parent_cut=branch.parent_cut if branch else None,
            outcome=outcome,
            evaluation=evaluation,
            action_horizon=branch.action_horizon(cuts[branch.parent_cut]) if branch else None,
            admitted_actions=admitted[identity] if branch else None,
        )
    return result


def _actions(
    store: LocalStore,
    events: tuple[RuntimeEvent, ...],
    attempts: dict[str, AttemptRow],
    split: Split,
) -> tuple[ActionRow, ...]:
    observed: dict[tuple[str, BlobRef], Visibility] = {
        (turn.lineage.attempt_id, turn.action): turn.visibility
        for event in events
        if event.kind == "observation"
        for turn in (store.get(Turn, _subject(event)),)
    }
    rows: list[ActionRow] = []
    for event in events:
        if event.kind != "action_admitted":
            continue
        ref = _subject(event)
        action = store.get(ActionEnvelope, ref)
        attempt = attempts[event.lineage.attempt_id]
        visibility = observed.get((event.lineage.attempt_id, ref), "unobserved")
        rows.append(
            ActionRow(
                sequence=event.sequence,
                lineage=event.lineage,
                invocation_id=action.invocation_id,
                action=ref,
                schema_ref=action.payload.schema_ref,
                origin=action.origin,
                visibility=visibility,
                action_loss_eligible=_eligible(split, attempt, action.origin, visibility),
            )
        )
    return tuple(rows)


def _stream(store: ArtifactStore, filename: str, rows: tuple[V2Record, ...]) -> BlobRef:
    data = bytearray()
    for row in rows:
        encoded = encode_record(row)
        if len(data) + len(encoded) + 1 > MAX_ARTIFACT_BYTES:
            raise ConfigError("portable execution stream exceeds its byte profile")
        data.extend(encoded)
        data.append(10)
    contents = bytes(data)
    store.write_named(filename, data=contents)
    return BlobRef(digest=bytes_identity(contents), size=len(contents))


def export_execution(
    source: Path, experiment_id: str, output: Path, *, root: str
) -> ExecutionExport:
    """Publish an audited raw-attempt export under an operator-declared stable ancestry key."""

    if output.resolve().is_relative_to(source.resolve()):
        raise ConfigError("portable execution output must be separate from the source journal")
    split = root_split(root)
    store = LocalStore(source, read_only=True)
    events = audit(store, experiment_id)
    attempts = _attempts(store, events)
    actions = _actions(store, events, attempts, split)
    if store.events(experiment_id, after=events[-1].sequence):
        raise ArtifactIntegrityError("execution journal advanced during export")

    with staged_output(output) as stage:
        writer = ArtifactStore(stage)
        manifest = ExecutionExport(
            source_experiment=experiment_id,
            journal_head=record_identity(events[-1]),
            events=events[-1].sequence,
            root=root,
            split=split,
            attempts=_stream(writer, _ATTEMPTS, tuple(attempts.values())),
            actions=_stream(writer, _ACTIONS, actions),
            attempt_count=len(attempts),
            action_count=len(actions),
        )
        writer.write_named(_MANIFEST, data=encode_record(manifest))
        import_execution(stage, expected_id=record_identity(manifest))
    return manifest
