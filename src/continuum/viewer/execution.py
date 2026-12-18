"""Project one audited generic execution journal into a detached viewer archive."""

from collections import defaultdict
from dataclasses import dataclass, field
from pathlib import Path
from statistics import mean
from typing import Annotated, Literal, Self, cast

from pydantic import Field, SerializerFunctionWrapHandler, model_serializer, model_validator

from ..artifacts import ArtifactRef, ArtifactStore, staged_output
from ..core.canonical import decode, digest, encode, json_bytes
from ..core.errors import ArtifactIntegrityError, ConfigError
from ..core.models import VersionedRecord
from ..execution.audit import audit
from ..execution.records import (
    MAX_PROBES,
    MAX_SESSION_ACTIONS,
    ActionHorizon,
    AttemptId,
    BranchSpec,
    CheckpointManifest,
    EventSequence,
    ExperimentId,
    Outcome,
    ProbeReading,
    TrajectoryId,
    TreatmentVisibility,
)
from ..execution.store import LocalStore
from ..v2 import ActionEnvelope, InvalidReason, Scored, record_identity
from ..v2.records import ActionOrigin, Digest, Name, ScalarDescriptor
from .archive import PAGE_SIZE, Status, bounded_put

EXECUTION_MANIFEST = "execution-viewer.json"
MAX_CUTS = 512
MAX_ATTEMPTS_PER_CUT = 256
_MAX_PAGES = MAX_ATTEMPTS_PER_CUT // PAGE_SIZE
_MAX_CATALOG_BYTES = 256 * 1024
_MAX_CUT_BYTES = 192 * 1024
_MAX_PAGE_BYTES = 96 * 1024

TreatmentKind = Literal["recorded", "original", "alternative", "open", "no_op"]
AttemptStatus = Literal["valid", "invalid", "pending"]
_CutCount = Annotated[int, Field(ge=0, le=MAX_ATTEMPTS_PER_CUT)]


class Treatment(VersionedRecord):
    kind: TreatmentKind
    visibility: TreatmentVisibility | None
    alternative: Digest | None
    action_horizon: ActionHorizon | None = None

    @model_serializer(mode="wrap")
    def _serialize_horizon(self, serialize: SerializerFunctionWrapHandler) -> dict[str, object]:
        value = cast(dict[str, object], serialize(self))
        if self.action_horizon is None:
            value.pop("action_horizon", None)
        return value

    @model_validator(mode="after")
    def expected_fields(self) -> Self:
        if (self.visibility is None) != (self.kind == "recorded") or (
            (self.alternative is not None) != (self.kind == "alternative")
        ):
            raise ValueError("treatment metadata does not match its kind")
        if self.kind == "recorded" and self.action_horizon is not None:
            raise ValueError("a root recording cannot declare a branch horizon")
        return self


class ExecutionAttempt(VersionedRecord):
    attempt_id: AttemptId
    trajectory_id: TrajectoryId
    branch_id: Digest | None
    replicate: Annotated[int, Field(ge=0, le=(2**31 - 1))] | None
    treatment: Treatment
    admitted_actions: Annotated[int, Field(ge=0, le=MAX_SESSION_ACTIONS)]
    origins: dict[ActionOrigin, Annotated[int, Field(ge=1, le=MAX_SESSION_ACTIONS)]]
    restore_receipt: Digest | None
    outcome: Digest | None
    terminal: Digest | None
    scored: Scored | None
    invalid_reason: InvalidReason | None
    closed: bool

    @property
    def status(self) -> AttemptStatus:
        if self.scored is not None:
            return "valid"
        return "invalid" if self.invalid_reason is not None else "pending"

    @model_validator(mode="after")
    def explicit_state(self) -> Self:
        if sum(self.origins.values()) != self.admitted_actions:
            raise ValueError("action origins differ from the admitted total")
        horizon = self.treatment.action_horizon
        if horizon is not None and self.admitted_actions > horizon.effective_actions:
            raise ValueError("attempt admitted more actions than its effective horizon")
        recorded = self.treatment.kind == "recorded"
        if recorded != (self.branch_id is None) or recorded != (self.replicate is None):
            raise ValueError("attempt branch and replicate must match its treatment")
        scored = self.scored is not None
        invalid = self.invalid_reason is not None
        if (scored and invalid) or ((self.outcome is not None) != (scored or invalid)):
            raise ValueError("attempt outcome must be either scored or invalid")
        if (scored and not self.terminal) or (self.terminal and not self.outcome):
            raise ValueError("terminal reference does not match the outcome")
        if (recorded and self.restore_receipt is not None) or (
            not recorded and self.admitted_actions and self.restore_receipt is None
        ):
            raise ValueError("attempt restore evidence does not match its lineage")
        return self


class TreatmentSummary(VersionedRecord):
    treatment: Treatment
    scored_count: _CutCount
    invalid_count: _CutCount
    pending_count: _CutCount
    verified_restores: _CutCount
    admitted_actions: Annotated[int, Field(ge=0, le=MAX_ATTEMPTS_PER_CUT * MAX_SESSION_ACTIONS)]
    observed_mean: float | None
    attrition_lower: float
    attrition_upper: float

    @model_validator(mode="after")
    def coherent_summary(self) -> Self:
        total = self.scored_count + self.invalid_count + self.pending_count
        if (
            not 1 <= total <= MAX_ATTEMPTS_PER_CUT
            or self.verified_restores > total
            or (self.observed_mean is None) != (self.scored_count == 0)
            or self.attrition_lower > self.attrition_upper
        ):
            raise ValueError("treatment summary does not reconcile")
        horizon = self.treatment.action_horizon
        if horizon is not None and self.admitted_actions > total * horizon.effective_actions:
            raise ValueError("treatment summary exceeds its effective horizon")
        return self


class ExecutionPage(VersionedRecord):
    cut_id: Digest
    status: Status
    offset: Annotated[int, Field(ge=0, lt=MAX_ATTEMPTS_PER_CUT)]
    rows: Annotated[tuple[ExecutionAttempt, ...], Field(min_length=1, max_length=PAGE_SIZE)]


class ExecutionCut(VersionedRecord):
    cut_id: Digest
    parent: Digest | None
    remaining_actions: Annotated[int, Field(ge=1, le=MAX_SESSION_ACTIONS)]
    scalar: ScalarDescriptor
    components: Annotated[tuple[Name, ...], Field(min_length=1, max_length=32)]
    probes: Annotated[tuple[ProbeReading, ...], Field(min_length=1, max_length=MAX_PROBES)]
    recording: ExecutionAttempt
    treatments: Annotated[tuple[TreatmentSummary, ...], Field(max_length=MAX_ATTEMPTS_PER_CUT)]
    pages: dict[Status, Annotated[tuple[ArtifactRef, ...], Field(max_length=_MAX_PAGES)]]


class CutIndex(VersionedRecord):
    cut_id: Digest
    parent: Digest | None
    publication: EventSequence
    n_attempts: _CutCount
    n_scored: _CutCount
    n_invalid: _CutCount
    detail: ArtifactRef


class ExecutionCatalog(VersionedRecord):
    experiment_id: ExperimentId
    audited_events: EventSequence
    journal_head: Digest
    cuts: Annotated[tuple[CutIndex, ...], Field(min_length=1, max_length=MAX_CUTS)]


_RECORDED = Treatment(kind="recorded", visibility=None, alternative=None)


@dataclass(slots=True)
class _Attempt:
    attempt_id: str
    trajectory_id: str
    branch_id: str | None
    branch: BranchSpec | None
    action_horizon: ActionHorizon | None
    origins: dict[ActionOrigin, int] = field(default_factory=dict[ActionOrigin, int])
    restore: str | None = None
    result: Outcome | None = None
    outcome_id: str | None = None
    closed: bool = False

    def project(self) -> ExecutionAttempt:
        branch = self.branch
        treatment = _RECORDED
        if branch is not None:
            selected = branch.intervention
            payload = selected.payload
            treatment = Treatment(
                kind=selected.kind,
                visibility=selected.visibility,
                alternative=digest(json_bytes(payload.model_dump(mode="json")))
                if payload
                else None,
                action_horizon=self.action_horizon,
            )
        evaluation = self.result.evaluation if self.result else None
        result = evaluation.result if evaluation else None
        terminal = evaluation.terminal if evaluation else None
        return ExecutionAttempt(
            attempt_id=self.attempt_id,
            trajectory_id=self.trajectory_id,
            branch_id=self.branch_id,
            replicate=branch.replicate if branch is not None else None,
            treatment=treatment,
            admitted_actions=sum(self.origins.values()),
            origins=self.origins,
            restore_receipt=self.restore,
            outcome=self.outcome_id,
            terminal=terminal.artifact.digest if terminal else None,
            scored=result if isinstance(result, Scored) else None,
            invalid_reason=result.reason
            if result is not None and not isinstance(result, Scored)
            else None,
            closed=self.closed,
        )


def _summaries(
    rows: tuple[ExecutionAttempt, ...], scalar: ScalarDescriptor
) -> tuple[TreatmentSummary, ...]:
    groups: dict[Treatment, list[ExecutionAttempt]] = defaultdict(list)
    for row in rows:
        groups[row.treatment].append(row)
    result: list[TreatmentSummary] = []
    for treatment, group in groups.items():
        scores = [row.scored.scalar for row in group if row.scored is not None]
        missing = len(group) - len(scores)
        invalid = sum(row.invalid_reason is not None for row in group)
        result.append(
            TreatmentSummary(
                treatment=treatment,
                scored_count=len(scores),
                invalid_count=invalid,
                pending_count=missing - invalid,
                verified_restores=sum(row.restore_receipt is not None for row in group),
                admitted_actions=sum(row.admitted_actions for row in group),
                observed_mean=mean(scores) if scores else None,
                attrition_lower=mean(scores + [scalar.lower] * missing),
                attrition_upper=mean(scores + [scalar.upper] * missing),
            )
        )
    return tuple(result)


def _emit_cut(
    store: ArtifactStore,
    cut_id: str,
    cut: CheckpointManifest,
    publication: int,
    recording: ExecutionAttempt,
    rows: tuple[ExecutionAttempt, ...],
) -> CutIndex:
    valid = tuple(row for row in rows if row.scored is not None)
    invalid = tuple(row for row in rows if row.invalid_reason is not None)
    partitions: dict[Status, tuple[ExecutionAttempt, ...]] = {
        "all": rows,
        "valid": valid,
        "invalid": invalid,
    }
    pages: dict[Status, tuple[ArtifactRef, ...]] = {
        status: tuple(
            bounded_put(
                store,
                ExecutionPage(
                    cut_id=cut_id,
                    status=status,
                    offset=offset,
                    rows=partition[offset : offset + PAGE_SIZE],
                ),
                _MAX_PAGE_BYTES,
            )
            for offset in range(0, len(partition), PAGE_SIZE)
        )
        for status, partition in partitions.items()
    }
    parent = cut.parent_cut.digest if cut.parent_cut is not None else None
    detail = ExecutionCut(
        cut_id=cut_id,
        parent=parent,
        remaining_actions=cut.remaining_actions,
        scalar=cut.evaluator.scalar,
        components=tuple(item.component_id for item in cut.components),
        probes=cut.probes,
        recording=recording,
        treatments=_summaries(rows, cut.evaluator.scalar),
        pages=pages,
    )
    return CutIndex(
        cut_id=cut_id,
        parent=parent,
        publication=publication,
        n_attempts=len(rows),
        n_scored=len(valid),
        n_invalid=len(invalid),
        detail=bounded_put(store, detail, _MAX_CUT_BYTES),
    )


def build_execution_archive(output: Path, source: Path, experiment_id: str) -> ExecutionCatalog:
    """Audit one journal and publish bounded metadata only into a fresh directory."""
    if output.resolve().is_relative_to(source.resolve()):
        raise ConfigError("viewer output must be outside its source run")

    source_store = LocalStore(source, read_only=True)
    events = audit(source_store, experiment_id)
    attempts: dict[str, _Attempt] = {}
    cuts: dict[str, tuple[CheckpointManifest, int]] = {}
    children: dict[str, list[_Attempt]] = defaultdict(list)
    for event in events:
        ref = event.subject
        lineage = event.lineage
        if event.kind in ("record_started", "branch_created"):
            branch = (
                source_store.get(BranchSpec, ref)
                if event.kind == "branch_created" and ref
                else None
            )
            horizon = (
                branch.action_horizon(cuts[branch.parent_cut.digest][0].remaining_actions)
                if branch is not None
                else None
            )
            attempt = _Attempt(
                lineage.attempt_id, lineage.trajectory_id, lineage.branch_id, branch, horizon
            )
            attempts[lineage.attempt_id] = attempt
            if branch is not None:
                related = children[branch.parent_cut.digest]
                if len(related) == MAX_ATTEMPTS_PER_CUT:
                    raise ConfigError("viewer cut exceeds its attempt count limit")
                related.append(attempt)
        else:
            attempt = attempts[lineage.attempt_id]
        if event.kind == "checkpoint" and ref is not None:
            cuts[ref.digest] = (source_store.get(CheckpointManifest, ref), event.sequence)
            if len(cuts) > MAX_CUTS:
                raise ConfigError("viewer experiment exceeds its checkpoint count limit")
        elif event.kind == "restore_succeeded" and ref is not None:
            attempt.restore = ref.digest
        elif event.kind == "action_admitted" and ref is not None:
            origin = source_store.get(ActionEnvelope, ref).origin
            attempt.origins[origin] = attempt.origins.get(origin, 0) + 1
        elif event.kind == "outcome" and ref is not None:
            attempt.result = source_store.get(Outcome, ref)
            attempt.outcome_id = ref.digest
        elif event.kind == "closed":
            attempt.closed = True

    if not cuts:
        raise ConfigError("viewer experiment has no audited checkpoint to display")

    with staged_output(output) as stage:
        store = ArtifactStore(stage)
        catalog = ExecutionCatalog(
            experiment_id=experiment_id,
            audited_events=events[-1].sequence,
            journal_head=record_identity(events[-1]),
            cuts=tuple(
                _emit_cut(
                    store,
                    key,
                    cut,
                    sequence,
                    attempts[cut.lineage.attempt_id].project(),
                    tuple(attempt.project() for attempt in children[key]),
                )
                for key, (cut, sequence) in cuts.items()
            ),
        )
        data = encode(catalog)
        if len(data) > _MAX_CATALOG_BYTES:
            raise ConfigError("viewer execution catalog exceeds its byte limit")
        store.write_named(EXECUTION_MANIFEST, data=data)
    return catalog


class ExecutionArchive:
    """Read a bounded immutable projection without opening or altering source storage."""

    def __init__(self, root: Path) -> None:
        self.store = ArtifactStore(root)
        self.catalog = decode(
            ExecutionCatalog,
            self.store.read_named(EXECUTION_MANIFEST, limit=_MAX_CATALOG_BYTES),
        )
        self.cuts: dict[str, CutIndex] = {}
        self.children: dict[str | None, list[CutIndex]] = defaultdict(list)
        publication = 0
        for row in self.catalog.cuts:
            if (
                row.cut_id in self.cuts
                or row.parent is not None
                and row.parent not in self.cuts
                or not publication < row.publication <= self.catalog.audited_events
                or row.n_scored + row.n_invalid > row.n_attempts
            ):
                raise ArtifactIntegrityError("viewer checkpoint index is inconsistent")
            publication = row.publication
            self.cuts[row.cut_id] = row
            self.children[row.parent].append(row)

    def _get[T: VersionedRecord](self, schema: type[T], ref: ArtifactRef, limit: int) -> T:
        if ref.size > limit:
            raise ArtifactIntegrityError("viewer artifact exceeds its read limit")
        return self.store.get(schema, ref)

    def cut(self, cut_id: str) -> ExecutionCut:
        ref = self.cuts[cut_id]
        cut = self._get(ExecutionCut, ref.detail, _MAX_CUT_BYTES)
        totals: dict[Status, int] = {
            "all": ref.n_attempts,
            "valid": ref.n_scored,
            "invalid": ref.n_invalid,
        }
        treatments = set(row.treatment for row in cut.treatments)
        if (
            (cut.cut_id, cut.parent) != (ref.cut_id, ref.parent)
            or cut.pages.keys() != totals.keys()
            or any(
                len(cut.pages[status]) != (count + PAGE_SIZE - 1) // PAGE_SIZE
                for status, count in totals.items()
            )
            or sum(row.scored_count for row in cut.treatments) != ref.n_scored
            or sum(row.invalid_count for row in cut.treatments) != ref.n_invalid
            or sum(row.pending_count for row in cut.treatments)
            != ref.n_attempts - ref.n_scored - ref.n_invalid
            or len(treatments) != len(cut.treatments)
            or any(
                treatment.action_horizon is not None
                and treatment.action_horizon.source_remaining_actions != cut.remaining_actions
                for treatment in treatments
            )
        ):
            raise ArtifactIntegrityError("viewer checkpoint differs from its index")
        return cut

    def page(self, cut: ExecutionCut, status: Status, page: int) -> ExecutionPage:
        if not 0 <= page < len(cut.pages[status]):
            raise KeyError("execution attempt page")
        loaded = self._get(ExecutionPage, cut.pages[status][page], _MAX_PAGE_BYTES)
        ref = self.cuts[cut.cut_id]
        count = (
            ref.n_attempts
            if status == "all"
            else ref.n_scored
            if status == "valid"
            else ref.n_invalid
        )
        treatments = set(summary.treatment for summary in cut.treatments)
        if any(row.treatment not in treatments for row in loaded.rows):
            raise ArtifactIntegrityError("execution page treatment differs from its checkpoint")
        if (
            (loaded.cut_id, loaded.status, loaded.offset) != (cut.cut_id, status, PAGE_SIZE * page)
            or len(loaded.rows) != min(PAGE_SIZE, count - loaded.offset)
            or len({row.attempt_id for row in loaded.rows}) != len(loaded.rows)
            or any(row.branch_id is None for row in loaded.rows)
            or (status != "all" and any(row.status != status for row in loaded.rows))
        ):
            raise ArtifactIntegrityError("execution page differs from its checkpoint index")
        return loaded
