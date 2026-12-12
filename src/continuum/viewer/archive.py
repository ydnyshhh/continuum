"""Build and read bounded, content-addressed trajectory pages."""

from collections import Counter
from dataclasses import dataclass
from difflib import unified_diff
from pathlib import Path
from typing import Annotated, Literal

from pydantic import Field, StringConstraints

from ..analysis.estimates import analyze
from ..analysis.loaders import AuditedExecution, load_audited_execution, project_sample
from ..analysis.models import AnalysisReport
from ..artifacts import ArtifactRef, ArtifactStore, staged_output
from ..backends.workspace import checked_tree
from ..checkpoints import CheckpointManifest, EnvironmentSnapshot, RestoreEvidence
from ..comparison import Arm, InvalidReason, Outcome
from ..core.canonical import decode, encode, identity
from ..core.errors import ArtifactIntegrityError, ConfigError
from ..core.models import (
    Action,
    AttemptId,
    Budget,
    Decision,
    Digest,
    FrozenTerminalState,
    Name,
    Origin,
    Receipt,
    Reward,
    RunId,
    Transcript,
    VersionedRecord,
    WorkspaceFragment,
)
from ..jobs import JobRegistry, QueueStatus
from ..run import HistoricalResult, ResolvedConfig
from ..validation.models import ProbeEvidence, ProbeLayer
from ..validation.probes import read_validated_execution

Source = Literal["serial", "scheduled"]
Status = Literal["all", "valid", "invalid"]
PAGE_SIZE = 16
MAX_GROUPS = 256
MAX_CATALOG_BYTES = 160 * 1024
MAX_PAGE_BYTES = 32 * 1024
MAX_DETAILS_BYTES = 16 * 1024
MAX_GROUP_BYTES = 64 * 1024
ViewText = Annotated[str, StringConstraints(max_length=8192)]


class DisplayReceipt(VersionedRecord):
    action: Action
    origin: Origin


class AuthorizedDetails(VersionedRecord):
    context: ViewText | None = None
    workspace_diff: ViewText | None = None
    truncated: bool = False


class Attempt(VersionedRecord):
    attempt_id: AttemptId
    rollout_id: Digest
    outcome_id: Digest
    arm: Name
    repeat: int
    reward: Reward | None
    invalid_reason: InvalidReason | None
    charged_actions: int
    terminal_budget: int | None
    terminal_id: Digest | None
    restore_id: Digest | None
    restore: RestoreEvidence | None
    actions: Annotated[tuple[DisplayReceipt, ...], Field(max_length=64)]
    authorized: ArtifactRef | None


class AttemptPage(VersionedRecord):
    group_id: Digest
    offset: Annotated[int, Field(ge=0, lt=256)]
    status: Status
    attempts: Annotated[tuple[Attempt, ...], Field(min_length=1, max_length=PAGE_SIZE)]


class GroupRef(VersionedRecord):
    group_id: Digest
    root_id: Digest
    experiment_id: RunId
    n_valid: Annotated[int, Field(ge=0, le=256)]
    n_invalid: Annotated[int, Field(ge=0, le=256)]
    group: ArtifactRef


class ProbeSummary(VersionedRecord):
    validation_id: Digest
    plan_id: Digest
    n_checked: int
    failed_layers: dict[ProbeLayer, int]
    n_passed: int
    layers: tuple[ProbeLayer, ...]


class Group(VersionedRecord):
    experiment_id: RunId
    source: Source
    source_id: Digest
    checkpoint_id: Digest
    checkpoint: CheckpointManifest
    root_id: Digest
    plan_id: Digest
    proposed_action: Decision
    historical_id: Digest
    historical_actions: tuple[DisplayReceipt, ...]
    checkpoint_budget: Budget
    config: ResolvedConfig
    queue: QueueStatus | None
    analysis: AnalysisReport
    arms: tuple[Arm, ...]
    pages: dict[Status, Annotated[tuple[ArtifactRef, ...], Field(max_length=16)]]
    authorized: ArtifactRef | None
    validation: ProbeSummary | None


class Catalog(VersionedRecord):
    include_authorized_details: bool
    groups: Annotated[tuple[GroupRef, ...], Field(max_length=MAX_GROUPS)]


@dataclass(frozen=True, slots=True)
class ViewerInput:
    path: Path
    source: Source = "serial"
    root_id: str | None = None
    validation_id: str | None = None


def _bounded_put(store: ArtifactStore, record: VersionedRecord, limit: int) -> ArtifactRef:
    if len(encode(record)) > limit:
        raise ConfigError(f"viewer {type(record).__name__} exceeds its projection limit")
    return store.put(record)


def _context(receipts: tuple[Receipt, ...], instruction: str = "") -> tuple[str, bool]:
    lines = [instruction] if instruction else []
    lines.extend(f"{row.origin} · {row.action.kind}\n{row.observation}" for row in receipts)
    text = "\n\n".join(lines)
    # Bound UTF-8 bytes for worst-case non-ASCII context and page response size.
    data = text.encode("utf-8")
    return data[:4096].decode("utf-8", errors="ignore"), len(data) > 4096


def _diff(before: WorkspaceFragment, after: WorkspaceFragment) -> tuple[str, bool]:
    names = ("orders.csv", "report.csv")
    left = {entry.path: data for entry, data in checked_tree(before) if entry.path in names}
    right = {entry.path: data for entry, data in checked_tree(after) if entry.path in names}
    chunks: list[str] = []
    truncated = False
    for name in names:
        previous, current = left.get(name), right.get(name)
        if previous == current:
            continue
        if any(value is not None and len(value) > 1024 for value in (previous, current)):
            truncated = True
        try:
            old = (previous or b"")[:1024].decode("utf-8").splitlines(keepends=True)
            new = (current or b"")[:1024].decode("utf-8").splitlines(keepends=True)
            if not old and not new:
                chunks.append(f"{name}: {'added' if previous is None else 'removed'} empty file\n")
            else:
                chunks.extend(
                    unified_diff(old, new, fromfile=f"before/{name}", tofile=f"after/{name}")
                )
        except UnicodeDecodeError:
            chunks.append(f"{name}: binary difference, content omitted\n")
    text = "".join(chunks).encode("utf-8")
    return text[:4096].decode("utf-8", errors="ignore"), truncated or len(text) > 4096


def _actions(receipts: tuple[Receipt, ...]) -> tuple[DisplayReceipt, ...]:
    return tuple(DisplayReceipt(action=row.action, origin=row.origin) for row in receipts)


def _emit_attempt(
    build_store: ArtifactStore,
    execution: AuditedExecution,
    row: Outcome,
    workspace: WorkspaceFragment | None,
    authorized: bool,
) -> Attempt:
    store = execution.store
    terminal = store.get(FrozenTerminalState, row.terminal) if row.terminal is not None else None
    evidence = store.get(RestoreEvidence, row.restore_evidence) if row.restore_evidence else None
    details: ArtifactRef | None = None
    if authorized:
        context, truncated = _context(row.receipts)
        workspace_diff = None
        if workspace is not None and terminal is not None:
            if not isinstance(terminal.environment, WorkspaceFragment):
                raise ArtifactIntegrityError("workspace attempt terminal has incompatible state")
            workspace_diff, diff_truncated = _diff(workspace, terminal.environment)
            truncated |= diff_truncated
        details = _bounded_put(
            build_store,
            AuthorizedDetails(context=context, workspace_diff=workspace_diff, truncated=truncated),
            MAX_DETAILS_BYTES,
        )
    return Attempt(
        attempt_id=row.attempt_id,
        rollout_id=row.rollout_id,
        outcome_id=identity(row),
        arm=row.arm,
        repeat=row.repeat,
        reward=row.reward,
        invalid_reason=row.invalid_reason,
        restore_id=row.restore_evidence.digest if row.restore_evidence is not None else None,
        restore=evidence,
        actions=_actions(row.receipts),
        authorized=details,
        charged_actions=row.charged_actions,
        terminal_id=row.terminal.digest if row.terminal is not None else None,
        terminal_budget=terminal.budget.remaining_actions if terminal is not None else None,
    )


def _probe_summary(execution: AuditedExecution, validation_id: str) -> ProbeSummary:
    stored = read_validated_execution(execution.store, validation_id)
    if stored.comparison_plan_id != identity(execution.plan):
        raise ConfigError("validation belongs to a different comparison plan")
    failures: Counter[ProbeLayer] = Counter()
    layers: set[ProbeLayer] = set()
    passed = 0
    for row in stored.outcomes:
        evidence = execution.store.get(ProbeEvidence, row.evidence)
        passed += evidence.passed
        layers.update(check.layer for check in evidence.checks)
        if evidence.first_failure is not None:
            failures[evidence.first_failure] += 1
    return ProbeSummary(
        validation_id=validation_id,
        plan_id=stored.probe_plan.digest,
        n_checked=len(stored.outcomes),
        failed_layers=dict(failures),
        n_passed=passed,
        layers=tuple(sorted(layers)),
    )


def _emit_group(store: ArtifactStore, item: ViewerInput, authorized: bool) -> GroupRef:
    execution = load_audited_execution(item.path, source=item.source)
    checkpoint = execution.checkpoint
    plan = execution.plan
    source_store = execution.store
    sample = project_sample(execution, root_id=item.root_id)
    historical = source_store.get(HistoricalResult, execution.historical)
    history = source_store.get(FrozenTerminalState, historical.terminal)
    prefix = source_store.get(Transcript, checkpoint.transcript)
    budget = source_store.get(Budget, checkpoint.budget)
    decision = source_store.get(Decision, checkpoint.decision)
    group_id = identity(plan)
    snapshot = (
        source_store.get(EnvironmentSnapshot, checkpoint.environment).fragment
        if authorized
        else None
    )
    workspace = snapshot if isinstance(snapshot, WorkspaceFragment) else None
    details = None
    if authorized:
        context, truncated = _context(prefix.receipts, prefix.instruction)
        history_text, other_truncated = _context(
            history.transcript.receipts[len(prefix.receipts) :]
        )
        details = _bounded_put(
            store,
            AuthorizedDetails(
                context=context + "\n\nHistorical continuation\n" + history_text[:3000],
                truncated=truncated or other_truncated or len(history_text) > 3000,
            ),
            MAX_DETAILS_BYTES,
        )
    attempts = tuple(
        _emit_attempt(store, execution, row, workspace, authorized) for row in execution.outcomes
    )
    indexes: dict[Status, tuple[Attempt, ...]] = {
        "all": attempts,
        "valid": tuple(attempt for attempt in attempts if attempt.invalid_reason is None),
        "invalid": tuple(attempt for attempt in attempts if attempt.invalid_reason is not None),
    }
    pages: dict[Status, tuple[ArtifactRef, ...]] = {
        status: tuple(
            _bounded_put(
                store,
                AttemptPage(
                    group_id=group_id,
                    offset=offset,
                    status=status,
                    attempts=rows[offset : offset + PAGE_SIZE],
                ),
                MAX_PAGE_BYTES,
            )
            for offset in range(0, len(rows), PAGE_SIZE)
        )
        for status, rows in indexes.items()
    }
    group = Group(
        experiment_id=plan.experiment_id,
        source=item.source,
        source_id=execution.source_id,
        checkpoint_id=plan.checkpoint_id,
        checkpoint=checkpoint,
        root_id=sample.design.root_id,
        plan_id=group_id,
        proposed_action=decision,
        historical_id=historical.terminal.digest,
        historical_actions=_actions(history.transcript.receipts[len(prefix.receipts) :]),
        checkpoint_budget=budget,
        config=execution.config,
        queue=JobRegistry(item.path).status() if item.source == "scheduled" else None,
        analysis=analyze(sample),
        arms=plan.arms,
        pages=pages,
        authorized=details,
        validation=_probe_summary(execution, item.validation_id) if item.validation_id else None,
    )
    return GroupRef(
        group_id=group_id,
        root_id=group.root_id,
        experiment_id=group.experiment_id,
        n_valid=len(indexes["valid"]),
        n_invalid=len(indexes["invalid"]),
        group=_bounded_put(store, group, MAX_GROUP_BYTES),
    )


def build_archive(
    output: Path, inputs: tuple[ViewerInput, ...], *, authorized: bool = False
) -> Catalog:
    """Stage human-safe projections only after source audits verify all selected runs."""
    if len(inputs) > MAX_GROUPS:
        raise ConfigError("viewer archive exceeds the comparison group limit")
    if any(output.resolve().is_relative_to(item.path.resolve()) for item in inputs):
        raise ConfigError("viewer output must be outside its source runs")
    with staged_output(output) as stage:
        store = ArtifactStore(stage)
        groups = tuple(_emit_group(store, item, authorized) for item in inputs)
        if len({group.group_id for group in groups}) != len(groups):
            raise ConfigError("viewer comparison groups must be unique")
        catalog = Catalog(include_authorized_details=authorized, groups=groups)
        data = encode(catalog)
        if len(data) > MAX_CATALOG_BYTES:
            raise ConfigError("viewer catalog exceeds its byte limit")
        store.write_named("viewer.json", data=data)
    return catalog


class Archive:
    """An immutable archive reader, with no source-run or arbitrary file lookup."""

    def __init__(self, root: Path) -> None:
        self.store = ArtifactStore(root)
        self.catalog = decode(
            Catalog, self.store.read_named("viewer.json", limit=MAX_CATALOG_BYTES)
        )
        self.groups = {row.group_id: row for row in self.catalog.groups}
        if len(self.groups) != len(self.catalog.groups):
            raise ArtifactIntegrityError("viewer catalog has duplicate comparison groups")

    def _get[T: VersionedRecord](self, schema: type[T], ref: ArtifactRef, limit: int) -> T:
        if ref.size > limit:
            raise ArtifactIntegrityError("viewer artifact exceeds its read limit")
        return self.store.get(schema, ref)

    def group(self, group_id: str) -> Group:
        ref = self.groups[group_id]
        group = self._get(Group, ref.group, MAX_GROUP_BYTES)
        if (
            group.plan_id != ref.group_id
            or group.root_id != ref.root_id
            or group.experiment_id != ref.experiment_id
            or identity(group.checkpoint) != group.checkpoint_id
            or set(group.pages) != {"all", "valid", "invalid"}
            or sum(arm.n_valid for arm in group.analysis.arms) != ref.n_valid
            or sum(arm.n_invalid for arm in group.analysis.arms) != ref.n_invalid
        ):
            raise ArtifactIntegrityError("comparison group differs from its viewer catalog")
        counts: tuple[tuple[Status, int], ...] = (
            ("all", ref.n_valid + ref.n_invalid),
            ("valid", ref.n_valid),
            ("invalid", ref.n_invalid),
        )
        for status, count in counts:
            if len(group.pages[status]) != (count + PAGE_SIZE - 1) // PAGE_SIZE:
                raise ArtifactIntegrityError("viewer group page count differs from its catalog")
        return group

    def page(self, group: Group, status: Status, page: int) -> AttemptPage:
        if page < 0 or page >= len(group.pages[status]):
            raise KeyError("attempt page")
        value = self._get(AttemptPage, group.pages[status][page], MAX_PAGE_BYTES)
        ref = self.groups[group.plan_id]
        count = ref.n_valid + ref.n_invalid
        if status != "all":
            count = ref.n_valid if status == "valid" else ref.n_invalid
        if (
            value.group_id != group.plan_id
            or value.status != status
            or value.offset != PAGE_SIZE * page
            or len(value.attempts) != min(PAGE_SIZE, count - value.offset)
            or (
                status != "all"
                and any(
                    (row.invalid_reason is not None) != (status == "invalid")
                    for row in value.attempts
                )
            )
        ):
            raise ArtifactIntegrityError("attempt page differs from its viewer group")
        return value

    def details(self, ref: ArtifactRef | None) -> AuthorizedDetails:
        if ref is None or not self.catalog.include_authorized_details:
            raise KeyError("authorized detail")
        return self._get(AuthorizedDetails, ref, MAX_DETAILS_BYTES)
