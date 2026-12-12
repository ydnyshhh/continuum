"""Read a pinned SWG branch-pack format as data and project a trusted report fixture."""

import json
import time
from collections.abc import Callable
from pathlib import Path, PureWindowsPath
from tempfile import TemporaryDirectory
from typing import Annotated, Literal, Self

from pydantic import Field, JsonValue, StringConstraints, model_validator

from .artifacts import ArtifactRef, check_directory, read_bounded_file, staged_output
from .backends.workspace import WorkspaceBackend, checked_tree, read_tree
from .checkpoints import CheckpointStore, EnvironmentSnapshot
from .core.canonical import decode, digest, encode, json_bytes
from .core.errors import ArtifactIntegrityError, CapabilityError, EvaluationError
from .core.models import (
    Action,
    Budget,
    Digest,
    FrozenTerminalState,
    Identity,
    PolicyView,
    Receipt,
    Record,
    Reward,
    Text,
    Transcript,
    VersionedRecord,
    WorkspaceFragment,
)
from .evaluation import score
from .fixture import ReportEvaluator, ScriptedPolicy
from .runtime import Session

SWG_REVISION = "f9b783b2733b70539820b9fabd3fb933ae26614b"
SWG_REPOSITORY = "https://github.com/ydnyshhh/synthetic-workspace-gym"
_REPORT_EVALUATOR = "continuum.fixture:ReportEvaluator"
_SWGID = Annotated[str, StringConstraints(pattern=r"^[a-zA-Z0-9][a-zA-Z0-9_.:-]{0,159}$")]
_TaskID = Annotated[str, StringConstraints(pattern=r"^[a-z0-9][a-z0-9_-]{0,95}$")]
_Time = Annotated[int, Field(ge=1, le=86_400)]
_Tool = Literal[
    "read_file", "write_file", "append_file", "list_directory", "run_shell", "run_python", "submit"
]
_SWGMode = Literal["forced", "open"]
_Messages = Annotated[tuple["SWGMessage", ...], Field(min_length=1, max_length=256)]
_REPORT_TOOLS: dict[str, _Tool] = {
    "inspect": "read_file",
    "write_report": "write_file",
    "submit": "submit",
}


class _BranchAction(Record):
    tool: _Tool
    args: dict[str, JsonValue] = Field(default_factory=dict)


class _WireMessage(Record):
    role: Literal["user", "system", "assistant", "tool"]
    content: Annotated[str, StringConstraints(max_length=65_536)] | None = None
    name: _Tool | None = None
    tool_call: _BranchAction | None = None

    @model_validator(mode="after")
    def role_matches_fields(self) -> Self:
        if self.role == "tool":
            valid = self.name is not None and self.content is not None and self.tool_call is None
        elif self.role == "assistant":
            valid = self.name is None and (self.content is not None or self.tool_call is not None)
        else:
            valid = bool(self.content) and self.name is None and self.tool_call is None
        if not valid:
            raise ValueError("SWG prefix data does not match its role")
        return self


class _CandidateMetadata(Record):
    candidate_type: _SWGID | None = None
    privileged: bool = False
    source: _SWGID | None = None
    root_trajectory_id: _SWGID | None = None
    selector_labels: tuple[_SWGID, ...] = ()
    source_model: str | None = None
    source_evaluation_id: str | None = None
    source_example_id: str | None = None
    source_trace_id: str | None = None
    root_reward: float | None = None
    root_failure_types: tuple[str, ...] = ()


class _PackRow(Record):
    format_version: Literal["1.0"]
    task_id: _TaskID
    branch_group_id: _SWGID
    snapshot_id: _SWGID
    candidate_id: _SWGID
    mode: _SWGMode
    environment_path: str
    prefix_messages: Annotated[tuple[_WireMessage, ...], Field(min_length=1, max_length=256)]
    forced_action: _BranchAction | None
    remaining_steps: Annotated[int, Field(ge=1, le=100_000)]
    time_limit_seconds: _Time | None
    family: _SWGID
    scenario_id: _SWGID | None
    difficulty: Annotated[int, Field(ge=0)]
    seed: int
    metadata: _CandidateMetadata

    @model_validator(mode="after")
    def mode_and_location(self) -> Self:
        if (self.mode == "forced") != (self.forced_action is not None):
            raise ValueError("SWG execution mode and forced action disagree")
        if self.environment_path != f"environments/{self.task_id}":
            raise ValueError("SWG environment location does not match its task")
        return self


class _PackMetadata(Record):
    format_version: Literal["1.0"]
    task_count: Annotated[int, Field(ge=1, le=128)]
    mode: _SWGMode


class ToolPermissions(Record):
    read_file: bool = True
    write_file: bool = True
    append_file: bool = True
    list_directory: bool = True
    run_shell: bool = True
    run_python: bool = True
    submit: bool = True
    shell_timeout_seconds: _Time = 10
    python_timeout_seconds: _Time = 10

    def permits(self, tool: _Tool) -> bool:
        return bool(getattr(self, tool))


class _EnvironmentManifest(Record):
    env_id: _SWGID
    family: _SWGID
    difficulty: Annotated[int, Field(ge=0)]
    seed: int
    instruction: Text
    workspace_root: Literal["visible"]
    visible_files: tuple[str, ...] = ()
    hidden_root: Literal["hidden"] = "hidden"
    hidden_files: tuple[str, ...] = ()
    tool_permissions: ToolPermissions = Field(default_factory=ToolPermissions)
    max_steps: Annotated[int, Field(ge=1, le=100_000)]
    time_limit_seconds: _Time = 60
    metadata: dict[str, JsonValue] = Field(default_factory=dict)
    evaluator_entrypoint: Annotated[
        str,
        StringConstraints(
            pattern=r"^[A-Za-z_][A-Za-z0-9_.]*:[A-Za-z_][A-Za-z0-9_.]*$", max_length=256
        ),
    ]
    reference_solution: dict[str, JsonValue] = Field(default_factory=dict)


class SWGAction(Record):
    tool: _Tool
    arguments_json: str

    @property
    def arguments(self) -> dict[str, JsonValue]:
        source = (
            b'{"tool":'
            + json_bytes(self.tool)
            + b',"args":'
            + self.arguments_json.encode("utf-8")
            + b"}"
        )
        return _parse(_BranchAction, source).args


class SWGMessage(Record):
    role: Literal["user", "system", "assistant", "tool"]
    text: str | None = None
    tool_name: _Tool | None = None
    call: SWGAction | None = None


class ImportedBranch(Record):
    task_id: _TaskID
    branch_group_id: _SWGID
    snapshot_id: _SWGID
    candidate_id: _SWGID
    mode: _SWGMode
    source_row_digest: Digest
    source_environment_digest: Digest
    workspace: ArtifactRef
    source_workspace_files: tuple[str, ...]
    env_id: _SWGID
    family: _SWGID
    scenario_id: _SWGID | None
    difficulty: int
    seed: int
    instruction: Text
    prefix: _Messages
    forced_action: SWGAction | None
    remaining_steps: int
    time_limit_seconds: int | None
    evaluator_entrypoint: str
    tool_permissions: ToolPermissions
    candidate_type: _SWGID | None
    candidate_source: _SWGID | None
    root_trajectory_id: _SWGID | None
    privileged: bool


class ImportedPack(VersionedRecord):
    source_repository: str
    source_revision: str
    source_format: Literal["1.0"] = "1.0"
    source_index_digest: Digest
    source_metadata_digest: Digest
    branches: Annotated[tuple[ImportedBranch, ...], Field(min_length=1, max_length=128)]


def _parse[T: Record](schema: type[T], data: bytes) -> T:
    def unique(pairs: list[tuple[str, object]]) -> dict[str, object]:
        fields: dict[str, object] = {}
        for key, value in pairs:
            if key in fields:
                raise ValueError("duplicate JSON property")
            fields[key] = value
        return fields

    def nonfinite(name: str) -> object:
        raise ValueError(f"nonfinite number {name}")

    try:
        json.loads(data.decode("utf-8"), object_pairs_hook=unique, parse_constant=nonfinite)
        return schema.model_validate_json(data)
    except (ValueError, RecursionError) as error:
        raise ArtifactIntegrityError(f"invalid SWG {schema.__name__}") from error


def _relative(value: str) -> None:
    pieces = value.split("/")
    if (
        len(value) > 240
        or len(pieces) > 24
        or any(
            not part
            or part in {".", ".."}
            or part[-1] in " ."
            or PureWindowsPath(part).is_reserved()
            or any(ch in '\\<>:"|?*' or ord(ch) < 32 or 0xD800 <= ord(ch) <= 0xDFFF for ch in part)
            for part in pieces
        )
    ):
        raise ArtifactIntegrityError("SWG path must be a portable relative path")


def _action(action: _BranchAction) -> SWGAction:
    if action.tool in {"list_directory", "read_file", "write_file", "append_file"}:
        path = action.args.get("path")
        if not isinstance(path, str):
            raise ArtifactIntegrityError("SWG file tool is missing a relative path")
        if action.tool != "list_directory" or path != ".":
            _relative(path)
    try:
        arguments_json = json_bytes(action.args).decode("utf-8")
    except (ValueError, RecursionError) as error:
        raise ArtifactIntegrityError("SWG action arguments are not canonicalizable") from error
    return SWGAction(tool=action.tool, arguments_json=arguments_json)


def _prefix(
    messages: tuple[_WireMessage, ...], permissions: ToolPermissions
) -> tuple[SWGMessage, ...]:
    pending: _Tool | None = None
    result: list[SWGMessage] = []
    for message in messages:
        call = None
        if pending is not None:
            if message.role != "tool" or message.name != pending:
                raise ArtifactIntegrityError("SWG prefix has an unpaired tool observation")
            pending = None
        elif message.role == "tool":
            raise ArtifactIntegrityError("SWG tool observation has no preceding call")
        elif message.tool_call is not None:
            pending = message.tool_call.tool
            if not permissions.permits(pending):
                raise ArtifactIntegrityError("SWG historical tool call contradicts permissions")
            call = _action(message.tool_call)
        result.append(
            SWGMessage(role=message.role, text=message.content, tool_name=message.name, call=call)
        )
    if pending is not None:
        raise ArtifactIntegrityError("SWG prefix ends with an unmatched tool call")
    return tuple(result)


class _PrefixRecords(Record):
    messages: tuple[_WireMessage, ...]


def _import_branch(source: Path, store: CheckpointStore, row: _PackRow) -> ImportedBranch:
    root = source / "environments" / row.task_id
    check_directory(root, create=False)
    branch_copy = _parse(_PackRow, read_bounded_file(root / "branch.json"))
    if branch_copy != row:
        raise ArtifactIntegrityError("SWG branch record differs from its index row")
    raw_prefix = read_bounded_file(root / "prefix_messages.json")
    prefix_copy = _parse(_PrefixRecords, b'{"messages":' + raw_prefix + b"}")
    if prefix_copy.messages != row.prefix_messages:
        raise ArtifactIntegrityError("SWG visible prefix differs between branch records")
    environment_bytes = read_bounded_file(root / "manifest.json")
    environment = _parse(_EnvironmentManifest, environment_bytes)
    if (
        environment.family != row.family
        or environment.seed != row.seed
        or environment.difficulty != row.difficulty
        or row.remaining_steps > environment.max_steps
        or (row.time_limit_seconds or 0) > environment.time_limit_seconds
    ):
        raise ArtifactIntegrityError(
            "SWG branch context or remaining budget differs from its environment"
        )
    for name in (*environment.visible_files, *environment.hidden_files):
        _relative(name)
    if len(set(environment.visible_files)) != len(environment.visible_files):
        raise ArtifactIntegrityError("SWG environment declares duplicate visible paths")
    check_directory(root / environment.workspace_root, create=False)
    workspace = read_tree(root / environment.workspace_root)
    visible_files = {entry.path for entry in workspace.entries if entry.kind == "file"}
    if not set(environment.visible_files).issubset(visible_files):
        raise ArtifactIntegrityError("SWG visible workspace is missing declared files")
    if any(path.split("/", 1)[0].casefold() == environment.hidden_root for path in visible_files):
        raise ArtifactIntegrityError("SWG visible workspace contains a reserved evaluator path")
    forced = None
    if row.forced_action is not None:
        if not environment.tool_permissions.permits(row.forced_action.tool):
            raise ArtifactIntegrityError("SWG forced tool is disabled in its source manifest")
        forced = _action(row.forced_action)
    prefix = _prefix(row.prefix_messages, environment.tool_permissions)
    workspace_ref = store.put(EnvironmentSnapshot(fragment=workspace))
    return ImportedBranch(
        task_id=row.task_id,
        branch_group_id=row.branch_group_id,
        snapshot_id=row.snapshot_id,
        candidate_id=row.candidate_id,
        mode=row.mode,
        source_row_digest=digest(encode(row)),
        source_environment_digest=digest(environment_bytes),
        workspace=workspace_ref,
        source_workspace_files=environment.visible_files,
        env_id=environment.env_id,
        family=row.family,
        scenario_id=row.scenario_id,
        difficulty=row.difficulty,
        seed=row.seed,
        instruction=environment.instruction,
        prefix=prefix,
        forced_action=forced,
        remaining_steps=row.remaining_steps,
        time_limit_seconds=row.time_limit_seconds,
        evaluator_entrypoint=environment.evaluator_entrypoint,
        tool_permissions=environment.tool_permissions,
        candidate_type=row.metadata.candidate_type,
        candidate_source=row.metadata.source,
        root_trajectory_id=row.metadata.root_trajectory_id,
        privileged=row.metadata.privileged,
    )


def _paired_context(branch: ImportedBranch) -> tuple[object, ...]:
    return (
        branch.snapshot_id,
        branch.workspace,
        branch.instruction,
        branch.prefix,
        branch.remaining_steps,
        branch.time_limit_seconds,
        branch.env_id,
        branch.family,
        branch.scenario_id,
        branch.difficulty,
        branch.seed,
        branch.evaluator_entrypoint,
        branch.tool_permissions,
        branch.root_trajectory_id,
    )


def _check_groups(branches: tuple[ImportedBranch, ...]) -> None:
    matched: dict[str, tuple[object, ...]] = {}
    candidates: set[tuple[str, str]] = set()
    for branch in branches:
        group = branch.branch_group_id
        candidate = (group, branch.candidate_id)
        context = _paired_context(branch)
        if matched.setdefault(group, context) != context or candidate in candidates:
            raise ArtifactIntegrityError(
                "SWG comparison branches have mismatched state or candidates"
            )
        candidates.add(candidate)


def import_swg_pack(source: Path, output: Path, *, source_revision: str) -> ImportedPack:
    """Import public branch data to a fresh artifact store without reading evaluator files."""
    if source_revision != SWG_REVISION:
        raise CapabilityError("unsupported SWG source revision")
    source = source.absolute()
    if output.resolve().is_relative_to(source.resolve()):
        raise ArtifactIntegrityError("SWG import output must be outside the source pack")
    check_directory(source, create=False)
    raw_metadata = read_bounded_file(source / "metadata.json")
    metadata = _parse(_PackMetadata, raw_metadata)
    index = read_bounded_file(source / "manifest.jsonl")
    lines = index.splitlines()
    if len(lines) != metadata.task_count:
        raise ArtifactIntegrityError("SWG pack metadata and index task counts differ")
    rows = tuple(_parse(_PackRow, line) for line in lines)
    if len({row.task_id for row in rows}) != len(rows) or any(
        row.mode != metadata.mode for row in rows
    ):
        raise ArtifactIntegrityError("SWG pack has duplicate task IDs or inconsistent modes")
    with staged_output(output) as stage:
        store = CheckpointStore(stage)
        branches = tuple(_import_branch(source, store, row) for row in rows)
        _check_groups(branches)
        result = ImportedPack(
            source_repository=SWG_REPOSITORY,
            source_revision=source_revision,
            source_index_digest=digest(index),
            source_metadata_digest=digest(raw_metadata),
            branches=branches,
        )
        store.write_named("swg-import.json", data=encode(result))
        open_swg_import(stage)
    return result


def open_swg_import(root: Path) -> ImportedPack:
    store = CheckpointStore(root)
    pack = decode(ImportedPack, store.read_named("swg-import.json"))
    if pack.source_repository != SWG_REPOSITORY or pack.source_revision != SWG_REVISION:
        raise CapabilityError("unsupported SWG import provenance")
    _check_groups(pack.branches)
    refs: dict[str, ArtifactRef] = {}
    for branch in pack.branches:
        ref = branch.workspace
        if refs.setdefault(ref.digest, ref) != ref:
            raise ArtifactIntegrityError("SWG import contains conflicting workspace descriptors")
    for ref in refs.values():
        _workspace(store, ref)
    return pack


def _workspace(store: CheckpointStore, ref: ArtifactRef) -> WorkspaceFragment:
    fragment = store.get(EnvironmentSnapshot, ref).fragment
    if not isinstance(fragment, WorkspaceFragment):
        raise ArtifactIntegrityError("SWG imported state is not a workspace")
    checked_tree(fragment)
    return fragment


class SWGFixtureOutcome(VersionedRecord):
    task_id: _TaskID
    branch_group_id: _SWGID
    snapshot_id: _SWGID
    candidate_id: _SWGID
    policy: Identity
    evaluator: Identity
    repeat: int
    mode: _SWGMode
    terminal: ArtifactRef
    reward: Reward


def _projection(action: SWGAction, workspace: WorkspaceFragment) -> Action:
    args = action.arguments
    if action.tool == "read_file" and args == {"path": "orders.csv"}:
        return Action(kind="inspect")
    if (
        action.tool == "write_file"
        and set(args) == {"path", "content"}
        and args["path"] == "report.csv"
    ):
        orders = next(
            (data for entry, data in checked_tree(workspace) if entry.path == "orders.csv"),
            b"",
        ).splitlines()
        if (
            orders[:1] == [b"quantity"]
            and orders[1:]
            and all(item.isdigit() and len(item) <= 3 for item in orders[1:])
        ):
            count = len(orders) - 1
            total = sum(int(item) for item in orders[1:])
            if args["content"] == f"total_units,{count}\n":
                return Action(kind="write_report", method="count")
            if args["content"] == f"total_units,{total}\n":
                return Action(kind="write_report", method="sum")
    if action.tool == "submit" and (
        not args or (set(args) == {"path_or_answer"} and isinstance(args["path_or_answer"], str))
    ):
        return Action(kind="submit")
    raise CapabilityError("SWG action has no trusted report-fixture projection")


def _view(branch: ImportedBranch, workspace: WorkspaceFragment) -> PolicyView:
    receipts: list[Receipt] = []
    call: Action | None = None
    for message in branch.prefix:
        if message.call is not None:
            call = _projection(message.call, workspace)
        elif message.role == "tool":
            if call is None or not message.text or call.kind == "submit":
                raise CapabilityError("SWG report prefix cannot project this earlier tool receipt")
            receipts.append(
                Receipt(action=call, origin="policy_selected", observation=message.text)
            )
            call = None
    if len(receipts) + branch.remaining_steps > 64:
        raise CapabilityError("SWG report continuation exceeds the supported action budget")
    return PolicyView(
        transcript=Transcript(instruction=branch.instruction, receipts=tuple(receipts)),
        budget=Budget(remaining_actions=branch.remaining_steps),
    )


def run_swg_report_fixture(
    root: Path, *, group: str, repeats: int
) -> tuple[SWGFixtureOutcome, ...]:
    """Run matched continuations with the explicitly registered deterministic evaluator."""
    if type(repeats) is not int or not 1 <= repeats <= 16:
        raise CapabilityError("SWG fixture repeats must be between 1 and 16")
    pack = open_swg_import(root)
    branches = [branch for branch in pack.branches if branch.branch_group_id == group]
    if not branches or any(branch.evaluator_entrypoint != _REPORT_EVALUATOR for branch in branches):
        raise CapabilityError("SWG group lacks the registered report evaluator")
    if any(branch.mode == "forced" for branch in branches) and (
        sum(branch.candidate_type == "original" for branch in branches) != 1
    ):
        raise CapabilityError("forced SWG comparisons require one recorded original candidate")
    store = CheckpointStore(root)
    evaluator = ReportEvaluator()
    policy = ScriptedPolicy()
    outcomes: list[SWGFixtureOutcome] = []
    with TemporaryDirectory(prefix="swg-replay-", dir=store.root) as directory:
        backend = WorkspaceBackend(Path(directory))
        for branch in branches:
            workspace = _workspace(store, branch.workspace)
            fixture_orders = next(
                (data for entry, data in checked_tree(workspace) if entry.path == "orders.csv"), b""
            )
            if fixture_orders != b"quantity\n2\n3\n7\n" or branch.time_limit_seconds is None:
                raise CapabilityError(
                    "SWG report continuation requires the registered fixture and a time limit"
                )
            start = _view(branch, workspace)
            forced = _projection(branch.forced_action, workspace) if branch.forced_action else None
            for repeat in range(repeats):
                deadline = time.monotonic() + branch.time_limit_seconds

                def check_time(deadline: float = deadline) -> None:
                    if time.monotonic() >= deadline:
                        raise EvaluationError("SWG continuation exceeded its recorded time budget")

                environment = backend.restore(workspace)
                with Session(environment, policy, start) as session:
                    if environment.snapshot() != workspace:
                        raise ArtifactIntegrityError(
                            "SWG continuation restored a different workspace"
                        )
                    if forced is not None:
                        check_time()
                        session.force(
                            forced,
                            "forced_original"
                            if branch.candidate_type == "original"
                            else "forced_alternative",
                        )

                    def check_action(
                        permissions: ToolPermissions = branch.tool_permissions,
                        session: Session = session,
                        time_check: Callable[[], None] = check_time,
                    ) -> None:
                        time_check()
                        tool = _REPORT_TOOLS.get(session.propose().action.kind)
                        if tool is None or not permissions.permits(tool):
                            raise CapabilityError(
                                "SWG continuation tool is disabled in its source manifest"
                            )

                    terminal = session.continue_to_terminal(
                        before_action=check_action, before_freeze=check_time
                    )
                terminal_ref = store.put(terminal)
                outcome = SWGFixtureOutcome(
                    task_id=branch.task_id,
                    branch_group_id=group,
                    snapshot_id=branch.snapshot_id,
                    candidate_id=branch.candidate_id,
                    mode=branch.mode,
                    repeat=repeat,
                    policy=policy.identity,
                    evaluator=evaluator.identity,
                    terminal=terminal_ref,
                    reward=score(evaluator, store.get(FrozenTerminalState, terminal_ref)),
                )
                store.put(outcome)
                outcomes.append(outcome)
    return tuple(outcomes)
