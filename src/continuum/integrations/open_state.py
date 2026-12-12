"""Portable, evaluation-only open states for the one-action logical fixture."""

from collections.abc import Iterable
from pathlib import Path
from typing import Annotated, Literal, Self

from pydantic import Field, model_validator

from ..artifacts import ArtifactRef, ArtifactStore, staged_output
from ..backends.logical import LogicalBackend
from ..checkpoints import (
    CheckpointManifest,
    CheckpointStore,
    EnvironmentSnapshot,
    RestoreEvidence,
    restore,
)
from ..core.canonical import decode, digest, encode, identity, json_bytes
from ..core.errors import ArtifactIntegrityError, CapabilityError, RestoreMismatchError
from ..core.models import (
    Action,
    Decision,
    Digest,
    FrozenTerminalState,
    Identity,
    LogicalFragment,
    Name,
    PolicyView,
    Receipt,
    Record,
    Reward,
    VersionedRecord,
)
from ..evaluation import score
from ..fixture import TASK, ReportEvaluator, ScriptedPolicy
from ..runtime import Session

Split = Literal["train", "eval"]
Method = Literal["count", "sum"]
BUDGET_INSTRUCTION = (
    "The remaining action budget is one. Choose the write_report method "
    'by replying with exactly "count" or "sum".'
)
OPEN_POLICY = Identity(name="offline-open-state", version=1)


def _root(fragment: LogicalFragment) -> str:
    return digest(json_bytes(["report-repair-root-v1", fragment.quantities]))


def _matches(ref: ArtifactRef, record: VersionedRecord) -> bool:
    data = encode(record)
    return (
        ref.schema_name == type(record).__name__
        and ref.digest == digest(data)
        and ref.size == len(data)
    )


class VisibleTurn(Record):
    role: Literal["user", "assistant", "tool"]
    text: str
    call_id: Name | None = None
    action: Action | None = None


class OpenStateTask(VersionedRecord):
    dataset: Name
    sample_id: Name
    split: Split
    root_id: Digest
    checkpoint_id: Digest
    checkpoint: CheckpointManifest
    decision: Decision
    evidence: RestoreEvidence
    fragment: LogicalFragment
    view: PolicyView

    @model_validator(mode="after")
    def validate_binding(self) -> Self:
        manifest = self.checkpoint
        prefix = self.view.transcript
        expected_receipt = Receipt(
            action=Action(kind="inspect"),
            origin="policy_selected",
            observation="Order quantities: " + ", ".join(map(str, self.fragment.quantities)),
        )
        if (
            self.root_id != _root(self.fragment)
            or self.checkpoint_id != identity(manifest)
            or manifest.backend != LogicalBackend.capabilities
            or self.fragment.backend != manifest.backend.backend
            or self.fragment.report is not None
            or sum(self.fragment.quantities) != 12
            or len(self.fragment.quantities) == 12
            or manifest.policy != ScriptedPolicy.identity
            or manifest.evaluator != ReportEvaluator.identity
            or set(manifest.required) != {"logical", "agent_context", "budget"}
            or prefix.instruction != TASK
            or prefix.receipts != (expected_receipt,)
            or self.view.budget.remaining_actions != 1
            or self.decision.boundary != "before_action"
            or self.decision.generation != 1
            or self.decision.action != Action(kind="write_report", method="count")
        ):
            raise ValueError("open state must bind the supported pristine one-action report cut")
        if not (
            _matches(manifest.environment, EnvironmentSnapshot(fragment=self.fragment))
            and _matches(manifest.transcript, prefix)
            and _matches(manifest.budget, self.view.budget)
            and _matches(manifest.decision, self.decision)
            and self.evidence
            == RestoreEvidence(
                checkpoint_id=self.checkpoint_id,
                backend=manifest.backend.backend,
                required=manifest.required,
                environment_digest=manifest.environment.digest,
                transcript_digest=manifest.transcript.digest,
                budget_digest=manifest.budget.digest,
            )
        ):
            raise ValueError(
                "open-state artifacts do not match the source cut and restore evidence"
            )
        return self

    @property
    def visible_prompt(self) -> tuple[VisibleTurn, ...]:
        receipt = self.view.transcript.receipts[0]
        call_id = "continuum-prefix-inspect-0"
        return (
            VisibleTurn(role="user", text=self.view.transcript.instruction),
            VisibleTurn(role="assistant", text="", call_id=call_id, action=receipt.action),
            VisibleTurn(role="tool", text=receipt.observation, call_id=call_id),
            VisibleTurn(role="user", text=BUDGET_INSTRUCTION),
        )


def export_open_state(
    store: CheckpointStore,
    checkpoint_id: str,
    *,
    dataset: str,
    sample_id: str,
    split: Split,
    training: bool = False,
) -> OpenStateTask:
    """Export a fresh, verified logical restore with its root and source split."""
    if training:
        raise CapabilityError("M6 has no verified training token-mask mapping")
    manifest = store.read_checkpoint(checkpoint_id)
    snapshot = store.get(EnvironmentSnapshot, manifest.environment)
    decision = store.get(Decision, manifest.decision)
    if not isinstance(snapshot.fragment, LogicalFragment):
        raise CapabilityError("M6 supports the logical report fixture")
    fragment = snapshot.fragment
    with restore(store, checkpoint_id, LogicalBackend(), ScriptedPolicy()) as branch:
        return OpenStateTask(
            dataset=dataset,
            sample_id=sample_id,
            split=split,
            root_id=_root(fragment),
            checkpoint_id=checkpoint_id,
            checkpoint=manifest,
            decision=decision,
            evidence=branch.evidence,
            fragment=fragment,
            view=branch.session.view,
        )


class OpenStateTaskset(VersionedRecord):
    tasks: Annotated[tuple[OpenStateTask, ...], Field(min_length=1, max_length=128)]

    @model_validator(mode="after")
    def enforce_root_split(self) -> Self:
        roots: dict[str, Split] = {}
        samples: set[tuple[str, str]] = set()
        for task in self.tasks:
            if roots.setdefault(task.root_id, task.split) != task.split:
                raise ValueError("siblings of one root cross the train/eval boundary")
            key = (task.dataset, task.sample_id)
            if key in samples:
                raise ValueError("duplicate source sample identity")
            samples.add(key)
        return self

    def partition(self, split: Split) -> tuple[OpenStateTask, ...]:
        return tuple(task for task in self.tasks if task.split == split)


class OpenStatePartition(VersionedRecord):
    split: Split
    tasks: Annotated[tuple[OpenStateTask, ...], Field(max_length=128)]

    @model_validator(mode="after")
    def validate_split(self) -> Self:
        if any(task.split != self.split for task in self.tasks):
            raise ValueError("task does not belong to its partition")
        return self


class OpenStateInventory(VersionedRecord):
    train: ArtifactRef
    eval: ArtifactRef
    task_order: Annotated[tuple[Digest, ...], Field(min_length=1, max_length=128)]
    purpose: Literal["evaluation_only"] = "evaluation_only"


def write_taskset(output: Path, tasks: Iterable[OpenStateTask]) -> None:
    taskset = OpenStateTaskset(tasks=tuple(tasks))
    with staged_output(output) as stage:
        store = ArtifactStore(stage)
        train = OpenStatePartition(split="train", tasks=taskset.partition("train"))
        evaluation = OpenStatePartition(split="eval", tasks=taskset.partition("eval"))
        inventory = OpenStateInventory(
            train=store.put(train),
            eval=store.put(evaluation),
            task_order=tuple(identity(task) for task in taskset.tasks),
        )
        store.write_named("manifest.json", data=encode(inventory))


def read_taskset(path: Path) -> OpenStateTaskset:
    store = ArtifactStore(path)
    inventory = decode(OpenStateInventory, store.read_named("manifest.json"))
    train = store.get(OpenStatePartition, inventory.train)
    evaluation = store.get(OpenStatePartition, inventory.eval)
    if train.split != "train" or evaluation.split != "eval":
        raise ArtifactIntegrityError("open-state partition identities disagree with the inventory")
    tasks = {identity(task): task for task in (*train.tasks, *evaluation.tasks)}
    if (
        len(tasks) != len(train.tasks) + len(evaluation.tasks)
        or len(tasks) != len(inventory.task_order)
        or set(tasks) != set(inventory.task_order)
    ):
        raise ArtifactIntegrityError("open-state partition membership differs from its inventory")
    return OpenStateTaskset(tasks=tuple(tasks[task_id] for task_id in inventory.task_order))


class OpenStateResult(VersionedRecord):
    task_id: Digest
    model_output: Method
    terminal: FrozenTerminalState
    reward: Reward
    evaluator: Identity = ReportEvaluator.identity
    training_export: Literal[False] = False


class _SampledAction:
    identity = OPEN_POLICY
    _method: Method

    def __init__(self, method: Method) -> None:
        self._method = method

    def propose(self, view: PolicyView) -> Action:
        return Action(kind="write_report", method=self._method)


def evaluate_completion(task: OpenStateTask, text: str) -> OpenStateResult:
    """Apply one newly sampled fixture action and score the resulting frozen state."""
    task = OpenStateTask.model_validate(task)
    method = text.strip()
    if method not in ("count", "sum"):
        raise CapabilityError("the fixture model must sample one supported report method")
    environment = LogicalBackend().restore(task.fragment)
    with Session(environment, _SampledAction(method), task.view) as run:
        if environment.snapshot() != task.fragment or run.view != task.view:
            raise RestoreMismatchError("new open-state session differs from the verified task")
        decision = run.propose()
        run.step(decision)
        terminal = run.freeze()
    return OpenStateResult(
        task_id=identity(task),
        model_output=method,
        terminal=terminal,
        reward=score(ReportEvaluator(), terminal),
    )
