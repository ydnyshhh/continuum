"""A public Inspect AI solver and scorer scaffold with an offline model."""

from collections.abc import Sequence
from pathlib import Path
from typing import Literal, Protocol, cast

from ..artifacts import check_directory
from ..core.canonical import digest, identity, json_bytes
from ..core.errors import ArtifactIntegrityError
from ..core.models import Action, Digest, Name, Reward, VersionedRecord
from ._sdk import INSPECT_VERSION, require_sdk, sdk_module
from .open_state import (
    Method,
    OpenStateResult,
    OpenStateTask,
    Split,
    VisibleTurn,
    evaluate_completion,
)


class _ToolCall(Protocol):
    id: str
    function: str
    arguments: dict[str, object]


class _Message(Protocol):
    role: str
    text: str


class _MessageWithCall(_Message, Protocol):
    tool_calls: list[_ToolCall] | None


class _ToolMessage(_Message, Protocol):
    function: str | None
    tool_call_id: str | None


class _Output(Protocol):
    completion: str


class _TaskState(Protocol):
    sample_id: str | int
    messages: list[_Message]
    output: _Output


class _NativeScore(Protocol):
    value: object


class _NativeEvent(Protocol):
    event: str


class _ModelConfig(Protocol):
    max_tokens: int | None
    temperature: float | None
    max_retries: int | None


class _ModelEvent(_NativeEvent, Protocol):
    input: Sequence[_Message]
    output: _Output
    config: _ModelConfig
    tools: Sequence[object]


class _ScoreEvent(_NativeEvent, Protocol):
    score: _NativeScore
    intermediate: bool


class _InfoEvent(_NativeEvent, Protocol):
    source: str | None
    data: object


class _NativeSample(Protocol):
    id: str | int
    sandbox: object
    target: str | list[str]
    scores: dict[str, _NativeScore] | None
    events: list[_NativeEvent]
    metadata: dict[str, object]


class _NativeDataset(Protocol):
    name: str | None


class _EvalSpec(Protocol):
    model: str
    dataset: _NativeDataset


class _Log(Protocol):
    eval: _EvalSpec
    status: str
    samples: list[_NativeSample] | None


class InspectEvent(VersionedRecord):
    index: int
    kind: Literal["checkpoint_boundary", "model", "score"]
    subject_digest: Digest


class InspectReport(VersionedRecord):
    sdk_version: Literal["0.3.167"] = INSPECT_VERSION
    dataset: Name
    sample_id: Name
    split: Split
    root_id: Digest
    checkpoint_id: Digest
    model: Literal["mockllm/model"] = "mockllm/model"
    model_max_tokens: Literal[16] = 16
    model_temperature: Literal[0] = 0
    sandbox: Literal["none"] = "none"
    inspect_only_reward: Reward
    native_scaffold_reward: Reward
    result: OpenStateResult
    events: tuple[InspectEvent, ...]


def _prefix(messages: Sequence[_Message]) -> tuple[VisibleTurn, ...]:
    visible: list[VisibleTurn] = []
    for message in messages:
        if message.role == "user":
            visible.append(VisibleTurn(role="user", text=message.text))
        elif message.role == "assistant":
            calls = cast(_MessageWithCall, message).tool_calls
            if not calls or len(calls) != 1 or calls[0].function != "inspect" or calls[0].arguments:
                raise ArtifactIntegrityError("Inspect has an unsupported historical tool call")
            visible.append(
                VisibleTurn(
                    role="assistant",
                    text=message.text,
                    call_id=calls[0].id,
                    action=Action(kind="inspect"),
                )
            )
        elif message.role == "tool":
            tool = cast(_ToolMessage, message)
            if tool.function != "inspect":
                raise ArtifactIntegrityError("Inspect has an unsupported tool observation")
            visible.append(VisibleTurn(role="tool", text=message.text, call_id=tool.tool_call_id))
        else:
            raise ArtifactIntegrityError("Inspect has an unsupported visible message role")
    return tuple(visible)


def _native_score(
    log: _Log, task: OpenStateTask, metadata: dict[str, str]
) -> tuple[Reward, _NativeSample]:
    if log.status != "success" or log.samples is None or len(log.samples) != 1:
        raise ArtifactIntegrityError("Inspect did not finish exactly one fixture sample")
    sample = log.samples[0]
    scores = sample.scores
    if (
        sample.id != task.sample_id
        or sample.sandbox is not None
        or sample.target != "sum"
        or sample.metadata != metadata
        or log.eval.dataset.name != task.dataset
        or log.eval.model != "mockllm/model"
        or scores is None
        or len(scores) != 1
    ):
        raise ArtifactIntegrityError("Inspect sample provenance or score set changed")
    value = next(iter(scores.values())).value
    if value not in ("C", "I"):
        raise ArtifactIntegrityError("Inspect used an unsupported score value")
    return (1 if value == "C" else 0), sample


def _events(
    sample: _NativeSample, task: OpenStateTask, result: OpenStateResult
) -> tuple[InspectEvent, ...]:
    prefix = task.visible_prompt
    prompt_digest = digest(json_bytes([turn.model_dump(mode="json") for turn in prefix]))
    events: list[InspectEvent] = []
    for index, native in enumerate(sample.events):
        if native.event == "info" and cast(_InfoEvent, native).source == "continuum":
            data = cast(_InfoEvent, native).data
            if data != {
                "checkpoint": task.checkpoint_id,
                "remaining_actions": task.view.budget.remaining_actions,
                "prompt": prompt_digest,
            }:
                raise ArtifactIntegrityError("Inspect boundary event differs from its restored cut")
            events.append(
                InspectEvent(
                    index=index, kind="checkpoint_boundary", subject_digest=task.checkpoint_id
                )
            )
        elif native.event == "model":
            _check_model(cast(_ModelEvent, native), prefix, result.model_output)
            events.append(InspectEvent(index=index, kind="model", subject_digest=prompt_digest))
        elif native.event == "score":
            score_event = cast(_ScoreEvent, native)
            expected = "C" if result.reward else "I"
            if score_event.intermediate or score_event.score.value != expected:
                raise ArtifactIntegrityError("Inspect score event differs from the frozen reward")
            events.append(InspectEvent(index=index, kind="score", subject_digest=identity(result)))
    if [event.kind for event in events] != ["checkpoint_boundary", "model", "score"]:
        raise ArtifactIntegrityError("Inspect boundary, model and score events were out of order")
    return tuple(events)


def _check_model(event: _ModelEvent, prefix: tuple[VisibleTurn, ...], method: Method) -> None:
    if (
        _prefix(event.input) != prefix
        or event.output.completion != method
        or event.config.max_tokens != 16
        or event.config.temperature != 0
        or event.config.max_retries != 0
        or event.tools
    ):
        raise ArtifactIntegrityError("Inspect model event differs from the authorized fixture call")


async def evaluate_inspect(task: OpenStateTask, method: Method, *, log_dir: Path) -> InspectReport:
    """Evaluate the same fixture prompt with Inspect alone and the public M6 scaffold."""
    task = OpenStateTask.model_validate(task)
    require_sdk("inspect-ai", INSPECT_VERSION, "inspect")
    check_directory(log_dir, create=True)
    inspect = sdk_module("inspect_ai")
    model = sdk_module("inspect_ai.model")
    tools = sdk_module("inspect_ai.tool")
    dataset = sdk_module("inspect_ai.dataset")
    solver = sdk_module("inspect_ai.solver")
    scorer = sdk_module("inspect_ai.scorer")
    log = sdk_module("inspect_ai.log")
    metadata = {"root_id": task.root_id, "split": task.split, "checkpoint_id": task.checkpoint_id}
    prefix = task.visible_prompt
    prompt_digest = digest(json_bytes([turn.model_dump(mode="json") for turn in prefix]))

    def make_dataset() -> object:
        messages = [
            model.ChatMessageUser(content=prefix[0].text),
            model.ChatMessageAssistant(
                content=prefix[1].text,
                tool_calls=[tools.ToolCall(id=prefix[1].call_id, function="inspect", arguments={})],
            ),
            model.ChatMessageTool(
                content=prefix[2].text, tool_call_id=prefix[2].call_id, function="inspect"
            ),
            model.ChatMessageUser(content=prefix[3].text),
        ]
        sample = dataset.Sample(
            id=task.sample_id, input=messages, target="sum", metadata=metadata.copy()
        )
        return dataset.MemoryDataset(samples=[sample], name=task.dataset)

    async def boundary(state: _TaskState, _generate: object) -> _TaskState:
        if state.sample_id != task.sample_id or _prefix(state.messages) != prefix:
            raise ArtifactIntegrityError("Inspect started from a different decision cut")
        log.transcript().info(
            {
                "checkpoint": task.checkpoint_id,
                "remaining_actions": task.view.budget.remaining_actions,
                "prompt": prompt_digest,
            },
            source="continuum",
        )
        return state

    outcomes: list[OpenStateResult] = []

    async def frozen_score(state: _TaskState, _target: object) -> object:
        result = evaluate_completion(task, state.output.completion)
        outcomes.append(result)
        return scorer.Score(value="C" if result.reward else "I", answer=result.model_output)

    registered_boundary = solver.solver(name="continuum_open_state_boundary")(lambda: boundary)
    registered_score = scorer.scorer(name="continuum_frozen_terminal", metrics=[scorer.accuracy()])(
        lambda: frozen_score
    )

    async def run(task_spec: object, directory: Path) -> _Log:
        directory.mkdir(parents=True)
        config = model.GenerateConfig(max_tokens=16, temperature=0, max_retries=0)
        output = model.ModelOutput.from_content(model="mockllm/model", content=method)
        backend = model.get_model("mockllm/model", config=config, custom_outputs=[output])
        logs = cast(
            Sequence[_Log],
            await inspect.eval_async(
                task_spec,
                model=backend,
                log_dir=str(directory),
                log_format="eval",
                max_samples=1,
                max_tasks=1,
            ),
        )
        if len(logs) != 1:
            raise ArtifactIntegrityError("Inspect did not produce exactly one evaluation log")
        native_logs = tuple(directory.glob("*.eval"))
        if len(native_logs) != 1:
            raise ArtifactIntegrityError("Inspect did not write exactly one local evaluation log")
        with native_logs[0].open("rb") as source:
            return cast(_Log, await log.read_eval_log_async(source, resolve_attachments=True))

    plain = inspect.Task(dataset=make_dataset(), solver=solver.generate(), scorer=scorer.exact())
    scaffold = inspect.Task(
        dataset=make_dataset(),
        solver=[registered_boundary(), solver.generate()],
        scorer=registered_score(),
    )
    baseline, baseline_sample = _native_score(
        await run(plain, log_dir / "inspect-only"), task, metadata
    )
    baseline_events = [event for event in baseline_sample.events if event.event == "model"]
    if len(baseline_events) != 1:
        raise ArtifactIntegrityError("Inspect baseline did not record one model call")
    _check_model(cast(_ModelEvent, baseline_events[0]), prefix, method)
    native, sample = _native_score(await run(scaffold, log_dir / "continuum"), task, metadata)
    if len(outcomes) != 1 or baseline != native or native != outcomes[0].reward:
        raise ArtifactIntegrityError("Inspect and frozen terminal scores differ")
    return InspectReport(
        dataset=task.dataset,
        sample_id=task.sample_id,
        split=task.split,
        root_id=task.root_id,
        checkpoint_id=task.checkpoint_id,
        inspect_only_reward=baseline,
        native_scaffold_reward=native,
        result=outcomes[0],
        events=_events(sample, task, outcomes[0]),
    )
