"""One-action open-state evaluation through the public Verifiers environment."""

import json
from typing import Literal, Protocol, cast

from ..core.canonical import digest, identity, json_bytes
from ..core.errors import ArtifactIntegrityError, CapabilityError
from ..core.models import Digest, Name, Reward, VersionedRecord
from ._sdk import VERIFIERS_VERSION, require_sdk, sdk_module
from .open_state import (
    Method,
    OpenStateResult,
    OpenStateTask,
    OpenStateTaskset,
    evaluate_completion,
)

MOCK_MODEL = "continuum-verifiers-fixture"


class _Request(Protocol):
    url: object
    content: bytes


class _Score(Protocol):
    reward: float


class VerifiersReport(VersionedRecord):
    sdk_version: Literal["0.1.4"] = VERIFIERS_VERSION
    model: Literal["continuum-verifiers-fixture"] = MOCK_MODEL
    dataset: Name
    sample_id: Name
    split: Literal["eval"] = "eval"
    root_id: Digest
    checkpoint_id: Digest
    taskset_id: Digest
    prompt_digest: Digest
    max_completion_tokens: Literal[16] = 16
    calls: Literal[1] = 1
    native_reward: Reward
    result: OpenStateResult
    training_export: Literal[False] = False


def _messages(task: OpenStateTask) -> list[dict[str, object]]:
    messages: list[dict[str, object]] = []
    for turn in task.visible_prompt:
        message: dict[str, object] = {"role": turn.role, "content": turn.text}
        if turn.role == "assistant":
            message["tool_calls"] = [
                {
                    "id": turn.call_id,
                    "type": "function",
                    "function": {"name": "inspect", "arguments": "{}"},
                }
            ]
        if turn.role == "tool":
            message["tool_call_id"] = turn.call_id
        messages.append(message)
    return messages


def _metadata(task: OpenStateTask) -> dict[str, str]:
    return {
        "sample": task.sample_id,
        "dataset": task.dataset,
        "split": task.split,
        "root": task.root_id,
        "checkpoint": task.checkpoint_id,
    }


def _strip_nulls(value: object) -> object:
    # Arrow materializes the union of all chat role fields, including null slots.
    if isinstance(value, dict):
        mapping = cast(dict[str, object], value)
        return {key: _strip_nulls(item) for key, item in mapping.items() if item is not None}
    if isinstance(value, list):
        return [_strip_nulls(item) for item in cast(list[object], value)]
    return value


def _completion_text(completion: object) -> str:
    if not isinstance(completion, list):
        raise ArtifactIntegrityError("Verifiers did not produce one sampled assistant message")
    messages = cast(list[object], completion)
    if len(messages) != 1:
        raise ArtifactIntegrityError("Verifiers did not produce one sampled assistant message")
    candidate = messages[0]
    if not isinstance(candidate, dict):
        raise ArtifactIntegrityError("Verifiers produced an invalid message")
    message = cast(dict[str, object], candidate)
    text = message.get("content")
    if message.get("role") != "assistant" or not isinstance(text, str) or message.get("tool_calls"):
        raise ArtifactIntegrityError("Verifiers produced an unsupported completion")
    return text


async def evaluate_verifiers(
    taskset: OpenStateTaskset, *, dataset: str, sample_id: str, method: Method
) -> VerifiersReport:
    """Run a real SingleTurnEnv and Rubric with one intercepted model request."""
    taskset = OpenStateTaskset.model_validate(taskset)
    selected = next(
        (
            item
            for item in taskset.partition("eval")
            if (item.dataset, item.sample_id) == (dataset, sample_id)
        ),
        None,
    )
    if selected is None:
        raise CapabilityError("requested sample is outside the evaluation partition")
    task = selected
    require_sdk("verifiers", VERIFIERS_VERSION, "verifiers")
    vf = sdk_module("verifiers")
    datasets = sdk_module("datasets")
    openai = sdk_module("openai")
    httpx = sdk_module("httpx")
    prompt = _messages(task)
    metadata = _metadata(task)
    calls: list[str] = []
    outcomes: list[OpenStateResult] = []

    def reward_terminal(completion: object, info: object) -> float:
        if info != metadata:
            raise ArtifactIntegrityError("Verifiers scoring identity differs from the frozen task")
        result = evaluate_completion(task, _completion_text(completion))
        outcomes.append(result)
        return float(result.reward)

    def transport(request: _Request) -> object:
        wire: object = json.loads(request.content)
        if (
            calls
            or str(request.url) != "https://continuum.invalid/v1/chat/completions"
            or not isinstance(wire, dict)
        ):
            raise ArtifactIntegrityError("unexpected Verifiers provider request")
        fields = cast(dict[str, object], wire)
        if (
            fields.get("messages") != prompt
            or fields.get("model") != MOCK_MODEL
            or fields.get("max_completion_tokens") != 16
            or fields.get("tools") is not None
        ):
            raise ArtifactIntegrityError("Verifiers model input differs from the authorized prefix")
        calls.append(str(request.url))
        return httpx.Response(
            200,
            json={
                "id": "continuum-verifiers-response",
                "object": "chat.completion",
                "created": 0,
                "model": MOCK_MODEL,
                "choices": [
                    {
                        "index": 0,
                        "message": {"role": "assistant", "content": method},
                        "finish_reason": "stop",
                    }
                ],
            },
        )

    evaluation_data = datasets.Dataset.from_list(
        [
            {"prompt": _messages(item), "info": _metadata(item), "task": item.sample_id}
            for item in taskset.partition("eval")
        ]
    )
    rubric = vf.Rubric(funcs=[reward_terminal])
    env = vf.SingleTurnEnv(eval_dataset=evaluation_data, rubric=rubric, max_turns=1, max_workers=1)
    native_rows = cast(list[dict[str, object]], env.get_eval_dataset().to_list())
    row = next((item for item in native_rows if item.get("info") == metadata), None)
    if row is None or row.get("task") != task.sample_id:
        raise ArtifactIntegrityError(
            "Verifiers dataset differs from the authorized task projection"
        )
    native_prompt = _strip_nulls(row.get("prompt"))
    if native_prompt != prompt:
        raise ArtifactIntegrityError("Verifiers dataset changed the authorized prompt")
    http_client = httpx.AsyncClient(transport=httpx.MockTransport(transport), trust_env=False)
    async with openai.AsyncOpenAI(
        base_url="https://continuum.invalid/v1",
        api_key="fixture-only",
        http_client=http_client,
        max_retries=0,
        timeout=5,
    ) as client:
        completion, state = await env.rollout(
            client=client,
            model=MOCK_MODEL,
            prompt=native_prompt,
            info=metadata,
            task=task.sample_id,
            sampling_args={"max_completion_tokens": 16},
        )
    scored = cast(
        _Score,
        await rubric.score_rollout(
            prompt=prompt,
            completion=completion,
            answer="",
            state=state,
            info=metadata,
            task=task.sample_id,
        ),
    )
    # The upstream Rubric may turn scorer exceptions into zero. Require our
    # evaluator's successful frozen result before accepting any native score.
    if len(calls) != 1 or len(outcomes) != 1 or scored.reward != outcomes[0].reward:
        raise ArtifactIntegrityError("Verifiers score differs from the frozen terminal reward")
    return VerifiersReport(
        dataset=task.dataset,
        sample_id=task.sample_id,
        root_id=task.root_id,
        checkpoint_id=task.checkpoint_id,
        taskset_id=identity(taskset),
        prompt_digest=digest(json_bytes(prompt)),
        native_reward=outcomes[0].reward,
        result=outcomes[0],
    )
