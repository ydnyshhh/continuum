import asyncio
from importlib.metadata import PackageNotFoundError, version
from pathlib import Path
from typing import Never

import pytest
from pydantic import ValidationError

from continuum.backends.logical import LOGICAL_ID, LogicalBackend, LogicalEnvironment
from continuum.checkpoints import CheckpointStore
from continuum.config import RunConfig
from continuum.core.canonical import decode, encode, identity
from continuum.core.errors import (
    ArtifactIntegrityError,
    CapabilityError,
    EvaluationError,
    RestoreMismatchError,
)
from continuum.core.models import LogicalFragment
from continuum.integrations.fixture import M6FixtureReport, capture_fixture, run_fixture
from continuum.integrations.inspect_adapter import evaluate_inspect
from continuum.integrations.open_state import (
    OpenStateTask,
    OpenStateTaskset,
    evaluate_completion,
    export_open_state,
    read_taskset,
    write_taskset,
)
from continuum.integrations.verifiers_adapter import evaluate_verifiers
from continuum.run import prepare_fixture_comparison


def _sdk(distribution: str, pin: str) -> None:
    try:
        actual = version(distribution)
    except PackageNotFoundError:
        pytest.skip(f"optional {distribution} extra is not installed")
    assert actual == pin


@pytest.fixture
def frozen(tmp_path: Path) -> OpenStateTask:
    return capture_fixture(tmp_path / "source")


def test_taskset_roundtrip_and_guardrails(tmp_path: Path, frozen: OpenStateTask) -> None:
    path = tmp_path / "bundle"
    write_taskset(path, (frozen,))
    loaded = read_taskset(path)
    assert loaded.partition("eval") == (frozen,)
    assert not loaded.partition("train")
    assert encode(loaded) == encode(decode(OpenStateTaskset, encode(loaded)))
    source = CheckpointStore(tmp_path / "source")
    with pytest.raises(CapabilityError, match="training token-mask"):
        export_open_state(
            source,
            frozen.checkpoint_id,
            dataset=frozen.dataset,
            sample_id=frozen.sample_id,
            split="eval",
            training=True,
        )
    sibling = frozen.model_copy(update={"sample_id": "sibling", "split": "train"})
    with pytest.raises(ValidationError, match="cross the train/eval boundary"):
        write_taskset(tmp_path / "crossed", (frozen, sibling))
    assert not (tmp_path / "crossed").exists()
    with pytest.raises(ValidationError, match="duplicate source sample"):
        OpenStateTaskset(tasks=(frozen, frozen))
    manifest = path / "manifest.json"
    manifest.write_bytes(manifest.read_bytes() + b"\n")
    with pytest.raises(ArtifactIntegrityError):
        read_taskset(path)


def test_open_state_evaluator_never_executes_stored_proposal(frozen: OpenStateTask) -> None:
    original = identity(frozen)
    positive = evaluate_completion(frozen, "sum")
    negative = evaluate_completion(frozen, "count")
    assert (positive.reward, negative.reward) == (1, 0)
    assert positive.terminal.transcript.receipts[-1].origin == "policy_selected"
    assert positive.terminal.transcript.receipts[-1].action != frozen.decision.action
    assert positive.terminal.budget.remaining_actions == 0
    assert positive.terminal.reason == "budget_exhausted"
    assert identity(frozen) == original
    with pytest.raises(CapabilityError):
        evaluate_completion(frozen, "sum then submit")
    with pytest.raises(ValidationError):
        evaluate_completion(frozen.model_copy(update={"root_id": "sha256:" + ("f" * 64)}), "sum")
    receipt = frozen.view.transcript.receipts[0].model_copy(update={"origin": "forced_original"})
    transcript = frozen.view.transcript.model_copy(update={"receipts": (receipt,)})
    with pytest.raises(ValidationError):
        evaluate_completion(
            frozen.model_copy(
                update={"view": frozen.view.model_copy(update={"transcript": transcript})}
            ),
            "sum",
        )


def test_distinct_roots_roundtrip_as_separate_partitions(
    tmp_path: Path, frozen: OpenStateTask
) -> None:
    class OtherOrders(LogicalBackend):
        def prepare(self) -> LogicalEnvironment:
            return LogicalEnvironment(LogicalFragment(backend=LOGICAL_ID, quantities=(1, 5, 6)))

    store = CheckpointStore(tmp_path / "other")
    _, plan, _, _ = prepare_fixture_comparison(
        store, RunConfig(backend="logical", max_actions=2), OtherOrders()
    )
    training = export_open_state(
        store, plan.checkpoint_id, dataset="report-repair", sample_id="other-cut", split="train"
    )
    assert training.root_id != frozen.root_id
    path = tmp_path / "combined"
    write_taskset(path, (frozen, training))
    loaded = read_taskset(path)
    assert loaded.tasks == (frozen, training)
    assert loaded.partition("eval") == (frozen,)
    assert loaded.partition("train") == (training,)
    visible = "".join(turn.text for turn in frozen.visible_prompt)
    assert all(
        private not in visible for private in (frozen.root_id, frozen.sample_id, "total_units,12")
    )


def test_open_state_rejects_environment_mismatch(
    frozen: OpenStateTask, monkeypatch: pytest.MonkeyPatch
) -> None:
    altered = frozen.fragment.model_copy(update={"quantities": (1, 5, 6)})

    def restore_altered(*_args: object) -> LogicalEnvironment:
        return LogicalEnvironment(altered)

    monkeypatch.setattr(LogicalBackend, "restore", restore_altered)
    with pytest.raises(RestoreMismatchError):
        evaluate_completion(frozen, "sum")


@pytest.mark.parametrize(("method", "reward"), [("sum", 1), ("count", 0)])
def test_real_inspect_solver_and_score_parity(
    tmp_path: Path, frozen: OpenStateTask, method: str, reward: int
) -> None:
    _sdk("inspect-ai", "0.3.167")
    assert method in ("sum", "count")
    report = asyncio.run(evaluate_inspect(frozen, method, log_dir=tmp_path / "native"))
    assert (
        report.inspect_only_reward
        == report.native_scaffold_reward
        == report.result.reward
        == reward
    )
    assert tuple(event.kind for event in report.events) == ("checkpoint_boundary", "model", "score")
    assert report.sample_id == frozen.sample_id and report.root_id == frozen.root_id
    assert report.sandbox == "none" and report.model_max_tokens == 16
    assert list((tmp_path / "native").rglob("*.eval"))


@pytest.mark.parametrize(("method", "reward"), [("sum", 1), ("count", 0)])
def test_real_verifiers_open_state_eval(frozen: OpenStateTask, method: str, reward: int) -> None:
    _sdk("verifiers", "0.1.4")
    assert method in ("sum", "count")
    taskset = OpenStateTaskset(tasks=(frozen,))
    report = asyncio.run(
        evaluate_verifiers(
            taskset, dataset=frozen.dataset, sample_id=frozen.sample_id, method=method
        )
    )
    assert (report.calls, report.native_reward, report.result.reward) == (1, reward, reward)
    assert report.split == frozen.split and report.root_id == frozen.root_id
    assert report.training_export is False
    with pytest.raises(CapabilityError, match="outside the evaluation partition"):
        asyncio.run(
            evaluate_verifiers(
                OpenStateTaskset(tasks=(frozen.model_copy(update={"split": "train"}),)),
                dataset=frozen.dataset,
                sample_id=frozen.sample_id,
                method=method,
            )
        )


def test_verifiers_rubric_error_cannot_become_a_zero_score(
    frozen: OpenStateTask, monkeypatch: pytest.MonkeyPatch
) -> None:
    _sdk("verifiers", "0.1.4")

    def fail(*_args: object) -> Never:
        raise EvaluationError("intentional fixture evaluator failure")

    monkeypatch.setattr("continuum.integrations.verifiers_adapter.evaluate_completion", fail)
    with pytest.raises(ArtifactIntegrityError, match="frozen terminal reward"):
        asyncio.run(
            evaluate_verifiers(
                OpenStateTaskset(tasks=(frozen,)),
                dataset=frozen.dataset,
                sample_id=frozen.sample_id,
                method="count",
            )
        )


def test_full_fixture(tmp_path: Path) -> None:
    _sdk("inspect-ai", "0.3.167")
    _sdk("verifiers", "0.1.4")
    output = tmp_path / "m6"
    report = run_fixture(output)
    assert report == decode(M6FixtureReport, (output / "report.json").read_bytes())
    assert report.inspect.result == report.verifiers.result
    assert report.taskset_id == identity(read_taskset(output / "open-state"))
