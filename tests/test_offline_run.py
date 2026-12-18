import ctypes
import errno
import json
import sys
from concurrent.futures import ThreadPoolExecutor
from types import SimpleNamespace

import pytest

import continuum.artifacts as artifacts
import continuum.comparison as comparison
from continuum.checkpoints import CheckpointStore, EnvironmentSnapshot
from continuum.cli import main
from continuum.comparison import ComparisonPlan, Outcome
from continuum.config import RunConfig
from continuum.core.canonical import decode, identity
from continuum.core.errors import (
    ArtifactIntegrityError,
    CapabilityError,
    ConfigError,
    EvaluationError,
)
from continuum.core.models import Budget, Decision, FrozenTerminalState, Transcript
from continuum.run import Experiment, HistoricalResult, run_demo, verify_run


def _outcomes(run):
    return tuple(
        decode(Outcome, line) for line in (run / "outcomes.jsonl").read_bytes().splitlines()
    )


@pytest.mark.parametrize("backend", ["logical", "workspace"])
def test_golden_run_binds_artifacts_and_treatment_provenance(tmp_path, backend):
    root = tmp_path / "run"
    report = run_demo(root, RunConfig(backend=backend))
    assert report == verify_run(root, report.experiment_id)
    assert report.historical_original_score == 0
    assert report.original_continuation_mean == 0
    assert report.tested_regret == 1
    assert report.n_valid == 8
    assert report.n_invalid == 0
    assert [(arm.name, arm.mean_reward, arm.delta_from_original) for arm in report.arms] == [
        ("original", 0, 0),
        ("sum", 1, 1),
        ("open", 0, 0),
        ("noop", 0, 0),
    ]
    expected_paths = {
        "experiment.json",
        "resolved_config.json",
        "events.jsonl",
        "checkpoints",
        "plans",
        "outcomes.jsonl",
        "report.json",
        "artifacts",
    }
    if backend == "workspace":
        expected_paths.update({"cas", "objects"})
    assert {item.name for item in root.iterdir()} == expected_paths

    store = CheckpointStore(root)
    experiment = decode(Experiment, (root / "experiment.json").read_bytes())
    manifest = store.read_checkpoint(report.checkpoint_id)
    if backend == "workspace":
        assert manifest.environment.schema_name == "WorkspaceManifest"
    assert store.get(Budget, manifest.budget).remaining_actions == 2
    prefix = store.get(Transcript, manifest.transcript)
    assert len(prefix.receipts) == 1
    assert prefix.receipts[0].observation == "Order quantities: 2, 3, 7"
    proposed = store.get(Decision, manifest.decision)
    assert proposed.action.method == "count"
    assert proposed.action not in [receipt.action for receipt in prefix.receipts]
    assert "total_units,12" not in json.dumps(prefix.model_dump(mode="json"))

    historical = store.get(HistoricalResult, experiment.historical)
    observed = store.get(FrozenTerminalState, historical.terminal)
    outcomes = _outcomes(root)
    assert len({outcome.rollout_id for outcome in outcomes}) == 8
    assert len({outcome.attempt_id for outcome in outcomes}) == 8
    origins = {
        "original": "forced_original",
        "sum": "forced_alternative",
        "open": "policy_selected",
        "noop": "forced_noop",
    }
    before = store.get(EnvironmentSnapshot, manifest.environment).fragment
    for outcome in outcomes:
        assert outcome.checkpoint_id == experiment.checkpoint_id
        assert outcome.charged_actions == 2
        assert outcome.receipts[0].origin == origins[outcome.arm]
        assert outcome.receipts[1].action.kind == "submit"
        terminal = store.get(FrozenTerminalState, outcome.terminal)
        if backend == "workspace":
            assert outcome.terminal.schema_name == "WorkspaceTerminal"
        assert terminal.budget.remaining_actions == 0
        assert terminal.transcript.receipts == prefix.receipts + outcome.receipts
        if outcome.arm == "noop":
            assert terminal.environment == before
        elif outcome.arm in ("original", "open"):
            assert terminal.environment == observed.environment
        else:
            assert terminal.environment != observed.environment
    plan = decode(ComparisonPlan, (root / "plans" / "comparison.json").read_bytes())
    assert identity(plan) == report.plan_id
    assert observed.transcript.receipts[1].origin == "policy_selected"


@pytest.mark.parametrize(
    "filename", ["events.jsonl", "outcomes.jsonl", "report.json", "resolved_config.json"]
)
def test_compare_refuses_any_hash_mismatch(tmp_path, filename):
    root = tmp_path / "run"
    report = run_demo(root, RunConfig(backend="logical"))
    target = root / filename
    target.write_bytes(target.read_bytes() + b"\n")
    with pytest.raises(ArtifactIntegrityError, match="digest mismatch"):
        verify_run(root, report.experiment_id)


def test_evaluator_failure_is_retained_without_score(tmp_path, monkeypatch, capsys):
    real_score = comparison.score

    def fail_alternative(evaluator, terminal):
        if terminal.transcript.receipts[1].origin == "forced_alternative":
            raise EvaluationError("injected evaluator failure")
        return real_score(evaluator, terminal)

    monkeypatch.setattr(comparison, "score", fail_alternative)
    root = tmp_path / "run"
    report = run_demo(root, RunConfig(backend="logical"))
    assert report.n_invalid == 2
    assert report.n_valid == 6
    assert report.tested_regret is None
    assert report.arms[1].mean_reward is None
    for outcome in _outcomes(root)[2:4]:
        assert outcome.invalid_reason == "evaluation_failed"
        assert outcome.reward is None
        assert outcome.terminal is not None
    assert main(["compare", "--experiment", report.experiment_id, "--run", str(root)]) == 3
    assert json.loads(capsys.readouterr().out)["n_invalid"] == 2


def test_failed_publication_discards_stage_and_never_overwrites(tmp_path, monkeypatch):
    real_write = CheckpointStore.write_named

    def fail_commit(self, *relative, data):
        if relative == ("experiment.json",):
            raise OSError("injected storage failure")
        return real_write(self, *relative, data=data)

    root = tmp_path / "run"
    monkeypatch.setattr(CheckpointStore, "write_named", fail_commit)
    with pytest.raises(OSError, match="injected storage failure"):
        run_demo(root, RunConfig(backend="workspace"))
    assert list(tmp_path.iterdir()) == []
    root.mkdir()
    marker = root / "keep"
    marker.write_bytes(b"unchanged")
    with pytest.raises(ConfigError, match="output already exists"):
        run_demo(root, RunConfig())
    assert marker.read_bytes() == b"unchanged"


def test_concurrent_publish_preserves_the_winner(tmp_path):
    root = tmp_path / "run"

    def publish():
        try:
            return run_demo(root, RunConfig(backend="logical"))
        except (ConfigError, FileExistsError):
            return None

    with ThreadPoolExecutor(max_workers=2) as pool:
        results = tuple(pool.map(lambda _: publish(), range(2)))
    completed = [result for result in results if result is not None]
    assert len(completed) == 1
    assert verify_run(root, completed[0].experiment_id) == completed[0]
    assert list(tmp_path.iterdir()) == [root]


def test_publication_preserves_empty_destination_created_at_the_move(tmp_path, monkeypatch):
    root = tmp_path / "run"
    relocate = artifacts._rename_directory_no_replace

    def race(stage, output):
        root.mkdir()
        relocate(stage, output)

    monkeypatch.setattr(artifacts, "_rename_directory_no_replace", race)
    with pytest.raises(ConfigError):
        with artifacts.staged_output(root) as stage:
            (stage / "result").write_bytes(b"staged result")

    assert root.is_dir()
    assert list(root.iterdir()) == []
    assert list(tmp_path.iterdir()) == [root]


@pytest.mark.skipif(sys.platform != "linux", reason="Linux publication support")
def test_linux_publication_fails_closed_when_the_filesystem_lacks_no_replace(tmp_path, monkeypatch):
    root = tmp_path / "run"

    def unsupported(*args):
        ctypes.set_errno(errno.EOPNOTSUPP)
        return -1

    monkeypatch.setattr(
        ctypes, "CDLL", lambda *args, **kwargs: SimpleNamespace(renameat2=unsupported)
    )
    with pytest.raises(CapabilityError):
        with artifacts.staged_output(root) as stage:
            (stage / "result").write_bytes(b"staged result")

    assert list(tmp_path.iterdir()) == []


def test_shortened_budget_is_preserved_in_every_arm(tmp_path):
    root = tmp_path / "limited"
    report = run_demo(root, RunConfig(backend="logical", max_actions=2))
    assert report.n_valid == 8
    store = CheckpointStore(root)
    for outcome in _outcomes(root):
        assert outcome.charged_actions == 1
        terminal = store.get(FrozenTerminalState, outcome.terminal)
        assert terminal.reason == "budget_exhausted"
        assert terminal.budget.remaining_actions == 0
