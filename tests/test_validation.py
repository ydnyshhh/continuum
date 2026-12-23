import json
import shutil

import pytest

from continuum.backends.logical import LogicalBackend, LogicalEnvironment
from continuum.backends.workspace import WorkspaceBackend
from continuum.checkpoints import CheckpointStore, EnvironmentSnapshot
from continuum.comparison import ComparisonPlan
from continuum.config import RunConfig
from continuum.core.canonical import decode, digest, encode, identity
from continuum.core.errors import (
    ArtifactIntegrityError,
    CapabilityError,
    ExecutionError,
    RestoreMismatchError,
)
from continuum.core.models import Action
from continuum.events import Ledger
from continuum.fixture import ReportEvaluator, ScriptedPolicy
from continuum.run import run_demo
from continuum.validation import (
    ProbeEvidence,
    ProbePlan,
    execute_validated_plan,
    probe_restore,
    read_validated_execution,
    replay_logical,
)
from continuum.validation.__main__ import main
from continuum.validation.history import fixture_probe_plan, load_fixture_history
from continuum.validation.pilot import R2Protocol, run_r2


@pytest.fixture(scope="module")
def logical_run(tmp_path_factory):
    root = tmp_path_factory.mktemp("m9-logical") / "source"
    run_demo(root, RunConfig(backend="logical"))
    return root


@pytest.fixture(scope="module")
def workspace_run(tmp_path_factory):
    root = tmp_path_factory.mktemp("m9-workspace") / "source"
    run_demo(root, RunConfig(backend="workspace"))
    return root


def _inputs(root):
    store = CheckpointStore(root)
    history = load_fixture_history(root)
    comparison = decode(ComparisonPlan, store.read_named("plans", "comparison.json"))
    return store, history, comparison, fixture_probe_plan(store, history)


class _ObservedEnvironment:
    def __init__(self, environment, index, recorder):
        self.environment = environment
        self.index = index
        self.recorder = recorder

    def apply(self, action):
        self.recorder.actions.append((self.index, action))
        if self.recorder.fail_action:
            raise ExecutionError("injected action failure")
        if self.recorder.drift:
            action = Action(kind="write_report", method="sum")
        return self.environment.apply(action)

    def snapshot(self):
        return self.environment.snapshot()

    def close(self):
        self.recorder.closed.append(self.index)
        self.environment.close()


class _RecordedBackend:
    def __init__(self, backend, *, drift=False, fail_action=False):
        self.backend = backend
        self.capabilities = backend.capabilities
        self.actions = []
        self.closed = []
        self.materializations = 0
        self.drift = drift
        self.fail_action = fail_action

    def prepare(self):
        return self.backend.prepare()

    def restore(self, fragment):
        self.materializations += 1
        return _ObservedEnvironment(self.backend.restore(fragment), self.materializations, self)


@pytest.mark.parametrize("kind", ["logical", "workspace"])
def test_validated_comparison_persists_evidence_and_probes_isolated_clones(kind, request, tmp_path):
    root = request.getfixturevalue(f"{kind}_run")
    store, history, comparison, plan = _inputs(root)
    backend = _RecordedBackend(
        LogicalBackend() if kind == "logical" else WorkspaceBackend(tmp_path)
    )
    manifest_bytes = store.path_for_checkpoint(comparison.checkpoint_id).read_bytes()
    before = store.get(EnvironmentSnapshot, history.manifest.environment)
    result = execute_validated_plan(
        store,
        comparison,
        plan,
        backend,
        ScriptedPolicy(),
        ReportEvaluator(),
        Ledger(comparison.experiment_id),
    )
    assert [row.outcome.reward for row in result.outcomes] == [0, 0, 1, 1, 0, 0, 0, 0]
    assert read_validated_execution(store, identity(result)) == result
    assert backend.materializations == 24
    assert backend.closed == list(range(1, 25))
    probe_indices = {index for index in range(1, 25, 3)}
    assert [action for index, action in backend.actions if index in probe_indices] == [
        Action(kind="write_report", method="count")
    ] * 8
    assert not {index for index, _ in backend.actions} & set(range(2, 25, 3))
    assert store.get(EnvironmentSnapshot, history.manifest.environment) == before
    assert store.path_for_checkpoint(comparison.checkpoint_id).read_bytes() == manifest_bytes
    for row in result.outcomes:
        evidence = store.get(ProbeEvidence, row.evidence)
        assert evidence.attempt_id == row.outcome.attempt_id
        assert evidence.passed and evidence.first_failure is None
        assert evidence.probe_actions_started == 1
        assert [check.layer for check in evidence.checks] == [
            "integrity",
            "environment",
            "agent_context",
            "budget",
            "transition",
        ]
        assert all(check.expected == check.observed for check in evidence.checks)


def test_same_observation_with_wrong_transition_prevents_all_scoring(logical_run):
    store, _, comparison, plan = _inputs(logical_run)
    backend = _RecordedBackend(LogicalBackend(), drift=True)

    class NeverEvaluator(ReportEvaluator):
        def evaluate(self, terminal):
            pytest.fail("an unverified attempt must not be scored")

    class NeverPolicy(ScriptedPolicy):
        def propose(self, view):
            pytest.fail("an unverified attempt must not run a policy")

    result = execute_validated_plan(
        store,
        comparison,
        plan,
        backend,
        NeverPolicy(),
        NeverEvaluator(),
        Ledger(comparison.experiment_id),
    )
    assert backend.materializations == 8
    assert backend.closed == list(range(1, 9))
    assert len(backend.actions) == 8
    assert read_validated_execution(store, identity(result)) == result
    for row in result.outcomes:
        assert row.outcome.invalid_reason == "restore_failed"
        assert row.outcome.reward is None
        assert row.outcome.charged_actions == 0
        evidence = store.get(ProbeEvidence, row.evidence)
        assert not evidence.passed and evidence.first_failure == "transition"
        assert evidence.transition_observed.observation == plan.transition.observation
        assert evidence.transition_observed.environment_after != plan.transition.environment_after


@pytest.mark.parametrize(
    ("field", "layer"),
    [("environment", "environment"), ("transcript", "agent_context"), ("budget", "budget")],
)
def test_independent_cut_anchor_mismatch_stops_before_materialization(logical_run, field, layer):
    store, _, _, original = _inputs(logical_run)
    plan = ProbePlan.model_validate({**original.model_dump(), field: digest(b"golden negative")})
    backend = _RecordedBackend(LogicalBackend())
    evidence = probe_restore(store, plan, backend, ScriptedPolicy())
    assert evidence.first_failure == layer
    assert not evidence.passed
    assert backend.materializations == 0


def test_unsupported_requirements_and_policy_fail_before_materialization(logical_run):
    store, _, _, plan = _inputs(logical_run)
    backend = _RecordedBackend(LogicalBackend())
    unsupported = ProbePlan.model_validate(
        {
            **plan.model_dump(),
            "required": (*plan.required, "process_memory"),
        }
    )
    with pytest.raises(CapabilityError):
        probe_restore(store, unsupported, backend, ScriptedPolicy())

    class ExternalPolicy(ScriptedPolicy):
        supports_checkpoint = False

    with pytest.raises(CapabilityError):
        probe_restore(store, plan, backend, ExternalPolicy())
    assert backend.materializations == 0


def test_anchored_probe_reports_clone_restore_failure_before_action(logical_run):
    store, _, _, plan = _inputs(logical_run)
    assert plan.transition is not None

    class BrokenRestore(LogicalBackend):
        def restore(self, fragment):
            raise RestoreMismatchError("injected clone restore failure")

    backend = _RecordedBackend(BrokenRestore())
    evidence = probe_restore(store, plan, backend, ScriptedPolicy())

    assert not evidence.passed
    assert evidence.first_failure == "environment"
    assert evidence.failure == "restore"
    assert evidence.probe_actions_started == 0
    assert evidence.transition_observed is None
    assert backend.materializations == 1
    assert backend.actions == []


def test_probe_execution_failure_disposes_clone(logical_run):
    store, _, _, plan = _inputs(logical_run)
    backend = _RecordedBackend(LogicalBackend(), fail_action=True)
    evidence = probe_restore(store, plan, backend, ScriptedPolicy())
    assert evidence.first_failure == "transition" and not evidence.passed
    assert evidence.probe_actions_started == 1
    assert backend.materializations == 1
    assert backend.closed == [1]


def test_corrupt_checkpoint_stops_before_probe_effects(logical_run, tmp_path):
    copied = tmp_path / "copy"
    shutil.copytree(logical_run, copied)
    store, history, _, plan = _inputs(copied)
    digest_leaf = history.manifest.transcript.digest.removeprefix("sha256:")
    blob = copied / "artifacts" / "sha256" / digest_leaf[:2] / digest_leaf
    blob.write_bytes(b"damaged agenda")
    backend = _RecordedBackend(LogicalBackend())
    evidence = probe_restore(store, plan, backend, ScriptedPolicy())
    assert evidence.first_failure == "integrity"
    assert not evidence.passed
    assert backend.materializations == 0


def test_published_validation_rechecks_referenced_evidence(logical_run, tmp_path):
    copied = tmp_path / "copy"
    shutil.copytree(logical_run, copied)
    store, _, comparison, plan = _inputs(copied)
    result = execute_validated_plan(
        store,
        comparison,
        plan,
        LogicalBackend(),
        ScriptedPolicy(),
        ReportEvaluator(),
        Ledger(comparison.experiment_id),
    )
    evidence = result.outcomes[0].evidence.digest.removeprefix("sha256:")
    (copied / "artifacts" / "sha256" / evidence[:2] / evidence).unlink()
    with pytest.raises(ArtifactIntegrityError):
        read_validated_execution(store, identity(result))


def test_history_replay_uses_only_recorded_logical_requests(logical_run, monkeypatch):
    def unexpected(*args, **kwargs):
        pytest.fail("historical replay must not invoke the original policy or evaluator")

    monkeypatch.setattr(ScriptedPolicy, "propose", unexpected)
    monkeypatch.setattr(ReportEvaluator, "evaluate", unexpected)
    report = replay_logical(logical_run)
    assert report.verified and report.matched_actions == 2
    assert report.first_divergence is None


def test_replay_rejects_a_divergent_request_before_its_effect(logical_run, monkeypatch):
    original = LogicalEnvironment.apply
    calls = []

    def record(environment, action):
        calls.append(action)
        return original(environment, action)

    monkeypatch.setattr(LogicalEnvironment, "apply", record)
    first = Action(kind="write_report", method="count")
    different = Action(kind="noop")
    report = replay_logical(logical_run, requests=(first, different))
    assert not report.verified and report.matched_actions == 1
    assert report.first_divergence.layer == "request"
    assert report.first_divergence.sequence == 5
    assert report.first_divergence.expected == identity(Action(kind="submit"))
    assert report.first_divergence.observed == identity(different)
    assert calls == [first]


@pytest.mark.parametrize(("mode", "sequence"), [("observation", 4), ("terminal", 6)])
def test_replay_reports_first_observable_drift(logical_run, monkeypatch, mode, sequence):
    original = LogicalEnvironment.apply
    calls = []

    def drift(environment, action):
        calls.append(action.kind)
        if action.kind == "write_report":
            if mode == "observation":
                original(environment, action)
                return "Incorrect receipt"
            return original(environment, Action(kind="write_report", method="sum"))
        return original(environment, action)

    monkeypatch.setattr(LogicalEnvironment, "apply", drift)
    report = replay_logical(logical_run)
    assert not report.verified
    assert report.first_divergence.layer == mode and report.first_divergence.sequence == sequence
    assert report.first_divergence.expected != report.first_divergence.observed
    assert calls == (["write_report"] if mode == "observation" else ["write_report", "submit"])


def test_replay_rejects_unregistered_workspace_and_damaged_ledger(
    logical_run, workspace_run, tmp_path, monkeypatch
):
    def forbidden(*args, **kwargs):
        pytest.fail("invalid history must be rejected before backend materialization")

    monkeypatch.setattr(LogicalBackend, "restore", forbidden)
    with pytest.raises(CapabilityError):
        replay_logical(workspace_run)
    copied = tmp_path / "copy"
    shutil.copytree(logical_run, copied)
    event_file = copied / "events.jsonl"
    event_file.write_bytes(event_file.read_bytes() + b"wrong ordered event\n")
    with pytest.raises(ArtifactIntegrityError):
        replay_logical(copied)


def test_cli_raw_artifacts_and_r2_pilot(logical_run, tmp_path, capsys):
    output = tmp_path / "probe"
    assert main(["probe", "--run", str(logical_run), "--output", str(output)]) == 0
    assert json.loads(capsys.readouterr().out) == json.loads((output / "report.json").read_bytes())
    assert main(["replay", "--run", str(logical_run), "--output", str(tmp_path / "replay")]) == 0
    assert json.loads(capsys.readouterr().out)["verified"]
    pilot = tmp_path / "r2"
    result = run_r2(pilot, R2Protocol(trials=2, control_repeats=1))
    assert result.gate_passed and result.provider_calls == 0
    assert [item.positive_trials for item in result.pilots] == [2, 2]
    assert [item.negative_trials for item in result.pilots] == [6, 6]
    assert len((pilot / "trials.jsonl").read_bytes().splitlines()) == 4
    assert len((pilot / "negative-controls.jsonl").read_bytes().splitlines()) == 12
    assert (pilot / "report.json").read_bytes() == encode(result)
