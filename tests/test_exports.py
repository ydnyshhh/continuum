import asyncio
import json
import shutil
from importlib.metadata import PackageNotFoundError, version

import pytest
from pydantic import ValidationError

from continuum.analysis.r0 import R0Protocol, run_r0
from continuum.backends.logical import LogicalBackend, LogicalEnvironment
from continuum.checkpoints import CheckpointStore
from continuum.comparison import ComparisonPlan
from continuum.config import RunConfig
from continuum.core.canonical import decode, digest, encode, identity, json_bytes
from continuum.core.errors import ArtifactIntegrityError, CapabilityError
from continuum.core.models import Identity
from continuum.events import Ledger
from continuum.exports import (
    EligibilityPolicy,
    export_r0,
    export_report_raw,
    export_validated_open_state,
    read_manifest,
    read_open_state,
    read_rows,
)
from continuum.exports import r0 as r0_export
from continuum.exports import storage as export_storage
from continuum.exports.__main__ import main
from continuum.exports.models import (
    CriticRecord,
    ExportSource,
    InterventionLabel,
    PreferenceRecord,
    RawRecord,
)
from continuum.fixture import ReportEvaluator, ScriptedPolicy
from continuum.integrations.verifiers_adapter import evaluate_verifiers
from continuum.run import run_demo
from continuum.validation import execute_validated_plan, plan_for_checkpoint
from continuum.validation.history import fixture_probe_plan, load_fixture_history


@pytest.fixture(scope="module")
def r0_source(tmp_path_factory):
    path = tmp_path_factory.mktemp("m15-r0") / "source"
    assert run_r0(path, R0Protocol(roots=4)).gate_passed
    return path


@pytest.fixture(scope="module")
def r0_bundle(r0_source, tmp_path_factory):
    path = tmp_path_factory.mktemp("m15-r0-export") / "bundle"
    manifest = export_r0(r0_source, path)
    return path, manifest


@pytest.fixture(scope="module")
def logical_source(tmp_path_factory):
    path = tmp_path_factory.mktemp("m15-logical") / "source"
    run_demo(path, RunConfig(backend="logical", max_actions=2))
    return path


def _execute(source, *, backend=None, anchored=True):
    store = CheckpointStore(source)
    history = load_fixture_history(source)
    comparison = decode(ComparisonPlan, store.read_named("plans", "comparison.json"))
    probe = (
        fixture_probe_plan(store, history)
        if anchored
        else plan_for_checkpoint(store, comparison.checkpoint_id)
    )
    return execute_validated_plan(
        store,
        comparison,
        probe,
        backend or LogicalBackend(),
        ScriptedPolicy(),
        ReportEvaluator(),
        Ledger(comparison.experiment_id),
    )


@pytest.fixture(scope="module")
def validated(logical_source):
    return _execute(logical_source)


@pytest.fixture(scope="module")
def open_bundle(logical_source, validated, tmp_path_factory):
    path = tmp_path_factory.mktemp("m15-open-state") / "bundle"
    manifest = export_validated_open_state(logical_source, identity(validated), path)
    return path, manifest


def test_r0_full_export_has_confirmation_values_provenance_and_root_split(r0_bundle, r0_source):
    path, manifest = r0_bundle
    manifest_id = identity(manifest)
    assert read_manifest(path, manifest_id) == manifest
    assert main(["verify", "--source", str(path), "--manifest-id", manifest_id]) == 0
    assert [data.records for data in manifest.datasets] == [4608, 3, 24]
    assert dict((item.reason, item.records) for item in manifest.rejected_preferences) == {
        "held_out_root": 4,
        "weak_effect": 9,
    }
    eval_root = manifest.source.roots[-1]
    assert eval_root.split == "eval"
    assert (path / "datasets" / "raw" / "0001.jsonl").is_file()
    receipts = {
        digest(json_bytes(row["report"])): row
        for row in map(json.loads, (r0_source / "confirmations.jsonl").read_bytes().splitlines())
    }
    derivations = {
        name: tuple(read_rows(path, name, expected_id=manifest_id))
        for name in ("raw", "preference", "critic")
    }
    for row in (*derivations["raw"], *derivations["preference"], *derivations["critic"]):
        assert row.lineage.root.split == "train" and row.lineage.root != eval_root
        assert row.lineage.source_id == identity(manifest.source)
        assert set(row.context.model_dump()) == {
            "objective",
            "stage",
            "remaining_actions",
            "decision_actions",
        }
        assert row.lineage.evaluator == manifest.source.evaluator
        assert row.lineage.policy == manifest.source.policy
    for pair in derivations["preference"]:
        assert isinstance(pair, PreferenceRecord)
        assert pair.chosen.action == "alternative" and pair.rejected.action == "original"
        assert pair.chosen.attribution == pair.rejected.attribution == "externally_intervened"
        assert pair.chosen.action_span_loss_mask == pair.rejected.action_span_loss_mask == 0
        assert pair.effect >= 0.10 and pair.interval.lower >= 0.05
        assert pair.n_complete_pairs == 64
        assert pair.confirmation_sample_id != pair.discovery_sample_id
        receipt = receipts[pair.confirmation_report_id]
        assert receipt["report"]["positive_effect"]
        assert receipt["report"]["confirmation_sample_id"] == pair.confirmation_sample_id
        assert receipt["selection"]["discovery_sample_id"] == pair.discovery_sample_id
    for critic in derivations["critic"]:
        assert isinstance(critic, CriticRecord)
        assert critic.value.valid_n == critic.value.planned_n == 64
        assert critic.value.interval is not None
        assert critic.value.mean is not None and 0 <= critic.value.mean <= 1
        assert critic.value.sample_variance is not None and 0 <= critic.value.sample_variance <= 1
        assert not hasattr(critic.context, "reward_after_progress")


def test_export_verification_computes_source_identity_once_per_dataset(r0_bundle, monkeypatch):
    path, manifest = r0_bundle
    assert len(manifest.datasets[0].shards) > 1
    source_identity_calls = 0

    def count_identity(record):
        nonlocal source_identity_calls
        if isinstance(record, ExportSource):
            source_identity_calls += 1
        return identity(record)

    monkeypatch.setattr(export_storage, "identity", count_identity)
    export_storage.verify_datasets(path, manifest)
    assert source_identity_calls == len(manifest.datasets)


@pytest.mark.parametrize(
    ("policy", "rejection"),
    [
        (EligibilityPolicy(minimum_effect=1.0), "weak_effect"),
        (EligibilityPolicy(minimum_interval_lower=1.0), "weak_interval"),
    ],
)
def test_r0_outside_effect_or_interval_gate_and_excludes_eval_from_selection(
    r0_source,
    r0_bundle,
    monkeypatch,
    tmp_path,
    policy,
    rejection,
):
    _, base_manifest = r0_bundle
    holdout_root = base_manifest.source.roots[-1].source_root_id
    audited = []
    simulate = r0_export.simulate

    def record(cut_bytes, design):
        assert design.root_id != holdout_root
        audited.append(design.cohort)
        return simulate(cut_bytes, design)

    monkeypatch.setattr(r0_export, "simulate", record)
    path = tmp_path / "filtered"
    manifest = export_r0(r0_source, path, eligibility=policy)
    assert len(audited) == 24 and set(audited) == {"discovery", "confirmation"}
    assert list(read_rows(path, "preference")) == []
    assert any(item.reason == rejection for item in manifest.rejected_preferences)
    assert manifest.datasets[0] == base_manifest.datasets[0]
    assert manifest.datasets[2] == base_manifest.datasets[2]


@pytest.mark.parametrize("file", ["cuts", "plans", "outcomes", "confirmations"])
def test_r0_forged_source_fails_before_publication(r0_source, tmp_path, file):
    source = tmp_path / "forged"
    shutil.copytree(r0_source, source)
    target = source / f"{file}.jsonl"
    lines = target.read_bytes().splitlines()
    item = json.loads(lines[0])
    match file:
        case "cuts":
            item["reward_after_progress"] = 31
        case "plans":
            item["protocol_id"] = digest(b"wrong protocol")
        case "outcomes":
            item["reward"] = 1 - item["reward"]
        case "confirmations":
            item["selection"]["confirmation_namespace"] = json.loads(
                (source / "plans.jsonl").read_bytes().splitlines()[0]
            )["sample_namespace"]
    lines[0] = json_bytes(item)
    target.write_bytes(b"\n".join(lines) + b"\n")
    output = tmp_path / "export"
    with pytest.raises(ArtifactIntegrityError):
        export_r0(source, output)
    assert not output.exists()


def _rewrite_preference(path, update):
    target = path / "datasets" / "preference" / "0000.jsonl"
    lines = target.read_bytes().splitlines()
    row = json.loads(lines[0])
    update(row)
    lines[0] = json_bytes(row)
    data = b"\n".join(lines) + b"\n"
    target.write_bytes(data)
    manifest_path = path / "manifest.json"
    manifest = json.loads(manifest_path.read_bytes())
    manifest["datasets"][1]["shards"][0].update(digest=digest(data), bytes=len(data))
    manifest_path.write_bytes(json_bytes(manifest))


@pytest.mark.parametrize(
    "field", ["evaluator", "policy", "heldout", "split_root_id", "hidden", "privileged", "mask"]
)
def test_derivative_rejects_unsafe_or_incompatible_rows_even_with_rehashed_shard(
    r0_bundle,
    tmp_path,
    field,
):
    original, manifest = r0_bundle
    path = tmp_path / "derived"
    shutil.copytree(original, path)

    def tamper(row):
        match field:
            case "evaluator" | "policy":
                row["lineage"][field]["version"] = 2
            case "heldout":
                row["lineage"]["root"] = manifest.source.roots[-1].model_dump(mode="json")
            case "split_root_id":
                row["lineage"]["root"]["split_root_id"] = digest(b"wrong split root")
            case "hidden":
                row["context"]["expected_reward"] = 1
            case "privileged":
                row["candidate_source"] = "known_good_fixture"
            case "mask":
                row["chosen"]["action_span_loss_mask"] = 1

    _rewrite_preference(path, tamper)
    with pytest.raises(ArtifactIntegrityError):
        list(read_rows(path, "preference"))
    with pytest.raises(ArtifactIntegrityError, match="identity"):
        read_manifest(path, expected_id=identity(manifest))


def test_split_roster_and_literal_mask_are_immutable(r0_bundle):
    _, manifest = r0_bundle
    data = manifest.source.model_dump(mode="json")
    data["roots"][-1]["split"] = "train"
    with pytest.raises(ValidationError, match="split roster"):
        type(manifest.source).model_validate_json(json_bytes(data))
    with pytest.raises(ValidationError):
        InterventionLabel.model_validate_json(
            b'{"action":"alternative","action_span_loss_mask":false}'
        )


def test_duplicate_derived_preference_is_rejected(r0_bundle, tmp_path):
    original, _ = r0_bundle
    path = tmp_path / "duplicate"
    shutil.copytree(original, path)
    lines = (path / "datasets" / "preference" / "0000.jsonl").read_bytes().splitlines()
    _rewrite_preference(path, lambda row: row.update(json.loads(lines[1])))
    with pytest.raises(ArtifactIntegrityError, match="duplicate dataset record lineage"):
        list(read_rows(path, "preference"))


def test_report_raw_allows_privileged_diagnostics_only(logical_source, validated, tmp_path):
    output = tmp_path / "raw"
    manifest = export_report_raw(logical_source, identity(validated), output)
    rows = list(read_rows(output, "raw"))
    assert len(rows) == 8 and all(isinstance(row, RawRecord) for row in rows)
    assert [row.reward for row in rows] == [0, 0, 1, 1, 0, 0, 0, 0]
    assert [row.attribution for row in rows] == ["externally_intervened"] * 4 + [
        "policy_selected",
        "policy_selected",
        "externally_intervened",
        "externally_intervened",
    ]
    assert rows[2].candidate_source == "known_good_fixture"
    assert all(row.probe_id is not None and row.lineage.root.split == "eval" for row in rows)
    assert all(row.uncertainty.interval is None for row in rows)
    assert [part.format for part in manifest.datasets] == ["raw"]
    with pytest.raises(CapabilityError, match="no preference"):
        list(read_rows(output, "preference"))
    with pytest.raises(ArtifactIntegrityError):
        export_r0(logical_source, tmp_path / "preference")
    assert not (tmp_path / "preference").exists()


def test_failed_restore_is_diagnostic_and_excluded_from_open_state(logical_source, tmp_path):
    class BrokenEnvironment(LogicalEnvironment):
        def apply(self, action):
            return "Rejected transition"

    class BrokenBackend(LogicalBackend):
        def restore(self, fragment):
            return BrokenEnvironment(fragment)

    failed = _execute(logical_source, backend=BrokenBackend())
    output = tmp_path / "raw"
    export_report_raw(logical_source, identity(failed), output)
    rows = list(read_rows(output, "raw"))
    assert len(rows) == 8
    for row in rows:
        assert row.invalid_reason == "restore_failed" and row.reward is None
        assert row.attribution == "not_committed" and row.probe_id is not None
        assert row.uncertainty.valid_n == 0 and row.uncertainty.mean is None
    with pytest.raises(CapabilityError, match="fully valid"):
        export_validated_open_state(logical_source, identity(failed), tmp_path / "evaluation")
    assert not (tmp_path / "evaluation").exists()


def test_unanchored_validation_cannot_export(logical_source, tmp_path):
    execution = _execute(logical_source, anchored=False)
    assert all(row.outcome.reward is not None for row in execution.outcomes)
    with pytest.raises(ArtifactIntegrityError, match="original cut and fixture protocol"):
        export_validated_open_state(logical_source, identity(execution), tmp_path / "evaluation")


def test_open_state_rejects_other_remaining_budgets(tmp_path):
    source = tmp_path / "source"
    run_demo(source, RunConfig(backend="logical", max_actions=3))
    validated = _execute(source)
    output = tmp_path / "evaluation"
    with pytest.raises(CapabilityError, match="exactly one remaining action"):
        export_validated_open_state(source, identity(validated), output)
    assert not output.exists()


@pytest.mark.parametrize("attribute", ["evaluator", "config_digest"])
def test_mismatched_runtime_protocol_cannot_export(logical_source, validated, tmp_path, attribute):
    store = CheckpointStore(logical_source)
    comparison = store.get(ComparisonPlan, validated.comparison_plan)
    value = (
        Identity(name="different-evaluator", version=1)
        if attribute == "evaluator"
        else digest(b"other config")
    )
    bad_plan = store.put(comparison.model_copy(update={attribute: value}))
    invalid = validated.model_copy(
        update={
            "comparison_plan_id": bad_plan.digest,
            "comparison_plan": bad_plan,
        }
    )
    store.write_named(
        "validations", identity(invalid).split(":")[1], "manifest.json", data=encode(invalid)
    )
    with pytest.raises(ArtifactIntegrityError, match="does not bind"):
        export_report_raw(logical_source, identity(invalid), tmp_path / "export")


def test_open_state_preserves_held_out_prefix_and_refuses_a_training_consumer(
    open_bundle,
    logical_source,
    validated,
    tmp_path,
):
    path, manifest = open_bundle
    tasks = read_open_state(path, expected_id=identity(manifest))
    assert tasks.partition("train") == ()
    (task,) = tasks.partition("eval")
    assert task.root_id == manifest.source.roots[0].source_root_id
    assert task.checkpoint_id == validated.outcomes[0].outcome.checkpoint_id
    assert task.view.budget.remaining_actions == 1
    assert [receipt.origin for receipt in task.view.transcript.receipts] == ["policy_selected"]
    assert all("total_units,12" not in turn.text for turn in task.visible_prompt)
    with pytest.raises(CapabilityError, match="mask"):
        export_validated_open_state(
            logical_source, identity(validated), tmp_path / "training", training=True
        )
    assert not (tmp_path / "training").exists()


def test_open_state_tampered_partition_and_trusted_manifest_are_rejected(open_bundle, tmp_path):
    source, manifest = open_bundle
    path = tmp_path / "tampered"
    shutil.copytree(source, path)
    inventory_path = path / "open-state" / "manifest.json"
    inventory = json.loads(inventory_path.read_bytes())
    inventory["train"], inventory["eval"] = inventory["eval"], inventory["train"]
    inventory_path.write_bytes(json_bytes(inventory))
    with pytest.raises(ArtifactIntegrityError):
        read_open_state(path, expected_id=identity(manifest))


@pytest.mark.parametrize(("method", "reward"), [("count", 0), ("sum", 1)])
def test_pinned_verifiers_samples_a_fresh_action_from_exported_open_state(
    open_bundle, method, reward
):
    try:
        version("verifiers")
    except PackageNotFoundError:
        pytest.skip("install the pinned Verifiers extra to run the SDK conformance case")
    path, manifest = open_bundle
    tasks = read_open_state(path, expected_id=identity(manifest))
    (task,) = tasks.partition("eval")
    report = asyncio.run(
        evaluate_verifiers(tasks, dataset=task.dataset, sample_id=task.sample_id, method=method)
    )
    assert report.sdk_version == "0.1.4" and report.calls == 1
    assert report.checkpoint_id == task.checkpoint_id and report.root_id == task.root_id
    assert report.result.reward == report.native_reward == reward
    assert report.training_export is False
    assert report.result.terminal.transcript.receipts[-1].origin == "policy_selected"
    assert report.result.terminal.transcript.receipts[-1].action.method == method
