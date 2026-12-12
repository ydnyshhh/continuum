"""Read pre-M18 artifacts through the v1 audit, restore and export entry points."""

import json
from hashlib import sha256
from pathlib import Path
from shutil import copytree

import pytest

from continuum.artifacts import digest_leaf
from continuum.backends.logical import LogicalBackend
from continuum.backends.workspace import WorkspaceBackend
from continuum.cas import WorkspaceManifest
from continuum.checkpoints import CheckpointStore, restore
from continuum.comparison import ComparisonPlan, Outcome
from continuum.core.canonical import decode, digest, encode, identity, json_bytes
from continuum.core.errors import ArtifactIntegrityError, SchemaVersionError
from continuum.exports import read_manifest, read_open_state, read_rows, verify_datasets
from continuum.exports.models import RawRecord
from continuum.fixture import ScriptedPolicy
from continuum.run import Experiment, verify_run
from continuum.validation import read_validated_execution

_CORPUS = Path(__file__).parent / "fixtures" / "v1_corpus"
_DATA = _CORPUS / "data"
_WORKSPACE_ID = "exp_9b8b5bfb14324521b1951be461c25c39"
_LOGICAL_ID = "exp_c839a44169244b4784e29c8a6eec26e9"
_VALIDATION_ID = "sha256:b02bc3af181308462d48830cda57e020dbdf33407e6008b10ef31a2b63a7bfe8"
_RAW_EXPORT_ID = "sha256:099d9f86a05018b41c5f51fc9a00b00d58821269da4d30cb65113ee7951e63a1"
_OPEN_STATE_EXPORT_ID = "sha256:42ddd91f9614527179b8eb61cc851eb33d8006bee48fcec38adc0ab51bfbd4ab"
_SOURCE_BLOB = "b1760f585c72e7ac08026eaaca6bc1dfc8b3e0048eb5ceb0d3018df99f7329b8"


@pytest.fixture
def logical_run(tmp_path):
    return copytree(_DATA / "logical-run", tmp_path / "logical-run")


@pytest.fixture
def workspace_run(tmp_path):
    return copytree(_DATA / "workspace-run", tmp_path / "workspace-run")


def test_historical_v1_corpus_inventory():
    inventory = (_CORPUS / "inventory.sha256").read_bytes()
    assert sha256(inventory).hexdigest() == (
        "e174413edbbb9cc74b53c6f5361330dcdfbabe395fe0592fb532dc8a55eeba62"
    )
    actual = sorted(
        path.relative_to(_DATA).as_posix() for path in _DATA.rglob("*") if path.is_file()
    )
    expected = [line.split("  ", 1) for line in inventory.decode("ascii").splitlines()]
    assert len(actual) == 59
    assert actual == [relative for _, relative in expected]
    for expected_hash, relative in expected:
        assert sha256((_DATA / relative).read_bytes()).hexdigest() == expected_hash, relative


@pytest.mark.parametrize(
    ("backend_name", "experiment_id", "checkpoint_id", "plan_id"),
    [
        (
            "logical",
            _LOGICAL_ID,
            "sha256:cf6539d983d4e2454a952cd2ce5e3328edf641ffe8dffa58066b6202a40d8227",
            "sha256:4709a45ed6d6fee4acdad30e513810029d55b3ce8e04ef5c9430cd3a4ea8098d",
        ),
        (
            "workspace",
            _WORKSPACE_ID,
            "sha256:7563189d0af94b80b00b6d2ad2a17e7360adff062cd8d2a15520676489225fe4",
            "sha256:135002ed2c9cc5f0f137ee607e24e5ee965f48cef54b28a04d8d918666c136ff",
        ),
    ],
    ids=("logical", "workspace"),
)
def test_historical_v1_run_audit_and_restore(
    tmp_path, backend_name, experiment_id, checkpoint_id, plan_id
):
    root = copytree(_DATA / f"{backend_name}-run", tmp_path / f"{backend_name}-run")
    report = verify_run(root, experiment_id)
    assert (report.checkpoint_id, report.plan_id) == (checkpoint_id, plan_id)
    assert (report.historical_original_score, report.tested_regret) == (0, 1.0)
    assert (report.n_valid, report.n_invalid) == (8, 0)

    store = CheckpointStore(root)
    checkpoint = store.read_checkpoint(checkpoint_id)
    plan = decode(ComparisonPlan, store.read_named("plans", "comparison.json"))
    assert identity(checkpoint) == plan.checkpoint_id == checkpoint_id
    assert identity(plan) == plan_id
    outcomes = tuple(
        decode(Outcome, line) for line in store.read_named("outcomes.jsonl").splitlines()
    )
    assert len({row.attempt_id for row in outcomes}) == 8
    assert {row.plan_id for row in outcomes} == {plan_id}
    assert [(row.arm, row.reward) for row in outcomes] == [
        ("original", 0),
        ("original", 0),
        ("sum", 1),
        ("sum", 1),
        ("open", 0),
        ("open", 0),
        ("noop", 0),
        ("noop", 0),
    ]

    if backend_name == "workspace":
        scratch = tmp_path / "scratch"
        scratch.mkdir()
        backend = WorkspaceBackend(scratch)
    else:
        backend = LogicalBackend()
    with restore(store, checkpoint_id, backend, ScriptedPolicy()) as branch:
        assert branch.evidence.environment_digest == checkpoint.environment.digest
        assert branch.evidence.transcript_digest == checkpoint.transcript.digest
        assert branch.evidence.budget_digest == checkpoint.budget.digest


def test_historical_v1_cas_graph(workspace_run):
    store = CheckpointStore(workspace_run)
    experiment = decode(Experiment, store.read_named("experiment.json"))
    checkpoint = store.read_checkpoint(experiment.checkpoint_id)
    leaf = digest_leaf(checkpoint.environment.digest)
    manifest_path = workspace_run / "cas" / "manifests" / "sha256" / leaf[:2] / leaf
    manifest = decode(WorkspaceManifest, manifest_path.read_bytes())
    assert manifest.format == "file-cas-v1"
    assert identity(manifest) == checkpoint.environment.digest
    (entry,) = manifest.entries
    assert entry.path == "orders.csv"
    assert entry.blob is not None
    assert entry.blob.digest == f"sha256:{_SOURCE_BLOB}"
    assert store.cas.get_blob(entry.blob) == b"quantity\n2\n3\n7\n"

    collection = store.cas.collect(grace_seconds=0)
    assert collection.dry_run
    assert f"checkpoint_{digest_leaf(experiment.checkpoint_id)}" in collection.root_names
    assert sum(name.startswith("terminal_") for name in collection.root_names) == 4
    assert (collection.indexed_candidates, collection.orphan_candidates) == (0, 0)


def test_historical_v1_exports_link_to_retained_validation(logical_run):
    store = CheckpointStore(logical_run)
    experiment = decode(Experiment, store.read_named("experiment.json"))
    validated = read_validated_execution(store, _VALIDATION_ID)
    expected_outcomes = {identity(item.outcome) for item in validated.outcomes}

    raw_root = _DATA / "raw-export"
    manifest = read_manifest(raw_root, _RAW_EXPORT_ID)
    verify_datasets(raw_root, manifest)
    assert manifest.source.experiment_id == identity(experiment)
    source_digests = {item.role: item.digest for item in manifest.source.digests}
    assert source_digests["validation"] == _VALIDATION_ID
    rows = tuple(read_rows(raw_root, "raw", expected_id=_RAW_EXPORT_ID))
    assert len(rows) == 8
    assert all(isinstance(row, RawRecord) for row in rows)
    assert {row.outcome_id for row in rows} == expected_outcomes
    assert {row.lineage.checkpoint_id for row in rows} == {experiment.checkpoint_id}
    assert {row.lineage.root.split for row in rows} == {"eval"}

    open_root = _DATA / "open-state-export"
    assert read_manifest(open_root, _OPEN_STATE_EXPORT_ID).source == manifest.source
    taskset = read_open_state(open_root, expected_id=_OPEN_STATE_EXPORT_ID)
    assert identity(taskset) == (
        "sha256:97d2c968dc21eece04c0497f45e5d9091687263bf32bfe1e4ca43d1124e10966"
    )
    assert taskset.partition("train") == ()
    (task,) = taskset.partition("eval")
    assert task.checkpoint_id == experiment.checkpoint_id


def test_historical_v1_torn_ledger_with_matching_inventory_is_rejected(logical_run):
    path = logical_run / "outcomes.jsonl"
    torn = path.read_bytes()[:-1]
    path.write_bytes(torn)
    metadata = logical_run / "experiment.json"
    experiment = decode(Experiment, metadata.read_bytes())
    metadata.write_bytes(encode(experiment.model_copy(update={"outcomes_digest": digest(torn)})))
    with pytest.raises(ArtifactIntegrityError, match="outcome ledger is truncated"):
        verify_run(logical_run, _LOGICAL_ID)


def test_historical_v1_unsupported_checkpoint_version_is_rejected(logical_run):
    store = CheckpointStore(logical_run)
    metadata = logical_run / "experiment.json"
    experiment = decode(Experiment, metadata.read_bytes())
    record = json.loads(store.path_for_checkpoint(experiment.checkpoint_id).read_bytes())
    record["schema_version"] = 2
    payload = json_bytes(record)
    new_id = digest(payload)
    unsupported = store.path_for_checkpoint(new_id)
    unsupported.parent.mkdir()
    unsupported.write_bytes(payload)
    metadata.write_bytes(encode(experiment.model_copy(update={"checkpoint_id": new_id})))
    with pytest.raises(
        SchemaVersionError, match="unsupported schema version for CheckpointManifest"
    ):
        verify_run(logical_run, _LOGICAL_ID)


@pytest.mark.parametrize(
    ("change", "message"),
    [("missing", "could not read local artifact"), ("tampered", "size or SHA-256 mismatch")],
)
def test_historical_v1_cas_rejects_bad_leaf(workspace_run, change, message):
    path = workspace_run / "objects" / "sha256" / _SOURCE_BLOB[:2] / _SOURCE_BLOB
    if change == "missing":
        path.unlink()
    else:
        path.write_bytes(b"x" * path.stat().st_size)
    with pytest.raises(ArtifactIntegrityError, match=message):
        verify_run(workspace_run, _WORKSPACE_ID)


def test_historical_v1_raw_export_rejects_torn_shard(tmp_path):
    root = copytree(_DATA / "raw-export", tmp_path / "raw-export")
    shard = root / "datasets" / "raw" / "0000.jsonl"
    shard.write_bytes(shard.read_bytes()[:-1])
    with pytest.raises(ArtifactIntegrityError, match="JSONL payload differs from its inventory"):
        list(read_rows(root, "raw", expected_id=_RAW_EXPORT_ID))
