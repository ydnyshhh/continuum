"""Portable generic execution evidence through an independent domain."""

import json
from importlib import import_module
from pathlib import Path

import pytest

from continuum.core.errors import ArtifactIntegrityError, ArtifactWriteError, ConfigError
from continuum.execution import Experiment, Intervention, LocalStore
from continuum.exports import (
    evaluate_execution,
    export_execution,
    import_execution,
    import_execution_collection,
    root_split,
)
from continuum.v2 import bytes_identity, record_identity

_PACKAGE = Path(__file__).parent / "fixtures" / "m19_consumer" / "src"


@pytest.fixture
def execution_case(tmp_path, monkeypatch):
    monkeypatch.syspath_prepend(str(_PACKAGE))
    consumer = import_module("m19_consumer.runtime_domains")
    domain = consumer.schedule_domain()
    root = tmp_path / "source"
    store = LocalStore(root)
    experiment = Experiment(
        store, domain, consumer.schedule_policy(domain), consumer.SCHEDULE_EVALUATOR
    )
    with experiment.record(3) as historical:
        cut = historical.capture(historical.propose())
        historical.rollout()
    with experiment.fork(cut, Intervention(kind="original")) as replay:
        replay.rollout()
    with experiment.fork(cut, Intervention(kind="no_op")) as control:
        control.rollout()
    invalid = domain.registry.pack(
        domain.actions, consumer.scheduling.ScheduleAction(job=5, start_slot=0)
    )
    with experiment.fork(cut, Intervention(kind="alternative", payload=invalid)) as failed:
        failed.rollout()
    return root, experiment.experiment_id


def _root(split):
    return next(
        key for i in range(100) if root_split(key := bytes_identity(str(i).encode())) == split
    )


def _hashes(root):
    return {
        str(path.relative_to(root)): bytes_identity(path.read_bytes())
        for path in root.rglob("*")
        if path.is_file()
    }


def test_metadata_export_preserves_source_and_masks(execution_case, tmp_path):
    source, experiment_id = execution_case
    before = _hashes(source)
    train = tmp_path / "train"
    key = _root("train")
    manifest = export_execution(source, experiment_id, train, root=key)
    archive = import_execution(train, expected_id=record_identity(manifest))
    assert archive.manifest.split == "train"
    assert len(archive.attempts) == 4
    assert {item.control for item in archive.attempts} == {
        "historical",
        "original",
        "no_op",
        "alternative",
    }
    outcomes = {item.control: item for item in evaluate_execution(archive)}
    assert outcomes["alternative"].invalid == 1
    assert outcomes["alternative"].mean is None
    assert outcomes["original"].mean == 1.0
    eligible = [row for row in archive.actions if row.action_loss_eligible]
    assert eligible
    assert all(row.origin == "policy_selected" for row in eligible)
    assert all(
        row.origin == "policy_selected" or not row.action_loss_eligible for row in archive.actions
    )
    assert "json_text" not in (train / "actions.jsonl").read_text(encoding="utf-8")

    second = tmp_path / "same-root"
    assert export_execution(source, experiment_id, second, root=key) == manifest
    assert _hashes(train) == _hashes(second)
    held_out = tmp_path / "held-out"
    export_execution(source, experiment_id, held_out, root=_root("eval"))
    assert all(not row.action_loss_eligible for row in import_execution(held_out).actions)
    with pytest.raises(ArtifactIntegrityError, match="repeats a source experiment"):
        import_execution_collection((train, held_out))
    with pytest.raises(ConfigError, match="separate"):
        export_execution(source, experiment_id, source / "unsafe", root=key)
    assert _hashes(source) == before


def test_rehashed_portable_mask_is_still_validated(execution_case, tmp_path):
    source, experiment_id = execution_case
    target = tmp_path / "portable"
    export_execution(source, experiment_id, target, root=_root("train"))
    path = target / "actions.jsonl"
    rows = [json.loads(line) for line in path.read_bytes().splitlines()]
    masked = next(row for row in rows if row["action_loss_eligible"])
    masked["action_loss_eligible"] = False
    encoded = b"".join(
        json.dumps(row, separators=(",", ":"), ensure_ascii=False, sort_keys=True).encode() + b"\n"
        for row in rows
    )
    path.write_bytes(encoded)
    manifest = target / "manifest.json"
    value = json.loads(manifest.read_bytes())
    value["actions"] = {"digest": bytes_identity(encoded), "size": len(encoded)}
    manifest.write_text(json.dumps(value, separators=(",", ":"), sort_keys=True), encoding="utf-8")
    with pytest.raises(ArtifactIntegrityError, match="mask or source"):
        import_execution(target)


def test_read_only_store_rejects_writes_and_pending_recovery(execution_case, tmp_path):
    source, experiment_id = execution_case
    readonly = LocalStore(source, read_only=True)
    assert readonly.events(experiment_id)
    with pytest.raises(ArtifactWriteError, match="read-only"):
        readonly.put_blob(b"side effect")
    sidecar = source / "execution" / "journal.sqlite3-journal"
    sidecar.write_bytes(b"unrecovered")
    before = _hashes(source)
    with pytest.raises(ArtifactIntegrityError, match="quiescent"):
        export_execution(source, experiment_id, tmp_path / "refused", root=_root("train"))
    assert not (tmp_path / "refused").exists()
    assert _hashes(source) == before
