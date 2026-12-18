import base64
import json
import sqlite3
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager

import pytest

from continuum.artifacts import ArtifactStore, digest_leaf
from continuum.backends.workspace import WORKSPACE_ID, WorkspaceBackend
from continuum.cas import WorkspaceCAS, WorkspaceManifest, workspace_digest
from continuum.checkpoints import CheckpointStore, EnvironmentSnapshot, restore
from continuum.cli import main
from continuum.config import RunConfig
from continuum.core.canonical import decode, digest, identity
from continuum.core.errors import ArtifactIntegrityError, ArtifactWriteError, ConfigError
from continuum.core.models import FrozenTerminalState, TreeEntry, WorkspaceFragment
from continuum.fixture import ScriptedPolicy
from continuum.migration import migrate_workspace_artifacts, verify_migrated_artifacts
from continuum.run import run_demo, verify_run


def _file(path, data):
    return TreeEntry(path=path, kind="file", content_b64=base64.b64encode(data).decode("ascii"))


def _tree(mutable=b"original"):
    binary = b"\0\xffsecretless fixture data\n"
    return WorkspaceFragment(
        backend=WORKSPACE_ID,
        entries=(
            _file(".hidden", binary),
            TreeEntry(path="empty", kind="directory"),
            _file("empty.bin", b""),
            _file("report.csv", mutable),
            _file("résumé", binary),
        ),
    )


def _payloads(root):
    return sorted(path for path in (root / "objects" / "sha256").glob("*/*") if path.is_file())


@pytest.mark.parametrize("flags", [[], ["--apply"]])
def test_gc_command_rejects_absent_run_and_accepts_logical_run(tmp_path, capsys, flags):
    run = tmp_path / "run"
    args = ["artifacts", "gc", "--run", str(run), *flags]
    assert main(args) == 2
    assert "existing run directory" in capsys.readouterr().err
    assert not run.exists()

    run_demo(run, RunConfig(backend="logical", repeats=2))
    assert main(args) == 0
    report = json.loads(capsys.readouterr().out)
    assert report["dry_run"] is (not flags)


def _physical_blob(root, ref):
    leaf = digest_leaf(ref.digest)
    return root / "objects" / "sha256" / leaf[:2] / leaf


def _record_path(root, ref):
    leaf = digest_leaf(ref.digest)
    return root / "cas" / "manifests" / "sha256" / leaf[:2] / leaf


def test_canonical_file_level_dedup_and_empty_blob(tmp_path):
    store = WorkspaceCAS(tmp_path)
    original, alternative = _tree(), _tree(b"updated")
    refs = (store.put_workspace(original), store.put_workspace(alternative))
    assert store.put_workspace(original) == refs[0]
    assert refs[0].digest == workspace_digest(original)
    assert store.get_workspace(refs[0]) == original
    assert store.get_workspace(refs[1]) == alternative
    canonical = decode(WorkspaceManifest, _record_path(tmp_path, refs[0]).read_bytes())
    blobs = [entry.blob for entry in canonical.entries if entry.blob is not None]
    assert blobs[0] == blobs[-1]
    assert blobs[1].size == 0 and store.get_blob(blobs[1]) == b""
    assert len(_payloads(tmp_path)) == 4
    assert all(path.name == digest_leaf(digest(path.read_bytes())) for path in _payloads(tmp_path))


@pytest.mark.parametrize("change", ["missing", "corrupt"])
def test_checkpoint_and_terminal_audit_fail_on_invalid_blob(tmp_path, change):
    root = tmp_path / "run"
    report = run_demo(root, RunConfig(backend="workspace"))
    checkpoint = CheckpointStore(root).read_checkpoint(report.checkpoint_id)
    tree = decode(WorkspaceManifest, _record_path(root, checkpoint.environment).read_bytes())
    blob = tree.entries[0].blob
    assert blob is not None
    path = _physical_blob(root, blob)
    if change == "missing":
        path.unlink()
    else:
        path.write_bytes(b"?" * blob.size)
    with pytest.raises(ArtifactIntegrityError):
        verify_run(root, report.experiment_id)
    with pytest.raises(ArtifactIntegrityError):
        CheckpointStore(root).cas.collect(apply=True, grace_seconds=0)


def test_corrupt_terminal_only_blob_never_scores(tmp_path):
    root = tmp_path / "run"
    report = run_demo(root, RunConfig(backend="workspace"))
    payload = next(
        path for path in _payloads(root) if path.read_bytes().startswith(b"total_units,")
    )
    payload.write_bytes(b"?" * payload.stat().st_size)
    store = CheckpointStore(root)
    assert store.read_checkpoint(report.checkpoint_id).backend.components == ("workspace",)
    with pytest.raises(ArtifactIntegrityError, match="SHA-256"):
        verify_run(root, report.experiment_id)


def test_gc_never_removes_committed_checkpoint_and_terminal_graphs(tmp_path):
    root = tmp_path / "run"
    report = run_demo(root, RunConfig(backend="workspace"))
    cas = WorkspaceCAS(root)
    assets = tuple(_payloads(root))
    detached = cas.put_workspace(_tree())
    dry_run = cas.collect(grace_seconds=0)
    assert dry_run.dry_run and dry_run.removed_files == 0
    assert dry_run.indexed_candidates > 1
    assert any(name.startswith("checkpoint_") for name in dry_run.root_names)
    assert any(name.startswith("terminal_") for name in dry_run.root_names)
    assert cas.collect(apply=True).removed_files == 0
    swept = cas.collect(apply=True, grace_seconds=0)
    assert swept.removed_files == swept.indexed_candidates
    assert swept.removed_file_bytes == dry_run.candidate_file_bytes
    assert tuple(_payloads(root)) == assets
    with pytest.raises(ArtifactIntegrityError):
        cas.get_workspace(detached)
    assert verify_run(root, report.experiment_id) == report


def test_workspace_admission_is_pinned_before_checkpoint_publication(tmp_path, monkeypatch):
    publish = CheckpointStore.publish_checkpoint

    def sweep_during_admission(self, manifest):
        assert not self.path_for_checkpoint(identity(manifest)).exists()
        swept = self.cas.collect(apply=True, grace_seconds=0)
        assert swept.removed_files == 0
        assert len(swept.root_names) == 1 and swept.root_names[0].startswith("pin_")
        return publish(self, manifest)

    monkeypatch.setattr(CheckpointStore, "publish_checkpoint", sweep_during_admission)
    root = tmp_path / "run"
    report = run_demo(root, RunConfig(backend="workspace"))
    assert verify_run(root, report.experiment_id) == report
    assert not any(
        name.startswith("pin_") for name in WorkspaceCAS(root).collect(grace_seconds=0).root_names
    )


def test_cross_process_pin_blocks_collection(tmp_path):
    cas = WorkspaceCAS(tmp_path)
    source = _tree()
    ref = cas.put_workspace(source)
    with cas.pin(ref) as pin_id:
        job = subprocess.run(
            [
                sys.executable,
                "-m",
                "continuum.cli",
                "artifacts",
                "gc",
                "--run",
                str(tmp_path),
                "--apply",
                "--grace-seconds",
                "0",
            ],
            check=True,
            capture_output=True,
            text=True,
            timeout=30,
        )
        report = json.loads(job.stdout)
        assert report["removed_files"] == 0
        assert pin_id in report["root_names"]
        assert cas.get_workspace(ref) == source
    assert cas.collect(apply=True, grace_seconds=0).removed_files == 4
    assert not _payloads(tmp_path)


def test_duplicate_writers_use_one_blob_and_consistent_graph(tmp_path):
    data = b"one immutable blob"
    with ThreadPoolExecutor(max_workers=8) as pool:
        refs = tuple(pool.map(lambda _: WorkspaceCAS(tmp_path).put_blob(data), range(20)))
    assert len(set(refs)) == 1
    assert len(_payloads(tmp_path)) == 1
    cas = WorkspaceCAS(tmp_path)
    assert cas.get_blob(refs[0]) == data
    assert cas.collect(grace_seconds=0).indexed_candidates == 1


def test_registry_edge_damage_fails_closed_before_any_gc(tmp_path):
    cas = WorkspaceCAS(tmp_path)
    cas.put_workspace(_tree(), retain=True)
    detached = cas.put_blob(b"unrelated unpublished data")
    with sqlite3.connect(tmp_path / "cas" / "registry.sqlite3") as registry:
        registry.execute("DELETE FROM edges")
    with pytest.raises(ArtifactIntegrityError, match="edges disagree"):
        cas.collect(apply=True, grace_seconds=0)
    assert _physical_blob(tmp_path, detached).exists()


def test_missing_registry_fails_closed_before_gc_may_unlink_any_files(tmp_path):
    cas = WorkspaceCAS(tmp_path)
    retained = cas.put_workspace(_tree(), retain=True)
    registry = tmp_path / "cas" / "registry.sqlite3"
    registry.rename(tmp_path / "saved-registry.sqlite3")
    with pytest.raises(ArtifactIntegrityError, match="without a CAS registry"):
        cas.collect(apply=True, grace_seconds=0)
    assert _record_path(tmp_path, retained).is_file()
    assert len(_payloads(tmp_path)) == 3


def test_abrupt_staged_file_flush_exit_can_be_collected_after_grace(tmp_path):
    result = subprocess.run(
        [
            sys.executable,
            "-c",
            """
import os
import sys
from pathlib import Path
from continuum import artifacts
from continuum.cas import WorkspaceCAS

def interrupt(_):
    os._exit(77)

artifacts.os.fsync = interrupt
WorkspaceCAS(Path(sys.argv[1])).put_blob(b"unpublished stage")
""",
            str(tmp_path),
        ],
        check=False,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert result.returncode == 77, result.stderr
    cas = WorkspaceCAS(tmp_path)
    (staged,) = _payloads(tmp_path)
    assert staged.name.startswith(".staged-")
    assert cas.collect(apply=True).removed_files == 0
    dry_run = cas.collect(grace_seconds=0)
    assert dry_run.staged_candidates == 1 and dry_run.removed_files == 0
    sweep = cas.collect(apply=True, grace_seconds=0)
    assert sweep.staged_candidates == sweep.removed_files == 1
    assert not staged.exists()


@pytest.mark.parametrize("schema", ["raw", "WorkspaceManifest"])
def test_abrupt_writer_exit_leaves_only_sweepable_unregistered_objects(tmp_path, schema):
    process = subprocess.run(
        [
            sys.executable,
            "-c",
            """
import os
import sys
from pathlib import Path
from continuum import cas_registry
from continuum.backends.workspace import WORKSPACE_ID
from continuum.cas import WorkspaceCAS
from continuum.core.models import TreeEntry, WorkspaceFragment

original = cas_registry.register

def interrupted(connection, item, *args):
    original(connection, item, *args)
    if item.schema_name == sys.argv[2]:
        os._exit(77)

cas_registry.register = interrupted
WorkspaceCAS(Path(sys.argv[1])).put_workspace(WorkspaceFragment(
    backend=WORKSPACE_ID, entries=(TreeEntry(path="a", kind="file", content_b64="ZA=="),)
), retain=True)
""",
            str(tmp_path),
            schema,
        ],
        check=False,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert process.returncode == 77, process.stderr
    cas = WorkspaceCAS(tmp_path)
    dry_run = cas.collect(grace_seconds=0)
    assert dry_run.indexed_candidates == 0
    assert dry_run.orphan_candidates == (1 if schema == "raw" else 2)
    assert dry_run.root_names == ()
    assert cas.collect(apply=True, grace_seconds=0).removed_files == dry_run.orphan_candidates
    assert cas.collect(grace_seconds=0).orphan_candidates == 0


@pytest.mark.parametrize("published", [False, True])
def test_abrupt_exit_around_checkpoint_publication_preserves_root(tmp_path, published):
    process = subprocess.run(
        [
            sys.executable,
            "-c",
            """
import os
import sys
from pathlib import Path
from continuum.checkpoints import CheckpointStore
from continuum.config import RunConfig
from continuum.run import run_demo

original = CheckpointStore.write_named

def interrupted(self, *names, data):
    if names[0] == "checkpoints":
        if sys.argv[2] == "publish":
            original(self, *names, data=data)
        os._exit(77)
    original(self, *names, data=data)

CheckpointStore.write_named = interrupted
run_demo(Path(sys.argv[1]) / "run", RunConfig(backend="workspace"))
""",
            str(tmp_path),
            "publish" if published else "retain",
        ],
        check=False,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert process.returncode == 77, process.stderr
    assert not (tmp_path / "run").exists()
    (stage,) = tmp_path.glob(".continuum-stage-*")
    store = CheckpointStore(stage)
    sweep = store.cas.collect(apply=True, grace_seconds=0)
    assert sweep.removed_files == 0
    (checkpoint_root,) = (name for name in sweep.root_names if name.startswith("checkpoint_"))
    (interrupted_pin,) = (name for name in sweep.root_names if name.startswith("pin_"))
    store.cas.release_pin(interrupted_pin)
    assert store.cas.collect(apply=True, grace_seconds=0).removed_files == 0
    checkpoint_id = checkpoint_root.replace("checkpoint_", "sha256:", 1)
    assert store.path_for_checkpoint(checkpoint_id).exists() is published
    if published:
        with restore(store, checkpoint_id, WorkspaceBackend(tmp_path), ScriptedPolicy()) as branch:
            assert branch.evidence.checkpoint_id == checkpoint_id


def test_abrupt_gc_exit_leaves_rollback_recoverable_without_harming_live_graph(tmp_path):
    cas = WorkspaceCAS(tmp_path)
    source = _tree()
    retained = cas.put_workspace(source, retain=True)
    cas.put_blob(b"unreachable")
    process = subprocess.run(
        [
            sys.executable,
            "-c",
            """
import os
import sys
from pathlib import Path
from continuum.cas import WorkspaceCAS

original = Path.unlink

def interrupted(self, *args, **kwargs):
    original(self, *args, **kwargs)
    os._exit(77)

Path.unlink = interrupted
WorkspaceCAS(Path(sys.argv[1])).collect(apply=True, grace_seconds=0)
""",
            str(tmp_path),
        ],
        check=False,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert process.returncode == 77, process.stderr
    assert cas.get_workspace(retained) == source
    recovery = cas.collect(apply=True, grace_seconds=0)
    assert recovery.indexed_candidates == 1 and recovery.removed_files == 0
    assert cas.collect(grace_seconds=0).indexed_candidates == 0
    assert cas.get_workspace(retained) == source


def test_bad_file_flush_does_not_commit(tmp_path, monkeypatch):
    from continuum import artifacts

    def fail_sync(_):
        raise OSError("file flush failure")

    monkeypatch.setattr(artifacts.os, "fsync", fail_sync)
    cas = WorkspaceCAS(tmp_path)
    with pytest.raises(ArtifactWriteError):
        cas.put_blob(b"failed before publication")
    assert cas.collect(grace_seconds=0).indexed_candidates == 0
    assert not _payloads(tmp_path)


def test_m2_workspace_run_migrates_without_touching_source(tmp_path, monkeypatch, capsys):
    origin = tmp_path / "old"
    output = tmp_path / "migrated"

    @contextmanager
    def legacy_stage_workspace(self, fragment):
        yield ArtifactStore(self.root).put(EnvironmentSnapshot(fragment=fragment))

    with monkeypatch.context() as patch:
        patch.setattr(CheckpointStore, "put", ArtifactStore.put)
        patch.setattr(WorkspaceCAS, "stage_workspace", legacy_stage_workspace)
        report = run_demo(origin, RunConfig(backend="workspace"))
    before = {p.relative_to(origin): p.read_bytes() for p in origin.rglob("*") if p.is_file()}
    assert not (origin / "cas").exists()
    assert verify_run(origin, report.experiment_id) == report
    args = ["--run", str(origin), "--experiment", report.experiment_id, "--output", str(output)]
    assert main(["artifacts", "migrate-m2", *args]) == 0
    result = verify_migrated_artifacts(output)
    assert result.source_checkpoint_id == report.checkpoint_id
    assert result.artifacts[0].after.schema_name == "WorkspaceManifest"
    assert all(item.after.schema_name == "WorkspaceTerminal" for item in result.artifacts[1:])
    assert json.loads(capsys.readouterr().out)["experiment_id"] == report.experiment_id
    assert not (output / "experiment.json").exists()
    assert {
        p.relative_to(origin): p.read_bytes() for p in origin.rglob("*") if p.is_file()
    } == before
    assert verify_run(origin, report.experiment_id) == report
    with pytest.raises(ConfigError, match="outside the source run"):
        migrate_workspace_artifacts(origin, report.experiment_id, origin / "nested")
    assert not (origin / "nested").exists()
    with pytest.raises(ConfigError, match="already exists"):
        migrate_workspace_artifacts(origin, report.experiment_id, output)
    manifest_store = CheckpointStore(output)
    for item in result.artifacts:
        schema = (
            EnvironmentSnapshot
            if item.before.schema_name == "EnvironmentSnapshot"
            else FrozenTerminalState
        )
        assert identity(manifest_store.get(schema, item.after)) == item.before.digest
    assert manifest_store.cas.collect(apply=True, grace_seconds=0).removed_files == 0
    assert verify_migrated_artifacts(output) == result
