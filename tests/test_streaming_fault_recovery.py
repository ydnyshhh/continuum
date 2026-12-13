"""Real process termination at the streaming CAS publication boundaries."""

import subprocess
import sys

import pytest

from continuum.artifacts import ArtifactRef
from continuum.core.errors import ArtifactIntegrityError
from continuum.streaming_store import StreamingStore

_CRASH = """
import os
import sys
from pathlib import Path

from continuum import cas_registry, streaming_store

folder, source, phase = sys.argv[1:]
store = streaming_store.StreamingStore(Path(folder))

if phase == 'stage':
    copy = streaming_store.copy_stream

    def crash_after_stage(source, target=None, **kwargs):
        result = copy(source, target, **kwargs)
        if target is not None:
            target.flush()
            os._exit(78)
        return result

    streaming_store.copy_stream = crash_after_stage

if phase == 'before_commit':
    add_root = cas_registry.add_root

    def crash_after_staging_root(connection, name, item):
        add_root(connection, name, item)
        os._exit(78)

    cas_registry.add_root = crash_after_staging_root

ref = store.capture_workspace(Path(source), root='candidate')
if phase == 'after_commit':
    print(ref.model_dump_json(), flush=True)
    os._exit(78)
"""


@pytest.mark.parametrize("phase", ["stage", "before_commit", "after_commit"])
def test_process_exit_preserves_only_committed_streaming_workspaces(tmp_path, phase):
    folder = tmp_path / "store"
    base = tmp_path / "base"
    base.mkdir()
    shared = b"first retained directory payload\x00\xff\n"
    (base / "shared.bin").write_bytes(shared)
    store = StreamingStore(folder)
    base_ref = store.capture_workspace(base, root="base")
    candidate = tmp_path / "candidate"
    candidate.mkdir()
    private = b"candidate staged payload\x01\x7f\n"
    (candidate / "private.bin").write_bytes(private)
    (candidate / "shared.bin").write_bytes(shared)

    child = subprocess.run(
        [sys.executable, "-c", _CRASH, str(folder), str(candidate), phase],
        capture_output=True,
        check=False,
        timeout=30,
        text=True,
    )
    assert child.returncode == 78, (child.stdout, child.stderr)
    reopened = StreamingStore(folder)
    assert reopened.root_reference("base") == base_ref
    if phase != "after_commit":
        with pytest.raises(ArtifactIntegrityError, match="retention root is missing"):
            reopened.root_reference("candidate")
    pending = reopened.collect(grace_seconds=0)
    swept = reopened.collect(apply=True, grace_seconds=0)
    assert swept.candidate_file_bytes == pending.candidate_file_bytes
    assert swept.removed_files == (
        pending.indexed_candidates + pending.orphan_candidates + pending.staged_candidates
    )
    base_restored = tmp_path / "base-restored"
    reopened.restore_workspace(base_ref, base_restored)
    assert sorted(path.name for path in base_restored.iterdir()) == ["shared.bin"]
    assert (base_restored / "shared.bin").read_bytes() == shared

    if phase == "stage":
        assert swept.staged_candidates == swept.removed_files == 1
        assert swept.removed_file_bytes == len(private)
    elif phase == "before_commit":
        assert swept.orphan_candidates >= 2
        assert swept.removed_file_bytes > len(private)
    else:
        assert swept.removed_files == 0
        candidate_ref = ArtifactRef.model_validate_json(child.stdout)
        assert reopened.root_reference("candidate") == candidate_ref
        candidate_restored = tmp_path / "candidate-restored"
        reopened.restore_workspace(candidate_ref, candidate_restored)
        assert (candidate_restored / "shared.bin").read_bytes() == shared
        assert (candidate_restored / "private.bin").read_bytes() == private

    assert reopened.collect(apply=True, grace_seconds=0).removed_files == 0
