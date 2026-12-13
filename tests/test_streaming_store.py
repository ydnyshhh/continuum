import io
import os
import sqlite3
import time
from contextlib import closing, contextmanager
from errno import EACCES, ENOTSUP, EPERM
from hashlib import sha256
from pathlib import Path

import pytest

from continuum import cas_registry, streaming_store
from continuum.artifacts import ArtifactRef, digest_leaf
from continuum.core.canonical import decode, encode
from continuum.core.errors import (
    ArtifactIntegrityError,
    ArtifactWriteError,
    ConfigError,
    IsolationError,
    JobCancelled,
)
from continuum.streaming_bundle import BundleManifest, audit_bundle, restore_backup
from continuum.streaming_io import BUFFER_BYTES
from continuum.streaming_store import (
    StreamingStore,
    StreamingWorkspaceEntry,
    StreamingWorkspaceManifest,
    WorkspaceProfile,
)


class MeasuredSource(io.BytesIO):
    def read(self, size: int = -1, /) -> bytes:
        assert 0 <= size <= BUFFER_BYTES
        return super().read(size)


class OversizedSource(io.BytesIO):
    def read(self, size: int = -1, /) -> bytes:
        return super().read(size + 1)


def _blob_path(store: StreamingStore, value: bytes) -> Path:
    hexdigest = sha256(value).hexdigest()
    return store.root / "objects" / "sha256" / hexdigest[:2] / hexdigest


def _tree(source: Path) -> None:
    (source / "empty").mkdir(parents=True)
    (source / "hidden").mkdir()
    (source / "hidden" / ".binary").write_bytes(b"binary\x00\xff")
    (source / ".dot").write_bytes(b"binary\x00\xff")
    (source / "Café.txt").write_bytes(b"")


def test_streams_raw_payload_and_composes_manifest(tmp_path):
    store = StreamingStore(tmp_path / "store")
    payload = b"\x00\xff" * BUFFER_BYTES
    ref = store.put_blob(MeasuredSource(payload))
    assert ref.size == len(payload)
    assert ref.digest == "sha256:" + sha256(payload).hexdigest()
    manifest = StreamingWorkspaceManifest(
        entries=(StreamingWorkspaceEntry(path=".data", kind="file", blob=ref),)
    )
    captured = store.put_manifest(manifest, root="run")
    assert store.root_reference("run") == captured
    assert store.get_manifest(captured) == manifest
    detached = store.put_blob(MeasuredSource(payload))
    assert detached == ref
    assert len(list((store.root / "objects" / "sha256").glob("*/*"))) == 1
    with store.open_blob(ref) as source:
        assert source.read() == payload
    output = tmp_path / "materialized"
    assert store.restore_workspace(captured, output) == manifest
    assert (output / ".data").read_bytes() == payload

    with pytest.raises(ArtifactIntegrityError, match="oversized block"):
        store.put_blob(OversizedSource(payload))
    with pytest.raises(ArtifactIntegrityError, match="byte limit"):
        StreamingStore(tmp_path / "limited", profile=WorkspaceProfile(max_entry_bytes=1)).put_blob(
            io.BytesIO(b"12")
        )


def test_cross_run_retention_and_independent_restores(tmp_path):
    source = tmp_path / "source"
    _tree(source)
    store = StreamingStore(tmp_path / "store")
    base = store.capture_workspace(source, root="base")
    assert store.capture_workspace(source, root="base") == base
    (source / ".dot").write_bytes(b"new bytes")
    edit = store.capture_workspace(source, root="edit")
    assert edit != base
    assert store.get_manifest(base).logical_bytes == 16
    assert store.get_manifest(edit).logical_bytes == 17
    assert len(list((store.root / "objects" / "sha256").glob("*/*"))) == 3
    with pytest.raises(ArtifactIntegrityError, match="already bound"):
        store.capture_workspace(source, root="base")
    assert store.root_reference("base") == base

    left, right = tmp_path / "left", tmp_path / "right"
    store.restore_workspace(base, left)
    store.restore_workspace(edit, right)
    (left / "hidden" / ".binary").write_bytes(b"only one sibling")
    assert (right / "hidden" / ".binary").read_bytes() == b"binary\x00\xff"
    assert (source / "hidden" / ".binary").read_bytes() == b"binary\x00\xff"
    assert (right / "empty").is_dir()
    assert (left / "Café.txt").read_bytes() == b""
    assert (left / ".dot").read_bytes() == b"binary\x00\xff"
    assert _blob_path(store, b"binary\x00\xff").read_bytes() == b"binary\x00\xff"
    with pytest.raises(ConfigError, match="already exists"):
        store.restore_workspace(base, left)

    store.release_root("edit")
    with store.pin(edit) as pin:
        assert pin in store.collect(apply=True, grace_seconds=0).root_names
        store.verify_workspace(edit)
    assert store.collect(grace_seconds=0).indexed_candidates == 2
    assert store.collect(apply=True, grace_seconds=0).removed_files == 2
    store.verify_workspace(base)
    with pytest.raises(ArtifactIntegrityError):
        store.verify_workspace(edit)


def test_staged_capture_keeps_pin_until_explicit_publication(tmp_path):
    source = tmp_path / "source"
    source.mkdir()
    (source / "contents").write_bytes(b"staged")
    store = StreamingStore(tmp_path / "store")
    with store.stage_workspace(source) as ref:
        report = store.collect(grace_seconds=0, apply=True)
        assert report.removed_files == 0
        assert len(report.root_names) == 1 and report.root_names[0].startswith("pin_")
        store.retain_workspace("run", ref)
    assert store.root_reference("run") == ref
    assert store.collect(grace_seconds=0).root_names == ("retained_run",)


@pytest.mark.parametrize("missing", [True, False])
def test_missing_or_corrupt_blob_cannot_reach_score(tmp_path, missing):
    store = StreamingStore(tmp_path / "store")
    source = tmp_path / "source"
    source.mkdir()
    (source / "fixture").write_bytes(b"expected")
    ref = store.capture_workspace(source, root="root")
    blob = _blob_path(store, b"expected")
    if missing:
        blob.unlink()
    else:
        blob.write_bytes(b"wrongout")
    scored = []
    result = tmp_path / "result"

    def restore_and_score():
        store.restore_workspace(ref, result)
        scored.append((result / "fixture").read_bytes())

    with pytest.raises(ArtifactIntegrityError):
        restore_and_score()
    assert not result.exists()
    assert not scored
    assert not list(tmp_path.glob(".continuum-stage-*"))
    with pytest.raises(ArtifactIntegrityError):
        store.collect(grace_seconds=0, apply=True)
    with pytest.raises(ArtifactIntegrityError):
        store.backup(tmp_path / "bundle", roots=("root",))
    assert not (tmp_path / "bundle").exists()


def test_fixed_profile_refuses_depth_entry_file_and_total_limits(tmp_path):
    source = tmp_path / "source"
    (source / "deep").mkdir(parents=True)
    (source / "deep" / "first").write_bytes(b"first")
    (source / "second").write_bytes(b"second")
    profiles = (
        WorkspaceProfile(max_depth=1),
        WorkspaceProfile(max_entries=2),
        WorkspaceProfile(max_entry_bytes=4),
        WorkspaceProfile(max_total_bytes=10),
    )
    for index, profile in enumerate(profiles):
        store = StreamingStore(tmp_path / f"store-{index}", profile=profile)
        with pytest.raises(IsolationError, match="limit"):
            store.capture_workspace(source, root="bounded")
        assert not store.collect(grace_seconds=0).root_names

    store = StreamingStore(tmp_path / "store")
    ref = store.capture_workspace(source, root="bounded")
    restricted = StreamingStore(tmp_path / "store", profile=WorkspaceProfile(max_entries=1))
    with pytest.raises(ArtifactIntegrityError, match="tree limit"):
        restricted.restore_workspace(ref, tmp_path / "refused")
    assert not (tmp_path / "refused").exists()


@pytest.mark.parametrize(
    "names",
    [
        ("../escape",),
        ("C:",),
        ("dir/undeclared",),
        ("Link.",),
        ("COM1.txt",),
        ("OLDNA~1.TXT",),
        ("é", "é"),
        ("Mixed", "mixed"),
    ],
)
def test_client_manifest_cannot_bypass_portable_paths(tmp_path, names):
    store = StreamingStore(tmp_path / "store")
    bad = StreamingWorkspaceManifest(
        entries=tuple(
            StreamingWorkspaceEntry(path=name, kind="directory") for name in sorted(names)
        )
    )
    with pytest.raises(ArtifactIntegrityError):
        store.put_manifest(bad, root="escape")
    assert not (tmp_path / "escape").exists()


def test_capture_refuses_hardlink(tmp_path):
    source = tmp_path / "source"
    source.mkdir()
    file = source / "first"
    file.write_bytes(b"original")
    linked = source / "linked"
    try:
        os.link(file, linked)
    except OSError as error:
        if error.errno in {EACCES, EPERM, ENOTSUP}:
            pytest.skip("this test host does not permit hardlinks")
        raise
    store = StreamingStore(tmp_path / "store")
    with pytest.raises(IsolationError, match="link count"):
        store.capture_workspace(source)


def test_capture_detects_same_length_source_change(tmp_path, monkeypatch):
    source = tmp_path / "source"
    source.mkdir()
    file = source / "file"
    file.write_bytes(b"original")
    store = StreamingStore(tmp_path / "store")
    original = streaming_store.copy_stream

    def change_after_copy(*args, **kwargs):
        ref = original(*args, **kwargs)
        file.write_bytes(b"modified")
        current = file.stat()
        os.utime(file, ns=(current.st_atime_ns, current.st_mtime_ns + 10**9))
        return ref

    monkeypatch.setattr(streaming_store, "copy_stream", change_after_copy)
    with pytest.raises(ArtifactIntegrityError, match="changed"):
        store.capture_workspace(source, root="changed")
    with pytest.raises(ArtifactIntegrityError, match="root is missing"):
        store.root_reference("changed")


def test_cancelled_capture_and_restore_leave_no_visible_workspace(tmp_path):
    source = tmp_path / "source"
    source.mkdir()
    (source / "file").write_bytes(b"a" * (BUFFER_BYTES + 1))
    store = StreamingStore(tmp_path / "store")
    checks = 0

    def cancel_during_copy():
        nonlocal checks
        checks += 1
        return checks == 4

    with pytest.raises(JobCancelled):
        store.capture_workspace(source, root="cancelled", cancelled=cancel_during_copy)
    assert not store.collect(grace_seconds=0).root_names
    assert not list(store.root.rglob(".staged-*"))
    completed = store.capture_workspace(source, root="finished")
    checks = 0
    with pytest.raises(JobCancelled):
        store.restore_workspace(completed, tmp_path / "result", cancelled=cancel_during_copy)
    assert not (tmp_path / "result").exists()
    assert not list(tmp_path.glob(".continuum-stage-*"))
    store.verify_workspace(completed)


def test_failed_manifest_publication_leaves_only_reclaimable_objects(tmp_path, monkeypatch):
    source = tmp_path / "source"
    source.mkdir()
    (source / "blob").write_bytes(b"contents")
    store = StreamingStore(tmp_path / "store")
    register = cas_registry.register

    def injected_failure(connection, item, children=()):
        if item.kind == "manifest":
            raise ArtifactWriteError("simulated full disk")
        register(connection, item, children)

    with monkeypatch.context() as patch:
        patch.setattr(cas_registry, "register", injected_failure)
        with pytest.raises(ArtifactWriteError, match="full disk"):
            store.capture_workspace(source, root="failed")
    assert not store.collect(grace_seconds=0).root_names
    assert store.collect(grace_seconds=0, apply=True).orphan_candidates == 2
    assert not list(store.root.rglob(".staged-*"))
    restored = store.capture_workspace(source, root="retry")
    store.verify_workspace(restored)


def test_portable_audit_is_read_only_and_restore_recreates_retention(tmp_path, monkeypatch):
    source = tmp_path / "source"
    _tree(source)
    store = StreamingStore(tmp_path / "source-store")
    first = store.capture_workspace(source, root="a")
    second = store.capture_workspace(source, root="b")
    assert first == second
    bundle = tmp_path / "archive"
    receipt = store.backup(bundle, roots=("b", "a"))
    assert store.backup(tmp_path / "archive-2", roots=("a", "b")) == receipt
    with pytest.raises(ArtifactIntegrityError, match="unique and sorted"):
        store.backup(tmp_path / "duplicates", roots=("b", "b"))

    def content():
        return {
            path.relative_to(bundle): path.read_bytes()
            for path in bundle.rglob("*")
            if path.is_file()
        }

    preserved = content()
    with monkeypatch.context() as patch:

        def unexpected_connection(*args, **kwargs):
            raise AssertionError("portable audit opened SQLite")

        patch.setattr(sqlite3, "connect", unexpected_connection)
        audit = audit_bundle(bundle, expected_digest=receipt)
    assert content() == preserved
    assert tuple(root.name for root in audit.roots) == ("a", "b")
    assert audit.logical_file_bytes == 32
    assert audit.unique_blob_bytes == 8
    assert audit.unique_blobs == 2
    with pytest.raises(IsolationError, match="separate trees"):
        restore_backup(bundle, bundle / "nested", expected_digest=receipt)
    reconstructed = restore_backup(bundle, tmp_path / "fresh", expected_digest=receipt)
    assert reconstructed.root_reference("a") == first
    reconstructed.release_root("a")
    assert reconstructed.collect(grace_seconds=0, apply=True).removed_files == 0
    reconstructed.restore_workspace(second, tmp_path / "restore")
    assert (tmp_path / "restore" / ".dot").read_bytes() == b"binary\x00\xff"
    assert (tmp_path / "restore" / "empty").is_dir()


@pytest.mark.parametrize("tamper", ["extra", "missing", "blob", "manifest", "counts", "identity"])
def test_bundle_tampering_refuses_audit_and_leaves_no_fresh_store(tmp_path, tamper):
    source = tmp_path / "source"
    _tree(source)
    store = StreamingStore(tmp_path / "store")
    ref = store.capture_workspace(source, root="run")
    bundle = tmp_path / "bundle"
    identifier = store.backup(bundle, roots=("run",))
    manifest = bundle / "manifests" / digest_leaf(ref.digest)
    blob = next(path for path in (bundle / "objects").glob("*/*") if path.stat().st_size)
    if tamper == "extra":
        (bundle / "extra").write_bytes(b"not evidence")
    elif tamper == "missing":
        blob.unlink()
    elif tamper == "blob":
        blob.write_bytes(b"\x01" * blob.stat().st_size)
    elif tamper == "manifest":
        manifest.write_bytes(b"\x01" * manifest.stat().st_size)
    elif tamper == "counts":
        index = bundle / "bundle.json"
        declared = decode(BundleManifest, index.read_bytes())
        index.write_bytes(encode(declared.model_copy(update={"unique_blob_bytes": 0})))
        identifier = None
    else:
        identifier = "sha256:" + 64 * "0"
    with pytest.raises(ArtifactIntegrityError):
        audit_bundle(bundle, expected_digest=identifier)
    with pytest.raises(ArtifactIntegrityError):
        restore_backup(bundle, tmp_path / "fresh", expected_digest=identifier)
    assert not (tmp_path / "fresh").exists()


def test_empty_tree_can_be_audited_and_restored_and_legacy_refs_rejected(tmp_path):
    source = tmp_path / "empty"
    source.mkdir()
    store = StreamingStore(tmp_path / "store")
    ref = store.capture_workspace(source, root="run")
    bundle = tmp_path / "bundle"
    receipt = store.backup(bundle, roots=("run",))
    audit = audit_bundle(bundle, expected_digest=receipt)
    assert audit.logical_file_bytes == audit.unique_blob_bytes == audit.unique_blobs == 0
    fresh = restore_backup(bundle, tmp_path / "fresh", expected_digest=receipt)
    output = tmp_path / "restore"
    fresh.restore_workspace(ref, output)
    assert not list(output.iterdir())

    legacy = ArtifactRef(digest=ref.digest, size=ref.size, schema_name="WorkspaceManifest")
    with pytest.raises(ArtifactIntegrityError, match="outside the streaming workspace"):
        fresh.get_manifest(legacy)


def test_inconsistent_catalog_edges_stop_restore_and_gc(tmp_path):
    source = tmp_path / "source"
    source.mkdir()
    (source / "one").write_bytes(b"payload")
    store = StreamingStore(tmp_path / "store")
    ref = store.capture_workspace(source, root="committed")
    database = store.root / "cas" / "registry.sqlite3"
    with sqlite3.connect(database) as connection:
        connection.execute("DELETE FROM edges WHERE parent_digest=?", (ref.digest,))
    assert store.root_reference("committed") == ref
    with pytest.raises(ArtifactIntegrityError, match="edges disagree"):
        store.restore_workspace(ref, tmp_path / "unpublished")
    with pytest.raises(ArtifactIntegrityError, match="edges disagree"):
        store.collect(grace_seconds=0, apply=True)
    assert _blob_path(store, b"payload").read_bytes() == b"payload"
    assert not (tmp_path / "unpublished").exists()


def test_cancelled_backup_and_import_leave_no_published_target(tmp_path):
    source = tmp_path / "source"
    _tree(source)
    store = StreamingStore(tmp_path / "store")
    ref = store.capture_workspace(source, root="run")

    def cancel_after_staging():
        return any(tmp_path.glob(".continuum-stage-*"))

    with pytest.raises(JobCancelled):
        store.backup(tmp_path / "not-exported", roots=("run",), cancelled=cancel_after_staging)
    assert not (tmp_path / "not-exported").exists()
    assert not list(tmp_path.glob(".continuum-stage-*"))
    assert store.root_reference("run") == ref
    bundle = tmp_path / "bundle"
    receipt = store.backup(bundle, roots=("run",))
    with pytest.raises(JobCancelled):
        restore_backup(
            bundle,
            tmp_path / "not-imported",
            expected_digest=receipt,
            cancelled=cancel_after_staging,
        )
    assert not (tmp_path / "not-imported").exists()
    assert not list(tmp_path.glob(".continuum-stage-*"))
    assert audit_bundle(bundle, expected_digest=receipt).roots[0].workspace == ref


def test_interrupted_collection_recovers_detached_rows_and_keeps_roots(tmp_path, monkeypatch):
    source = tmp_path / "source"
    source.mkdir()
    (source / "rooted").write_bytes(b"rooted")
    store = StreamingStore(tmp_path / "store")
    rooted = store.capture_workspace(source, root="run")
    (source / "temporary").write_bytes(b"detached")
    detached = store.capture_workspace(source)
    pin = store.pin_refs(detached)

    reopened = StreamingStore(tmp_path / "store")
    assert reopened.collect(grace_seconds=0, apply=True).removed_files == 0
    reopened.release_pin(pin)
    original_unlink = Path.unlink

    def interrupt_second_unlink(path, *args, **kwargs):
        if path.parent.parent.parent.name == "manifests":
            raise OSError("interrupted after unlinking detached blob")
        return original_unlink(path, *args, **kwargs)

    with monkeypatch.context() as patch:
        patch.setattr(Path, "unlink", interrupt_second_unlink)
        with pytest.raises(ArtifactWriteError, match="collection failed"):
            reopened.collect(grace_seconds=0, apply=True)
    assert not _blob_path(reopened, b"detached").exists()
    assert reopened.collect(grace_seconds=0, apply=True).indexed_candidates == 2
    assert reopened.collect(grace_seconds=0).indexed_candidates == 0
    reopened.verify_workspace(rooted)
    with pytest.raises(ArtifactIntegrityError):
        reopened.verify_workspace(detached)


def test_explicit_zero_grace_collects_detached_content_after_clock_regression(tmp_path):
    store = StreamingStore(tmp_path / "store")
    source = tmp_path / "source"
    source.mkdir()
    (source / "rooted").write_bytes(b"rooted")
    retained = store.capture_workspace(source, root="stable")
    (source / "pinned").write_bytes(b"pinned")
    pinned = store.capture_workspace(source)
    (source / "detached").write_bytes(b"detached")
    collectible = store.capture_workspace(source)

    # Simulate a backing wall-clock regression after these objects were published.
    future_ns = time.time_ns() + 3_600_000_000_000
    database = store.root / "cas" / "registry.sqlite3"
    with closing(sqlite3.connect(database)) as connection, connection:
        connection.execute("UPDATE objects SET created_ns=?", (future_ns,))

    orphan_path = _blob_path(store, b"orphan")
    orphan_path.parent.mkdir(parents=True, exist_ok=True)
    orphan_path.write_bytes(b"orphan")
    staging = orphan_path.with_name(".staged-interrupted")
    staging.write_bytes(b"stage")
    for path in (orphan_path, staging):
        os.utime(path, ns=(future_ns, future_ns))

    with store.pin(pinned):
        assert store.collect(grace_seconds=1.0).candidate_file_bytes == 0
        collected = store.collect(grace_seconds=0, apply=True)
        assert collected.indexed_candidates == 2
        assert collected.orphan_candidates == collected.staged_candidates == 1
        assert collected.removed_files == 4
        store.verify_workspace(pinned)
        store.verify_workspace(retained)
    with pytest.raises(ArtifactIntegrityError):
        store.verify_workspace(collectible)


def test_cancelled_stream_at_final_read_leaves_no_registered_object(tmp_path):
    cancelled = False

    class CancelsAtEnd(io.BytesIO):
        def read(self, size: int = -1, /) -> bytes:
            nonlocal cancelled
            data = super().read(size)
            if not data:
                cancelled = True
            return data

    store = StreamingStore(tmp_path / "store")
    with pytest.raises(JobCancelled):
        store.put_blob(CancelsAtEnd(b"unpublished"), cancelled=lambda: cancelled)
    assert store.collect(grace_seconds=0).candidate_file_bytes == 0
    assert not _blob_path(store, b"unpublished").exists()


def test_duplicate_verification_observes_cancellation(tmp_path, monkeypatch):
    store = StreamingStore(tmp_path / "store")
    payload = b"already present"
    original = store.put_blob(io.BytesIO(payload))
    cancelled = False
    verified_options = []
    verify = streaming_store.verify_file

    def cancel_on_verification(path, ref, **options):
        nonlocal cancelled
        cancelled = True
        verified_options.append(options)
        verify(path, ref, **options)

    with monkeypatch.context() as patch:
        patch.setattr(streaming_store, "verify_file", cancel_on_verification)
        with pytest.raises(JobCancelled):
            store.put_blob(io.BytesIO(payload), cancelled=lambda: cancelled)
    assert len(verified_options) == 1 and callable(verified_options[0]["cancelled"])
    with store.open_blob(original) as saved:
        assert saved.read() == payload


@pytest.mark.parametrize("phase", ["manifest", "retention"])
def test_cancelled_after_workspace_registration_cannot_publish_root(tmp_path, monkeypatch, phase):
    store = StreamingStore(tmp_path / "store")
    source = tmp_path / "source"
    source.mkdir()
    (source / "file").write_bytes(b"candidate")
    cancelled = False
    register = cas_registry.register
    add_root = cas_registry.add_root

    def register_boundary(connection, item, children=()):
        nonlocal cancelled
        register(connection, item, children)
        if phase == "manifest" and item.kind == "manifest":
            cancelled = True

    def retain_boundary(connection, name, item):
        nonlocal cancelled
        add_root(connection, name, item)
        if phase == "retention":
            cancelled = True

    patch_options = (
        ("register", register_boundary) if phase == "manifest" else ("add_root", retain_boundary)
    )
    monkeypatch.setattr(cas_registry, *patch_options)
    with pytest.raises(JobCancelled):
        store.capture_workspace(source, root="unpublished", cancelled=lambda: cancelled)
    with pytest.raises(ArtifactIntegrityError, match="root is missing"):
        store.root_reference("unpublished")
    report = store.collect(grace_seconds=0)
    assert report.indexed_candidates == 0
    assert report.orphan_candidates == 2


def test_cancelled_at_catalog_exit_cannot_expose_materialized_directory(tmp_path, monkeypatch):
    store = StreamingStore(tmp_path / "store")
    source = tmp_path / "source"
    source.mkdir()
    (source / "file").write_bytes(b"retained")
    ref = store.capture_workspace(source, root="kept")
    cancelled = False
    transaction = cas_registry.Catalog.transaction

    @contextmanager
    def close_boundary(self, **options):
        nonlocal cancelled
        with transaction(self, **options) as connection:
            yield connection
        cancelled = True

    with monkeypatch.context() as patch:
        patch.setattr(cas_registry.Catalog, "transaction", close_boundary)
        with pytest.raises(JobCancelled):
            store.restore_workspace(ref, tmp_path / "unpublished", cancelled=lambda: cancelled)
    assert not (tmp_path / "unpublished").exists()
    assert not list(tmp_path.glob(".continuum-stage-*"))
    store.verify_workspace(ref)
