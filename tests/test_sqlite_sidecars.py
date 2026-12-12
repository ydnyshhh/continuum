"""Race and integrity conformance for the local SQLite sidecar check."""

import os
import stat
from pathlib import Path
from types import SimpleNamespace

import pytest

from continuum import local_sqlite
from continuum.cas_registry import Catalog
from continuum.core.canonical import digest
from continuum.core.errors import ArtifactIntegrityError
from continuum.jobs import JobRegistry, JobSpec, QueuePolicy


@pytest.fixture(params=("jobs", "cas"))
def database(tmp_path, request):
    if request.param == "jobs":
        registry = JobRegistry(tmp_path)
        registry.initialize(
            digest(b"sidecar regression"),
            QueuePolicy(action_cap=1),
            (
                JobSpec(
                    ordinal=0,
                    rollout_id=digest(b"rollout"),
                    arm="fixture",
                    repeat=0,
                    action_allowance=1,
                ),
            ),
        )
        return registry.path, registry.status

    catalog = Catalog(tmp_path)
    with catalog.transaction(initialize=True):
        pass

    def read():
        with catalog.transaction() as connection:
            assert connection.execute("PRAGMA user_version").fetchone() == (1,)

    return catalog.path, read


@pytest.mark.parametrize("resolution", ("removed", "verified"))
def test_transient_unverified_sidecar_is_rechecked(database, monkeypatch, resolution):
    path, read = database
    sidecar = path.with_name(path.name + "-wal")
    lstat = Path.lstat
    calls = 0

    def snap(candidate):
        nonlocal calls
        if candidate == sidecar:
            calls += 1
            if calls == 1:
                return SimpleNamespace(st_mode=stat.S_IFREG, st_nlink=0)
            if resolution == "verified":
                return lstat(path)
            raise FileNotFoundError(candidate)
        return lstat(candidate)

    monkeypatch.setattr(Path, "lstat", snap)
    read()
    assert calls == 2


@pytest.mark.parametrize(
    ("mode", "links", "attributes"),
    (
        (stat.S_IFREG, 2, 0),
        (stat.S_IFDIR, 1, 0),
        (stat.S_IFREG, 1, stat.FILE_ATTRIBUTE_REPARSE_POINT),
    ),
)
def test_illegal_sidecar_metadata_is_refused_without_recheck(
    database, monkeypatch, mode, links, attributes
):
    path, read = database
    sidecar = path.with_name(path.name + "-shm")
    lstat = Path.lstat
    calls = 0

    def snap(candidate):
        nonlocal calls
        if candidate == sidecar:
            calls += 1
            return SimpleNamespace(st_mode=mode, st_nlink=links, st_file_attributes=attributes)
        return lstat(candidate)

    monkeypatch.setattr(Path, "lstat", snap)
    with pytest.raises(ArtifactIntegrityError, match="private regular files"):
        read()
    assert calls == 1


def test_uncertain_sidecar_never_passes_validation(database, monkeypatch):
    path, read = database
    sidecar = path.with_name(path.name + "-journal")
    lstat = Path.lstat

    def snap(candidate):
        if candidate == sidecar:
            return SimpleNamespace(st_mode=stat.S_IFREG, st_nlink=0)
        return lstat(candidate)

    monkeypatch.setattr(local_sqlite, "_RECHECK_DELAYS", (0, 0))
    monkeypatch.setattr(Path, "lstat", snap)
    with pytest.raises(ArtifactIntegrityError, match="could not verify"):
        read()


def test_native_hardlinked_sidecar_is_refused(database, tmp_path):
    path, read = database
    sidecar = path.with_name(path.name + "-wal")
    target = tmp_path / "unrelated-file"
    target.write_bytes(b"unrelated bytes")
    try:
        os.link(target, sidecar)
    except PermissionError:
        pytest.skip("this sandbox does not permit creating hardlinks")
    with pytest.raises(ArtifactIntegrityError, match="private regular files"):
        read()
    assert target.read_bytes() == b"unrelated bytes"
