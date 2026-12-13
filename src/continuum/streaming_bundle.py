"""Canonical portable evidence for the streaming workspace store."""

import os
from collections.abc import Callable
from pathlib import Path
from typing import Annotated, Literal

from pydantic import Field, StringConstraints

from .artifacts import (
    ArtifactRef,
    check_directory,
    digest_leaf,
    read_bounded_file,
    write_immutable_bytes,
)
from .core.canonical import decode, digest, encode
from .core.errors import ArtifactIntegrityError
from .core.models import Record, VersionedRecord
from .streaming_io import CancelCheck, check_cancel, verified_copy, verify_file
from .streaming_store import (
    StreamingStore,
    StreamingWorkspaceManifest,
    WorkspaceProfile,
    manifest_blobs,
    read_manifest_file,
    root_key,
)
from .v2.records import BlobRef

MAX_BUNDLE_ROOTS = 32
_MAX_BUNDLE_BYTES = 512 * 1024 * 1024
_MAX_BUNDLE_ENTRIES = 30_000
_MANIFEST_LIMIT = 32 * 1024


class BundleRoot(Record):
    name: Annotated[str, StringConstraints(min_length=1, max_length=128)]
    workspace: ArtifactRef


class BundleManifest(VersionedRecord):
    format: Literal["streaming-evidence-bundle-v1"] = "streaming-evidence-bundle-v1"
    roots: Annotated[tuple[BundleRoot, ...], Field(min_length=1, max_length=MAX_BUNDLE_ROOTS)]
    logical_file_bytes: Annotated[int, Field(ge=0, le=_MAX_BUNDLE_BYTES)]
    unique_blob_bytes: Annotated[int, Field(ge=0, le=_MAX_BUNDLE_BYTES)]
    unique_blobs: Annotated[int, Field(ge=0, le=_MAX_BUNDLE_ENTRIES)]


def manifest_path(path: Path, ref: ArtifactRef) -> Path:
    return path / "manifests" / digest_leaf(ref.digest)


def blob_path(path: Path, ref: BlobRef) -> Path:
    leaf = digest_leaf(ref.digest)
    return path / "objects" / leaf[:2] / leaf


def inventory(
    roots: tuple[BundleRoot, ...],
    fetch: Callable[[ArtifactRef], StreamingWorkspaceManifest],
) -> tuple[BundleManifest, tuple[BlobRef, ...]]:
    logical = 0
    entries = 0
    previous = ""
    blobs: dict[str, BlobRef] = {}
    profile = WorkspaceProfile()
    if not 1 <= len(roots) <= MAX_BUNDLE_ROOTS:
        raise ArtifactIntegrityError("portable bundle has an invalid root count")
    for root in roots:
        try:
            root_key(root.name)
        except ValueError as error:
            raise ArtifactIntegrityError("portable bundle has an invalid root name") from error
        if root.name <= previous:
            raise ArtifactIntegrityError("portable bundle roots must be unique and sorted")
        previous = root.name
        manifest = fetch(root.workspace)
        logical += manifest.logical_bytes
        entries += len(manifest.entries)
        if logical > _MAX_BUNDLE_BYTES or entries > _MAX_BUNDLE_ENTRIES:
            raise ArtifactIntegrityError("portable bundle exceeds its aggregate resource limits")
        for blob in manifest_blobs(manifest, profile):
            if blobs.setdefault(blob.digest, blob) != blob:
                raise ArtifactIntegrityError("portable bundle has conflicting blob lengths")
    return BundleManifest(
        roots=roots,
        logical_file_bytes=logical,
        unique_blob_bytes=sum(blob.size for blob in blobs.values()),
        unique_blobs=len(blobs),
    ), tuple(blobs.values())


def _exact_names(directory: Path, expected: set[str]) -> None:
    check_directory(directory, create=False)
    with os.scandir(directory) as entries:
        for entry in entries:
            if entry.name not in expected:
                raise ArtifactIntegrityError("portable bundle has unexpected content")
            expected.remove(entry.name)
    if expected:
        raise ArtifactIntegrityError("portable bundle has missing content")


def audited_inventory(
    path: Path, expected_digest: str | None, cancelled: CancelCheck | None = None
) -> tuple[BundleManifest, tuple[BlobRef, ...]]:
    """Read an exact bundle inventory and hash every referenced object."""
    path = Path(os.path.abspath(path))
    check_cancel(cancelled)
    data = read_bounded_file(path / "bundle.json", limit=_MANIFEST_LIMIT)
    if expected_digest is not None and digest(data) != expected_digest:
        raise ArtifactIntegrityError("portable bundle SHA-256 identity mismatch")
    declared = decode(BundleManifest, data)
    try:
        actual, blobs = inventory(
            declared.roots,
            lambda ref: read_manifest_file(manifest_path(path, ref), ref),
        )
        if actual != declared:
            raise ArtifactIntegrityError("portable bundle inventory disagrees with its manifest")
        expected_buckets: dict[str, set[str]] = {}
        for blob in blobs:
            source = blob_path(path, blob)
            expected_buckets.setdefault(source.parent.name, set()).add(source.name)
            verify_file(source, blob, cancelled=cancelled)
        _exact_names(path, {"bundle.json", "manifests", "objects"})
        _exact_names(
            path / "manifests", {digest_leaf(root.workspace.digest) for root in actual.roots}
        )
        _exact_names(path / "objects", set(expected_buckets))
        for bucket, names in expected_buckets.items():
            _exact_names(path / "objects" / bucket, names)
        check_cancel(cancelled)
        return actual, blobs
    except OSError as error:
        raise ArtifactIntegrityError("could not read portable bundle") from error


def audit_bundle(
    path: Path, *, expected_digest: str | None = None, cancelled: CancelCheck | None = None
) -> BundleManifest:
    """Verify portable evidence using only filesystem reads and no SQLite catalog."""
    manifest, _ = audited_inventory(path, expected_digest, cancelled)
    return manifest


def write_bundle_manifest(output: Path, manifest: BundleManifest) -> str:
    data = encode(manifest)
    if len(data) > _MANIFEST_LIMIT:
        raise ArtifactIntegrityError("portable bundle index exceeds its byte limit")
    write_immutable_bytes(output / "bundle.json", data)
    return digest(data)


def copy_bundle_blob(
    source: Path, output: Path, blob: BlobRef, *, cancelled: CancelCheck | None = None
) -> None:
    path = blob_path(output, blob)
    check_directory(path.parent, create=True)
    with path.open("xb") as file:
        verified_copy(source, blob, file, cancelled=cancelled)
        file.flush()
        os.fsync(file.fileno())


def restore_backup(
    path: Path,
    output: Path,
    *,
    expected_digest: str | None = None,
    cancelled: CancelCheck | None = None,
) -> StreamingStore:
    """Verify the bundle and recreate an independent store in a fresh directory."""
    return StreamingStore.restore_backup(
        path, output, expected_digest=expected_digest, cancelled=cancelled
    )
