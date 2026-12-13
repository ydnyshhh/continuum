"""Streaming local CAS for declared, quiescent regular-file workspaces."""

import os
import re
import sqlite3
import stat
import tempfile
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Annotated, BinaryIO, Literal, Self, cast
from uuid import uuid4

from pydantic import Field, StringConstraints, ValidationError, model_validator

from . import cas_registry as catalog
from .artifacts import (
    MAX_ARTIFACT_BYTES,
    ArtifactRef,
    check_directory,
    is_linklike,
    read_bounded_file,
    staged_output,
    write_immutable_bytes,
)
from .cas_local import LocalCAS
from .core.canonical import decode, digest, encode
from .core.errors import ArtifactIntegrityError, ArtifactWriteError, IsolationError
from .core.models import Record, VersionedRecord
from .streaming_io import (
    BinarySource,
    CancelCheck,
    check_cancel,
    copy_stream,
    fingerprint,
    regular_file,
    verified_copy,
    verify_file,
)
from .v2.records import BlobRef
from .workspace_paths import portable_path_key

MAX_WORKSPACE_BYTES = 128 * 1024 * 1024
MAX_WORKSPACE_ENTRIES = 10_000
MAX_WORKSPACE_DEPTH = 24
_ROOT = re.compile(r"[a-z0-9][a-z0-9_.-]{0,127}")
_PIN = re.compile(r"pin_[a-f0-9]{32}")
_ROOT_PREFIX = "retained_"


class WorkspaceProfile(Record):
    """Resource bounds for capture and verification on a trusted local filesystem."""

    max_entries: Annotated[int, Field(ge=0, le=MAX_WORKSPACE_ENTRIES)] = MAX_WORKSPACE_ENTRIES
    max_depth: Annotated[int, Field(ge=1, le=MAX_WORKSPACE_DEPTH)] = MAX_WORKSPACE_DEPTH
    max_entry_bytes: Annotated[int, Field(ge=0, le=MAX_WORKSPACE_BYTES)] = MAX_WORKSPACE_BYTES
    max_total_bytes: Annotated[int, Field(ge=0, le=MAX_WORKSPACE_BYTES)] = MAX_WORKSPACE_BYTES


class StreamingWorkspaceEntry(Record):
    path: Annotated[str, StringConstraints(min_length=1, max_length=240)]
    kind: Literal["directory", "file"]
    blob: BlobRef | None = None

    @model_validator(mode="after")
    def check_file_reference(self) -> Self:
        if (self.kind == "file") != (self.blob is not None):
            raise ValueError("a file entry requires exactly one blob")
        return self


class StreamingWorkspaceManifest(VersionedRecord):
    format: Literal["streaming-workspace-v1"] = "streaming-workspace-v1"
    metadata: Literal["portable-names-kind-and-file-bytes"] = "portable-names-kind-and-file-bytes"
    entries: Annotated[tuple[StreamingWorkspaceEntry, ...], Field(max_length=MAX_WORKSPACE_ENTRIES)]

    @property
    def logical_bytes(self) -> int:
        """File bytes before content deduplication."""
        return sum(entry.blob.size for entry in self.entries if entry.blob is not None)


def manifest_blobs(
    manifest: StreamingWorkspaceManifest, profile: WorkspaceProfile
) -> tuple[BlobRef, ...]:
    """Validate the complete portable tree and return unique referenced blobs."""
    if (
        len(manifest.entries) > profile.max_entries
        or manifest.logical_bytes > profile.max_total_bytes
    ):
        raise ArtifactIntegrityError("streaming workspace manifest exceeds its tree limit")
    seen: set[str] = set()
    directories = {""}
    previous = ""
    blobs: dict[str, BlobRef] = {}
    for entry in manifest.entries:
        try:
            key = portable_path_key(entry.path)
        except IsolationError as error:
            raise ArtifactIntegrityError(
                "streaming workspace manifest has a nonportable path"
            ) from error
        if (
            entry.path.count("/") >= profile.max_depth
            or key in seen
            or entry.path <= previous
            or entry.path.rpartition("/")[0] not in directories
        ):
            raise ArtifactIntegrityError(
                "streaming workspace has ambiguous or invalid tree entries"
            )
        if entry.blob is None:
            directories.add(entry.path)
        else:
            if entry.blob.size > profile.max_entry_bytes:
                raise ArtifactIntegrityError("streaming workspace entry exceeds its byte limit")
            if blobs.setdefault(entry.blob.digest, entry.blob) != entry.blob:
                raise ArtifactIntegrityError("streaming blob has conflicting lengths")
        seen.add(key)
        previous = entry.path
    return tuple(blobs.values())


def blob_object(ref: BlobRef) -> catalog.Object:
    try:
        ref = BlobRef.model_validate(ref)
    except ValidationError as error:
        raise ArtifactIntegrityError("invalid streaming blob descriptor") from error
    if ref.size > MAX_WORKSPACE_BYTES:
        raise ArtifactIntegrityError("streaming blob descriptor exceeds its byte limit")
    return catalog.Object("blob", ref.digest, ref.size, "raw")


def workspace_object(ref: ArtifactRef) -> catalog.Object:
    try:
        ref = ArtifactRef.model_validate(ref)
    except ValidationError as error:
        raise ArtifactIntegrityError("invalid streaming manifest descriptor") from error
    if ref.schema_name != StreamingWorkspaceManifest.__name__:
        raise ArtifactIntegrityError("reference is outside the streaming workspace profile")
    return catalog.Object("manifest", ref.digest, ref.size, ref.schema_name)


def read_manifest_file(path: Path, ref: ArtifactRef) -> StreamingWorkspaceManifest:
    workspace_object(ref)
    data = read_bounded_file(path, limit=ref.size)
    if len(data) != ref.size or digest(data) != ref.digest:
        raise ArtifactIntegrityError("streaming manifest size or SHA-256 mismatch")
    return decode(StreamingWorkspaceManifest, data)


def root_key(name: str) -> str:
    if _ROOT.fullmatch(name) is None:
        raise ValueError("invalid streaming retention root name")
    return _ROOT_PREFIX + name


class StreamingStore(LocalCAS):
    """Verify and retain workspaces in a separate trusted local CAS namespace."""

    def __init__(self, root: Path, *, profile: WorkspaceProfile | None = None) -> None:
        super().__init__(root / "streaming")
        self.profile = (
            WorkspaceProfile() if profile is None else WorkspaceProfile.model_validate(profile)
        )

    def _put_stream(
        self,
        connection: sqlite3.Connection,
        source: BinarySource,
        *,
        limit: int,
        cancelled: CancelCheck | None = None,
    ) -> BlobRef:
        directory = self._sha_path("blob") / "00"
        stage: Path | None = None
        try:
            check_directory(directory, create=True)
            with tempfile.NamedTemporaryFile(
                dir=directory, prefix=".staged-", delete=False
            ) as file:
                stage = Path(file.name)
                ref = copy_stream(source, file, limit=limit, cancelled=cancelled)
                item = blob_object(ref)
                target = self._path(item)
                existing = os.path.lexists(target)
                if not existing:
                    file.flush()
                    os.fsync(file.fileno())
            if existing:
                verify_file(target, ref, cancelled=cancelled)
            else:
                check_directory(target.parent, create=True)
                # All writers hold this catalog transaction, including collection.
                # Rename across buckets keeps staging private through process death.
                check_cancel(cancelled)
                stage.rename(target)
            check_cancel(cancelled)
            catalog.register(connection, item)
            return ref
        except OSError as error:
            raise ArtifactWriteError("could not publish streaming blob") from error
        finally:
            if stage is not None:
                stage.unlink(missing_ok=True)

    def put_blob(self, source: BinarySource, *, cancelled: CancelCheck | None = None) -> BlobRef:
        """Store detached bytes using a bounded read buffer and the configured entry limit."""
        with self._catalog.transaction(initialize=True) as connection:
            ref = self._put_stream(
                connection, source, limit=self.profile.max_entry_bytes, cancelled=cancelled
            )
            check_cancel(cancelled)
            return ref

    def contains_blob(self, ref: BlobRef) -> bool:
        """Check indexed presence. Open the blob to verify its retained bytes."""
        item = blob_object(ref)
        if ref.size > self.profile.max_entry_bytes:
            raise ArtifactIntegrityError("streaming blob exceeds this profile's byte limit")
        if not os.path.lexists(self._catalog.path):
            return False
        with self._catalog.transaction() as connection:
            prior = catalog.lookup(connection, item.key)
            if prior is not None and prior != item:
                raise ArtifactIntegrityError(
                    "streaming blob metadata differs from its exact reference"
                )
            return prior is not None

    @contextmanager
    def open_blob(self, ref: BlobRef) -> Iterator[BinaryIO]:
        """Yield a verified stream while guarding the object against cooperative collection."""
        item = blob_object(ref)
        if ref.size > self.profile.max_entry_bytes:
            raise ArtifactIntegrityError("streaming blob exceeds this profile's byte limit")
        try:
            with self._catalog.transaction() as connection:
                catalog.require(connection, item, ())
                with regular_file(self._path(item)) as source:
                    if copy_stream(source, limit=ref.size) != ref:
                        raise ArtifactIntegrityError("streaming blob size or SHA-256 mismatch")
                    source.seek(0)
                    yield source
        except FileNotFoundError as error:
            raise ArtifactIntegrityError("streaming blob is missing") from error

    def _store_manifest(
        self,
        connection: sqlite3.Connection,
        manifest: StreamingWorkspaceManifest,
        blobs: tuple[BlobRef, ...],
    ) -> ArtifactRef:
        data = encode(manifest)
        if len(data) > MAX_ARTIFACT_BYTES:
            raise ArtifactIntegrityError(
                "streaming workspace manifest exceeds its encoded byte limit"
            )
        ref = ArtifactRef(digest=digest(data), size=len(data), schema_name=type(manifest).__name__)
        item = workspace_object(ref)
        write_immutable_bytes(self._path(item), data)
        catalog.register(connection, item, tuple(blob_object(blob) for blob in blobs))
        return ref

    def put_manifest(
        self, manifest: StreamingWorkspaceManifest, *, root: str | None = None
    ) -> ArtifactRef:
        """Verify all blob references before committing a client-composed workspace."""
        try:
            manifest = StreamingWorkspaceManifest.model_validate(manifest)
        except ValidationError as error:
            raise ArtifactIntegrityError("invalid streaming workspace manifest") from error
        if root is not None:
            root_key(root)
        blobs = manifest_blobs(manifest, self.profile)
        with self._catalog.transaction(initialize=True) as connection:
            for blob in blobs:
                item = blob_object(blob)
                catalog.require(connection, item, ())
                verify_file(self._path(item), blob)
            ref = self._store_manifest(connection, manifest, blobs)
            if root is not None:
                self._retain(connection, root, workspace_object(ref))
            return ref

    def _load_manifest(
        self, connection: sqlite3.Connection, item: catalog.Object
    ) -> tuple[StreamingWorkspaceManifest, tuple[BlobRef, ...]]:
        ref = ArtifactRef(digest=item.digest, size=item.size, schema_name=item.schema_name)
        manifest = read_manifest_file(self._path(item), ref)
        blobs = manifest_blobs(manifest, self.profile)
        catalog.require(connection, item, tuple(blob_object(blob) for blob in blobs))
        for blob in blobs:
            catalog.require(connection, blob_object(blob), ())
        return manifest, blobs

    def get_manifest(self, ref: ArtifactRef) -> StreamingWorkspaceManifest:
        """Read checked metadata and graph edges, leaving byte verification to restore or verify."""
        with self._catalog.transaction() as connection:
            manifest, _ = self._load_manifest(connection, workspace_object(ref))
            return manifest

    def _verify(self, connection: sqlite3.Connection, item: catalog.Object) -> None:
        if item.kind == "blob":
            catalog.require(connection, item, ())
            reference = BlobRef(digest=item.digest, size=item.size)
            blob_object(reference)
            if item.schema_name != "raw":
                raise ArtifactIntegrityError("invalid streaming blob catalog type")
            verify_file(self._path(item), reference)
            return
        self._verify_manifest_blobs(connection, item)

    def _verify_manifest_blobs(
        self,
        connection: sqlite3.Connection,
        item: catalog.Object,
        cancelled: CancelCheck | None = None,
    ) -> None:
        check_cancel(cancelled)
        _, blobs = self._load_manifest(connection, item)
        for blob in blobs:
            verify_file(self._path(blob_object(blob)), blob, cancelled=cancelled)

    def verify_workspace(self, ref: ArtifactRef, *, cancelled: CancelCheck | None = None) -> None:
        """Verify the entire committed content graph before using workspace evidence."""
        with self._catalog.transaction() as connection:
            self._verify_manifest_blobs(connection, workspace_object(ref), cancelled)

    def _read_tree(
        self, connection: sqlite3.Connection, source: Path, cancelled: CancelCheck | None
    ) -> StreamingWorkspaceManifest:
        check_directory(source, create=False)
        root = source.lstat()
        snapshots = {source: fingerprint(root)}
        entries: list[StreamingWorkspaceEntry] = []
        seen: set[str] = set()
        pending = [source]
        remaining = self.profile.max_total_bytes
        while pending:
            directory = pending.pop()
            if fingerprint(directory.lstat()) != snapshots[directory]:
                raise IsolationError("workspace directory changed during capture")
            with os.scandir(directory) as children:
                for child in children:
                    check_cancel(cancelled)
                    if len(entries) == self.profile.max_entries:
                        raise IsolationError("workspace exceeds its entry limit")
                    path = Path(child.path)
                    relative = path.relative_to(source).as_posix()
                    key = portable_path_key(relative)
                    if key in seen or relative.count("/") >= self.profile.max_depth:
                        raise IsolationError(
                            "workspace has ambiguous names or exceeds its depth limit"
                        )
                    info = path.lstat()
                    if is_linklike(info) or info.st_dev != root.st_dev:
                        raise IsolationError(
                            "workspace links and cross-filesystem entries are unsupported"
                        )
                    if stat.S_ISDIR(info.st_mode):
                        entries.append(StreamingWorkspaceEntry(path=relative, kind="directory"))
                        pending.append(path)
                    else:
                        if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
                            raise IsolationError("workspace file kind or link count is unsupported")
                        limit = min(remaining, self.profile.max_entry_bytes)
                        if info.st_size > limit:
                            raise IsolationError("workspace exceeds its byte limit")
                        with regular_file(path, expected=info) as file:
                            blob = self._put_stream(
                                connection, file, limit=limit, cancelled=cancelled
                            )
                        if blob.size != info.st_size:
                            raise IsolationError("workspace file size changed during capture")
                        entries.append(
                            StreamingWorkspaceEntry(path=relative, kind="file", blob=blob)
                        )
                        remaining -= blob.size
                    snapshots[path] = fingerprint(info)
                    seen.add(key)
        if any(fingerprint(path.lstat()) != mark for path, mark in snapshots.items()):
            raise IsolationError("workspace changed during capture")
        return StreamingWorkspaceManifest(
            entries=tuple(sorted(entries, key=lambda entry: entry.path))
        )

    def _retain(self, connection: sqlite3.Connection, name: str, item: catalog.Object) -> None:
        key = root_key(name)
        row = connection.execute("SELECT kind, digest FROM roots WHERE name=?", (key,)).fetchall()
        if row and row != [item.key]:
            raise ArtifactIntegrityError("retention root is already bound to a different workspace")
        catalog.add_root(connection, key, item)

    def capture_workspace(
        self, source: Path, *, root: str | None = None, cancelled: CancelCheck | None = None
    ) -> ArtifactRef:
        """Stream a quiescent tree into the CAS and optionally publish a retained reference."""
        return self._capture(source, root=root, pin=None, cancelled=cancelled)

    def _capture(
        self, source: Path, *, root: str | None, pin: str | None, cancelled: CancelCheck | None
    ) -> ArtifactRef:
        source = Path(os.path.abspath(source))
        if source.is_relative_to(self.root) or self.root.is_relative_to(source):
            raise IsolationError("workspace and streaming store must be separate trees")
        if root is not None:
            root_key(root)
        try:
            with self._catalog.transaction(initialize=True) as connection:
                check_cancel(cancelled)
                manifest = self._read_tree(connection, source, cancelled)
                check_cancel(cancelled)
                ref = self._store_manifest(
                    connection, manifest, manifest_blobs(manifest, self.profile)
                )
                item = workspace_object(ref)
                check_cancel(cancelled)
                if root is not None:
                    self._retain(connection, root, item)
                if pin is not None:
                    catalog.add_root(connection, pin, item)
                check_cancel(cancelled)
                return ref
        except OSError as error:
            raise IsolationError("could not read the declared streaming workspace") from error

    @contextmanager
    def stage_workspace(
        self, source: Path, *, cancelled: CancelCheck | None = None
    ) -> Iterator[ArtifactRef]:
        """Capture with a durable pin before exposing a staged reference."""
        pin = "pin_" + uuid4().hex
        ref = self._capture(source, root=None, pin=pin, cancelled=cancelled)
        try:
            yield ref
        finally:
            self.release_pin(pin)

    def retain_workspace(self, name: str, ref: ArtifactRef) -> None:
        """Verify and durably bind an immutable workspace to an explicit run root."""
        item = workspace_object(ref)
        with self._catalog.transaction() as connection:
            self._verify(connection, item)
            self._retain(connection, name, item)

    def _root_reference(self, connection: sqlite3.Connection, name: str) -> ArtifactRef:
        rows = cast(
            list[tuple[str, str, int, str]],
            connection.execute(
                """
                SELECT objects.kind, objects.digest, objects.size, objects.schema_name
                FROM objects JOIN roots
                  ON roots.kind=objects.kind AND roots.digest=objects.digest
                WHERE roots.name=?
                """,
                (root_key(name),),
            ).fetchall(),
        )
        if len(rows) != 1 or rows[0][0] != "manifest":
            raise ArtifactIntegrityError("streaming retention root is missing or inconsistent")
        _, identity, size, schema = rows[0]
        ref = ArtifactRef(digest=identity, size=size, schema_name=schema)
        workspace_object(ref)
        return ref

    def root_reference(self, name: str) -> ArtifactRef:
        with self._catalog.transaction() as connection:
            return self._root_reference(connection, name)

    def release_root(self, name: str) -> None:
        """Release this run's retention without changing the artifact or other roots."""
        key = root_key(name)
        with self._catalog.transaction() as connection:
            connection.execute("DELETE FROM roots WHERE name=?", (key,))

    def pin_refs(self, *refs: BlobRef | ArtifactRef) -> str:
        """Verify and retain content until this independently scoped pin is released."""
        if not refs:
            raise ValueError("streaming pin requires at least one reference")
        pin = "pin_" + uuid4().hex
        with self._catalog.transaction() as connection:
            for ref in refs:
                item = blob_object(ref) if isinstance(ref, BlobRef) else workspace_object(ref)
                self._verify(connection, item)
                catalog.add_root(connection, pin, item)
        return pin

    def release_pin(self, pin: str) -> None:
        if _PIN.fullmatch(pin) is None:
            raise ValueError("invalid streaming pin")
        with self._catalog.transaction() as connection:
            connection.execute("DELETE FROM roots WHERE name=?", (pin,))

    @contextmanager
    def pin(self, *refs: BlobRef | ArtifactRef) -> Iterator[str]:
        pin = self.pin_refs(*refs)
        try:
            yield pin
        finally:
            self.release_pin(pin)

    def restore_workspace(
        self, ref: ArtifactRef, output: Path, *, cancelled: CancelCheck | None = None
    ) -> StreamingWorkspaceManifest:
        """Verify and materialize private file copies, then atomically expose the fresh tree."""
        output = Path(os.path.abspath(output))
        if output.is_relative_to(self.root) or self.root.is_relative_to(output):
            raise IsolationError("restore output and streaming store must be separate trees")
        item = workspace_object(ref)
        try:
            with staged_output(output) as stage:
                with self._catalog.transaction() as connection:
                    manifest, _ = self._load_manifest(connection, item)
                    for entry in manifest.entries:
                        check_cancel(cancelled)
                        target = stage / entry.path
                        if entry.blob is None:
                            target.mkdir(mode=0o700)
                        else:
                            with target.open("xb") as output_file:
                                verified_copy(
                                    self._path(blob_object(entry.blob)),
                                    entry.blob,
                                    output_file,
                                    cancelled=cancelled,
                                )
                    check_cancel(cancelled)
                check_cancel(cancelled)
            return manifest
        except OSError as error:
            raise ArtifactWriteError("could not materialize the streaming workspace") from error

    def backup(
        self, output: Path, *, roots: tuple[str, ...], cancelled: CancelCheck | None = None
    ) -> str:
        """Publish a portable evidence bundle and return its independent SHA-256 identity."""
        from .streaming_bundle import (
            MAX_BUNDLE_ROOTS,
            BundleRoot,
            audit_bundle,
            copy_bundle_blob,
            inventory,
            manifest_path,
            write_bundle_manifest,
        )

        if not 1 <= len(roots) <= MAX_BUNDLE_ROOTS:
            raise ValueError("streaming backup requires between one and 32 retention roots")
        for name in roots:
            root_key(name)
        output = Path(os.path.abspath(output))
        if output.is_relative_to(self.root) or self.root.is_relative_to(output):
            raise IsolationError("backup output and streaming store must be separate trees")
        try:
            check_cancel(cancelled)
            with staged_output(output) as stage:
                (stage / "manifests").mkdir(mode=0o700)
                (stage / "objects").mkdir(mode=0o700)
                with self._catalog.transaction() as connection:
                    selected = tuple(
                        BundleRoot(name=name, workspace=self._root_reference(connection, name))
                        for name in sorted(roots)
                    )
                    bundle, blobs = inventory(
                        selected,
                        lambda ref: self._load_manifest(connection, workspace_object(ref))[0],
                    )
                    for ref in {
                        root.workspace.digest: root.workspace for root in selected
                    }.values():
                        manifest = self._load_manifest(connection, workspace_object(ref))[0]
                        write_immutable_bytes(manifest_path(stage, ref), encode(manifest))
                    for blob in blobs:
                        copy_bundle_blob(
                            self._path(blob_object(blob)), stage, blob, cancelled=cancelled
                        )
                identity = write_bundle_manifest(stage, bundle)
                audit_bundle(stage, expected_digest=identity, cancelled=cancelled)
                check_cancel(cancelled)
                return identity
        except OSError as error:
            raise ArtifactWriteError("could not publish a streaming backup") from error

    @classmethod
    def restore_backup(
        cls,
        path: Path,
        output: Path,
        *,
        expected_digest: str | None = None,
        cancelled: CancelCheck | None = None,
    ) -> Self:
        """Verify and import retained workspaces through an unpublished fresh store."""
        from .streaming_bundle import audited_inventory, blob_path, manifest_path

        path, output = Path(os.path.abspath(path)), Path(os.path.abspath(output))
        if output.is_relative_to(path) or path.is_relative_to(output):
            raise IsolationError("backup input and restore output must be separate trees")
        bundle, blobs = audited_inventory(path, expected_digest, cancelled)
        try:
            with staged_output(output) as stage:
                restored = cls(stage)
                with restored._catalog.transaction(initialize=True) as connection:
                    for blob in blobs:
                        with regular_file(blob_path(path, blob)) as source:
                            if (
                                restored._put_stream(
                                    connection, source, limit=blob.size, cancelled=cancelled
                                )
                                != blob
                            ):
                                raise ArtifactIntegrityError(
                                    "portable bundle blob changed during import"
                                )
                    for root in bundle.roots:
                        check_cancel(cancelled)
                        manifest = read_manifest_file(
                            manifest_path(path, root.workspace), root.workspace
                        )
                        children = manifest_blobs(manifest, restored.profile)
                        ref = restored._store_manifest(connection, manifest, children)
                        if ref != root.workspace:
                            raise ArtifactIntegrityError(
                                "portable bundle manifest changed during import"
                            )
                        check_cancel(cancelled)
                        restored._retain(connection, root.name, workspace_object(ref))
                    check_cancel(cancelled)
                for ref in {
                    root.workspace.digest: root.workspace for root in bundle.roots
                }.values():
                    restored.verify_workspace(ref, cancelled=cancelled)
                check_cancel(cancelled)
        except OSError as error:
            raise ArtifactWriteError("could not import a streaming backup") from error
        return cls(output)
