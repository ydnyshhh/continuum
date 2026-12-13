"""File-level workspace storage with verified records and conservative collection."""

import base64
import os
import re
import sqlite3
from collections.abc import Iterator
from contextlib import contextmanager
from typing import Annotated, Literal, Self
from uuid import uuid4

from pydantic import Field, StringConstraints, ValidationError, model_validator

from . import cas_registry as catalog
from .artifacts import (
    MAX_ARTIFACT_BYTES,
    ArtifactRef,
    digest_leaf,
    read_bounded_file,
    write_immutable_bytes,
)
from .backends.workspace import MAX_ENTRIES, MAX_TREE_BYTES, checked_tree
from .cas_local import CollectionReport as CollectionReport
from .cas_local import LocalCAS
from .core.canonical import decode, digest, encode
from .core.errors import ArtifactIntegrityError, IsolationError
from .core.models import (
    Budget,
    Digest,
    FrozenTerminalState,
    Identity,
    Record,
    TerminalReason,
    Transcript,
    TreeEntry,
    VersionedRecord,
    WorkspaceFragment,
)

_PIN_ID = re.compile(r"pin_[a-f0-9]{32}")


class BlobRef(Record):
    digest: Digest
    size: Annotated[int, Field(ge=0, le=MAX_TREE_BYTES)]
    media_type: Literal["application/octet-stream"] = "application/octet-stream"
    encoding: Literal["raw"] = "raw"


class WorkspaceEntry(Record):
    path: Annotated[str, StringConstraints(min_length=1, max_length=240)]
    kind: Literal["directory", "file"]
    blob: BlobRef | None = None

    @model_validator(mode="after")
    def only_files_reference_bytes(self) -> Self:
        if (self.kind == "file") != (self.blob is not None):
            raise ValueError("only a file entry references a blob")
        return self


class WorkspaceManifest(VersionedRecord):
    format: Literal["file-cas-v1"] = "file-cas-v1"
    backend: Identity
    entries: Annotated[tuple[WorkspaceEntry, ...], Field(max_length=MAX_ENTRIES)]

    @property
    def logical_bytes(self) -> int:
        return sum(entry.blob.size for entry in self.entries if entry.blob is not None)


class WorkspaceTerminal(VersionedRecord):
    format: Literal["terminal-cas-v1"] = "terminal-cas-v1"
    environment: ArtifactRef
    transcript: Transcript
    budget: Budget
    reason: TerminalReason


def _validate_fragment(fragment: WorkspaceFragment) -> tuple[tuple[TreeEntry, bytes], ...]:
    try:
        return checked_tree(fragment)
    except IsolationError as error:
        raise ArtifactIntegrityError("invalid CAS workspace tree") from error


def _split_workspace(
    fragment: WorkspaceFragment,
) -> tuple[WorkspaceManifest, dict[str, bytes]]:
    entries: list[WorkspaceEntry] = []
    contents: dict[str, bytes] = {}
    for entry, data in _validate_fragment(fragment):
        blob = None
        if entry.kind == "file":
            blob = BlobRef(digest=digest(data), size=len(data))
            contents[blob.digest] = data
        entries.append(WorkspaceEntry(path=entry.path, kind=entry.kind, blob=blob))
    return WorkspaceManifest(backend=fragment.backend, entries=tuple(entries)), contents


def workspace_digest(fragment: WorkspaceFragment) -> str:
    """Compute the same identity as a stored workspace tree without mutating the CAS."""
    manifest, _ = _split_workspace(fragment)
    return digest(encode(manifest))


def _object(ref: BlobRef | ArtifactRef) -> catalog.Object:
    if isinstance(ref, BlobRef):
        return catalog.Object("blob", ref.digest, ref.size, "raw")
    if ref.schema_name not in (WorkspaceManifest.__name__, WorkspaceTerminal.__name__):
        raise ArtifactIntegrityError("reference is outside the workspace CAS")
    return catalog.Object("manifest", ref.digest, ref.size, ref.schema_name)


class WorkspaceCAS(LocalCAS):
    """Per-run object store. Detached objects can be reclaimed unless rooted."""

    def _read(self, item: catalog.Object) -> bytes:
        if item.size > (MAX_TREE_BYTES if item.kind == "blob" else MAX_ARTIFACT_BYTES):
            raise ArtifactIntegrityError("CAS object exceeds its byte limit")
        data = read_bounded_file(self._path(item), limit=item.size)
        if len(data) != item.size or digest(data) != item.digest:
            raise ArtifactIntegrityError("CAS object size or SHA-256 mismatch")
        return data

    def _write(
        self,
        connection: sqlite3.Connection,
        item: catalog.Object,
        data: bytes,
        children: tuple[catalog.Object, ...] = (),
    ) -> None:
        path = self._path(item)
        if os.path.lexists(path):
            if self._read(item) != data:
                raise ArtifactIntegrityError("existing CAS bytes disagree with the new object")
        else:
            write_immutable_bytes(path, data)
        catalog.register(connection, item, children)

    def _write_manifest(
        self,
        connection: sqlite3.Connection,
        manifest: WorkspaceManifest | WorkspaceTerminal,
        children: tuple[catalog.Object, ...],
    ) -> ArtifactRef:
        data = encode(manifest)
        ref = ArtifactRef(digest=digest(data), size=len(data), schema_name=type(manifest).__name__)
        self._write(connection, _object(ref), data, children)
        return ref

    def _write_tree(
        self, connection: sqlite3.Connection, manifest: WorkspaceManifest, data: dict[str, bytes]
    ) -> ArtifactRef:
        children: dict[str, catalog.Object] = {}
        for entry in manifest.entries:
            if entry.blob is None or entry.blob.digest in children:
                continue
            item = _object(entry.blob)
            self._write(connection, item, data[item.digest])
            children[item.digest] = item
        return self._write_manifest(connection, manifest, tuple(children.values()))

    def put_blob(self, data: bytes) -> BlobRef:
        """Write detached immutable bytes. Pin the reference for coordinated long-lived use."""
        ref = BlobRef(digest=digest(data), size=len(data))
        with self._catalog.transaction(initialize=True) as connection:
            self._write(connection, _object(ref), data)
        return ref

    def get_blob(self, ref: BlobRef) -> bytes:
        with self._catalog.transaction() as connection:
            item = _object(ref)
            catalog.require(connection, item, ())
            return self._read(item)

    def _put_workspace(
        self, fragment: WorkspaceFragment, *, retain: bool, pin_id: str | None
    ) -> ArtifactRef:
        manifest, payloads = _split_workspace(fragment)
        with self._catalog.transaction(initialize=True) as connection:
            ref = self._write_tree(connection, manifest, payloads)
            if retain:
                catalog.add_root(connection, "workspace_" + digest_leaf(ref.digest), _object(ref))
            if pin_id is not None:
                catalog.add_root(connection, pin_id, _object(ref))
        return ref

    def put_workspace(self, fragment: WorkspaceFragment, *, retain: bool = False) -> ArtifactRef:
        return self._put_workspace(fragment, retain=retain, pin_id=None)

    @contextmanager
    def stage_workspace(self, fragment: WorkspaceFragment) -> Iterator[ArtifactRef]:
        """Atomically write and pin a tree for subsequent checkpoint publication."""
        pin_id = "pin_" + uuid4().hex
        ref = self._put_workspace(fragment, retain=False, pin_id=pin_id)
        try:
            yield ref
        finally:
            self.release_pin(pin_id)

    def put_terminal(
        self, terminal: FrozenTerminalState, *, pin_id: str | None = None
    ) -> ArtifactRef:
        try:
            terminal = FrozenTerminalState.model_validate(terminal)
        except ValidationError as error:
            raise ArtifactIntegrityError("invalid workspace terminal state") from error
        if not isinstance(terminal.environment, WorkspaceFragment):
            raise ArtifactIntegrityError("the workspace CAS accepts workspace terminals")
        if pin_id is not None and not _PIN_ID.fullmatch(pin_id):
            raise ValueError("invalid CAS pin ID")
        manifest, payloads = _split_workspace(terminal.environment)
        with self._catalog.transaction(initialize=True) as connection:
            tree = self._write_tree(connection, manifest, payloads)
            stored = WorkspaceTerminal(
                environment=tree,
                transcript=terminal.transcript,
                budget=terminal.budget,
                reason=terminal.reason,
            )
            ref = self._write_manifest(connection, stored, (_object(tree),))
            catalog.add_root(
                connection, pin_id or "terminal_" + digest_leaf(ref.digest), _object(ref)
            )
        return ref

    def _load_tree(self, connection: sqlite3.Connection, item: catalog.Object) -> WorkspaceFragment:
        if item.kind != "manifest" or item.schema_name != WorkspaceManifest.__name__:
            raise ArtifactIntegrityError("CAS manifest is not a workspace tree")
        manifest = decode(WorkspaceManifest, self._read(item))
        if manifest.logical_bytes > MAX_TREE_BYTES:
            raise ArtifactIntegrityError("CAS workspace exceeds its logical byte limit")
        children = tuple(_object(entry.blob) for entry in manifest.entries if entry.blob)
        catalog.require(connection, item, children)
        contents: dict[str, tuple[int, str]] = {}
        for child in children:
            if (known := contents.get(child.digest)) is not None:
                if known[0] != child.size:
                    raise ArtifactIntegrityError("CAS blob has conflicting lengths")
                continue
            catalog.require(connection, child, ())
            contents[child.digest] = child.size, base64.b64encode(self._read(child)).decode("ascii")
        workspace = WorkspaceFragment(
            backend=manifest.backend,
            entries=tuple(
                TreeEntry(
                    path=entry.path,
                    kind=entry.kind,
                    content_b64=contents[entry.blob.digest][1] if entry.blob is not None else None,
                )
                for entry in manifest.entries
            ),
        )
        _validate_fragment(workspace)
        return workspace

    def _load_terminal(
        self, connection: sqlite3.Connection, item: catalog.Object
    ) -> FrozenTerminalState:
        if item.kind != "manifest" or item.schema_name != WorkspaceTerminal.__name__:
            raise ArtifactIntegrityError("CAS manifest is not a workspace terminal")
        manifest = decode(WorkspaceTerminal, self._read(item))
        tree = _object(manifest.environment)
        catalog.require(connection, item, (tree,))
        try:
            return FrozenTerminalState(
                environment=self._load_tree(connection, tree),
                transcript=manifest.transcript,
                budget=manifest.budget,
                reason=manifest.reason,
            )
        except ValidationError as error:
            raise ArtifactIntegrityError("invalid workspace terminal state") from error

    def get_workspace(self, ref: ArtifactRef) -> WorkspaceFragment:
        with self._catalog.transaction() as connection:
            return self._load_tree(connection, _object(ref))

    def get_terminal(self, ref: ArtifactRef, *, pin_id: str | None = None) -> FrozenTerminalState:
        with self._catalog.transaction() as connection:
            item = _object(ref)
            if (
                pin_id is not None
                and connection.execute(
                    "SELECT 1 FROM roots WHERE name=? AND kind=? AND digest=?", (pin_id, *item.key)
                ).fetchone()
                is None
            ):
                raise ArtifactIntegrityError("committed workspace terminal is missing its CAS pin")
            return self._load_terminal(connection, item)

    def _verify(self, connection: sqlite3.Connection, item: catalog.Object) -> None:
        if item.kind == "blob":
            catalog.require(connection, item, ())
            self._read(item)
        elif item.schema_name == WorkspaceManifest.__name__:
            self._load_tree(connection, item)
        else:
            self._load_terminal(connection, item)

    def retain_checkpoint(self, checkpoint_id: str, workspace: ArtifactRef) -> None:
        """Make the workspace durable before exposing a checkpoint root on disk."""
        with self._catalog.transaction() as connection:
            item = _object(workspace)
            self._load_tree(connection, item)
            catalog.add_root(connection, "checkpoint_" + digest_leaf(checkpoint_id), item)

    def pin_refs(self, *refs: BlobRef | ArtifactRef) -> str:
        """Hold a verified graph across transactions until this pin ID is released."""
        if not refs:
            raise ValueError("a CAS pin requires at least one reference")
        pin = "pin_" + uuid4().hex
        with self._catalog.transaction() as connection:
            for ref in refs:
                item = _object(ref)
                self._verify(connection, item)
                catalog.add_root(connection, pin, item)
        return pin

    def release_pin(self, pin_id: str) -> None:
        """Release an explicit pin. Published checkpoint and terminal roots remain retained."""
        if not _PIN_ID.fullmatch(pin_id):
            raise ValueError("only explicit CAS pin IDs can be released")
        with self._catalog.transaction() as connection:
            connection.execute("DELETE FROM roots WHERE name=?", (pin_id,))

    @contextmanager
    def pin(self, *refs: BlobRef | ArtifactRef) -> Iterator[str]:
        pin = self.pin_refs(*refs)
        try:
            yield pin
        finally:
            self.release_pin(pin)
