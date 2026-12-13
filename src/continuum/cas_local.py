"""Shared local CAS path and retention operations."""

import math
import os
import re
import sqlite3
import stat
import time
from abc import ABC, abstractmethod
from collections.abc import Iterator
from pathlib import Path

from . import cas_registry as catalog
from .artifacts import check_directory, digest_leaf, is_linklike
from .core.errors import ArtifactIntegrityError, ArtifactWriteError
from .core.models import VersionedRecord

_BUCKET = re.compile(r"[a-f0-9]{2}")
_LEAF = re.compile(r"[a-f0-9]{64}")
_STAGED = re.compile(r"\.staged-[a-z0-9_]{1,128}")


class CollectionReport(VersionedRecord):
    dry_run: bool
    grace_seconds: float
    indexed_candidates: int
    orphan_candidates: int
    staged_candidates: int
    candidate_file_bytes: int
    removed_files: int
    removed_file_bytes: int
    root_names: tuple[str, ...]


class LocalCAS(ABC):
    """Common path layout and collector for profile-specific immutable data."""

    def __init__(self, root: Path) -> None:
        self.root = Path(os.path.abspath(root))
        self._catalog = catalog.Catalog(self.root / "cas")

    def _sha_path(self, kind: catalog.ObjectKind) -> Path:
        return self.root / ("objects" if kind == "blob" else "cas/manifests") / "sha256"

    def _path(self, item: catalog.Object) -> Path:
        leaf = digest_leaf(item.digest)
        return self._sha_path(item.kind) / leaf[:2] / leaf

    @abstractmethod
    def _verify(self, connection: sqlite3.Connection, item: catalog.Object) -> None:
        """Validate a root and its protected descendants before collection."""

    def _namespace(self, kind: catalog.ObjectKind) -> Iterator[tuple[Path, os.stat_result, bool]]:
        directory = self._sha_path(kind)
        if not os.path.lexists(directory):
            return
        check_directory(directory, create=False)
        for bucket in sorted(directory.iterdir()):
            if not _BUCKET.fullmatch(bucket.name):
                continue
            check_directory(bucket, create=False)
            for path in sorted(bucket.iterdir()):
                staged = _STAGED.fullmatch(path.name) is not None
                if not staged and (not _LEAF.fullmatch(path.name) or path.name[:2] != bucket.name):
                    continue
                info = path.lstat()
                if is_linklike(info) or not stat.S_ISREG(info.st_mode):
                    raise ArtifactIntegrityError("unsafe object found in the CAS namespace")
                yield path, info, staged

    def collect(self, *, apply: bool = False, grace_seconds: float = 3600.0) -> CollectionReport:
        """Mark and sweep detached objects. Physical deletion requires explicit opt-in."""
        if not math.isfinite(grace_seconds) or not 0 <= grace_seconds <= 1_000_000_000:
            raise ValueError("CAS grace period must be between zero and one billion seconds")
        # Zero grace bypasses timestamps, including future-dated objects after a
        # wall-clock regression. The graph and writer lock still protect live data.
        cutoff = time.time_ns() - int(grace_seconds * 1_000_000_000) if grace_seconds else 2**63 - 1
        detached: tuple[catalog.Object, ...] = ()
        roots: tuple[str, ...] = ()
        candidates: dict[Path, int] = {}
        orphans = 0
        stages = 0
        try:
            if os.path.lexists(self._catalog.path):
                with self._catalog.transaction() as connection:
                    roots = catalog.roots(connection)
                    for item in catalog.protected_objects(connection):
                        self._verify(connection, item)
                    detached = catalog.collectable(connection, cutoff)
                    eligible = {item.key for item in detached}
                    for kind in ("blob", "manifest"):
                        for path, info, staged in self._namespace(kind):
                            past_grace = not grace_seconds or info.st_mtime_ns <= cutoff
                            if staged:
                                # An active writer holds this same lock until it
                                # completes publication or cleans its stage.
                                if past_grace:
                                    candidates[path] = info.st_size
                                    stages += 1
                                continue
                            key = (kind, "sha256:" + path.name)
                            if key in eligible:
                                candidates[path] = info.st_size
                            elif past_grace and catalog.lookup(connection, key) is None:
                                orphans += 1
                                candidates[path] = info.st_size
                    if apply:
                        # GC holds the catalog writer lock through unlinks. A crash can
                        # leave already-unlinked detached rows, which a later sweep clears.
                        catalog.forget(connection, detached)
                        for path in candidates:
                            path.unlink()
            elif any(os.path.lexists(self._sha_path(kind)) for kind in ("blob", "manifest")):
                raise ArtifactIntegrityError("objects exist without a CAS registry")
        except OSError as error:
            raise ArtifactWriteError("CAS namespace collection failed") from error
        file_bytes = sum(candidates.values())
        return CollectionReport(
            dry_run=not apply,
            grace_seconds=grace_seconds,
            indexed_candidates=len(detached),
            orphan_candidates=orphans,
            staged_candidates=stages,
            candidate_file_bytes=file_bytes,
            removed_files=len(candidates) if apply else 0,
            removed_file_bytes=file_bytes if apply else 0,
            root_names=roots,
        )
