"""Bounded raw-file copying and process-local input stability checks."""

import hashlib
import os
import stat
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import BinaryIO, Protocol

from .artifacts import check_directory, is_linklike
from .core.errors import ArtifactIntegrityError, IsolationError, JobCancelled
from .v2.records import BlobRef

BUFFER_BYTES = 1024 * 1024


class BinarySource(Protocol):
    def read(self, size: int, /) -> bytes: ...


class BinarySink(Protocol):
    def write(self, data: bytes, /) -> int: ...


type CancelCheck = Callable[[], bool]


def check_cancel(cancelled: CancelCheck | None) -> None:
    if cancelled is not None and cancelled():
        raise JobCancelled("streaming operation cancelled")


def fingerprint(info: os.stat_result) -> tuple[int, ...]:
    return (
        info.st_dev,
        info.st_ino,
        info.st_mode,
        info.st_nlink,
        info.st_size,
        info.st_mtime_ns,
        info.st_ctime_ns,
    )


@contextmanager
def regular_file(path: Path, *, expected: os.stat_result | None = None) -> Iterator[BinaryIO]:
    """Refuse linked or changed files. The directory owner is trusted."""
    check_directory(path.parent, create=False)
    before = path.lstat()
    if is_linklike(before) or not stat.S_ISREG(before.st_mode) or before.st_nlink != 1:
        raise ArtifactIntegrityError("streaming content must be a private regular file")
    mark = fingerprint(before)
    if expected is not None and mark != fingerprint(expected):
        raise IsolationError("workspace file changed before reading")
    with path.open("rb") as file:
        opened = fingerprint(os.fstat(file.fileno()))
        # Python's Windows path and handle stats can report different ctime values.
        # Retain ctime for before/after comparisons within each stat API.
        cross_identity = opened[:-1] == mark[:-1] if os.name == "nt" else opened == mark
        if not cross_identity:
            raise ArtifactIntegrityError("streaming file changed while opening")
        yield file
        if fingerprint(os.fstat(file.fileno())) != opened or fingerprint(path.lstat()) != mark:
            raise ArtifactIntegrityError("streaming file changed while reading")


def copy_stream(
    source: BinarySource,
    target: BinarySink | None = None,
    *,
    limit: int,
    cancelled: CancelCheck | None = None,
) -> BlobRef:
    """Hash and optionally copy bytes while keeping at most one block in flight."""
    hasher = hashlib.sha256()
    size = 0
    while True:
        check_cancel(cancelled)
        requested = min(BUFFER_BYTES, limit - size + 1)
        block = source.read(requested)
        check_cancel(cancelled)
        if type(block) is not bytes:
            raise ArtifactIntegrityError("streaming source must provide immutable bytes")
        if len(block) > requested:
            raise ArtifactIntegrityError("streaming source returned an oversized block")
        if not block:
            return BlobRef(digest="sha256:" + hasher.hexdigest(), size=size)
        size += len(block)
        if size > limit:
            raise ArtifactIntegrityError("streaming source exceeds its byte limit")
        hasher.update(block)
        if target is not None and target.write(block) != len(block):
            raise OSError("incomplete streaming write")


def verify_file(path: Path, ref: BlobRef, *, cancelled: CancelCheck | None = None) -> None:
    verified_copy(path, ref, cancelled=cancelled)


def verified_copy(
    path: Path,
    ref: BlobRef,
    target: BinarySink | None = None,
    *,
    cancelled: CancelCheck | None = None,
) -> None:
    """Copy only into an unpublished destination until verification completes."""
    check_cancel(cancelled)
    try:
        with regular_file(path) as file:
            info = os.fstat(file.fileno())
            if (
                info.st_size != ref.size
                or copy_stream(file, target, limit=ref.size, cancelled=cancelled) != ref
            ):
                raise ArtifactIntegrityError("streaming object size or SHA-256 mismatch")
        check_cancel(cancelled)
    except FileNotFoundError as error:
        raise ArtifactIntegrityError("streaming object is missing") from error
