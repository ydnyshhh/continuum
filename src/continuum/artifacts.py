"""Bounded, content-addressed records for the trusted local run directory."""

import ctypes
import errno
import os
import re
import stat
import sys
import tempfile
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Annotated, Literal

from pydantic import Field, StringConstraints

from .core.canonical import decode, digest, encode
from .core.errors import ArtifactIntegrityError, ArtifactWriteError, CapabilityError, ConfigError
from .core.models import Digest, Record, VersionedRecord

MAX_ARTIFACT_BYTES = 8 * 1024 * 1024
_DIGEST = re.compile(r"sha256:([0-9a-f]{64})")
_SAFE_NAME = re.compile(r"[a-z0-9][a-z0-9_.-]{0,127}")
_DOS_DEVICE = re.compile(r"(?:con|prn|aux|nul|(?:com|lpt)[0-9])(?:\.|$)")
_WINDOWS_REPARSE_POINT = 0x0400  # Win32 FILE_ATTRIBUTE_REPARSE_POINT.
_AT_FDCWD = -100
_RENAME_NOREPLACE = 1


class ArtifactRef(Record):
    digest: Digest
    size: Annotated[int, Field(ge=1, le=MAX_ARTIFACT_BYTES)]
    schema_name: Annotated[str, StringConstraints(pattern=r"^[A-Za-z][A-Za-z0-9_]{0,63}$")]
    media_type: Literal["application/json"] = "application/json"
    encoding: Literal["utf-8"] = "utf-8"


def digest_leaf(value: str) -> str:
    match = _DIGEST.fullmatch(value)
    if match is None:
        raise ArtifactIntegrityError("invalid SHA-256 artifact identity")
    return match[1]


def is_linklike(info: os.stat_result) -> bool:
    return stat.S_ISLNK(info.st_mode) or bool(
        (getattr(info, "st_file_attributes", 0) or 0) & _WINDOWS_REPARSE_POINT
    )


def check_directory(path: Path, *, create: bool) -> None:
    for directory in (*reversed(path.parents), path):
        try:
            info = directory.lstat()
        except FileNotFoundError:
            if not create or directory == directory.parent:
                raise
            try:
                directory.mkdir(mode=0o700)
            except FileExistsError:
                pass
            info = directory.lstat()
        if is_linklike(info) or not stat.S_ISDIR(info.st_mode):
            raise ArtifactIntegrityError("artifact path has a non-directory or linked ancestor")


def read_bounded_file(path: Path, *, limit: int = MAX_ARTIFACT_BYTES) -> bytes:
    try:
        check_directory(path.parent, create=False)
        info = path.lstat()
        if is_linklike(info) or not stat.S_ISREG(info.st_mode):
            raise ArtifactIntegrityError("artifact must be a regular file")
        if info.st_size > limit:
            raise ArtifactIntegrityError("artifact exceeds its byte limit")
        with path.open("rb") as file:
            data = file.read(limit + 1)
        if len(data) > limit:
            raise ArtifactIntegrityError("artifact exceeds its byte limit")
        return data
    except OSError as error:
        raise ArtifactIntegrityError(f"could not read local artifact {path.name}") from error


def write_immutable_bytes(path: Path, data: bytes) -> None:
    if len(data) > MAX_ARTIFACT_BYTES:
        raise ArtifactIntegrityError("artifact exceeds its byte limit")
    try:
        check_directory(path.parent, create=True)
        staged: Path | None = None
        try:
            with tempfile.NamedTemporaryFile(
                dir=path.parent, prefix=".staged-", delete=False
            ) as file:
                staged = Path(file.name)
                file.write(data)
                file.flush()
                os.fsync(file.fileno())
            try:
                # Windows rename is exclusive. POSIX rename can replace and needs a link instead.
                if os.name == "nt":
                    staged.rename(path)
                else:
                    os.link(staged, path)
            except FileExistsError as error:
                if read_bounded_file(path, limit=len(data)) != data:
                    raise ArtifactIntegrityError(
                        "immutable artifact already exists with different bytes"
                    ) from error
        finally:
            if staged is not None:
                staged.unlink(missing_ok=True)
    except OSError as error:
        raise ArtifactWriteError(f"could not publish local artifact {path.name}") from error


class ArtifactStore:
    """Store immutable canonical records and small run files beneath a chosen root.

    The local filesystem must support exclusive same-volume publication.
    All participants trust the filesystem owner and use this store for writes.
    """

    def __init__(self, root: Path) -> None:
        self.root = Path(os.path.abspath(root))

    def _named_path(self, relative: tuple[str, ...]) -> Path:
        if not relative or any(
            _SAFE_NAME.fullmatch(part) is None or part.endswith(".") or _DOS_DEVICE.match(part)
            for part in relative
        ):
            raise ArtifactIntegrityError("invalid relative artifact path")
        return self.root.joinpath(*relative)

    def read_named(self, *relative: str, limit: int = MAX_ARTIFACT_BYTES) -> bytes:
        if not 0 <= limit <= MAX_ARTIFACT_BYTES:
            raise ArtifactIntegrityError("invalid artifact read limit")
        return read_bounded_file(self._named_path(relative), limit=limit)

    def write_named(self, *relative: str, data: bytes) -> None:
        write_immutable_bytes(self._named_path(relative), data)

    def put(self, record: VersionedRecord) -> ArtifactRef:
        try:
            data = encode(record)
        except (ValueError, RecursionError) as error:
            raise ArtifactIntegrityError("record cannot be encoded") from error
        if len(data) > MAX_ARTIFACT_BYTES:
            raise ArtifactIntegrityError("artifact exceeds its byte limit")
        decode(type(record), data)
        ref = ArtifactRef(digest=digest(data), size=len(data), schema_name=type(record).__name__)
        leaf = digest_leaf(ref.digest)
        self.write_named("artifacts", "sha256", leaf[:2], leaf, data=data)
        return ref

    def get[T: VersionedRecord](self, schema: type[T], ref: ArtifactRef) -> T:
        if (
            ref.schema_name != schema.__name__
            or ref.media_type != "application/json"
            or ref.encoding != "utf-8"
        ):
            raise ArtifactIntegrityError(f"invalid artifact descriptor for {schema.__name__}")
        leaf = digest_leaf(ref.digest)
        data = self.read_named("artifacts", "sha256", leaf[:2], leaf, limit=ref.size)
        if len(data) != ref.size or digest(data) != ref.digest:
            raise ArtifactIntegrityError(f"artifact digest or size mismatch for {schema.__name__}")
        return decode(schema, data)


def read_local_file(root: Path, relative: Path) -> bytes:
    return ArtifactStore(root).read_named(*relative.parts)


def write_immutable_file(root: Path, relative: Path, data: bytes) -> None:
    ArtifactStore(root).write_named(*relative.parts, data=data)


def _rename_directory_no_replace(stage: Path, output: Path) -> None:
    if os.name == "nt":
        stage.rename(output)
        return
    if sys.platform != "linux":
        raise CapabilityError("atomic directory publication is unavailable on this platform")

    library = ctypes.CDLL(None, use_errno=True)
    try:
        rename = library.renameat2
    except AttributeError as error:
        raise CapabilityError("atomic directory publication requires Linux renameat2") from error
    rename.argtypes = [ctypes.c_int, ctypes.c_char_p, ctypes.c_int, ctypes.c_char_p, ctypes.c_uint]
    rename.restype = ctypes.c_int
    if rename(_AT_FDCWD, os.fsencode(stage), _AT_FDCWD, os.fsencode(output), _RENAME_NOREPLACE):
        code = ctypes.get_errno()
        if code in (errno.ENOSYS, errno.EINVAL, errno.EOPNOTSUPP):
            raise CapabilityError("the kernel or filesystem cannot publish a directory exclusively")
        raise OSError(code, os.strerror(code), stage, None, output)


@contextmanager
def staged_output(output: Path) -> Iterator[Path]:
    """Publish a complete staged directory with an atomic no-replace move."""
    output = Path(os.path.abspath(output))
    if os.path.lexists(output):
        raise ConfigError("output already exists; choose a fresh run directory")
    check_directory(output.parent, create=True)
    with tempfile.TemporaryDirectory(prefix=".continuum-stage-", dir=output.parent) as temporary:
        stage = Path(temporary)
        yield stage
        try:
            _rename_directory_no_replace(stage, output)
        except OSError as error:
            if error.errno in (errno.EEXIST, errno.ENOTEMPTY) or (
                os.name == "nt" and os.path.lexists(output)
            ):
                raise ConfigError("output appeared during execution") from error
            raise
