"""Normalize creator metadata in this project's ordinary, non-ZIP64 wheels."""

import os
import stat
from pathlib import Path
from struct import Struct
from tempfile import NamedTemporaryFile

from hatchling.builders.hooks.plugin.interface import BuildHookInterface

_END = Struct("<4s4H2IH")
_CENTRAL = Struct("<4s6H3I5H2I")
_LOCAL = Struct("<4s5H3I2H")
_MAX_WHEEL_BYTES = 32 * 1024 * 1024
_ZIP64_ENTRY_COUNT = 0xFFFF
_UTF8_NAME = 1 << 11
_UNIX = 3
_CREATOR_OS_OFFSET = 5


def normalize_wheel(data: bytes) -> bytes:
    """Change only the central-directory creator OS for a verified wheel layout.

    The pinned builder writes POSIX permission bits on both hosts. Normalize
    the creator tag to the system that defines those same attributes. Keep
    the existing compressed streams, local headers, and RECORD payload intact.
    """
    if not _END.size <= len(data) <= _MAX_WHEEL_BYTES:
        raise ValueError("wheel exceeds the supported archive bounds")
    end = len(data) - _END.size
    magic, disk, central_disk, disk_entries, entries, size, offset, comment = _END.unpack_from(
        data, end
    )
    if (
        magic != b"PK\x05\x06"
        or disk != 0
        or central_disk != 0
        or not 0 < entries == disk_entries < _ZIP64_ENTRY_COUNT
        or comment != 0
        or offset + size != end
    ):
        raise ValueError("unsupported wheel end-of-directory record")

    cursor = offset
    creator_offsets: list[int] = []
    members: list[tuple[int, int]] = []
    names: set[bytes] = set()
    for _ in range(entries):
        if cursor + _CENTRAL.size > end:
            raise ValueError("truncated wheel central-directory header")
        header = _CENTRAL.unpack_from(data, cursor)
        creator_os = header[1] >> 8
        name_size, extra_size, entry_comment, entry_disk = header[10:14]
        attributes, local_offset = header[15:17]
        if (
            header[0] != b"PK\x01\x02"
            or creator_os not in (0, _UNIX)
            or header[2] > 20
            or header[3] & ~_UTF8_NAME
            or header[4] not in (0, 8)
            or header[9] == 0xFFFFFFFF
            or name_size == 0
            or extra_size != 0
            or entry_comment != 0
            or entry_disk != 0
            or attributes & 0xFFFF
            or stat.S_IFMT(attributes >> 16) not in (0, stat.S_IFREG)
        ):
            raise ValueError("unsupported wheel central-directory member")
        name_start = cursor + _CENTRAL.size
        name_end = name_start + name_size
        if name_end > end:
            raise ValueError("truncated wheel central-directory name")
        name = data[name_start:name_end]
        if name in names or name.endswith(b"/") or b"\x00" in name:
            raise ValueError("unsupported wheel member name")
        names.add(name)

        local_name = local_offset + _LOCAL.size
        member_end = local_name + name_size + header[8]
        if member_end > offset:
            raise ValueError("wheel member extends past the local data area")
        local = _LOCAL.unpack_from(data, local_offset)
        if (
            local[0] != b"PK\x03\x04"
            or local[1:9] != header[2:10]
            or local[9:] != (name_size, 0)
            or data[local_name : local_name + name_size] != name
        ):
            raise ValueError("wheel local header does not match its central-directory entry")
        members.append((local_offset, member_end))
        if creator_os != _UNIX:
            creator_offsets.append(cursor + _CREATOR_OS_OFFSET)
        cursor = name_end

    if cursor != end:
        raise ValueError("wheel central-directory count or size differs")
    next_start = 0
    for start, stop in sorted(members):
        if start != next_start:
            raise ValueError("wheel local members overlap or have unaccounted bytes")
        next_start = stop
    if next_start != offset:
        raise ValueError("wheel has unaccounted local data")
    if not creator_offsets:
        return data
    normalized = bytearray(data)
    for position in creator_offsets:
        normalized[position] = _UNIX
    return bytes(normalized)


def normalize_build(path: Path) -> None:
    """Atomically replace the completed archive only after full validation."""
    if path.suffix != ".whl":
        raise ValueError("expected a built wheel artifact")
    with path.open("rb") as source:
        data = source.read(_MAX_WHEEL_BYTES + 1)
        mode = stat.S_IMODE(os.fstat(source.fileno()).st_mode)
    normalized = normalize_wheel(data)
    if normalized is data:
        return
    staged: Path | None = None
    try:
        with NamedTemporaryFile(dir=path.parent, prefix=".wheel-normalized-", delete=False) as file:
            staged = Path(file.name)
            file.write(normalized)
            file.flush()
            os.fsync(file.fileno())
        staged.chmod(mode)
        staged.replace(path)
    finally:
        if staged is not None:
            staged.unlink(missing_ok=True)


class WheelBuildHook(BuildHookInterface):
    def finalize(self, version: str, build_data: dict[str, object], artifact_path: str) -> None:
        if version == "standard":
            normalize_build(Path(artifact_path))
