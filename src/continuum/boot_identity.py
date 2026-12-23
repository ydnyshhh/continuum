"""Identify the boot that defines the local monotonic clock's epoch."""

import ctypes
import platform
import sys
from functools import cache
from pathlib import Path
from uuid import UUID

from .core.errors import CapabilityError


def _windows_boot_id() -> str:
    if sys.platform != "win32" or platform.machine().lower() not in ("amd64", "x86_64"):
        raise CapabilityError("Windows boot identity requires an x64 host")

    # KUSER_SHARED_DATA is mapped read-only at 0x7FFE0000. Read through BootId,
    # including NtBuildNumber and NtMajorVersion/NtMinorVersion to check the layout.
    build_offset = 0x260
    boot_id_offset = 0x2C4
    fields = (ctypes.c_uint32 * (1 + (boot_id_offset - build_offset) // 4))()
    bytes_read = ctypes.c_size_t()
    kernel = ctypes.WinDLL("kernel32", use_last_error=True)
    current_process = kernel.GetCurrentProcess
    current_process.argtypes = ()
    current_process.restype = ctypes.c_void_p
    read_memory = kernel.ReadProcessMemory
    read_memory.argtypes = (
        ctypes.c_void_p,
        ctypes.c_void_p,
        ctypes.c_void_p,
        ctypes.c_size_t,
        ctypes.POINTER(ctypes.c_size_t),
    )
    read_memory.restype = ctypes.c_int
    size = ctypes.sizeof(fields)
    if (
        not read_memory(
            current_process(), 0x7FFE0000 + build_offset, fields, size, ctypes.byref(bytes_read)
        )
        or bytes_read.value != size
    ):
        raise CapabilityError("could not read the Windows kernel boot sequence")

    version = sys.getwindowsversion()
    header_version = (fields[3], fields[4], fields[0] & 0xFFFF)
    # Servicing builds may differ from the kernel DLL's file version.
    known_versions = ((version.major, version.minor, version.build), version.platform_version)
    if header_version not in known_versions or not fields[-1]:
        raise CapabilityError("Windows kernel boot sequence or layout is unavailable")
    return f"windows:{fields[-1]}"


@cache
def current_boot_id() -> str:
    """Return a boot identifier shared by workers on the supported local host."""
    if sys.platform == "linux":
        try:
            raw_id = Path("/proc/sys/kernel/random/boot_id").read_text(encoding="ascii")
            boot_id = UUID(raw_id.strip())
            if not boot_id.int:
                raise ValueError("empty boot UUID")
        except (OSError, ValueError) as error:
            raise CapabilityError("could not read the Linux kernel boot ID") from error
        return f"linux:{boot_id}"
    if sys.platform == "win32":
        try:
            return _windows_boot_id()
        except (OSError, AttributeError) as error:
            raise CapabilityError("could not read the Windows kernel boot sequence") from error
    raise CapabilityError("durable job recovery requires a Linux or Windows x64 boot identity")
