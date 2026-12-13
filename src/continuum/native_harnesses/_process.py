"""Bounded native transport and namespace checks for both canned runners."""

import os
import select
import subprocess
import time
from pathlib import Path
from typing import BinaryIO

from ..backends.workspace import checked_tree
from ..core.errors import ArtifactIntegrityError, CapabilityError
from ..core.models import WorkspaceFragment
from ..native import MAX_NATIVE_FRAME_BYTES, NativeProtocolError
from ._profiles import host_environment

FIXTURE_HOME = Path("/home/continuum")


class PipeFrames:
    """Bounded newline reads through a Linux process pipe."""

    def __init__(self, pipe: BinaryIO) -> None:
        self._fd = pipe.fileno()
        self._pending = bytearray()

    def read(self, deadline: float) -> bytes:
        while True:
            newline = self._pending.find(b"\n")
            if newline >= 0:
                line = bytes(self._pending[: newline + 1])
                del self._pending[: newline + 1]
                return line
            if len(self._pending) >= MAX_NATIVE_FRAME_BYTES:
                raise ArtifactIntegrityError("native pipe frame exceeds its byte limit")
            remaining = deadline - time.monotonic()
            if remaining <= 0 or not select.select([self._fd], [], [], remaining)[0]:
                raise NativeProtocolError("native pipe timed out")
            chunk = os.read(self._fd, min(16_384, MAX_NATIVE_FRAME_BYTES - len(self._pending)))
            if not chunk:
                raise NativeProtocolError("native app server disconnected")
            self._pending.extend(chunk)

    def assert_closed(self) -> None:
        if self._pending or not select.select([self._fd], [], [], 1)[0] or os.read(self._fd, 1):
            raise NativeProtocolError("native pipe contained additional frames or failed to close")


def isolate_loopback() -> None:
    with Path("/proc/self/uid_map").open(encoding="ascii") as mapping:
        uid_map = mapping.read(160).split()
    if (
        len(uid_map) != 3
        or uid_map[0] != "0"
        or uid_map[2] != "1"
        or not uid_map[1].isdecimal()
        or int(uid_map[1]) == 0
    ):
        raise CapabilityError(
            "native fixture requires a single unprivileged user namespace mapping"
        )
    env = host_environment()
    links = subprocess.check_output(("ip", "-o", "link", "show"), text=True, env=env).splitlines()
    if os.getpid() != 1 or len(links) != 1 or ": lo:" not in links[0]:
        raise CapabilityError("native fixture requires private PID and loopback-only networking")
    subprocess.run(("ip", "link", "set", "lo", "up"), env=env, check=True)


def materialize_workspace(destination: Path, fragment: WorkspaceFragment) -> None:
    destination.mkdir()
    for entry, content in checked_tree(fragment):
        target = destination / entry.path
        if entry.kind == "directory":
            target.mkdir()
        else:
            with target.open("xb") as file:
                file.write(content)
