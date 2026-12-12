"""Filesystem checks for SQLite databases on trusted local storage."""

import stat
import time
from pathlib import Path

from .artifacts import is_linklike
from .core.errors import ArtifactIntegrityError

_RECHECK_DELAYS = (0, 0.001, 0.004, 0.012, 0.03)


def private_sqlite_file(path: Path) -> bool:
    """Return whether the path exists and has a verified single file link."""
    for delay in _RECHECK_DELAYS:
        if delay:
            time.sleep(delay)
        try:
            info = path.lstat()
        except FileNotFoundError:
            return False
        if is_linklike(info) or not stat.S_ISREG(info.st_mode) or info.st_nlink > 1:
            raise ArtifactIntegrityError("SQLite registry files must be private regular files")
        if info.st_nlink == 1:
            return True
        # On Windows a sharing conflict can make lstat use directory metadata,
        # which has no authoritative link count. SQLite can concurrently remove
        # a sidecar on last close. Recheck before admitting the file or its absence.
    raise ArtifactIntegrityError("could not verify the SQLite registry file link count")
