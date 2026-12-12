"""Local process ownership for scheduler-owned disposable attempt snapshots."""

import errno
import os
import re
import shutil
import stat
from collections.abc import Collection, Iterator
from contextlib import contextmanager
from pathlib import Path

from .artifacts import check_directory, is_linklike
from .core.errors import IsolationError

if os.name == "nt":
    import msvcrt
else:
    import fcntl

_ATTEMPT = re.compile(r"att_[0-9a-f]{32}")
_SCRATCH = re.compile(r"(att_[0-9a-f]{32})-[a-z0-9_]{8}")


@contextmanager
def ownership(root: Path, attempt_id: str) -> Iterator[bool]:
    """Hold a nonblocking process-owned lease on a specific scratch identity."""
    if _ATTEMPT.fullmatch(attempt_id) is None:
        raise IsolationError("invalid scratch ownership identity")
    owners = root / ".owners"
    check_directory(owners, create=True)
    lock = owners / attempt_id
    try:
        info = lock.lstat()
    except FileNotFoundError:
        pass
    else:
        if is_linklike(info) or not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
            raise IsolationError("attempt ownership must use a private lock file")
    with lock.open("a+b") as handle:
        descriptor = handle.fileno()
        handle.seek(0)
        try:
            if os.name == "nt":
                msvcrt.locking(descriptor, msvcrt.LK_NBLCK, 1)
            else:
                fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as error:
            if error.errno not in (errno.EACCES, errno.EAGAIN, errno.EDEADLK):
                raise
            yield False
            return
        try:
            yield True
        finally:
            if os.name == "nt":
                msvcrt.locking(descriptor, msvcrt.LK_UNLCK, 1)
            else:
                fcntl.flock(descriptor, fcntl.LOCK_UN)


def reclaim(root: Path, settled: Collection[str]) -> None:
    """Remove only known, settled scratch paths whose owners have exited."""
    if not os.path.lexists(root):
        return
    check_directory(root, create=False)
    expected = root.resolve(strict=True)
    for path in root.iterdir():
        match = _SCRATCH.fullmatch(path.name)
        if match is None or match[1] not in settled:
            continue
        with ownership(root, match[1]) as held:
            if not held or not os.path.lexists(path):
                continue
            check_directory(path, create=False)
            if path.resolve(strict=True).parent != expected:
                raise IsolationError("attempt scratch resolves outside its run-owned directory")
            shutil.rmtree(path)
