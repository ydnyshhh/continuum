"""Bounded full-tree snapshots for a sole-writer synthetic workspace."""

import base64
import binascii
import os
import re
import stat
import unicodedata
from pathlib import Path
from tempfile import TemporaryDirectory, mkstemp

from ..core.errors import ExecutionError, IsolationError, RestoreMismatchError
from ..core.models import (
    Action,
    Capabilities,
    Identity,
    StateFragment,
    TreeEntry,
    WorkspaceFragment,
)
from .logical import apply_report_action

WORKSPACE_ID = Identity(name="report-workspace", version=1)
MAX_TREE_BYTES = 4 * 1024 * 1024
MAX_ENTRIES = 1024
_ORDERS = b"quantity\n2\n3\n7\n"
_DEVICE = re.compile(r"^(?:CON|PRN|AUX|NUL|CONIN\$|CONOUT\$|CLOCK\$|(?:COM|LPT)[0-9¹²³])$")
_SHORT_ALIAS = re.compile(r"^[^ .]{1,6}~[0-9]+(?:\.[^ .]{1,3})?$")
_TOOL_FILES = {"orders.csv", "report.csv"}


def is_linklike(info: os.stat_result) -> bool:
    return stat.S_ISLNK(info.st_mode) or bool(
        (getattr(info, "st_file_attributes", None) or 0) & stat.FILE_ATTRIBUTE_REPARSE_POINT
    )


def _path_key(relative: str) -> str:
    parts = relative.split("/")
    if len(relative) > 240 or len(parts) > 24:
        raise IsolationError("workspace path exceeds the portable limit")
    for part in parts:
        stem = part.split(".", 1)[0].rstrip(" ").upper()
        if (
            not part
            or part[-1] in " ."
            or _DEVICE.fullmatch(stem)
            or _SHORT_ALIAS.fullmatch(part)
            or any(c in '\\<>:"|?*' or ord(c) < 32 or 0xD800 <= ord(c) <= 0xDFFF for c in part)
            or len(part.encode("utf-8")) > 200
        ):
            raise IsolationError("workspace contains a nonportable path")
    return unicodedata.normalize("NFC", relative.upper().casefold())


def _directory_info(path: Path) -> os.stat_result:
    info = path.lstat()
    if is_linklike(info) or not stat.S_ISDIR(info.st_mode):
        raise IsolationError("workspace root must be a real directory")
    return info


def checked_tree(fragment: WorkspaceFragment) -> tuple[tuple[TreeEntry, bytes], ...]:
    """Validate names, parent graph and canonical file bytes before writing anything."""
    if len(fragment.entries) > MAX_ENTRIES:
        raise IsolationError("workspace exceeds its entry limit")
    seen: set[str] = set()
    directories = {""}
    entries: list[tuple[TreeEntry, bytes]] = []
    remaining = MAX_TREE_BYTES
    previous = ""
    for entry in fragment.entries:
        key = _path_key(entry.path)
        if key in seen or previous >= entry.path:
            raise IsolationError("workspace entries are duplicate, ambiguous or unsorted")
        if key in _TOOL_FILES and (entry.path != key or entry.kind != "file"):
            raise IsolationError("fixture tool files require exact names and regular file entries")
        if entry.path.rpartition("/")[0] not in directories:
            raise IsolationError("workspace entry has no declared parent directory")
        content = b""
        if entry.content_b64 is not None:
            if len(entry.content_b64) > 4 * ((remaining + 2) // 3):
                raise IsolationError("workspace exceeds its byte limit")
            try:
                content = base64.b64decode(entry.content_b64, validate=True)
            except (binascii.Error, ValueError) as error:
                raise IsolationError("workspace file has invalid base64") from error
            if base64.b64encode(content).decode("ascii") != entry.content_b64:
                raise IsolationError("workspace file has noncanonical base64")
            remaining -= len(content)
            if remaining < 0:
                raise IsolationError("workspace exceeds its byte limit")
        else:
            directories.add(entry.path)
        entries.append((entry, content))
        seen.add(key)
        previous = entry.path
    return tuple(entries)


def read_tree(root: Path) -> WorkspaceFragment:
    try:
        root_info = _directory_info(root)
        entries: list[TreeEntry] = []
        pending = [root]
        remaining = MAX_TREE_BYTES
        while pending:
            directory = pending.pop()
            with os.scandir(directory) as children:
                for child in children:
                    if len(entries) == MAX_ENTRIES:
                        raise IsolationError("workspace exceeds its entry limit")
                    path = Path(child.path)
                    relative = path.relative_to(root).as_posix()
                    _path_key(relative)
                    # DirEntry.stat does not populate the link count on Windows.
                    info = path.lstat()
                    if is_linklike(info):
                        raise IsolationError("workspace links and reparse points are unsupported")
                    if info.st_dev != root_info.st_dev:
                        raise IsolationError(
                            "workspace items on another filesystem are unsupported"
                        )
                    if stat.S_ISDIR(info.st_mode):
                        entries.append(TreeEntry(path=relative, kind="directory"))
                        pending.append(path)
                    elif stat.S_ISREG(info.st_mode) and info.st_nlink == 1:
                        if info.st_size > remaining:
                            raise IsolationError("workspace exceeds its byte limit")
                        with path.open("rb") as file:
                            content = file.read(remaining + 1)
                        if len(content) != info.st_size:
                            raise IsolationError("workspace file size changed during capture")
                        remaining -= len(content)
                        if remaining < 0:
                            raise IsolationError("workspace exceeds its byte limit")
                        entries.append(
                            TreeEntry(
                                path=relative,
                                kind="file",
                                content_b64=base64.b64encode(content).decode("ascii"),
                            )
                        )
                    else:
                        raise IsolationError("workspace file kind or link count is unsupported")
        fragment = WorkspaceFragment(
            backend=WORKSPACE_ID, entries=tuple(sorted(entries, key=lambda item: item.path))
        )
        checked_tree(fragment)
        return fragment
    except OSError as error:
        raise IsolationError("could not read the declared workspace") from error


class WorkspaceEnvironment:
    def __init__(
        self, scratch: TemporaryDirectory[str], entries: tuple[tuple[TreeEntry, bytes], ...]
    ) -> None:
        self._scratch = scratch
        self._closed = False
        self._remaining_bytes = MAX_TREE_BYTES - sum(len(content) for _, content in entries)
        self._entry_count = len(entries)
        self._report_size = next(
            (len(content) for entry, content in entries if entry.path == "report.csv"), None
        )

    def _root(self) -> Path:
        if self._closed:
            raise ExecutionError("workspace environment is closed")
        return Path(self._scratch.name)

    def snapshot(self) -> WorkspaceFragment:
        return read_tree(self._root())

    def _quantities(self) -> tuple[int, ...]:
        with (self._root() / "orders.csv").open("rb") as file:
            contents = file.read(1025)
        lines = contents.splitlines()
        if (
            len(contents) > 1024
            or not 2 <= len(lines) <= 65
            or lines[0] != b"quantity"
            or any(not item.isdigit() or len(item) > 3 for item in lines[1:])
        ):
            raise ExecutionError("orders.csv does not match the report fixture schema")
        return tuple(int(item) for item in lines[1:])

    def _write(self, report: str) -> None:
        contents = report.encode("ascii")
        delta = len(contents) - (self._report_size or 0)
        if delta > self._remaining_bytes:
            raise ExecutionError("report would exceed the workspace byte limit")
        if self._report_size is None and self._entry_count == MAX_ENTRIES:
            raise ExecutionError("report would exceed the workspace entry limit")

        root = self._root()
        descriptor, name = mkstemp(prefix=".report-", dir=root)
        staged = Path(name)
        try:
            with os.fdopen(descriptor, "wb") as file:
                file.write(contents)
            os.replace(staged, root / "report.csv")
        finally:
            staged.unlink(missing_ok=True)
        if self._report_size is None:
            self._entry_count += 1
        self._report_size = len(contents)
        self._remaining_bytes -= delta

    def apply(self, action: Action) -> str:
        self._root()
        try:
            return apply_report_action(action, self._quantities, self._write)
        except OSError as error:
            raise ExecutionError("workspace fixture I/O failed") from error

    def close(self) -> None:
        if not self._closed:
            try:
                self._scratch.cleanup()
            except OSError as error:
                raise IsolationError("workspace cleanup failed") from error
            self._closed = True


class WorkspaceBackend:
    capabilities = Capabilities(
        backend=WORKSPACE_ID, capture_method="filesystem", components=("workspace",)
    )

    def __init__(self, scratch: Path, *, source: Path | None = None) -> None:
        self._scratch = scratch.absolute()
        self._source = None if source is None else source.absolute()

    def prepare(self) -> WorkspaceEnvironment:
        if self._source is not None:
            fragment = read_tree(self._source)
        else:
            fragment = WorkspaceFragment(
                backend=WORKSPACE_ID,
                entries=(
                    TreeEntry(
                        path="orders.csv",
                        kind="file",
                        content_b64=base64.b64encode(_ORDERS).decode("ascii"),
                    ),
                ),
            )
        return self.restore(fragment)

    def restore(self, fragment: StateFragment) -> WorkspaceEnvironment:
        if not isinstance(fragment, WorkspaceFragment) or fragment.backend != WORKSPACE_ID:
            raise RestoreMismatchError("workspace backend identity mismatch")
        entries = checked_tree(fragment)
        try:
            _directory_info(self._scratch)
            scratch = TemporaryDirectory(prefix="branch-", dir=self._scratch)
        except OSError as error:
            raise IsolationError("could not allocate a private workspace") from error
        environment = WorkspaceEnvironment(scratch, entries)
        try:
            root = Path(scratch.name)
            for entry, contents in entries:
                target = root / entry.path
                if entry.kind == "directory":
                    target.mkdir()
                else:
                    with target.open("xb") as file:
                        file.write(contents)
        except BaseException as error:
            environment.close()
            if isinstance(error, OSError):
                raise IsolationError("could not materialize the workspace") from error
            raise
        return environment
