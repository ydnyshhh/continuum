import base64
import os
import random
import stat
import subprocess
from contextlib import ExitStack
from pathlib import Path
from types import SimpleNamespace

import pytest

from continuum.backends import workspace
from continuum.backends.logical import LogicalBackend
from continuum.backends.workspace import WORKSPACE_ID, WorkspaceBackend, read_tree
from continuum.core.errors import ExecutionError, IsolationError, RestoreMismatchError
from continuum.core.models import Action, TreeEntry, WorkspaceFragment


def _file(path: str, contents: bytes = b"") -> TreeEntry:
    return TreeEntry(path=path, kind="file", content_b64=base64.b64encode(contents).decode("ascii"))


def _files(fragment: WorkspaceFragment) -> dict[str, bytes | None]:
    return {
        entry.path: None if entry.content_b64 is None else base64.b64decode(entry.content_b64)
        for entry in fragment.entries
    }


@pytest.mark.parametrize("seed", range(100))
def test_restore_and_fork_preserve_declared_tree_and_isolate_siblings(tmp_path, seed):
    scratch = tmp_path / "scratch"
    scratch.mkdir()
    source = tmp_path / "source"
    source.mkdir()
    (source / "sub").mkdir()
    (source / "sub" / "empty").mkdir()
    binary = random.Random(seed).randbytes(53 + seed)
    long_name = "x" * 135 + ".txt"
    expected = {
        ".hidden": b"hidden\r\n",
        long_name: b"long filename\n",
        "orders.csv": b"quantity\n2\n3\n7\n",
        "report.csv": b"incomplete report\n",
        "sub": None,
        "sub/empty": None,
        "sub/café-雪.bin": binary,
    }
    for path, contents in expected.items():
        if contents is not None:
            (source / path).write_bytes(contents)

    backend = WorkspaceBackend(scratch, source=source)
    with ExitStack() as cleanup:
        parent = backend.prepare()
        cleanup.callback(parent.close)
        cut = parent.snapshot()
        assert _files(cut) == expected
        left = backend.restore(cut)
        cleanup.callback(left.close)
        right = backend.restore(cut)
        cleanup.callback(right.close)
        assert left.snapshot() == right.snapshot() == cut
        assert len(tuple(scratch.iterdir())) == 3

        left.apply(Action(kind="write_report", method="sum"))
        assert _files(left.snapshot()) == (expected | {"report.csv": b"total_units,12\n"})
        assert right.snapshot() == parent.snapshot() == cut
        right.apply(Action(kind="write_report", method="count"))
        assert _files(right.snapshot()) == (expected | {"report.csv": b"total_units,3\n"})
        assert _files(left.snapshot())["report.csv"] == b"total_units,12\n"
        assert parent.snapshot() == read_tree(source) == cut
    assert list(scratch.iterdir()) == []


def test_delete_and_rename_survive_independent_workspace_round_trips(tmp_path):
    source = tmp_path / "source"
    source.mkdir()
    (source / ".removed").write_bytes(b"remove")
    (source / "old.txt").write_bytes(b"rename")
    before = read_tree(source)

    (source / ".removed").unlink()
    (source / "old.txt").rename(source / "new.txt")
    after = read_tree(source)
    backend = WorkspaceBackend(tmp_path)
    with ExitStack() as cleanup:
        first = backend.restore(before)
        cleanup.callback(first.close)
        second = backend.restore(after)
        cleanup.callback(second.close)
        assert _files(first.snapshot()) == {".removed": b"remove", "old.txt": b"rename"}
        assert _files(second.snapshot()) == {"new.txt": b"rename"}


@pytest.mark.parametrize(
    "entries",
    [
        (_file("../outside"),),
        (_file("/absolute"),),
        (_file("root//item"),),
        (_file("root\\item"),),
        (_file("C:/device"),),
        (_file("file:stream"),),
        (_file("NUL.txt"),),
        (_file("CON .txt"),),
        (_file("CONOUT$.txt"),),
        (_file("LPT¹.txt"),),
        (_file("README~1.TXT"),),
        (_file("filename. "),),
        (_file("✨" * 70),),
        (_file("/".join("x" for _ in range(25))),),
        (_file("file.txt"), _file("file.txt")),
        (_file("Report.csv"),),
        (_file("I.txt"), _file("ı.txt")),
        (_file("Cafe\u0301"), _file("Café")),
        (_file("parent/child"),),
        (_file("parent"), _file("parent/child")),
        (_file("z-last"), _file("a-first")),
        (TreeEntry(path="orders.csv", kind="directory"),),
        (TreeEntry(path="invalid.bin", kind="file", content_b64="invalid!"),),
        (TreeEntry(path="noncanonical.bin", kind="file", content_b64="Zh=="),),
    ],
)
def test_invalid_tree_rejected_before_workspace_allocation(tmp_path, entries):
    fragment = WorkspaceFragment(backend=WORKSPACE_ID, entries=entries)
    with pytest.raises(IsolationError):
        WorkspaceBackend(tmp_path).restore(fragment)
    assert list(tmp_path.iterdir()) == []


def test_rejects_backend_identity_mismatch(tmp_path):
    source = LogicalBackend().prepare()
    with pytest.raises(RestoreMismatchError):
        WorkspaceBackend(tmp_path).restore(source.snapshot())
    source.close()
    assert list(tmp_path.iterdir()) == []


def test_does_not_capture_hardlinked_file(tmp_path):
    source = tmp_path / "tree"
    source.mkdir()
    target = tmp_path / "outside.bin"
    target.write_bytes(b"outside fixture")
    try:
        os.link(target, source / "alias.bin")
    except PermissionError:
        pytest.skip("runner denied temporary hard-link creation")
    with pytest.raises(IsolationError, match="link count"):
        read_tree(source)
    assert target.read_bytes() == b"outside fixture"


def test_rejects_linked_source_or_scratch_root_and_nested_link(tmp_path):
    source = tmp_path / "tree"
    source.mkdir()
    target = tmp_path / "outside"
    target.mkdir()
    (target / "private.txt").write_bytes(b"not part of the declared tree")
    link = source / "alias"
    if os.name == "nt":
        created = subprocess.run(
            ["cmd.exe", "/d", "/c", "mklink", "/J", "tree\\alias", "outside"],
            cwd=tmp_path,
            capture_output=True,
            check=False,
        )
        if created.returncode and b"Access is denied." in created.stderr:
            pytest.skip("runner denied temporary junction creation")
        created.check_returncode()
    else:
        try:
            link.symlink_to(target, target_is_directory=True)
        except PermissionError:
            pytest.skip("runner denied temporary symlink creation")
    try:
        assert (link / "private.txt").is_file()
        with pytest.raises(IsolationError, match="links and reparse"):
            read_tree(source)
        with pytest.raises(IsolationError, match="real directory"):
            read_tree(link)
        with pytest.raises(IsolationError, match="real directory"):
            WorkspaceBackend(link).prepare()
        assert sorted(path.name for path in target.iterdir()) == ["private.txt"]
    finally:
        if os.name == "nt":
            link.rmdir()
        else:
            link.unlink()


def test_rejects_other_filesystem_and_special_files(tmp_path, monkeypatch):
    test_file = tmp_path / "file.txt"
    test_file.touch()
    original_lstat = Path.lstat

    def simulated_lstat(path):
        info = original_lstat(path)
        if path != test_file:
            return info
        return os.stat_result(info[:2] + (info.st_dev + 1,) + info[3:])

    with monkeypatch.context() as injected:
        injected.setattr(Path, "lstat", simulated_lstat)
        with pytest.raises(IsolationError, match="another filesystem"):
            read_tree(tmp_path)

    def simulated_fifo(path):
        info = original_lstat(path)
        return os.stat_result((stat.S_IFIFO,) + info[1:]) if path == test_file else info

    with monkeypatch.context() as injected:
        injected.setattr(Path, "lstat", simulated_fifo)
        with pytest.raises(IsolationError, match="file kind"):
            read_tree(tmp_path)


@pytest.mark.parametrize(
    ("mode", "attributes"),
    [(stat.S_IFLNK, 0), (stat.S_IFDIR, stat.FILE_ATTRIBUTE_REPARSE_POINT)],
)
def test_rejects_link_metadata_even_when_runner_cannot_create_native_links(
    tmp_path, monkeypatch, mode, attributes
):
    entry = tmp_path / "alias"
    entry.touch()
    original_lstat = Path.lstat

    def injected_lstat(path):
        if path == entry:
            return SimpleNamespace(st_mode=mode, st_file_attributes=attributes)
        return original_lstat(path)

    monkeypatch.setattr(Path, "lstat", injected_lstat)
    with pytest.raises(IsolationError, match="links and reparse"):
        read_tree(tmp_path)


def test_bounds_capture_restore_and_tool_mutation(tmp_path, monkeypatch):
    source = tmp_path / "source"
    source.mkdir()
    scratch = tmp_path / "scratch"
    scratch.mkdir()
    orders = b"quantity\n2\n3\n7\n"
    (source / "orders.csv").write_bytes(orders)
    (source / "a.bin").write_bytes(b"12345")
    fragment = read_tree(source)
    backend = WorkspaceBackend(scratch, source=source)

    with monkeypatch.context() as bounds:
        bounds.setattr(workspace, "MAX_ENTRIES", 1)
        with pytest.raises(IsolationError, match="entry limit"):
            backend.prepare()
        with pytest.raises(IsolationError, match="entry limit"):
            backend.restore(fragment)

    with monkeypatch.context() as bounds:
        bounds.setattr(workspace, "MAX_TREE_BYTES", len(orders) - 1)
        with pytest.raises(IsolationError, match="byte limit"):
            backend.prepare()
        with pytest.raises(IsolationError, match="byte limit"):
            backend.restore(fragment)
    assert list(scratch.iterdir()) == []

    with monkeypatch.context() as bounds, ExitStack() as cleanup:
        bounds.setattr(workspace, "MAX_TREE_BYTES", len(orders) + 5)
        clone = backend.restore(fragment)
        cleanup.callback(clone.close)
        with pytest.raises(ExecutionError, match="byte limit"):
            clone.apply(Action(kind="write_report", method="sum"))
        assert clone.snapshot() == fragment
    with monkeypatch.context() as bounds, ExitStack() as cleanup:
        bounds.setattr(workspace, "MAX_ENTRIES", 2)
        clone = backend.restore(fragment)
        cleanup.callback(clone.close)
        with pytest.raises(ExecutionError, match="entry limit"):
            clone.apply(Action(kind="write_report", method="sum"))
        assert clone.snapshot() == fragment
    assert list(scratch.iterdir()) == []


@pytest.mark.parametrize("failure", [OSError, KeyboardInterrupt])
def test_materialize_failure_leaves_no_branch_directory(tmp_path, monkeypatch, failure):
    backend = WorkspaceBackend(tmp_path)
    fragment = WorkspaceFragment(backend=WORKSPACE_ID, entries=(_file("fixture.bin", b"fixture"),))
    original_open = Path.open

    def simulated_open(path, mode="r", *args, **kwargs):
        if mode == "xb" and path.name == "fixture.bin":
            raise failure("injected write failure")
        return original_open(path, mode, *args, **kwargs)

    monkeypatch.setattr(Path, "open", simulated_open)
    expected = IsolationError if failure is OSError else KeyboardInterrupt
    with pytest.raises(expected):
        backend.restore(fragment)
    assert list(tmp_path.iterdir()) == []


def test_failed_report_publish_preserves_previous_bytes_and_cleans_temporary_file(
    tmp_path, monkeypatch
):
    environment = WorkspaceBackend(tmp_path).prepare()
    with ExitStack() as cleanup:
        cleanup.callback(environment.close)
        environment.apply(Action(kind="write_report", method="count"))
        before = environment.snapshot()

        def fail_publish(*args, **kwargs):
            raise OSError("injected atomic publish failure")

        with monkeypatch.context() as injected:
            injected.setattr(workspace.os, "replace", fail_publish)
            with pytest.raises(ExecutionError, match="fixture I/O failed"):
                environment.apply(Action(kind="write_report", method="sum"))
            assert environment.snapshot() == before
        environment.apply(Action(kind="write_report", method="sum"))
        assert _files(environment.snapshot())["report.csv"] == b"total_units,12\n"
    environment.close()
    with pytest.raises(ExecutionError, match="closed"):
        environment.snapshot()
    assert list(tmp_path.iterdir()) == []


def test_close_surfaces_cleanup_failure_and_can_be_retried(tmp_path, monkeypatch):
    environment = WorkspaceBackend(tmp_path).prepare()

    def fail_cleanup(*args, **kwargs):
        raise OSError("injected workspace cleanup failure")

    with monkeypatch.context() as injected:
        injected.setattr(workspace.TemporaryDirectory, "cleanup", fail_cleanup)
        with pytest.raises(IsolationError, match="cleanup failed"):
            environment.close()
        assert len(tuple(tmp_path.iterdir())) == 1
    environment.close()
    assert list(tmp_path.iterdir()) == []
