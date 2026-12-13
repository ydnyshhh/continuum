"""Measure three offline restoration methods against identical declared workspaces."""

from __future__ import annotations

import argparse
import platform
import shutil
import sqlite3
import tracemalloc
from collections.abc import Callable
from hashlib import shake_256
from pathlib import Path
from statistics import median
from tempfile import TemporaryDirectory
from time import perf_counter_ns
from typing import Literal

from ..artifacts import ArtifactStore, staged_output
from ..core.canonical import decode, digest, encode, json_bytes
from ..core.errors import ArtifactIntegrityError, SchemaVersionError
from ..core.models import Digest, Record, VersionedRecord
from ..streaming_store import StreamingStore
from .workspace_studies import (
    Family,
    Work,
    Workspace,
    expected,
    materialize,
    read_workspace,
    task,
    transition,
)

type Method = Literal["full-copy", "logical-reconstruction", "streaming-cas"]

METHODS: tuple[Method, ...] = ("full-copy", "logical-reconstruction", "streaming-cas")
PROFILES: tuple[Family, ...] = ("boundary-repair", "data-processing")
_FILES = tuple(f"frame-{i:02d}.dat" for i in range(8))
_NAMES = tuple(f"fixtures/{name}" for name in _FILES) + ("state/task.json", "state/work.json")


class _InventoryError(ArtifactIntegrityError):
    pass


class LogicalSnapshot(VersionedRecord):
    recipe: Literal["synthetic-frames-v1"] = "synthetic-frames-v1"
    state: Workspace


class Measurement(Record):
    elapsed_ns: int
    python_peak_bytes: int


class Trial(VersionedRecord):
    ordinal: int
    profile: Family
    method: Method
    cut: Digest
    logical_bytes: int
    retained_bytes: int
    capture: Measurement
    restore: Measurement
    treatment_ns: int
    treatment: int
    sibling_unchanged: Literal[True] = True
    first_missing_divergence: Literal["workspace-inventory"] = "workspace-inventory"
    first_version_divergence: Literal["work-schema-version"] = "work-schema-version"


class Summary(Record):
    profile: Family
    method: Method
    trials: int
    capture_median_ns: float
    restore_median_ns: float
    capture_p95_ns: int
    restore_p95_ns: int
    capture_python_peak_bytes: int
    restore_python_peak_bytes: int
    logical_bytes_total: int
    retained_bytes_total: int


class Report(VersionedRecord):
    host: str
    python: str
    sqlite: str
    trials_per_pair: Literal[1, 30]
    samples_sha256: Digest
    summaries: tuple[Summary, ...]


def _files(snapshot: Workspace) -> dict[str, bytes]:
    frames = {
        f"fixtures/{name}": shake_256(
            json_bytes(("synthetic-frames-v1", snapshot.task.family, name))
        ).digest(8_192)
        for name in _FILES
    }
    return frames | {
        "state/task.json": encode(snapshot.task),
        "state/work.json": encode(snapshot.work),
    }


def _write(root: Path, snapshot: Workspace) -> None:
    root.mkdir()
    materialize(root / "state", snapshot)
    (root / "fixtures").mkdir()
    for name, data in _files(snapshot).items():
        if name.startswith("fixtures/"):
            (root / name).write_bytes(data)


def _cut(files: dict[str, bytes]) -> str:
    return digest(json_bytes([(name, digest(data)) for name, data in sorted(files.items())]))


def _validate(root: Path, snapshot: Workspace, cut: str) -> None:
    entries = tuple(sorted(p.name for p in root.iterdir()))
    if entries != ("fixtures", "state") or any(
        not (root / p).is_dir() or (root / p).is_symlink() for p in entries
    ):
        raise _InventoryError("workspace directory inventory changed")
    files = tuple(sorted(p.relative_to(root).as_posix() for p in root.glob("*/*")))
    if files != _NAMES or any(not (root / p).is_file() or (root / p).is_symlink() for p in files):
        raise _InventoryError("workspace file inventory changed")
    state = read_workspace(root / "state")
    if state != snapshot or _cut({name: (root / name).read_bytes() for name in files}) != cut:
        raise ArtifactIntegrityError("workspace cut contents changed")


def _timed[T](call: Callable[[], T]) -> tuple[T, Measurement]:
    if tracemalloc.is_tracing():
        raise RuntimeError("workspace profile requires exclusive Python allocation tracing")
    tracemalloc.start()
    try:
        start = perf_counter_ns()
        value = call()
        elapsed = perf_counter_ns() - start
        _, peak = tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()
    return value, Measurement(elapsed_ns=elapsed, python_peak_bytes=peak)


def _cas_bytes(store: StreamingStore) -> int:
    return sum(
        path.stat().st_size
        for section in ("objects/sha256", "cas/manifests/sha256")
        for path in (store.root / section).glob("*/*")
        if path.is_file()
    )


def _read_logical(path: Path) -> Workspace:
    return decode(LogicalSnapshot, path.read_bytes()).state


def _restore(method: Method, retained: Path, cas: StreamingStore, key: str, target: Path) -> None:
    match method:
        case "full-copy":
            shutil.copytree(retained, target)
        case "logical-reconstruction":
            _write(target, _read_logical(retained))
        case "streaming-cas":
            cas.restore_workspace(cas.root_reference(key), target)


def _capture(
    method: Method,
    source: Path,
    retained: Path,
    cas: StreamingStore,
    key: str,
    snapshot: Workspace,
    cut: str,
) -> None:
    match method:
        case "full-copy":
            shutil.copytree(source, retained)
            _validate(retained, snapshot, cut)
        case "logical-reconstruction":
            retained.write_bytes(encode(LogicalSnapshot(state=read_workspace(source / "state"))))
            if _cut(_files(_read_logical(retained))) != cut:
                raise ArtifactIntegrityError("logical workspace recipe diverged from source cut")
        case "streaming-cas":
            ref = cas.capture_workspace(source, root=key)
            cas.verify_workspace(ref)
            if cas.root_reference(key) != ref:
                raise ArtifactIntegrityError("streaming workspace root was not retained")


def _require_controls(root: Path, sibling: Path, snapshot: Workspace, cut: str) -> tuple[int, int]:
    start = perf_counter_ns()
    treated = transition(root / "state", "repair")
    target = expected(snapshot.task)
    if treated.result != target or read_workspace(root / "state").work != treated:
        raise ArtifactIntegrityError("restored workspace failed the behavioral oracle")
    elapsed = perf_counter_ns() - start
    _validate(sibling, snapshot, cut)
    removed = sibling / _NAMES[0]
    original = removed.read_bytes()
    removed.unlink()
    try:
        _validate(sibling, snapshot, cut)
    except _InventoryError:
        removed.write_bytes(original)
    else:
        raise ArtifactIntegrityError("workspace restore accepted a missing component")
    (sibling / "state/work.json").write_bytes(json_bytes({"schema_version": 2}))
    try:
        _validate(sibling, snapshot, cut)
    except SchemaVersionError:
        return elapsed, target
    raise ArtifactIntegrityError("workspace restore accepted an unsupported work schema")


def _retained(output: Path, method: Method, key: str) -> Path:
    return output / method / key


def _trial(
    stage: Path, work: Path, cas: StreamingStore, snapshot: Workspace, method: Method
) -> Trial:
    key = f"{snapshot.task.family}-{snapshot.task.ordinal:02d}"
    retained = _retained(stage, method, key)
    source = work / "source"
    restored = work / "restored"
    sibling = work / "sibling"
    files = _files(snapshot)
    logical_bytes = sum(map(len, files.values()))
    cut = _cut(files)
    _write(source, snapshot)
    _validate(source, snapshot, cut)
    previous_size = _cas_bytes(cas) if method == "streaming-cas" else 0
    _, capture = _timed(lambda: _capture(method, source, retained, cas, key, snapshot, cut))
    if method == "streaming-cas":
        retained_bytes = _cas_bytes(cas) - previous_size
    elif method == "logical-reconstruction":
        retained_bytes = retained.stat().st_size
    else:
        retained_bytes = sum((retained / name).stat().st_size for name in _NAMES)

    def restore() -> None:
        _restore(method, retained, cas, key, restored)
        _validate(restored, snapshot, cut)

    _, restoration = _timed(restore)
    _restore(method, retained, cas, key, sibling)
    elapsed, score = _require_controls(restored, sibling, snapshot, cut)
    _validate(source, snapshot, cut)
    return Trial(
        ordinal=snapshot.task.ordinal,
        profile=snapshot.task.family,
        method=method,
        cut=cut,
        logical_bytes=logical_bytes,
        retained_bytes=retained_bytes,
        capture=capture,
        restore=restoration,
        treatment_ns=elapsed,
        treatment=score,
    )


def _summaries(rows: list[Trial]) -> tuple[Summary, ...]:
    result: list[Summary] = []
    for profile in PROFILES:
        for method in METHODS:
            group = [row for row in rows if row.profile == profile and row.method == method]
            capture = sorted(row.capture.elapsed_ns for row in group)
            restore = sorted(row.restore.elapsed_ns for row in group)
            p95 = (95 * len(group) + 99) // 100 - 1
            result.append(
                Summary(
                    profile=profile,
                    method=method,
                    trials=len(group),
                    capture_median_ns=median(capture),
                    restore_median_ns=median(restore),
                    capture_p95_ns=capture[p95],
                    restore_p95_ns=restore[p95],
                    capture_python_peak_bytes=max(row.capture.python_peak_bytes for row in group),
                    restore_python_peak_bytes=max(row.restore.python_peak_bytes for row in group),
                    logical_bytes_total=sum(row.logical_bytes for row in group),
                    retained_bytes_total=sum(row.retained_bytes for row in group),
                )
            )
    return tuple(result)


def _roster(count: int) -> tuple[tuple[Family, int, Method], ...]:
    return tuple(
        (profile, i, method) for profile in PROFILES for i in range(count) for method in METHODS
    )


def audit(output: Path) -> Report:
    artifacts = ArtifactStore(output)
    report = decode(Report, artifacts.read_named("report.json"))
    raw = artifacts.read_named("workspace-trials.jsonl")
    if not raw.endswith(b"\n") or digest(raw) != report.samples_sha256:
        raise ArtifactIntegrityError("workspace fidelity rows differ from the published manifest")
    rows = [decode(Trial, line) for line in raw.splitlines()]
    if tuple((r.profile, r.ordinal, r.method) for r in rows) != _roster(report.trials_per_pair):
        raise ArtifactIntegrityError("workspace fidelity roster differs from protocol")
    cas = StreamingStore(output / "cas-store")
    seen: set[tuple[str, str]] = set()
    for row in rows:
        snapshot = Workspace(task=task(row.profile, row.ordinal), work=Work())
        key = f"{row.profile}-{row.ordinal:02d}"
        retained = _retained(output, row.method, key)
        files = _files(snapshot)
        if row.method == "streaming-cas":
            ref = cas.root_reference(key)
            manifest = cas.get_manifest(ref)
            incremental = {("manifest", ref.digest): ref.size}
            incremental.update(
                (("blob", entry.blob.digest), entry.blob.size)
                for entry in manifest.entries
                if entry.blob is not None
            )
            retained_bytes = sum(size for item, size in incremental.items() if item not in seen)
            seen.update(incremental)
        elif row.method == "logical-reconstruction":
            retained_bytes = retained.stat().st_size
        else:
            retained_bytes = sum(map(len, files.values()))
        if (
            row.cut != _cut(files)
            or row.logical_bytes != sum(map(len, files.values()))
            or row.treatment != expected(snapshot.task)
            or min(row.capture.elapsed_ns, row.restore.elapsed_ns, row.treatment_ns) <= 0
            or min(row.capture.python_peak_bytes, row.restore.python_peak_bytes) <= 0
            or row.retained_bytes != retained_bytes
        ):
            raise ArtifactIntegrityError(
                "workspace fidelity measurement diverges from retained inputs"
            )
        with TemporaryDirectory(prefix="continuum-fidelity-audit-") as directory:
            restored = Path(directory) / "restored"
            sibling = Path(directory) / "sibling"
            _restore(row.method, retained, cas, key, restored)
            _validate(restored, snapshot, row.cut)
            _restore(row.method, retained, cas, key, sibling)
            _require_controls(restored, sibling, snapshot, row.cut)
    if sum(row.retained_bytes for row in rows if row.method == "streaming-cas") != _cas_bytes(cas):
        raise ArtifactIntegrityError("streaming retained-byte total differs from stored objects")
    if _summaries(rows) != report.summaries:
        raise ArtifactIntegrityError("workspace fidelity report does not reproduce from its rows")
    return report


def run(output: Path, trials: Literal[1, 30] = 30) -> Report:
    with staged_output(output) as stage:
        for method in METHODS[:2]:
            (stage / method).mkdir()
        cas = StreamingStore(stage / "cas-store")
        rows: list[Trial] = []
        for profile, ordinal, method in _roster(trials):
            snapshot = Workspace(task=task(profile, ordinal), work=Work())
            with TemporaryDirectory(prefix="continuum-fidelity-") as directory:
                rows.append(_trial(stage, Path(directory), cas, snapshot, method))
        raw = b"".join(encode(row) + b"\n" for row in rows)
        report = Report(
            host=platform.platform(),
            python=platform.python_version(),
            sqlite=sqlite3.sqlite_version,
            trials_per_pair=trials,
            samples_sha256=digest(raw),
            summaries=_summaries(rows),
        )
        artifacts = ArtifactStore(stage)
        artifacts.write_named("workspace-trials.jsonl", data=raw)
        artifacts.write_named("report.json", data=encode(report))
        audit(stage)
    return report


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=("run", "audit"))
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--smoke", action="store_true")
    args = parser.parse_args(argv)
    if args.command == "audit" and args.smoke:
        parser.error("--smoke is only supported by run")
    report = (
        run(args.output, 1 if args.smoke else 30) if args.command == "run" else audit(args.output)
    )
    print(
        f"{sum(summary.trials for summary in report.summaries)} verified workspace restore trials"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
