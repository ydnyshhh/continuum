"""Measure verified synthetic workspaces with whole-tree copies and streaming CAS."""

import argparse
import ctypes
import hashlib
import json
import os
import platform
import random
import shutil
import sqlite3
import statistics
import subprocess
import sys
import time
from collections.abc import Callable
from dataclasses import dataclass
from functools import partial
from itertools import product
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Literal

from continuum import __version__

MIB = 1024**2
Backend = Literal["copy", "cas"]
CacheMode = Literal["fresh", "warm"]


@dataclass(frozen=True)
class Tree:
    identity: str
    files: int
    directories: int
    size: int


def tree(root: Path) -> Tree:
    identity = hashlib.sha256()
    files = directories = size = 0
    for path in sorted(root.rglob("*")):
        name = path.relative_to(root).as_posix()
        if path.is_dir():
            entry = name, "directory", 0, None
            directories += 1
        else:
            with path.open("rb") as source:
                file_hash = hashlib.file_digest(source, "sha256").hexdigest()
            length = path.stat().st_size
            entry = name, "file", length, file_hash
            files += 1
            size += length
        identity.update(json.dumps(entry, separators=(",", ":")).encode("utf-8") + b"\n")
    return Tree(identity.hexdigest(), files, directories, size)


def populate(root: Path, size: int, files: int) -> tuple[Path, ...]:
    paths: list[Path] = []
    sections = ("src", "tests", "docs", "assets")
    suffixes = (".py", ".json", ".md", ".bin")
    weights = [1 << (index % 6) for index in range(files)]
    weight_total = sum(weights)
    previous = cumulative = 0
    for index, weight in enumerate(weights):
        section = index % len(sections)
        relative = Path(sections[section], f"pkg{index % 43:02}", f"f{index:05}{suffixes[section]}")
        path = root / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        cumulative += weight
        end = size * cumulative // weight_total
        path.write_bytes(
            hashlib.shake_256(f"continuum-workspace-v1:{index}".encode()).digest(end - previous)
        )
        previous = end
        paths.append(relative)
    (root / "docs" / "empty" / "nested").mkdir(parents=True)
    (root / "assets" / "empty.bin").touch()
    return tuple(paths)


def mutate(root: Path, paths: tuple[Path, ...], percent: int) -> tuple[int, int]:
    selected = random.Random(20261213).sample(paths, (len(paths) * percent + 99) // 100)
    changed = 0
    for relative in selected:
        path = root / relative
        size = path.stat().st_size
        path.write_bytes(
            hashlib.shake_256(f"sibling-v1:{relative.as_posix()}".encode()).digest(size)
        )
        changed += size
    return len(selected), changed


def bytes_retained(root: Path) -> dict[str, int | None]:
    measurements = [regular_file_size(path) for path in root.rglob("*") if path.is_file()]
    allocated = [blocks for _, blocks in measurements if blocks is not None]
    return {
        "files": len(measurements),
        "file_bytes": sum(length for length, _ in measurements),
        "allocated_file_bytes": sum(allocated) if len(allocated) == len(measurements) else None,
    }


def regular_file_size(path: Path) -> tuple[int, int | None]:
    info = path.stat()
    if sys.platform != "win32":
        blocks = getattr(info, "st_blocks", None)
        return info.st_size, blocks * 512 if blocks is not None else None

    import msvcrt
    from ctypes import wintypes

    class FileStandardInfo(ctypes.Structure):
        _fields_ = [
            ("allocation", ctypes.c_int64),
            ("eof", ctypes.c_int64),
            ("links", wintypes.DWORD),
            ("delete_pending", ctypes.c_ubyte),
            ("directory", ctypes.c_ubyte),
        ]

    function = ctypes.WinDLL("kernel32", use_last_error=True).GetFileInformationByHandleEx
    function.argtypes = (wintypes.HANDLE, ctypes.c_int, ctypes.c_void_p, wintypes.DWORD)
    function.restype = wintypes.BOOL
    result = FileStandardInfo()
    with path.open("rb") as source:
        handle = msvcrt.get_osfhandle(source.fileno())
        if not function(handle, 1, ctypes.byref(result), ctypes.sizeof(result)):
            raise ctypes.WinError(ctypes.get_last_error())
    return info.st_size, result.allocation


def peak_rss_bytes() -> int | None:
    if sys.platform in ("linux", "darwin"):
        import resource

        value = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
        return value * 1024 if sys.platform == "linux" else value
    if sys.platform != "win32":
        return None

    from ctypes import wintypes

    class ProcessMemoryCounters(ctypes.Structure):
        _fields_ = [
            ("size", wintypes.DWORD),
            ("page_faults", wintypes.DWORD),
            ("peak_working_set", ctypes.c_size_t),
            ("working_set", ctypes.c_size_t),
            ("peak_paged_pool", ctypes.c_size_t),
            ("paged_pool", ctypes.c_size_t),
            ("peak_nonpaged_pool", ctypes.c_size_t),
            ("nonpaged_pool", ctypes.c_size_t),
            ("page_file", ctypes.c_size_t),
            ("peak_page_file", ctypes.c_size_t),
        ]

    kernel = ctypes.WinDLL("kernel32", use_last_error=True)
    kernel.GetCurrentProcess.restype = wintypes.HANDLE
    kernel.K32GetProcessMemoryInfo.argtypes = (wintypes.HANDLE, ctypes.c_void_p, wintypes.DWORD)
    kernel.K32GetProcessMemoryInfo.restype = wintypes.BOOL
    counters = ProcessMemoryCounters()
    counters.size = ctypes.sizeof(counters)
    if not kernel.K32GetProcessMemoryInfo(
        kernel.GetCurrentProcess(), ctypes.byref(counters), counters.size
    ):
        raise ctypes.WinError(ctypes.get_last_error())
    return counters.peak_working_set


def process_io() -> tuple[int, int] | None:
    if sys.platform == "linux":
        values = dict(line.split(": ") for line in Path("/proc/self/io").read_text().splitlines())
        return int(values["rchar"]), int(values["wchar"])
    if sys.platform != "win32":
        return None

    from ctypes import wintypes

    kernel = ctypes.WinDLL("kernel32", use_last_error=True)
    kernel.GetCurrentProcess.restype = wintypes.HANDLE
    kernel.GetProcessIoCounters.argtypes = (wintypes.HANDLE, ctypes.c_void_p)
    kernel.GetProcessIoCounters.restype = wintypes.BOOL
    counters = (ctypes.c_uint64 * 6)()
    if not kernel.GetProcessIoCounters(kernel.GetCurrentProcess(), ctypes.byref(counters)):
        raise ctypes.WinError(ctypes.get_last_error())
    return counters[3], counters[4]


def timed[T](operation: Callable[[], T]) -> tuple[T, dict[str, int]]:
    before_io = process_io()
    start = time.perf_counter_ns()
    value = operation()
    sample = {"elapsed_ns": time.perf_counter_ns() - start}
    after_io = process_io()
    if before_io is not None and after_io is not None:
        sample["process_read_bytes"] = after_io[0] - before_io[0]
        sample["process_written_bytes"] = after_io[1] - before_io[1]
    return value, sample


def copy_tree(source: Path, destination: Path) -> None:
    shutil.copytree(source, destination, copy_function=shutil.copyfile)


def measure(backend: Backend, cache: CacheMode, root: Path, scratch: Path) -> dict[str, object]:
    names = ("base", "sibling")
    inputs = {name: root / name for name in names}
    retained = scratch / "retained"
    outputs = {name: scratch / name for name in names}
    samples: dict[str, dict[str, int]] = {}
    expected = json.loads((root / "trees.json").read_text(encoding="utf-8"))
    if cache == "warm":
        for source in inputs.values():
            tree(source)
    if backend == "copy":
        for name in names:
            _, samples[f"capture_{name}"] = timed(partial(copy_tree, inputs[name], retained / name))
        for name in names:
            _, samples[f"restore_{name}"] = timed(
                partial(copy_tree, retained / name, outputs[name])
            )
        unique = None
    else:
        from continuum.streaming_store import StreamingStore, WorkspaceProfile

        store = StreamingStore(retained, profile=WorkspaceProfile())
        refs = {}
        for name in names:
            refs[name], samples[f"capture_{name}"] = timed(
                partial(store.capture_workspace, inputs[name], root=name)
            )
        for name, ref in refs.items():
            manifest = store.get_manifest(ref)
            if manifest.logical_bytes != expected[name]["size"]:
                raise RuntimeError("streaming manifest reports a different logical length")
            _, samples[f"restore_{name}"] = timed(
                partial(store.restore_workspace, ref, outputs[name])
            )
        unique = bytes_retained(store.root / "objects" / "sha256")

    for name in names:
        verified, samples[f"verify_{name}"] = timed(partial(tree, outputs[name]))
        if vars(verified) != expected[name]:
            raise RuntimeError(f"{backend} restored {name} with a different file tree")
    (outputs["sibling"] / "assets" / "empty.bin").write_bytes(b"sibling-only modification\n")
    if (
        vars(tree(outputs["base"])) != expected["base"]
        or vars(tree(inputs["base"])) != expected["base"]
        or vars(tree(inputs["sibling"])) != expected["sibling"]
        or vars(tree(outputs["sibling"])) == expected["sibling"]
    ):
        raise RuntimeError("modifying a restored sibling changed another tree")
    retained_before = bytes_retained(retained)
    gc = None
    if backend == "cas":
        with store.pin(refs["sibling"]):
            store.release_root("sibling")
            pinned, samples["collect_pinned"] = timed(
                lambda: store.collect(apply=True, grace_seconds=0)
            )
            if pinned.removed_files:
                raise RuntimeError("collection removed data while both manifests were retained")
        collection_wall_ns = time.time_ns()
        removed, samples["collect_released"] = timed(
            lambda: store.collect(apply=True, grace_seconds=0)
        )
        store.restore_workspace(refs["base"], scratch / "base-after-gc")
        if vars(tree(scratch / "base-after-gc")) != expected["base"]:
            raise RuntimeError("collection changed a retained workspace")
        gc = {
            "removed_files": removed.removed_files,
            "removed_file_bytes": removed.removed_file_bytes,
            "indexed_candidates": removed.indexed_candidates,
            "orphan_candidates": removed.orphan_candidates,
            "staged_candidates": removed.staged_candidates,
            "retained_roots": removed.root_names,
            "collection_wall_ns": collection_wall_ns,
            "unique_blobs_after": bytes_retained(store.root / "objects" / "sha256"),
            "retained_after": bytes_retained(retained),
        }
    return {
        "backend": backend,
        "cache": cache,
        "phases": samples,
        "retained": retained_before,
        "unique_blob_files": unique,
        "peak_rss_bytes": peak_rss_bytes(),
        "gc": gc,
        "fidelity_and_sibling_isolation_passed": True,
    }


def distribution(values: list[int]) -> dict[str, int | float]:
    ordered = sorted(values)
    return {
        "samples": len(values),
        "min": ordered[0],
        "median": statistics.median(ordered),
        "p95": ordered[(len(ordered) * 95 + 99) // 100 - 1],
        "p99": ordered[(len(ordered) * 99 + 99) // 100 - 1],
        "max": ordered[-1],
    }


def benchmark(args: argparse.Namespace) -> dict[str, object]:
    rng = random.Random(args.seed)
    workloads = list(
        product(args.sizes_mib, args.mutation_percent, ("fresh", "warm"), range(args.repetitions))
    )
    rng.shuffle(workloads)
    trials = []
    for size, mutation, cache, repetition in workloads:
        with TemporaryDirectory(prefix="trial-", dir=args.output) as dirname:
            folder = Path(dirname)
            sources = folder / "input"
            files = populate(sources / "base", size * MIB, args.files)
            copy_tree(sources / "base", sources / "sibling")
            count, changed_bytes = mutate(sources / "sibling", files, mutation)
            expected = {name: vars(tree(sources / name)) for name in ("base", "sibling")}
            (sources / "trees.json").write_text(json.dumps(expected), encoding="utf-8")
            backends = ["copy", "cas"]
            rng.shuffle(backends)
            for backend in backends:
                child = subprocess.run(
                    [
                        sys.executable,
                        __file__,
                        "--sample",
                        backend,
                        cache,
                        str(sources),
                        str(folder / backend),
                    ],
                    check=False,
                    capture_output=True,
                    text=True,
                )
                if child.returncode:
                    raise RuntimeError(
                        f"{size} MiB at {mutation}% {cache} {backend}:\n{child.stderr}"
                    )
                result = json.loads(child.stdout)
                trial = {
                    "repetition": repetition,
                    "size_mib_per_tree": size,
                    "mutation_percent": mutation,
                    "mutated_files": count,
                    "mutated_bytes": changed_bytes,
                    "source_trees": expected,
                    **result,
                }
                if backend == "cas":
                    unique = result["unique_blob_files"]["file_bytes"]
                    still_retained = result["gc"]["unique_blobs_after"]["file_bytes"]
                    if unique != size * MIB + changed_bytes:
                        raise RuntimeError("CAS retained bytes do not match the changed file bytes")
                    removed = result["gc"]["removed_file_bytes"]
                    if (
                        still_retained != size * MIB
                        or removed < changed_bytes
                        or (removed != 0 and changed_bytes == 0)
                    ):
                        (args.output / "failed-trial.json").write_text(
                            json.dumps({"seed": args.seed, **trial}, indent=2, sort_keys=True)
                            + "\n",
                            encoding="utf-8",
                        )
                        raise RuntimeError(
                            f"{size} MiB at {mutation}% {cache} had {changed_bytes} changed bytes, "
                            f"but collection reported {result['gc']}"
                        )
                elif result["retained"]["file_bytes"] != 2 * size * MIB:
                    raise RuntimeError("whole-tree snapshot bytes do not match both source trees")
                trials.append(trial)
                print(
                    f"{size} MiB {mutation}% {cache} {backend} {repetition + 1}",
                    file=sys.stderr,
                    flush=True,
                )
    summaries = []
    for size, mutation, cache, backend in product(
        args.sizes_mib, args.mutation_percent, ("fresh", "warm"), ("copy", "cas")
    ):
        group = [
            trial
            for trial in trials
            if (
                trial["size_mib_per_tree"],
                trial["mutation_percent"],
                trial["cache"],
                trial["backend"],
            )
            == (size, mutation, cache, backend)
        ]
        summaries.append(
            {
                "size_mib_per_tree": size,
                "mutation_percent": mutation,
                "cache": cache,
                "backend": backend,
                "elapsed_ns": {
                    phase: distribution([trial["phases"][phase]["elapsed_ns"] for trial in group])
                    for phase in group[0]["phases"]
                },
            }
        )
    return {
        "schema_version": 1,
        "environment": {
            "platform": platform.platform(),
            "python": platform.python_version(),
            "architecture": platform.machine(),
            "logical_cpus": os.cpu_count(),
            "processor": platform.processor(),
            "sqlite": sqlite3.sqlite_version,
            "continuum": __version__,
            "filesystem": args.filesystem,
        },
        "seed": args.seed,
        "repetitions": args.repetitions,
        "generated_files_per_tree": args.files,
        "cache_definitions": {
            "fresh": "fresh process, targets and storage catalog, OS file cache uncontrolled",
            "warm": "same as fresh, then pre-read both source trees in the worker",
        },
        "retained_scope": "regular files under retained snapshot roots, including CAS catalog",
        "allocation_scope": "OS-reported allocation for retained regular files only",
        "io_scope": "process transfer counts, not physical disk traffic",
        "rss_scope": "process lifetime peak, includes interpreter startup and conformance probes",
        "workload_scope": "deterministic synthetic binary files and empty directories",
        "trials": trials,
        "latency_summaries": summaries,
    }


def main() -> None:
    if len(sys.argv) == 6 and sys.argv[1] == "--sample":
        _, _, backend, cache, root, scratch = sys.argv
        if backend not in ("copy", "cas") or cache not in ("fresh", "warm"):
            raise ValueError("unknown benchmark backend or cache mode")
        print(json.dumps(measure(backend, cache, Path(root), Path(scratch))))
        return
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--filesystem", required=True, help="observed output filesystem type")
    parser.add_argument("--sizes-mib", type=int, nargs="+", default=[1, 10, 100])
    parser.add_argument("--mutation-percent", type=int, nargs="+", default=[0, 1, 10, 100])
    parser.add_argument("--files", type=int, default=384)
    parser.add_argument("--repetitions", type=int, default=3)
    parser.add_argument("--seed", type=int, default=20261213)
    args = parser.parse_args()
    if (
        not 1 <= args.files <= 9_700
        or not 1 <= args.repetitions <= 10
        or not all(1 <= size <= 128 for size in args.sizes_mib)
        or not all(0 <= value <= 100 for value in args.mutation_percent)
        or len(set(args.sizes_mib)) != len(args.sizes_mib)
        or len(set(args.mutation_percent)) != len(args.mutation_percent)
    ):
        parser.error("choose 1–9,700 files, 1–10 repetitions, distinct 1–128 MiB and 0–100% cases")
    args.output.mkdir(parents=True)
    report = benchmark(args)
    (args.output / "report.json").write_text(
        json.dumps(report, indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )


if __name__ == "__main__":
    main()
