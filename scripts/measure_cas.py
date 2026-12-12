"""Measure retained file bytes on identical legacy and CAS workspace snapshots."""

import argparse
import base64
import json
import os
import platform
import random
import sqlite3
import time
from pathlib import Path
from tempfile import TemporaryDirectory

from continuum import __version__
from continuum.artifacts import ArtifactStore
from continuum.backends.workspace import WORKSPACE_ID
from continuum.checkpoints import CheckpointStore, EnvironmentSnapshot
from continuum.core.models import TreeEntry, WorkspaceFragment


def stored_bytes(root: Path) -> tuple[int, int]:
    sizes = [path.stat().st_size for path in root.rglob("*") if path.is_file()]
    return len(sizes), sum(sizes)


def measure(store: ArtifactStore, snapshots: tuple[EnvironmentSnapshot, ...]) -> dict[str, int]:
    start = time.perf_counter_ns()
    refs = [store.put(snapshot) for snapshot in snapshots]
    elapsed_put = time.perf_counter_ns() - start
    start = time.perf_counter_ns()
    for ref, expected in zip(refs, snapshots, strict=True):
        if store.get(EnvironmentSnapshot, ref) != expected:
            raise RuntimeError("storage round trip diverged from the source tree")
    elapsed_get = time.perf_counter_ns() - start
    files, byte_count = stored_bytes(store.root)
    return {
        "retained_files": files,
        "physical_file_bytes": byte_count,
        "ingest_ns": elapsed_put,
        "verify_ns": elapsed_get,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--branches", type=int, default=20)
    parser.add_argument("--base-bytes", type=int, default=1024 * 1024)
    args = parser.parse_args()
    if not 1 <= args.branches <= 50 or not 1 <= args.base_bytes <= 2 * 1024 * 1024:
        parser.error("choose 1–50 branches and 1 byte–2 MiB of base data")
    base = TreeEntry(
        path="base.bin",
        kind="file",
        content_b64=base64.b64encode(random.Random(3).randbytes(args.base_bytes)).decode("ascii"),
    )
    snapshots = tuple(
        EnvironmentSnapshot(
            fragment=WorkspaceFragment(
                backend=WORKSPACE_ID,
                entries=(
                    base,
                    TreeEntry(
                        path="mutation.bin",
                        kind="file",
                        content_b64=base64.b64encode(branch.to_bytes(32, "big")).decode("ascii"),
                    ),
                ),
            )
        )
        for branch in range(args.branches + 1)
    )
    with TemporaryDirectory(prefix="continuum-cas-measure-") as temporary:
        root = Path(temporary)
        inline = measure(ArtifactStore(root / "inline"), snapshots)
        cas = measure(CheckpointStore(root / "cas"), snapshots)
        cas["raw_blob_files"], cas["raw_blob_bytes"] = stored_bytes(root / "cas" / "objects")
        cas["registry_bytes"] = (root / "cas" / "cas" / "registry.sqlite3").stat().st_size
    print(
        json.dumps(
            {
                "environment": {
                    "continuum": __version__,
                    "python": platform.python_version(),
                    "sqlite": sqlite3.sqlite_version,
                    "platform": platform.platform(),
                    "logical_cpus": os.cpu_count(),
                },
                "snapshot_count": len(snapshots),
                "common_base_bytes": args.base_bytes,
                "mutation_bytes_per_snapshot": 32,
                "logical_file_bytes": len(snapshots) * (args.base_bytes + 32),
                "inline_m2": inline,
                "file_cas_m3": cas,
                "file_bytes_saved": inline["physical_file_bytes"] - cas["physical_file_bytes"],
                "measurement": "regular-file lengths after closing registry connections",
                "trials": 1,
                "concurrency": 1,
                "filesystem_cache": "uncontrolled",
            },
            indent=2,
            sort_keys=True,
        )
    )


if __name__ == "__main__":
    main()
