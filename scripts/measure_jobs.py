"""Benchmark the durable registry on explicitly unscored local fixture jobs."""

import argparse
import json
import os
import platform
import sqlite3
import statistics
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from tempfile import TemporaryDirectory

from continuum.artifacts import ArtifactStore
from continuum.core.canonical import digest
from continuum.core.models import AttemptId, Digest, VersionedRecord
from continuum.jobs import JobRegistry, JobSpec, QueuePolicy


class BenchmarkResult(VersionedRecord):
    rollout_id: Digest
    attempt_id: AttemptId


def percentiles(values: list[float]) -> dict[str, float]:
    ordered = sorted(values)
    return {
        f"p{point}": round(ordered[int((len(ordered) - 1) * point / 100)], 3)
        for point in (50, 95, 99)
    }


def peak_rss_bytes() -> int | None:
    if sys.platform not in ("linux", "darwin"):
        return None
    import resource

    measured = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return measured if sys.platform == "darwin" else measured * 1024


def measure(path: Path, jobs: tuple[JobSpec, ...], workers: int) -> dict[str, object]:
    path.mkdir()
    registry = JobRegistry(path)
    catalog = ArtifactStore(path)
    begin = time.perf_counter()
    registry.initialize(
        digest(b"registry-benchmark-v1"),
        QueuePolicy(action_cap=len(jobs), max_attempts=1, workers=workers, lease_ms=60_000),
        jobs,
    )
    admitted = time.perf_counter()

    def worker() -> list[float]:
        latencies: list[float] = []
        while True:
            start = time.perf_counter()
            lease = registry.claim()
            if lease is None:
                return latencies
            registry.advance(lease, "RESTORING", "VALIDATING", "RUNNING", "FREEZING", "EVALUATING")
            registry.commit(
                lease,
                charged=1,
                invalid=False,
                promote=lambda lease=lease: catalog.put(
                    BenchmarkResult(rollout_id=lease.job.rollout_id, attempt_id=lease.attempt_id)
                ),
            )
            latencies.append((time.perf_counter() - start) * 1000)

    with ThreadPoolExecutor(max_workers=workers) as pool:
        timings = [
            value for batch in pool.map(lambda _: worker(), range(workers)) for value in batch
        ]
    finished = time.perf_counter()
    status = registry.status()
    committed = registry.committed()
    events = registry.verify_events()
    unique_commits = {event.rollout_id for event in events if event.kind == "completed"}
    if (
        len(committed) != len(jobs)
        or len(timings) != len(jobs)
        or len(unique_commits) != len(jobs)
        or sum(event.kind == "completed" for event in events) != len(jobs)
        or status.spent_actions != len(jobs)
        or status.attempts != len(jobs)
    ):
        raise RuntimeError("durable benchmark lost or duplicated work")
    for job, entry in zip(jobs, committed, strict=True):
        result = catalog.get(BenchmarkResult, entry.result)
        if result.rollout_id != job.rollout_id or result.attempt_id != entry.attempt_id:
            raise RuntimeError("durable benchmark result does not match its lease")
    checked = time.perf_counter()
    return {
        "workers": workers,
        "jobs": len(jobs),
        "committed_results": len(committed),
        "duplicate_commits": 0,
        "failed_jobs": status.failed,
        "provider_calls": status.model_calls,
        "admission_seconds": round(admitted - begin, 3),
        "execution_seconds": round(finished - admitted, 3),
        "audit_seconds": round(checked - finished, 3),
        "jobs_per_second": round(len(jobs) / (finished - admitted), 2),
        "job_latency_ms": percentiles(timings),
        "mean_job_latency_ms": round(statistics.mean(timings), 3),
        "peak_rss_bytes_process_cumulative": peak_rss_bytes(),
        "retained_file_bytes": sum(p.stat().st_size for p in path.rglob("*") if p.is_file()),
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--jobs", type=int, default=10_000)
    parser.add_argument("--workers", nargs="+", type=int, default=[1, 32])
    args = parser.parse_args()
    if not 1 <= args.jobs <= 100_000 or any(not 1 <= workers <= 32 for workers in args.workers):
        parser.error("choose 1–100,000 jobs and 1–32 workers")
    jobs = tuple(
        JobSpec(
            ordinal=index,
            rollout_id=digest(f"benchmark:{index}".encode()),
            arm="benchmark",
            repeat=0,
            action_allowance=1,
        )
        for index in range(args.jobs)
    )
    with TemporaryDirectory(prefix="continuum-job-benchmark-") as temporary:
        results = [
            measure(Path(temporary) / f"trial-{index}", jobs, workers)
            for index, workers in enumerate(args.workers)
        ]
    print(
        json.dumps(
            {
                "platform": platform.platform(),
                "python": platform.python_version(),
                "sqlite": sqlite3.sqlite_version,
                "logical_cpus": os.cpu_count(),
                "filesystem": "system temporary directory",
                "cache": "uncontrolled, new registry per trial",
                "workload": "one action unit and one verified immutable mock artifact per job",
                "trials": results,
            },
            indent=2,
            sort_keys=True,
        )
    )


if __name__ == "__main__":
    main()
