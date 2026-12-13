"""Measure the local campaign runner on matched synthetic, provider-free jobs."""

import argparse
import json
import os
import platform
import random
import sqlite3
import statistics
import sys
import threading
import time
from collections import defaultdict
from importlib.metadata import version
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import cast

from continuum.campaign import (
    Attempt,
    AttemptResult,
    Campaign,
    CampaignJob,
    CampaignPolicy,
    CampaignStatus,
    Resources,
    TransactionTiming,
    Usage,
    WorkerProfile,
)
from continuum.v2 import ImplementationRef, SchemaRef, record_identity
from continuum.v2.canonical import bytes_identity

_PLAN = b"continuum-synthetic-campaign-v1"
_IMPLEMENTATION = ImplementationRef(
    implementation=SchemaRef(namespace="continuum.benchmark", name="campaign", version=1),
    configuration_digest=bytes_identity(_PLAN),
)


def latency(samples: list[int]) -> dict[str, int | float]:
    ordered = sorted(samples)
    return {
        "samples": len(ordered),
        "mean_ms": round(statistics.mean(ordered) / 1e6, 6),
        **{
            f"p{point}_ms": round(ordered[(len(ordered) - 1) * point // 100] / 1e6, 6)
            for point in (50, 95, 99)
        },
    }


def peak_rss_bytes() -> int | None:
    if sys.platform not in ("linux", "darwin"):
        return None
    import resource

    measured = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return measured if sys.platform == "darwin" else measured * 1024


def _result(slot: str, attempt_id: str) -> bytes:
    return f"synthetic-validated:{slot}:{attempt_id}".encode("ascii")


def _audit(
    campaign: Campaign, status: CampaignStatus, specs: tuple[CampaignJob, ...], workers: int
) -> dict[str, object]:
    results = campaign.results()
    events = campaign.audit()
    slots = {spec.slot for spec in specs}
    accepted = [event for event in events if event.kind == "succeeded"]
    by_slot = {entry.job.slot: entry for entry in results}
    if (
        len(results) != len(specs)
        or len(accepted) != len(specs)
        or set(by_slot) != slots
        or {event.slot for event in accepted} != slots
        or {entry.attempt_id for entry in results} != {event.attempt_id for event in accepted}
        or len({entry.attempt_id for entry in results}) != len(specs)
        or any(entry.generation != 1 for entry in results)
        or (status.planned, status.succeeded, status.attempts) != (len(specs),) * 3
        or any((status.queued, status.active, status.invalid, status.failed, status.cancelled))
        or status.evaluator_failed
        or status.cancellation_requested
        or status.provider_overage
        or status.unattributed_tokens
        or status.spent != Usage(actions=len(specs))
        or status.reserved != Usage()
        or status.unresolved != Usage()
        or status.occupied != Resources()
    ):
        raise RuntimeError("campaign benchmark lost or duplicated work or usage")
    for spec in specs:
        entry = by_slot[spec.slot]
        artifact = entry.result.artifact
        if (
            entry.job != spec
            or entry.result.status != "succeeded"
            or artifact is None
            or campaign.store.get_blob(artifact) != _result(spec.slot, entry.attempt_id)
        ):
            raise RuntimeError("campaign benchmark accepted a mismatched mock result")
    for event in accepted:
        assert event.slot is not None
        entry = by_slot[event.slot]
        if (event.attempt_id, event.generation) != (
            entry.attempt_id,
            entry.generation,
        ) or event.subject != record_identity(entry.result):
            raise RuntimeError("campaign benchmark found mismatched committed result provenance")

    timestamps: dict[str, dict[str, int]] = defaultdict(dict)
    concurrent = peak_concurrent = 0
    for event in events:
        if event.slot is not None:
            timestamps[event.slot][event.kind] = event.at_ns
        if event.kind == "leased":
            concurrent += 1
            peak_concurrent = max(peak_concurrent, concurrent)
        elif event.kind == "succeeded":
            concurrent -= 1
    if concurrent != 0 or not 1 <= peak_concurrent <= min(workers, len(specs)):
        raise RuntimeError("campaign benchmark did not observe a balanced lease lifecycle")
    intervals = {
        "queue_to_lease": ("queued", "leased"),
        "lease_to_commit": ("leased", "succeeded"),
        "cleanup": ("cleanup", "committing"),
        "commit": ("committing", "succeeded"),
    }
    return {
        "committed_results": len(results),
        "duplicate_accepted_results": 0,
        "audited_events": len(events),
        "peak_concurrent_leases": peak_concurrent,
        "status": status.model_dump(mode="json"),
        "ledger_latency": {
            label: latency([times[end] - times[start] for times in timestamps.values()])
            for label, (start, end) in intervals.items()
        },
    }


def measure(path: Path, jobs: int, workers: int) -> dict[str, object]:
    timing_lock = threading.Lock()
    phases: dict[str, list[int]] = defaultdict(list)
    transactions: dict[str, list[int]] = defaultdict(list)
    callback_threads: set[int] = set()

    def on_transaction(timing: TransactionTiming) -> None:
        mode = "write" if timing.write else "read"
        with timing_lock:
            transactions[f"{mode}_acquire"].append(timing.wait_ns)
            transactions[f"{mode}_held"].append(timing.held_ns)

    def execute(attempt: Attempt) -> AttemptResult:
        started = time.perf_counter_ns()
        attempt.phase("restoring")
        reading = time.perf_counter_ns()
        restored = attempt.store.get_blob(attempt.lease.job.plan)
        after_restore = time.perf_counter_ns()
        attempt.phase("validating")
        if restored != _PLAN:
            raise RuntimeError("mock plan does not match the independently specified fixture")
        after_validate = time.perf_counter_ns()
        attempt.phase("running")
        attempt.admit_action()
        payload = _result(attempt.lease.job.slot, attempt.lease.attempt_id)
        after_action = time.perf_counter_ns()
        attempt.phase("freezing")
        staging = time.perf_counter_ns()
        artifact = attempt.store.put_blob(payload)
        after_freeze = time.perf_counter_ns()
        attempt.phase("evaluating")
        if attempt.store.get_blob(artifact) != payload:
            raise RuntimeError("mock evaluator could not recapture the frozen artifact")
        after_evaluate = time.perf_counter_ns()
        attempt.phase("cleanup")
        attempt.phase("committing")
        with timing_lock:
            callback_threads.add(threading.get_ident())
            phases["restore"].append(after_restore - started)
            phases["validate"].append(after_validate - after_restore)
            phases["action"].append(after_action - after_validate)
            phases["stage"].append(after_freeze - after_action)
            phases["evaluate"].append(after_evaluate - after_freeze)
            phases["plan_blob_read_and_verify"].append(after_restore - reading)
            phases["result_blob_stage"].append(after_freeze - staging)
        return AttemptResult(status="succeeded", artifact=artifact)

    begin = time.perf_counter_ns()
    plan = Campaign(path).store.put_blob(_PLAN)
    resources = Resources(cpu=1, environment_slots=1)
    specs = tuple(
        CampaignJob(
            slot=f"job_{index:05d}",
            plan=plan,
            implementation=_IMPLEMENTATION,
            resources=resources,
            allowance=Usage(actions=1),
        )
        for index in range(jobs)
    )
    policy = CampaignPolicy(
        budget=Usage(actions=jobs),
        workers=workers,
        capacity=Resources(cpu=workers, environment_slots=workers),
        max_attempts=1,
    )
    Campaign.create(path, policy, specs)
    admitted = time.perf_counter_ns()
    campaign = Campaign(path, on_transaction=on_transaction)
    worker = WorkerProfile(implementations=(_IMPLEMENTATION,), resources=resources)
    cpu_start = time.process_time_ns()
    status = campaign.run(worker, execute, workers=workers)
    cpu_end = time.process_time_ns()
    finished = time.perf_counter_ns()
    transaction_execution = {name: list(samples) for name, samples in transactions.items()}
    checked = _audit(campaign, status, specs, workers)
    audit_finished = time.perf_counter_ns()
    elapsed = (finished - admitted) / 1e9
    return {
        "workers": workers,
        "callback_threads": len(callback_threads),
        "jobs": jobs,
        **checked,
        "admission_seconds": round((admitted - begin) / 1e9, 6),
        "execution_seconds": round(elapsed, 6),
        "execution_cpu_seconds": round((cpu_end - cpu_start) / 1e9, 6),
        "audit_seconds": round((audit_finished - finished) / 1e9, 6),
        "jobs_per_second": round(jobs / elapsed, 6),
        "callback_latency": {name: latency(samples) for name, samples in phases.items()},
        "sqlite_transaction_latency": {
            name: latency(samples) for name, samples in transaction_execution.items()
        },
        "peak_rss_bytes_process_cumulative": peak_rss_bytes(),
        "retained_file_bytes": sum(p.stat().st_size for p in path.rglob("*") if p.is_file()),
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--jobs", type=int, default=10_000)
    parser.add_argument("--workers", nargs="+", type=int, default=[1, 4, 8, 16, 32])
    parser.add_argument("--repeats", type=int, default=5)
    parser.add_argument("--seed", type=int, default=8785)
    parser.add_argument("--work-directory", type=Path)
    parser.add_argument("--filesystem", default="unspecified")
    parser.add_argument("--host-note", default="")
    args = parser.parse_args()
    if not 1 <= args.jobs <= 10_000 or not 1 <= args.repeats <= 100:
        parser.error("choose 1–10,000 jobs and 1–100 repeats")
    if len(set(args.workers)) != len(args.workers) or any(not 1 <= w <= 32 for w in args.workers):
        parser.error("choose distinct worker counts from 1 to 32")

    randomizer = random.Random(args.seed)
    trials = []
    throughputs: dict[int, list[float]] = defaultdict(list)
    started_ns = time.time_ns()
    for repeat in range(1, args.repeats + 1):
        ordering = list(args.workers)
        randomizer.shuffle(ordering)
        for workers in ordering:
            print(f"Measuring repeat {repeat}, {workers} worker(s)", file=sys.stderr, flush=True)
            with TemporaryDirectory(prefix="continuum-campaign-", dir=args.work_directory) as temp:
                result = measure(Path(temp) / "campaign", args.jobs, workers)
            trials.append({"repeat": repeat, **result})
            throughputs[workers].append(cast(float, result["jobs_per_second"]))
    summary = [
        {
            "workers": workers,
            "median_jobs_per_second": round(statistics.median(values), 6),
            "min_jobs_per_second": min(values),
            "max_jobs_per_second": max(values),
        }
        for workers, values in sorted(throughputs.items())
    ]
    print(
        json.dumps(
            {
                "platform": platform.platform(),
                "python": platform.python_version(),
                "pydantic": version("pydantic"),
                "sqlite": sqlite3.sqlite_version,
                "logical_cpus": os.cpu_count(),
                "filesystem": args.filesystem,
                "host_note": args.host_note,
                "started_unix_ns": started_ns,
                "finished_unix_ns": time.time_ns(),
                "cache": "fresh campaign per trial, operating system caches uncontrolled",
                "workload": "verified plan, one action, verified staged mock artifact per job",
                "order_seed": args.seed,
                "summary": summary,
                "trials": trials,
            },
            indent=2,
            sort_keys=True,
        )
    )


if __name__ == "__main__":
    main()
