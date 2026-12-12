"""Measure the same audited workspace comparison across local worker counts."""

import argparse
import json
import os
import platform
import sqlite3
import sys
from pathlib import Path
from time import perf_counter

from measure_jobs import peak_rss_bytes, percentiles

from continuum.artifacts import ArtifactStore
from continuum.config import RunConfig
from continuum.core.canonical import digest, json_bytes
from continuum.jobs import JobRegistry
from continuum.orchestration import QueueOptions, audit, resume, schedule


def measure(output: Path, settings: RunConfig, workers: int) -> dict[str, object]:
    run = output / f"workers-{workers}"
    options = QueueOptions(workers=workers, lease_ms=60_000, max_attempts=1)
    begin = perf_counter()
    queued = schedule(run, settings, options)
    admitted = perf_counter()
    status = resume(run)
    finished = perf_counter()
    report = audit(run)
    registry = JobRegistry(run)
    events = registry.verify_events()
    commits = tuple(event for event in events if event.kind in ("completed", "invalid"))
    started = {event.attempt_id: event.at_ns for event in events if event.kind == "leased"}
    durations = [(event.at_ns - started[event.attempt_id]) / 1_000_000 for event in commits]
    if not durations or min(durations) < 0:
        raise RuntimeError("durable lease clocks cannot measure this trial")
    checked = perf_counter()
    duplicate_commits = len(commits) - len({event.rollout_id for event in commits})
    passed = (
        queued.queued == status.attempts == len(commits) == report.n_valid == settings.repeats * 4
        and report.n_invalid == duplicate_commits == status.failed == status.model_calls == 0
        and status.unresolved_actions == status.reserved_actions == 0
        and status.spent_actions == 2 * len(commits)
        and report.tested_regret == 1
        and {arm.kind: arm.mean_reward for arm in report.arms}
        == {"original": 0, "alternative": 1, "open_control": 0, "noop_control": 0}
    )
    raw_jobs = b"".join(
        json_bytes(
            {
                "rollout_id": event.rollout_id,
                "attempt_id": event.attempt_id,
                "result_digest": event.result,
                "status": event.kind,
                "charged_actions": event.charged,
                "claim_to_commit_ms": duration,
            }
        )
        + b"\n"
        for event, duration in zip(commits, durations, strict=True)
    )
    ArtifactStore(output).write_named(f"workers-{workers}.jsonl", data=raw_jobs)
    result = {
        "workers": workers,
        "experiment_id": report.experiment_id,
        "plan_id": report.plan_id,
        "checkpoint_id": report.checkpoint_id,
        "planned_jobs": queued.queued,
        "valid": report.n_valid,
        "invalid": report.n_invalid,
        "failed": status.failed,
        "duplicate_commits": duplicate_commits,
        "attempts": status.attempts,
        "spent_actions": status.spent_actions,
        "unresolved_actions": status.unresolved_actions,
        "provider_calls": status.model_calls,
        "cost_microusd": status.cost_microusd,
        "admission_seconds": round(admitted - begin, 6),
        "execution_seconds": round(finished - admitted, 6),
        "audit_seconds": round(checked - finished, 6),
        "end_to_end_seconds": round(checked - begin, 6),
        "jobs_per_execution_second": round(len(commits) / (finished - admitted), 6),
        "claim_to_commit_ms": percentiles(durations),
        "retained_file_bytes": sum(
            path.stat().st_size for path in run.rglob("*") if path.is_file()
        ),
        "peak_rss_bytes_process_cumulative": peak_rss_bytes(),
        "raw_jobs_digest": digest(raw_jobs),
        "gate_passed": passed,
    }
    print(f"{workers} workers audited {report.n_valid} valid jobs", file=sys.stderr, flush=True)
    return result


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--workers", nargs="+", type=int, default=[1, 4, 8, 16, 32])
    parser.add_argument("--repeats", type=int, default=32)
    parser.add_argument(
        "--filesystem", required=True, help="observed type of the output filesystem"
    )
    args = parser.parse_args()
    if not 2 <= args.repeats <= 32 or any(not 1 <= count <= 32 for count in args.workers):
        parser.error("choose 2–32 repeats per arm and 1–32 workers")
    if len(set(args.workers)) != len(args.workers):
        parser.error("choose distinct worker counts")
    settings = RunConfig(repeats=args.repeats)
    args.output.mkdir(parents=True)
    store = ArtifactStore(args.output)
    cpu = platform.processor() or platform.machine()
    if sys.platform == "linux":
        for line in Path("/proc/cpuinfo").read_text(encoding="utf-8").splitlines():
            key, _, value = line.partition(":")
            if key.strip() == "model name":
                cpu = value.strip()
                break
    protocol = {
        "schema_version": 1,
        "kind": "continuum.r6-workspace-local-v1",
        "config": settings.model_dump(mode="json"),
        "worker_counts": args.workers,
        "max_attempts": 1,
        "lease_ms": 60_000,
        "cache": "fresh registry and CAS each trial, OS cache and concurrent load uncontrolled",
        "platform": platform.platform(),
        "python": platform.python_version(),
        "sqlite": sqlite3.sqlite_version,
        "cpu": cpu,
        "logical_cpus": os.cpu_count(),
        "filesystem": args.filesystem,
    }
    protocol_bytes = json_bytes(protocol)
    store.write_named("protocol.json", data=protocol_bytes)
    results = [measure(args.output, settings, workers) for workers in args.workers]
    report = {
        **protocol,
        "protocol_digest": digest(protocol_bytes),
        "trials": results,
        "gate_passed": all(trial["gate_passed"] for trial in results),
    }
    store.write_named("report.json", data=json_bytes(report))
    print(json.dumps(report, indent=2, sort_keys=True))
    return 0 if report["gate_passed"] else 3


if __name__ == "__main__":
    raise SystemExit(main())
