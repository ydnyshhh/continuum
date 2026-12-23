"""Retain and reopen matched local research benchmark trials."""

import argparse
import hashlib
import platform
import re
import sqlite3
import sys
from collections import defaultdict
from functools import partial
from pathlib import Path
from time import monotonic_ns, time_ns
from typing import Any, cast
from unittest.mock import patch

import measure_campaign
import measure_workspace

from continuum import orchestration
from continuum.artifacts import ArtifactStore, staged_output
from continuum.campaign import Campaign, Usage
from continuum.config import RunConfig
from continuum.core.canonical import json_bytes
from continuum.core.errors import ArtifactIntegrityError, ContinuumError
from continuum.jobs import JobRegistry
from continuum.orchestration import audit as audit_workspace
from continuum.v2 import record_identity

REVISION = re.compile(r"[0-9a-f]{40}")
SHA256 = re.compile(r"[0-9a-f]{64}")
WORKSPACE_REGISTRY_CLOCK = "realtime_epoch_plus_monotonic_elapsed_ns"


def file_sha(file: Path) -> str:
    with file.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def require(condition: bool, message: str) -> None:
    if not condition:
        raise ArtifactIntegrityError(message)


def campaign_rows(root: Path, jobs: int) -> bytes:
    """Rejoin accepted rows to stable slots, independent payloads and ledger events."""
    campaign = Campaign(root)
    status = campaign.status()
    entries = sorted(campaign.results(), key=lambda item: item.job.slot)
    events = campaign.audit()
    by_attempt: dict[str, dict[str, int]] = defaultdict(dict)
    queued: dict[str, int] = {}
    accepted: dict[str, str] = {}
    for event in events:
        if event.kind == "queued" and event.slot is not None:
            queued[event.slot] = event.at_ns
        if event.attempt_id is not None:
            by_attempt[event.attempt_id][event.kind] = event.at_ns
            if event.kind == "succeeded" and event.subject is not None:
                require(
                    event.attempt_id not in accepted, "multiple accepted events for one attempt"
                )
                accepted[event.attempt_id] = event.subject
    require(
        (status.planned, status.succeeded, status.attempts, len(entries), len(accepted))
        == (jobs,) * 5
        and status.spent == Usage(actions=jobs)
        and status.reserved == status.unresolved == Usage(),
        "campaign totals or durable charges differ",
    )
    rows = bytearray()
    for index, entry in enumerate(entries):
        slot = f"job_{index:05d}"
        attempt = entry.attempt_id
        artifact = entry.result.artifact
        require(
            entry.job.slot == slot
            and entry.generation == 1
            and entry.result.status == "succeeded"
            and artifact is not None
            and accepted.get(attempt) == record_identity(entry.result),
            "campaign attempt lineage or result is inconsistent",
        )
        assert artifact is not None
        data = campaign.store.get_blob(artifact)
        expected = f"synthetic-validated:{slot}:{attempt}".encode("ascii")
        require(data == expected, "campaign accepted unexpected analyzed bytes")
        times = by_attempt[attempt]
        queue_ns = times["leased"] - queued[slot]
        commit_ns = times["succeeded"] - times["leased"]
        require(min(queue_ns, commit_ns) >= 0, "monotonic benchmark timing violated")
        rows.extend(
            json_bytes(
                {
                    "slot": slot,
                    "attempt": attempt,
                    "generation": entry.generation,
                    "result": accepted[attempt],
                    "artifact": artifact.model_dump(mode="json"),
                    "charged_actions": 1,
                    "queue_to_lease_ns": queue_ns,
                    "lease_to_commit_ns": commit_ns,
                }
            )
            + b"\n"
        )
    return bytes(rows)


def workspace_rows(root: Path, jobs: int, workers: int) -> bytes:
    run = root / f"workers-{workers}"
    report = audit_workspace(run)
    options = JobRegistry(run)
    events = options.verify_events()
    require(
        report.n_valid == jobs and report.n_invalid == 0 and report.tested_regret == 1,
        "workspace score parity or closed comparison failed",
    )
    leases = {event.attempt_id: event.at_ns for event in events if event.kind == "leased"}
    commits = [event for event in events if event.kind in ("completed", "invalid")]
    require(
        len(commits) == len({event.rollout_id for event in commits}) == jobs
        and all(event.kind == "completed" and event.charged == 2 for event in commits),
        "workspace attempts or charges differ",
    )
    return b"".join(
        json_bytes(
            {
                "rollout_id": event.rollout_id,
                "attempt_id": event.attempt_id,
                "result_digest": event.result,
                "status": event.kind,
                "charged_actions": event.charged,
                "claim_to_commit_ms": (event.at_ns - leases[event.attempt_id]) / 1_000_000,
            }
        )
        + b"\n"
        for event in commits
    )


def audit(root: Path) -> dict[str, Any]:
    store = ArtifactStore(root)
    protocol = json_object(store.read_named("protocol.json"))
    profile = protocol["profile"]
    workers = protocol["workers"]
    jobs = protocol["jobs"]
    basename = "attempts.jsonl" if profile == "campaign" else f"workers-{workers}.jsonl"
    if profile == "campaign":
        rows = campaign_rows(root / "campaign", jobs)
    elif profile == "workspace":
        rows = workspace_rows(root, jobs, workers)
    else:
        raise ArtifactIntegrityError("unknown benchmark profile")
    require(store.read_named(basename) == rows, "raw rows differ from the authoritative source")
    report = json_object(store.read_named("report.json"))
    require(
        report.get("raw")
        == {
            "name": basename,
            "bytes": len(rows),
            "sha256": hashlib.sha256(rows).hexdigest(),
        }
        and report.get("protocol_sha256") == file_sha(root / "protocol.json")
        and report.get("verified_outcomes") == jobs,
        "report differs from its raw data or frozen protocol",
    )
    return report


def json_object(data: bytes) -> dict[str, Any]:
    import json

    parsed: object = json.loads(data)
    if not isinstance(parsed, dict) or json_bytes(parsed) != data:
        raise ArtifactIntegrityError("benchmark metadata is not one canonical object")
    return cast(dict[str, Any], parsed)


def measure_workspace_trial(output: Path, settings: RunConfig, workers: int) -> dict[str, object]:
    """Use one audit timestamp projection in this CLI workspace trial."""
    realtime_anchor = time_ns()
    monotonic_origin = monotonic_ns()

    def wall_clock_ns() -> int:
        return realtime_anchor + (monotonic_ns() - monotonic_origin)

    factory = partial(JobRegistry, wall_clock_ns=wall_clock_ns)
    with patch.object(orchestration, "JobRegistry", factory):
        return measure_workspace.measure(output, settings, workers)


def run(args: argparse.Namespace) -> dict[str, object]:
    if not REVISION.fullmatch(args.revision) or not SHA256.fullmatch(args.archive_sha256):
        raise ValueError("provide the exact runtime commit and source archive digest")
    if not 1 <= args.workers <= 32 or not 1 <= args.repetition <= 100:
        raise ValueError("workers and repetition exceed the measured local profile")
    if args.profile == "workspace" and (args.jobs % 4 or not 8 <= args.jobs <= 128):
        raise ValueError("workspace requires 8 to 128 jobs in complete four-arm blocks")
    if args.profile == "campaign" and not 1 <= args.jobs <= 10_000:
        raise ValueError("campaign requires at most 10,000 jobs")
    protocol = {
        "schema_version": 1,
        "revision": args.revision,
        "archive_sha256": args.archive_sha256,
        "driver_sha256": file_sha(Path(__file__)),
        "profile": args.profile,
        "jobs": args.jobs,
        "workers": args.workers,
        "repetition": args.repetition,
        "filesystem": args.filesystem,
        "platform": platform.platform(),
        "python": platform.python_version(),
        "sqlite": sqlite3.sqlite_version,
        "paid_provider_calls": 0,
        "cache": "fresh workload directories; OS caches and concurrent host activity uncontrolled",
    }
    if args.profile == "workspace":
        protocol["workspace_registry_clock"] = WORKSPACE_REGISTRY_CLOCK
    with staged_output(args.output) as root:
        store = ArtifactStore(root)
        store.write_named("protocol.json", data=json_bytes(protocol))
        if args.profile == "campaign":
            summary = measure_campaign.measure(root / "campaign", args.jobs, args.workers)
            data = campaign_rows(root / "campaign", args.jobs)
            name = "attempts.jsonl"
            store.write_named(name, data=data)
        else:
            summary = measure_workspace_trial(root, RunConfig(repeats=args.jobs // 4), args.workers)
            name = f"workers-{args.workers}.jsonl"
            data = workspace_rows(root, args.jobs, args.workers)
            require(data == store.read_named(name), "workspace attempt rows differ from the ledger")
        report = {
            "schema_version": 1,
            "protocol_sha256": file_sha(root / "protocol.json"),
            "raw": {"name": name, "bytes": len(data), "sha256": hashlib.sha256(data).hexdigest()},
            "verified_outcomes": args.jobs,
            "measurement": summary,
        }
        store.write_named("report.json", data=json_bytes(report))
    return report


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    cmds = parser.add_subparsers(dest="command", required=True)
    trial = cmds.add_parser("run")
    trial.add_argument("--profile", required=True, choices=("campaign", "workspace"))
    trial.add_argument("--output", required=True, type=Path)
    trial.add_argument("--jobs", required=True, type=int)
    trial.add_argument("--workers", required=True, type=int)
    trial.add_argument("--repetition", required=True, type=int)
    trial.add_argument("--revision", required=True)
    trial.add_argument("--archive-sha256", required=True)
    trial.add_argument("--filesystem", required=True)
    check = cmds.add_parser("audit")
    check.add_argument("--source", required=True, type=Path)
    args = parser.parse_args()
    try:
        report = audit(args.source) if args.command == "audit" else run(args)
        print(json_bytes(report).decode("utf-8"))
        return 0
    except (ContinuumError, OSError, ValueError, RuntimeError) as error:
        print(str(error), file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
