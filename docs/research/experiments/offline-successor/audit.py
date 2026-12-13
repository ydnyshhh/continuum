"""Verify the successor evidence inventory or summarize repeated systems trials."""

import argparse
import csv
import hashlib
import json
import math
import statistics
import sys
from pathlib import Path

SCHEMA = 1
MAX_BYTES = 16 * 1024 * 1024
MANIFEST = "publication-manifest.json"


def object_pairs(pairs):
    value = dict(pairs)
    if len(value) != len(pairs):
        raise ValueError("duplicate JSON key")
    return value


def reject_constant(value):
    raise ValueError(f"nonfinite JSON value {value}")


def read_json(path):
    if path.is_symlink() or not path.is_file() or path.stat().st_size > MAX_BYTES:
        raise ValueError(f"unsafe or oversized research evidence file {path.name}")
    return json.loads(
        path.read_bytes(), object_pairs_hook=object_pairs, parse_constant=reject_constant
    )


def canonical(value):
    return json.dumps(
        value, ensure_ascii=False, allow_nan=False, separators=(",", ":"), sort_keys=True
    ).encode()


def fingerprint(path):
    if path.is_symlink() or not path.is_file() or path.stat().st_size > MAX_BYTES:
        raise ValueError(f"unexpected evidence member {path.name}")
    data = path.read_bytes()
    if len(data) > MAX_BYTES:
        raise ValueError(f"oversized evidence member {path.name}")
    return {"sha256": hashlib.sha256(data).hexdigest(), "bytes": len(data)}


def public_files(root):
    if not root.is_dir() or root.is_symlink():
        raise ValueError("publication evidence directory must be local and regular")
    files = {}
    for path in sorted(root.rglob("*")):
        relative = path.relative_to(root)
        if path.is_symlink() or len(relative.parts) > 2:
            raise ValueError("unexpected publication evidence path")
        if path.is_dir() or relative.as_posix() == MANIFEST:
            continue
        if path.suffix not in (".json", ".jsonl", ".csv"):
            raise ValueError("unexpected publication evidence type")
        files[relative.as_posix()] = fingerprint(path)
    if not 1 <= len(files) <= 64:
        raise ValueError("unexpected publication evidence inventory")
    return files


def verify(root):
    manifest = read_json(root / MANIFEST)
    if (
        manifest.get("schema_version") != SCHEMA
        or manifest.get("study") != "continuum-offline-successor-v1"
        or manifest.get("files") != public_files(root)
    ):
        raise ValueError("frozen publication inventory differs")
    return manifest


def freeze(root):
    manifest = {
        "schema_version": SCHEMA,
        "study": "continuum-offline-successor-v1",
        "files": public_files(root),
    }
    with (root / MANIFEST).open("xb") as output:
        output.write(canonical(manifest))
    return verify(root)


def expected_trials():
    yield "capacity-campaign-w32-r1", "campaign", 10_000, 32, 1
    for repeat in range(1, 6):
        for profile, jobs, workers in (
            ("campaign", 512, 1),
            ("campaign", 512, 8),
            ("workspace", 128, 1),
            ("workspace", 128, 4),
            ("workspace", 128, 8),
        ):
            yield f"matched-{profile}-w{workers}-r{repeat}", profile, jobs, workers, repeat


def _row(path, profile, jobs, workers, repeat):
    protocol_path = path / "protocol.json"
    protocol = read_json(protocol_path)
    report_path = path / "report.json"
    outer = read_json(report_path)
    raw_name = "attempts.jsonl" if profile == "campaign" else f"workers-{workers}.jsonl"
    raw = {"name": raw_name, **fingerprint(path / raw_name)}
    if (
        protocol["schema_version"] != SCHEMA
        or outer["schema_version"] != SCHEMA
        or protocol["filesystem"] != "ext4"
        or protocol["paid_provider_calls"] != 0
        or (protocol["profile"], protocol["jobs"], protocol["workers"], protocol["repetition"])
        != (profile, jobs, workers, repeat)
        or outer["protocol_sha256"] != fingerprint(protocol_path)["sha256"]
        or outer["raw"] != raw
    ):
        raise ValueError(f"systems trial provenance disagrees in {path.name}")
    value = outer["measurement"]
    elapsed = value["execution_seconds"]
    if (
        value["workers"] != workers
        or outer["verified_outcomes"] != jobs
        or not isinstance(elapsed, float | int)
        or not math.isfinite(elapsed)
        or elapsed <= 0
    ):
        raise ValueError(f"systems trial dimensions disagree in {path.name}")
    if profile == "campaign":
        status = value["status"]
        if (
            value["duplicate_accepted_results"] != 0
            or status["attempts"] != jobs
            or status["succeeded"] != jobs
            or status["spent"]["actions"] != jobs
            or any(amount for unit, amount in status["spent"].items() if unit != "actions")
            or any(status[key] for key in ("active", "queued", "failed", "invalid", "cancelled"))
            or status["provider_overage"]
            or any(status["reserved"].values())
            or any(status["unresolved"].values())
        ):
            raise ValueError(f"mock campaign account mismatch in {path.name}")
        count, cost = value["committed_results"], status["spent"]["actions"]
        p95_ms = value["ledger_latency"]["lease_to_commit"]["p95_ms"]
        cpu_cores = value["execution_cpu_seconds"] / elapsed
        details = {
            "commit_latency": value["ledger_latency"],
            "phase_latency": value["callback_latency"],
            "sqlite_transactions": value["sqlite_transaction_latency"],
        }
    else:
        if (
            value["gate_passed"] is not True
            or value["duplicate_commits"] != 0
            or value["attempts"] != jobs
            or value["spent_actions"] != 2 * jobs
            or value["provider_calls"] != 0
            or value["cost_microusd"] != 0
            or value["failed"] != 0
            or value["invalid"] != 0
            or value["unresolved_actions"] != 0
        ):
            raise ValueError(f"controlled workspace account mismatch in {path.name}")
        count, cost = value["valid"], value["spent_actions"]
        p95_ms, cpu_cores = value["claim_to_commit_ms"]["p95"], None
        details = {"commit_latency": value["claim_to_commit_ms"]}
    if count != jobs:
        raise ValueError(f"verified result count differs in {path.name}")
    row = {
        "profile": profile,
        "jobs": jobs,
        "workers": workers,
        "repeat": repeat,
        "admission_s": value["admission_seconds"],
        "execution_s": elapsed,
        "audit_s": value["audit_seconds"],
        "jobs_per_execution_s": round(jobs / elapsed, 6),
        "commit_p95_ms": p95_ms,
        "execution_cpu_cores_average": cpu_cores,
        "rss_peak_bytes": value["peak_rss_bytes_process_cumulative"],
        "retained_bytes_per_result": value["retained_file_bytes"] / jobs,
        "accepted": count,
        "charged_actions": cost,
        "duplicate_accepted": 0,
        "provider_calls": 0,
        "unresolved_units": 0,
        "raw_sha256": outer["raw"]["sha256"],
        "protocol_sha256": outer["protocol_sha256"],
        "trial_report_sha256": fingerprint(report_path)["sha256"],
    }
    environment = {
        field: protocol[field]
        for field in ("revision", "archive_sha256", "platform", "python", "sqlite")
    }
    measurement_path = {"driver_sha256": protocol["driver_sha256"]}
    if profile == "workspace":
        clock = protocol["workspace_registry_clock"]
        if clock != "realtime_epoch_plus_monotonic_elapsed_ns":
            raise ValueError(f"workspace clock not calibrated for {path.name}")
        measurement_path["registry_clock"] = clock
    return row, details, environment, measurement_path


def systems(source, workspace_source, dest):
    workspace_source = workspace_source or source
    if any(dest.resolve().is_relative_to(root.resolve()) for root in (source, workspace_source)):
        raise ValueError("systems output must be separate from source")
    cohorts = {}
    trials = []
    phase_metrics = {}
    environment = None
    paths = {}
    for name, profile, jobs, workers, repeat in expected_trials():
        root = workspace_source if profile == "workspace" else source
        row, details, trial_environment, measurement_path = _row(
            root / name, profile, jobs, workers, repeat
        )
        if environment is None:
            environment = trial_environment
        elif trial_environment != environment:
            raise ValueError(f"unmatched systems source or environment in {name}")
        if paths.setdefault(profile, measurement_path) != measurement_path:
            raise ValueError(f"unmatched measurement driver or clock in {name}")
        trials.append(row)
        phase_metrics[name] = details
        cohorts.setdefault((profile, jobs, workers), []).append(row["execution_s"])
    scaling = []
    for (profile, jobs, workers), values in sorted(cohorts.items()):
        baseline = cohorts.get((profile, jobs, 1))
        median = statistics.median(values)
        speedup = statistics.median(baseline) / median if baseline else None
        scaling.append(
            {
                "profile": profile,
                "jobs": jobs,
                "workers": workers,
                "trials": len(values),
                "median_execution_s": median,
                "min_execution_s": min(values),
                "max_execution_s": max(values),
                "speedup": speedup,
                "efficiency": speedup / workers if speedup is not None else None,
            }
        )
    dest.mkdir(parents=True, exist_ok=False)
    report = {
        "schema_version": SCHEMA,
        "source_and_environment": environment,
        "measurement_paths": paths,
        "trials": trials,
        "within_tier_scaling": scaling,
        "timing": "Fresh ledgers, uncontrolled OS cache and concurrent host activity",
        "phase_metrics": phase_metrics,
    }
    with (dest / "r6b-summary.json").open("xb") as stream:
        stream.write(canonical(report))
    with (dest / "r6b-trials.csv").open("x", newline="", encoding="utf-8") as stream:
        writer = csv.DictWriter(stream, fieldnames=tuple(trials[0]), lineterminator="\n")
        writer.writeheader()
        writer.writerows(trials)
    return {"trials": len(trials), "accepted": sum(row["accepted"] for row in trials)}


def registered_grid_inventory(root):
    report = read_json(root / "report.json")
    table = root / "cells.jsonl"
    if (
        report["protocol"]["preset"] != "registered"
        or report["cells"] != 400
        or fingerprint(table)["sha256"] != report["cells_digest"].removeprefix("sha256:")
        or fingerprint(root / "references.json")["sha256"]
        != report["reference_digest"].removeprefix("sha256:")
    ):
        raise ValueError("registered grid source or reference differs from its report")
    cells = table.read_bytes().splitlines()
    if len(cells) != 400:
        raise ValueError("registered grid has unexpected cell count")
    files = {
        name: fingerprint(root / name) for name in ("report.json", "references.json", "cells.jsonl")
    }
    for number, encoded in enumerate(cells):
        cell = json.loads(encoded, object_pairs_hook=object_pairs, parse_constant=reject_constant)
        for phase in ("discovery", "confirmation"):
            name = f"cells/{number}/{phase}.jsonl"
            leaf = fingerprint(root / name)
            if leaf["sha256"] != cell[f"{phase}_digest"].removeprefix("sha256:"):
                raise ValueError(f"registered raw receipt mismatch in {name}")
            files[name] = leaf
    actual = {path.relative_to(root).as_posix() for path in root.rglob("*") if path.is_file()}
    if actual != files.keys():
        raise ValueError("registered grid has unexpected files")
    return {"schema_version": SCHEMA, "registered_cells": len(cells), "files": files}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    choices = parser.add_subparsers(dest="command", required=True)
    choices.add_parser("freeze").add_argument("--evidence", required=True, type=Path)
    verifier = choices.add_parser("verify")
    verifier.add_argument("--evidence", required=True, type=Path)
    verifier.add_argument("--r3b-source", type=Path)
    indexer = choices.add_parser("index-registered-grid")
    indexer.add_argument("--source", required=True, type=Path)
    indexer.add_argument("--output", required=True, type=Path)
    summarizer = choices.add_parser("systems")
    summarizer.add_argument("--source", required=True, type=Path)
    summarizer.add_argument("--workspace-source", type=Path)
    summarizer.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()
    try:
        if args.command == "systems":
            result = systems(args.source, args.workspace_source, args.output)
        elif args.command == "index-registered-grid":
            inventory = registered_grid_inventory(args.source)
            if args.output.resolve().is_relative_to(args.source.resolve()):
                raise ValueError("grid inventory output must be separate from raw source")
            with args.output.open("xb") as stream:
                stream.write(canonical(inventory))
            result = {"raw_files": len(inventory["files"])}
        else:
            inventory = (freeze if args.command == "freeze" else verify)(args.evidence)
            result = {"verified_members": len(inventory["files"])}
            if args.command == "verify" and args.r3b_source is not None:
                registered = read_json(args.evidence / "r3b-raw-inventory.json")
                if registered != registered_grid_inventory(args.r3b_source):
                    raise ValueError("reopened raw grid differs from published inventory")
                result["verified_registered_raw_files"] = len(registered["files"])

        print(canonical(result).decode())
        return 0
    except (OSError, ValueError, KeyError, TypeError) as error:
        print(str(error), file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
