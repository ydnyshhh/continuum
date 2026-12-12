"""Generate or reproduce the registered M16 offline research baseline."""

import argparse
import platform
import sys
import tomllib
from pathlib import Path
from typing import Annotated

from pydantic import Field, ValidationError

from ..analysis.r0 import R0Protocol, run_r0
from ..artifacts import staged_output
from ..core.canonical import decode, digest, encode, json_bytes
from ..core.errors import ArtifactIntegrityError, ContinuumError
from ..core.models import Digest, Record, VersionedRecord
from . import r0, r1
from .existing import audit_allocation, audit_fidelity, audit_workspace
from .records import file_sha


class R1Settings(Record):
    discovery_repeats: Annotated[int, Field(ge=2, le=32)]
    reference_repeats: Annotated[int, Field(ge=2, le=32)]
    seed: int
    bootstrap_repeats: Annotated[int, Field(ge=100, le=10_000)]


class R2Settings(Record):
    required_declared_restore_trials: Annotated[int, Field(ge=1, le=100)]


class R3Settings(Record):
    protocol_digest: Digest
    reference_digest: Digest


class R6Settings(Record):
    workspace_jobs: Annotated[int, Field(ge=8, le=128)]
    workspace_workers: Annotated[tuple[int, ...], Field(min_length=1, max_length=32)]


class Settings(VersionedRecord):
    r0: r0.Settings
    r1: R1Settings
    r2: R2Settings
    r3: R3Settings
    r6: R6Settings


def settings(spec: Path) -> Settings:
    return Settings.model_validate_json(
        json_bytes(tomllib.loads((spec / "config.toml").read_text(encoding="utf-8")))
    )


def workspace_protocol(spec: Path, config: Settings) -> r1.Protocol:
    return r1.Protocol(
        config_digest=file_sha(spec / "config.toml"),
        protocol_digest=file_sha(spec / "protocol.md"),
        fixture_digest=file_sha(spec / "r1-fixtures.json"),
        discovery_repeats=config.r1.discovery_repeats,
        reference_repeats=config.r1.reference_repeats,
        seed=config.r1.seed,
        bootstrap_repeats=config.r1.bootstrap_repeats,
    )


def _check_workspace(root: Path, spec: Path, config: Settings) -> dict[str, object]:
    plan = decode(r1.Plan, (root / "plan.json").read_bytes())
    if plan.protocol != workspace_protocol(spec, config):
        raise ArtifactIntegrityError("R1 run was created under a different registered protocol")
    result = r1.audit(root, r1.load_fixtures(spec / "r1-fixtures.json"))
    if json_bytes(result) != (root / "report.json").read_bytes():
        raise ArtifactIntegrityError("R1 recomputed report differs from the published report")
    return result


def _write(path: Path, data: bytes) -> None:
    with path.open("xb") as stream:
        stream.write(data)


def _synthesize(args: argparse.Namespace, config: Settings) -> dict[str, object]:
    run_r0_path: Path = args.r0_run
    run_r1_path: Path = args.r1_run
    workspace: Path = args.workspace_sweep
    sources = {
        "r0": run_r0_path / "report.json",
        "r1": run_r1_path / "report.json",
        "r2_local": args.r2_local / "report.json",
        **{
            f"r2_container_{index}": path / "report.json"
            for index, path in enumerate(args.r2_container, 1)
        },
        "r2_browser": args.r2_browser / "report.json",
        "r2_vm": args.r2_vm / "report.json",
        "r3": args.r3_run / "report.json",
        "r6_storage": args.storage,
        "r6_registry": args.registry,
        "r6_loopback": args.loopback,
        "r6_workspace": workspace / "report.json",
    }
    output: Path = args.output
    run_directories = (
        run_r0_path,
        run_r1_path,
        args.r2_local,
        *args.r2_container,
        args.r2_browser,
        args.r2_vm,
        args.r3_run,
        workspace,
    )
    if any(output.resolve().is_relative_to(path.resolve()) for path in run_directories):
        raise ValueError("research synthesis must publish outside the input evidence directories")
    reports = {
        "r0": r0.audit(run_r0_path, config.r0),
        "r1": _check_workspace(run_r1_path, args.spec, config),
        "r2": audit_fidelity(
            args.r2_local,
            tuple(args.r2_container),
            args.r2_browser,
            args.r2_vm,
            minimum=config.r2.required_declared_restore_trials,
        ),
        "r3": audit_allocation(args.r3_run, config.r3.protocol_digest, config.r3.reference_digest),
        "r6": audit_workspace(workspace, config.r6.workspace_workers, config.r6.workspace_jobs),
    }
    plan = {
        "schema_version": 1,
        "config_digest": file_sha(args.spec / "config.toml"),
        "protocol_digest": file_sha(args.spec / "protocol.md"),
        "r0_protocol": reports["r0"]["protocol_id"],
        "r1_plan": reports["r1"]["plan_digest"],
        "r3_protocol": config.r3.protocol_digest,
        "r3_reference": config.r3.reference_digest,
        "r6_workspace_protocol": reports["r6"]["source_protocol"],
    }
    assets = {
        "r0": (
            run_r0_path,
            (
                "protocol.json",
                "plans.jsonl",
                "cuts.jsonl",
                "outcomes.jsonl",
                "confirmations.jsonl",
                "exact.jsonl",
            ),
        ),
        "r1": (
            run_r1_path,
            (
                "plan.json",
                "data_manifest.json",
                "outcomes.jsonl",
                "invalid_attempts.jsonl",
                "usage.jsonl",
            ),
        ),
        "r2": (args.r2_local, ("protocol.json", "trials.jsonl", "negative-controls.jsonl")),
        "r3": (args.r3_run, ("protocol.json", "reference.jsonl", "pairs.jsonl", "costs.jsonl")),
        "r6": (workspace, tuple(f"workers-{n}.jsonl" for n in config.r6.workspace_workers)),
    }
    manifest = {
        "schema_version": 1,
        "r1_fixture_definitions_digest": file_sha(args.spec / "r1-fixtures.json"),
        "source_report_digests": {name: file_sha(path) for name, path in sources.items()},
        "source_evidence_digests": {
            name: {file: file_sha(path / file) for file in files}
            for name, (path, files) in assets.items()
        },
    }
    usage = {
        "schema_version": 1,
        "r0_synthetic_action_units": reports["r0"]["charged_actions"],
        "r1_workspace_actions": reports["r1"]["charged_actions"],
        "r3_candidate_units": reports["r3"]["candidate_units"],
        "r3_discovery_units": reports["r3"]["discovery_rollout_units"],
        "r3_confirmation_units": reports["r3"]["confirmation_rollout_units"],
        "r4_executed": False,
        "r5_executed": False,
        "paid_provider_calls": 0,
    }
    with staged_output(output) as stage:
        _write(stage / "plan.json", json_bytes(plan))
        _write(stage / "data_manifest.json", json_bytes(manifest))
        _write(stage / "usage.jsonl", json_bytes(usage) + b"\n")
        source_reports = stage / "source-reports"
        source_reports.mkdir()
        for name, source in sources.items():
            _write(source_reports / f"{name}.json", source.read_bytes())
        for study, result in reports.items():
            _write(stage / f"{study}.json", json_bytes(result))
        inventory = {
            "schema_version": 1,
            "study": "continuum-m16-offline-v1",
            "assembler_platform": platform.platform(),
            "assembler_python": platform.python_version(),
            "files": {
                path.relative_to(stage).as_posix(): file_sha(path)
                for path in sorted(stage.rglob("*"))
                if path.is_file()
            },
        }
        _write(stage / "run_manifest.json", json_bytes(inventory))
    return {
        "manifest_digest": file_sha(output / "run_manifest.json"),
        "plan_digest": digest(json_bytes(plan)),
        "r0_outcomes": reports["r0"]["observed_outcomes"],
        "r1_outcomes": reports["r1"]["outcomes"],
        "r6_workspace_jobs": reports["r6"]["audited_raw_jobs"],
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m continuum.research", description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    for name in ("r0", "r1", "audit-r0", "audit-r1", "synthesize"):
        command = commands.add_parser(name)
        command.add_argument("--spec", type=Path, required=True)
        if name in ("r0", "r1", "synthesize"):
            command.add_argument("--output", type=Path, required=True)
        if name.startswith("audit-"):
            command.add_argument("--run", type=Path, required=True)
        if name == "synthesize":
            for source in (
                "r0-run",
                "r1-run",
                "r2-local",
                "r2-browser",
                "r2-vm",
                "r3-run",
                "workspace-sweep",
                "storage",
                "registry",
                "loopback",
            ):
                command.add_argument(f"--{source}", type=Path, required=True)
            command.add_argument("--r2-container", type=Path, required=True, action="append")
    args = parser.parse_args(argv)
    try:
        config = settings(args.spec)
        if args.command == "r0":
            result = run_r0(
                args.output,
                R0Protocol(
                    roots=config.r0.roots,
                    repeats=config.r0.prefixes[-1],
                    seed=config.r0.seed,
                    primary_max_q_mae=config.r0.max_q_mae,
                ),
            )
            print(encode(result).decode("utf-8"))
            return 0 if result.gate_passed else 3
        if args.command == "r1":
            result = r1.run(
                args.output, args.spec / "r1-fixtures.json", workspace_protocol(args.spec, config)
            )
            print(json_bytes(result).decode("utf-8"))
            return 0 if result["invalid_outcomes"] == 0 else 3
        if args.command == "audit-r0":
            value = r0.audit(args.run, config.r0)
        elif args.command == "audit-r1":
            value = _check_workspace(args.run, args.spec, config)
        else:
            value = _synthesize(args, config)
        print(json_bytes(value).decode("utf-8"))
        return 0
    except (ContinuumError, ValidationError, OSError, ValueError) as error:
        print(f"research baseline failed: {error}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
