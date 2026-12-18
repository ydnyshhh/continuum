"""Offline local fixture commands."""

import argparse
import platform
import shutil
import sys
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Literal, cast

from pydantic import ValidationError

from . import __version__
from .artifacts import check_directory
from .backends.logical import LogicalBackend
from .backends.workspace import WorkspaceBackend
from .checkpoints import CheckpointStore
from .config import load_config
from .core.canonical import encode, json_bytes
from .core.errors import ArtifactIntegrityError, CapabilityError, ConfigError, ContinuumError
from .core.models import Budget, Capabilities, VersionedRecord
from .core.protocols import StateBackend
from .migration import migrate_workspace_artifacts, verify_migrated_artifacts
from .orchestration import QueueOptions, audit, cancel, resume, schedule, status
from .run import run_demo, verify_run
from .sdk_cli import configure_experiment_parser, experiment_command, parse_experiment_arguments


class DoctorResult(VersionedRecord):
    framework_version: str
    python: str
    platform: str
    machine: str
    free_temp_bytes: int
    fixture_only: Literal[True] = True
    provider_calls: Literal[0] = 0
    backends: tuple[Capabilities, ...]


def _check_backend(backend: StateBackend) -> Capabilities:
    source = backend.prepare()
    try:
        fragment = source.snapshot()
    finally:
        source.close()
    restored = backend.restore(fragment)
    try:
        if restored.snapshot() != fragment:
            raise CapabilityError("backend did not pass its declared equality smoke")
    finally:
        restored.close()
    return backend.capabilities


def doctor() -> DoctorResult:
    with TemporaryDirectory(prefix="continuum-doctor-") as temporary:
        root = Path(temporary)
        store = CheckpointStore(root)
        budget = Budget(remaining_actions=1)
        if store.get(Budget, store.put(budget)) != budget:
            raise CapabilityError("local artifact store did not pass its integrity smoke")
        probe = b"continuum file CAS probe"
        if store.cas.get_blob(store.cas.put_blob(probe)) != probe:
            raise CapabilityError("local file CAS did not pass its integrity smoke")
        return DoctorResult(
            framework_version=__version__,
            python=platform.python_version(),
            platform=platform.platform(),
            machine=platform.machine(),
            free_temp_bytes=shutil.disk_usage(root).free,
            backends=(_check_backend(LogicalBackend()), _check_backend(WorkspaceBackend(root))),
        )


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="continuum")
    parser.add_argument("--version", action="version", version=__version__)
    commands = parser.add_subparsers(dest="command", required=True)
    doctor_command = commands.add_parser("doctor", help="probe local offline prerequisites")
    doctor_command.add_argument("--json", action="store_true", dest="json_output")
    demo = commands.add_parser("demo", help="run the offline report-repair experiment")
    demo.add_argument("--offline", action="store_true", required=True)
    demo.add_argument("--output", type=Path, default=Path("runs/demo"))
    demo.add_argument("--config", type=Path)
    demo.add_argument("--backend", choices=("logical", "workspace"))
    demo.add_argument("--repeats", type=int)
    compare = commands.add_parser("compare", help="verify artifacts and reconstruct the report")
    compare.add_argument("--experiment", required=True)
    compare.add_argument("--run", type=Path, default=Path("runs/demo"))
    compare.add_argument("--format", choices=("json",), default="json")
    artifacts = commands.add_parser("artifacts", help="manage local workspace CAS artifacts")
    artifact_commands = artifacts.add_subparsers(dest="artifact_command", required=True)
    collect = artifact_commands.add_parser("gc", help="inspect or collect detached CAS objects")
    collect.add_argument("--run", type=Path, required=True)
    collect.add_argument("--apply", action="store_true", help="physically delete eligible files")
    collect.add_argument("--grace-seconds", type=float, default=3600.0)
    migrate = artifact_commands.add_parser("migrate-m2", help="copy M2 state into a new CAS bundle")
    migrate.add_argument("--run", type=Path, required=True)
    migrate.add_argument("--experiment", required=True)
    migrate.add_argument("--output", type=Path, required=True)
    verify = artifact_commands.add_parser("verify-migration", help="verify a derived CAS bundle")
    verify.add_argument("--run", type=Path, required=True)
    jobs = commands.add_parser("jobs", help="schedule and recover durable offline fixture jobs")
    job_commands = jobs.add_subparsers(dest="job_command", required=True)
    admit = job_commands.add_parser("schedule", help="freeze and admit a new comparison")
    admit.add_argument("--run", type=Path, required=True)
    admit.add_argument("--config", type=Path)
    admit.add_argument("--backend", choices=("logical", "workspace"))
    admit.add_argument("--repeats", type=int)
    admit.add_argument("--workers", type=int, default=4)
    admit.add_argument("--max-attempts", type=int, default=2)
    admit.add_argument("--lease-ms", type=int, default=30_000)
    admit.add_argument("--retry-ms", type=int, default=100)
    admit.add_argument("--action-cap", type=int)
    for name, help_text in (
        ("status", "inspect the durable queue and action budget"),
        ("resume", "run or recover the prepared local comparison"),
        ("cancel", "cancel pending work and stop new action admission"),
        ("report", "audit committed outcomes and reconstruct the comparison"),
    ):
        subcommand = job_commands.add_parser(name, help=help_text)
        subcommand.add_argument("--run", type=Path, required=True)
    execution = commands.add_parser("experiment", help="plan and audit generic offline experiments")
    configure_experiment_parser(execution)
    return parser


def _error(exit_code: int, category: str, message: str) -> int:
    print(json_bytes({"error": category, "message": message}).decode("utf-8"), file=sys.stderr)
    return exit_code


def _artifact_command(args: argparse.Namespace) -> VersionedRecord:
    match args.artifact_command:
        case "gc":
            try:
                check_directory(args.run.absolute(), create=False)
            except FileNotFoundError as error:
                raise ConfigError(
                    "artifact collection requires an existing run directory"
                ) from error
            try:
                return CheckpointStore(args.run).cas.collect(
                    apply=args.apply, grace_seconds=args.grace_seconds
                )
            except ValueError as error:
                raise ConfigError(str(error)) from error
        case "migrate-m2":
            return migrate_workspace_artifacts(args.run, args.experiment, args.output)
        case "verify-migration":
            return verify_migrated_artifacts(args.run)
        case _:
            raise ConfigError("unknown artifact command")


def _job_command(args: argparse.Namespace) -> tuple[VersionedRecord, int]:
    match args.job_command:
        case "schedule":
            config = load_config(
                args.config,
                backend=cast(Literal["logical", "workspace"] | None, args.backend),
                repeats=args.repeats,
            )
            return schedule(
                args.run,
                config,
                QueueOptions(
                    action_cap=args.action_cap,
                    workers=args.workers,
                    max_attempts=args.max_attempts,
                    lease_ms=args.lease_ms,
                    retry_ms=args.retry_ms,
                ),
            ), 0
        case "status":
            return status(args.run), 0
        case "cancel":
            return cancel(args.run), 0
        case "resume":
            queue = resume(args.run)
            return queue, 0 if queue.completed == queue.total else 3
        case "report":
            report = audit(args.run)
            return report, 3 if report.n_invalid else 0
        case _:
            raise ConfigError("unknown job command")


def main(argv: list[str] | None = None) -> int:
    arguments = sys.argv[1:] if argv is None else argv
    try:
        if arguments and arguments[0] == "experiment":
            return experiment_command(parse_experiment_arguments(arguments[1:]))
        args = _parser().parse_args(arguments)
        command: str = args.command
        if command == "doctor":
            result = doctor()
            if args.json_output:
                print(encode(result).decode("utf-8"))
            else:
                print(f"Continuum {result.framework_version} · Python {result.python}")
                print("Offline prerequisites passed for logical and workspace fixtures.")
            return 0
        if command == "artifacts":
            print(encode(_artifact_command(args)).decode("utf-8"))
            return 0
        if command == "jobs":
            result, exit_code = _job_command(args)
            print(encode(result).decode("utf-8"))
            return exit_code
        if command == "demo":
            config = load_config(
                args.config,
                backend=cast(Literal["logical", "workspace"] | None, args.backend),
                repeats=args.repeats,
            )
            report = run_demo(args.output, config)
        else:
            report = verify_run(args.run, args.experiment)
        print(encode(report).decode("utf-8"))
        return 3 if report.n_invalid else 0
    except (ValidationError, ConfigError, CapabilityError) as error:
        return _error(2, "invalid_configuration_or_capability", str(error))
    except ArtifactIntegrityError as error:
        return _error(3, "invalid_experiment", str(error))
    except ContinuumError as error:
        return _error(4, "operational_failure", str(error))
    except OSError:
        return _error(4, "operational_failure", "workspace or artifact I/O failed")


if __name__ == "__main__":
    raise SystemExit(main())
