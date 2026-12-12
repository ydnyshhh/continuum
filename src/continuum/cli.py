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
from .backends.logical import LogicalBackend
from .backends.workspace import WorkspaceBackend
from .checkpoints import CheckpointStore
from .config import load_config
from .core.canonical import encode, json_bytes
from .core.errors import ArtifactIntegrityError, CapabilityError, ConfigError, ContinuumError
from .core.models import Budget, Capabilities, VersionedRecord
from .core.protocols import StateBackend
from .run import run_demo, verify_run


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
    return parser


def _error(exit_code: int, category: str, message: str) -> int:
    print(json_bytes({"error": category, "message": message}).decode("utf-8"), file=sys.stderr)
    return exit_code


def main(argv: list[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    command: str = args.command
    try:
        if command == "doctor":
            result = doctor()
            if args.json_output:
                print(encode(result).decode("utf-8"))
            else:
                print(f"Continuum {result.framework_version} · Python {result.python}")
                print("Offline prerequisites passed for logical and workspace fixtures.")
            return 0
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
