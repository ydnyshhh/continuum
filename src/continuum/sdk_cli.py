"""Command-line access to the allowlisted local experiment SDK."""

import argparse
from pathlib import Path
from typing import NoReturn

from pydantic import ValidationError

from .core.canonical import json_bytes
from .core.errors import ArtifactIntegrityError, ConfigError
from .v2 import encode_record


def _configuration_options(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--config", type=Path, help="read a local experiment TOML file")
    parser.add_argument("--profile", help="select a registered offline profile")
    parser.add_argument("--actions", type=int, help="override the per-trajectory action budget")
    parser.add_argument("--repeats", type=int, help="override the planned trials per arm")


def configure_experiment_parser(parser: argparse.ArgumentParser) -> None:
    commands = parser.add_subparsers(dest="experiment_command", required=True)
    doctor = commands.add_parser("doctor", help="list declared capabilities of offline profiles")
    doctor.add_argument("--profile", help="inspect only the named offline profile")
    configuration = commands.add_parser("config", help="validate and resolve experiment settings")
    operations = configuration.add_subparsers(dest="config_operation", required=True)
    validate = operations.add_parser(
        "validate", help="print validated settings and override origins"
    )
    _configuration_options(validate)
    plan = commands.add_parser("plan", help="preview branches and worst-case action admissions")
    _configuration_options(plan)
    plan.add_argument(
        "--dry-run",
        action="store_const",
        const="plan",
        dest="experiment_command",
        help="preview without opening participants or creating a run (the default)",
    )

    run = commands.add_parser("run", help="record, branch, score, and audit an offline experiment")
    _configuration_options(run)
    run.add_argument("--output", type=Path, required=True, help="create a fresh run directory")
    for name, help_text in (
        ("audit", "verify a committed run and print its results"),
        ("checkpoints", "list verified checkpoint references from a committed run"),
    ):
        inspect = commands.add_parser(name, help=help_text)
        inspect.add_argument(
            "--run", type=Path, required=True, help="read an existing run directory"
        )


class _ExperimentArgumentParser(argparse.ArgumentParser):
    def error(self, message: str) -> NoReturn:
        raise ConfigError("invalid experiment command arguments. See continuum experiment --help")


def parse_experiment_arguments(argv: list[str]) -> argparse.Namespace:
    parser = _ExperimentArgumentParser(prog="continuum experiment")
    configure_experiment_parser(parser)
    return parser.parse_args(argv)


def _experiment_command(args: argparse.Namespace) -> int:
    from . import __version__
    from .execution import audit_experiment, plan_experiment, resolve_config, run_experiment

    command: str = args.experiment_command
    if command in ("audit", "checkpoints"):
        report = audit_experiment(args.run)
        if command == "checkpoints":
            data = json_bytes(
                {
                    "schema_version": 2,
                    "record_kind": "execution-checkpoint-list",
                    "experiment_id": report.experiment_id,
                    "checkpoints": [item.model_dump(mode="json") for item in report.checkpoints],
                }
            )
        else:
            data = encode_record(report)
        print(data.decode("utf-8"))
        return 3 if report.n_invalid or report.historical.reason is not None else 0

    from .sdk_example import DEFAULT_PROFILE, builtin_registry

    registry = builtin_registry()
    if command == "doctor":
        profiles = registry.profiles()
        requested: str | None = args.profile
        if requested is not None:
            profiles = tuple(profile for profile in profiles if profile.name == requested)
            if not profiles:
                raise ConfigError("requested offline profile is not registered")
        result = {
            "schema_version": 2,
            "record_kind": "execution-doctor",
            "framework_version": __version__,
            "profiles": [profile.model_dump(mode="json") for profile in profiles],
            "participants_prepared": False,
            "provider_calls": 0,
        }
        print(json_bytes(result).decode("utf-8"))
        return 0

    resolved = resolve_config(
        args.config,
        default_profile=DEFAULT_PROFILE,
        profile=args.profile,
        actions=args.actions,
        repeats=args.repeats,
    )
    if command == "run":
        completed = run_experiment(args.output, registry, resolved)
        print(encode_record(completed).decode("utf-8"))
        return 3 if completed.n_invalid or completed.historical.reason is not None else 0

    preview = plan_experiment(registry, resolved)
    print(encode_record(preview.resolved if command == "config" else preview).decode("utf-8"))
    return 0


def experiment_command(args: argparse.Namespace) -> int:
    """Route new commands with the legacy CLI's exit categories and bounded diagnostics."""
    try:
        return _experiment_command(args)
    except ValidationError as error:
        if args.experiment_command in ("audit", "checkpoints"):
            raise ArtifactIntegrityError("committed experiment records are invalid") from error
        raise ConfigError("experiment inputs do not match the supported schema") from error
