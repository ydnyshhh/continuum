"""Command-line entry point for the local export schemas."""

import argparse
import sys
from pathlib import Path

from ..core.canonical import identity
from ..core.errors import ContinuumError
from .fixture import run_fixture
from .models import EligibilityPolicy
from .r0 import export_r0
from .report import export_report_raw, export_validated_open_state, read_open_state
from .storage import read_manifest, verify_datasets


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m continuum.exports")
    commands = parser.add_subparsers(dest="command", required=True)
    r0 = commands.add_parser("r0", help="verify and export an existing R0 fixture source")
    r0.add_argument("--source", type=Path, required=True)
    r0.add_argument("--output", type=Path, required=True)
    r0.add_argument("--minimum-effect", type=float, default=0.10)
    r0.add_argument("--minimum-interval-lower", type=float, default=0.05)
    for name in ("report-raw", "open-state"):
        report = commands.add_parser(name)
        report.add_argument("--source", type=Path, required=True)
        report.add_argument("--execution-id", required=True)
        report.add_argument("--output", type=Path, required=True)
    fixture = commands.add_parser("fixture", help="run the offline M15 acceptance fixture")
    fixture.add_argument("--output", type=Path, required=True)
    fixture.add_argument("--verifiers", action="store_true", help="exercise the pinned SDK")
    verify = commands.add_parser("verify", help="verify a derived dataset and its inventory")
    verify.add_argument("--source", type=Path, required=True)
    verify.add_argument("--manifest-id")
    args = parser.parse_args(argv)
    try:
        match args.command:
            case "r0":
                record = export_r0(
                    args.source,
                    args.output,
                    eligibility=EligibilityPolicy(
                        minimum_effect=args.minimum_effect,
                        minimum_interval_lower=args.minimum_interval_lower,
                    ),
                )
            case "report-raw":
                record = export_report_raw(args.source, args.execution_id, args.output)
            case "open-state":
                record = export_validated_open_state(args.source, args.execution_id, args.output)
            case "fixture":
                record = run_fixture(args.output, verifiers=args.verifiers)
            case "verify":
                record = read_manifest(args.source, args.manifest_id)
                if record.open_state is None:
                    verify_datasets(args.source, record)
                else:
                    read_open_state(args.source, expected_id=identity(record))
            case _:
                raise AssertionError("unregistered export command")
    except (ContinuumError, OSError, ValueError) as error:
        print(str(error), file=sys.stderr)
        return 2
    print(identity(record))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
