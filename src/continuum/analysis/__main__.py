"""Offline entry points for analysis and the M8 acceptance fixture."""

import argparse
import csv
import sys
from pathlib import Path
from typing import Literal, cast

from pydantic import ValidationError

from ..artifacts import staged_output
from ..core.canonical import encode
from ..core.errors import ContinuumError
from ..v2 import encode_record
from .estimates import analyze
from .loaders import load_audited_sample
from .models import RawOutcome
from .r0 import R0Protocol, run_r0
from .r3 import R3Protocol, run_r3
from .r3b import audit_r3b, pilot_protocol, run_r3b


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m continuum.analysis")
    commands = parser.add_subparsers(dest="command", required=True)
    audited = commands.add_parser("run", help="analyze raw outcomes from an audited fixture run")
    audited.add_argument("--run", type=Path, required=True)
    audited.add_argument("--source", choices=("serial", "scheduled"), default="serial")
    audited.add_argument("--experiment")
    audited.add_argument("--root-id", help="known ancestry digest for root-cluster analysis")
    audited.add_argument("--output", type=Path, required=True)
    audited.add_argument(
        "--csv", action="store_true", help="also export canonical outcome rows as CSV"
    )
    fixture = commands.add_parser("r0", help="run the offline exact-value conformance fixture")
    fixture.add_argument("--output", type=Path, required=True)
    fixture.add_argument("--roots", type=int, default=12)
    fixture.add_argument("--repeats", type=int, default=64)
    fixture.add_argument("--seed", type=int, default=8279)
    allocation = commands.add_parser("r3", help="run the frozen offline allocation study")
    allocation.add_argument("--output", type=Path, required=True)
    curve = commands.add_parser("r3b", help="run the provider-free adaptive cost pilot")
    curve.add_argument("--output", type=Path, required=True)
    curve.add_argument("--preset", choices=("smoke", "registered"), default="smoke")
    audit_curve = commands.add_parser("audit-r3b", help="verify a saved adaptive cost pilot")
    audit_curve.add_argument("--source", type=Path, required=True)
    args = parser.parse_args(argv)
    try:
        if args.command in ("r3b", "audit-r3b"):
            report = (
                run_r3b(args.output, pilot_protocol(args.preset))
                if args.command == "r3b"
                else audit_r3b(args.source)
            )
            print(encode_record(report).decode("utf-8"))
            return 0
        if args.command == "r3":
            study = run_r3(args.output, R3Protocol())
            print(encode(study).decode("utf-8"))
            return 0 if study.complete_protocol else 3
        if args.command == "r0":
            protocol = R0Protocol(roots=args.roots, repeats=args.repeats, seed=args.seed)
            result = run_r0(args.output, protocol)
            print(encode(result).decode("utf-8"))
            return 0 if result.gate_passed else 3
        if args.output.resolve().is_relative_to(args.run.resolve()):
            raise ValueError("analysis output must be separate from the audited run")
        sample = load_audited_sample(
            args.run,
            source=cast(Literal["serial", "scheduled"], args.source),
            experiment_id=args.experiment,
            root_id=args.root_id,
        )
        analysis = analyze(sample)
        with staged_output(args.output) as stage:
            (stage / "design.json").write_bytes(encode(sample.design))
            with (stage / "outcomes.jsonl").open("xb") as target:
                for outcome in sample.outcomes:
                    target.write(encode(outcome) + b"\n")
            (stage / "report.json").write_bytes(encode(analysis))
            if args.csv:
                with (stage / "outcomes.csv").open("x", encoding="utf-8", newline="") as target:
                    writer = csv.DictWriter(
                        target, fieldnames=tuple(RawOutcome.model_fields), lineterminator="\n"
                    )
                    writer.writeheader()
                    for outcome in sample.outcomes:
                        writer.writerow(outcome.model_dump(mode="json"))
        print(encode(analysis).decode("utf-8"))
        return 0
    except (ContinuumError, OSError, ValidationError, ValueError) as error:
        print(f"analysis failed: {error}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
