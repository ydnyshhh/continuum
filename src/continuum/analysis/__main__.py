"""Offline entry points for analysis and the M8 acceptance fixture."""

import argparse
import sys
from pathlib import Path
from typing import Literal, cast

from pydantic import ValidationError

from ..artifacts import staged_output
from ..core.canonical import encode
from ..core.errors import ContinuumError
from .estimates import analyze
from .loaders import load_audited_sample
from .r0 import R0Protocol, run_r0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m continuum.analysis")
    commands = parser.add_subparsers(dest="command", required=True)
    audited = commands.add_parser("run", help="analyze raw outcomes from an audited fixture run")
    audited.add_argument("--run", type=Path, required=True)
    audited.add_argument("--source", choices=("serial", "scheduled"), default="serial")
    audited.add_argument("--experiment")
    audited.add_argument("--root-id", help="known ancestry digest for root-cluster analysis")
    audited.add_argument("--output", type=Path, required=True)
    fixture = commands.add_parser("r0", help="run the offline exact-value conformance fixture")
    fixture.add_argument("--output", type=Path, required=True)
    fixture.add_argument("--roots", type=int, default=12)
    fixture.add_argument("--repeats", type=int, default=64)
    fixture.add_argument("--seed", type=int, default=8279)
    args = parser.parse_args(argv)
    try:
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
        print(encode(analysis).decode("utf-8"))
        return 0
    except (ContinuumError, OSError, ValidationError, ValueError) as error:
        print(f"analysis failed: {error}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
