"""Offline fidelity probes, logical replay and the local R2 pilot."""

import argparse
import sys
from pathlib import Path
from tempfile import TemporaryDirectory

from pydantic import ValidationError

from ..artifacts import ArtifactStore, staged_output
from ..backends.logical import LogicalBackend
from ..backends.workspace import WorkspaceBackend
from ..checkpoints import CheckpointStore
from ..core.canonical import encode
from ..core.errors import ConfigError, ContinuumError
from ..fixture import ScriptedPolicy
from .history import fixture_probe_plan, load_fixture_history
from .pilot import R2Protocol, run_r2
from .probes import probe_restore
from .replay import replay_logical


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m continuum.validation")
    commands = parser.add_subparsers(dest="command", required=True)
    probe = commands.add_parser("probe", help="verify a serial fixture's declared restore")
    replay = commands.add_parser("replay", help="reexecute the recorded logical fixture effects")
    for command in (probe, replay):
        command.add_argument("--run", type=Path, required=True)
        command.add_argument("--experiment")
        command.add_argument("--output", type=Path, required=True)
    r2 = commands.add_parser("r2", help="measure logical and workspace restore fidelity")
    r2.add_argument("--output", type=Path, required=True)
    r2.add_argument("--trials", type=int, default=30)
    r2.add_argument("--control-repeats", type=int, default=3)
    args = parser.parse_args(argv)
    try:
        if args.command == "r2":
            report = run_r2(
                args.output, R2Protocol(trials=args.trials, control_repeats=args.control_repeats)
            )
            print(encode(report).decode("utf-8"))
            return 0 if report.gate_passed else 3
        if args.output.resolve().is_relative_to(args.run.resolve()):
            raise ConfigError("validation output must be outside the source run")
        with staged_output(args.output) as stage:
            output = ArtifactStore(stage)
            if args.command == "replay":
                result = replay_logical(args.run, experiment_id=args.experiment)
                passed = result.verified
                data = encode(result)
            else:
                history = load_fixture_history(args.run, args.experiment)
                store = CheckpointStore(args.run)
                plan = fixture_probe_plan(store, history)
                with TemporaryDirectory(prefix="probe-scratch-", dir=stage) as temporary:
                    backend = (
                        LogicalBackend()
                        if plan.capabilities.components == ("logical",)
                        else WorkspaceBackend(Path(temporary))
                    )
                    evidence = probe_restore(store, plan, backend, ScriptedPolicy())
                output.write_named("probe-plan.json", data=encode(plan))
                passed = evidence.passed
                data = encode(evidence)
            output.write_named("report.json", data=data)
        print(data.decode("utf-8"))
        return 0 if passed else 3
    except (ContinuumError, OSError, ValidationError, ValueError) as error:
        print(f"validation failed: {error}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
