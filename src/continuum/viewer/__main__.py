"""Build an audited trajectory archive or serve it on local loopback."""

import argparse
import sys
from pathlib import Path

from pydantic import ValidationError

from ..core.canonical import identity
from ..core.errors import ConfigError, ContinuumError
from .archive import Archive, ViewerInput, build_archive
from .execution import EXECUTION_MANIFEST, ExecutionArchive, build_execution_archive
from .server import ViewerServer


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m continuum.viewer")
    commands = parser.add_subparsers(dest="command", required=True)
    build = commands.add_parser(
        "build", help="audit local evidence and publish a bounded viewer archive"
    )
    build.add_argument("--output", type=Path, required=True)
    build.add_argument("--serial", type=Path, action="append", default=[])
    build.add_argument("--scheduled", type=Path, action="append", default=[])
    build.add_argument("--execution", type=Path, help="local generic execution source directory")
    build.add_argument("--experiment-id", help="experiment ID in the generic execution journal")
    build.add_argument("--root-id", help="known root ancestry digest for a single input")
    build.add_argument(
        "--validated-execution", help="M9 validation receipt digest for a single input"
    )
    build.add_argument("--include-authorized-details", action="store_true")
    serve = commands.add_parser("serve", help="read an existing archive over loopback only")
    serve.add_argument("--archive", type=Path, required=True)
    serve.add_argument("--port", type=int, default=8765)
    args = parser.parse_args(argv)
    try:
        if args.command == "build":
            if args.execution is not None:
                if (
                    args.serial
                    or args.scheduled
                    or args.root_id
                    or args.validated_execution
                    or args.include_authorized_details
                    or args.experiment_id is None
                ):
                    raise ConfigError(
                        "generic execution requires one experiment ID and metadata-only projection"
                    )
                execution = build_execution_archive(args.output, args.execution, args.experiment_id)
                print(f"{identity(execution)}  ({len(execution.cuts)} checkpoints)")
                return 0
            if args.experiment_id is not None:
                raise ConfigError("experiment ID requires a generic execution source")
            if not (args.serial or args.scheduled):
                raise ConfigError("viewer build requires a serial, scheduled, or execution source")
            if (args.root_id or args.validated_execution) and len(args.serial) + len(
                args.scheduled
            ) != 1:
                raise ConfigError("root and validation overrides require a single source run")
            inputs = tuple(
                ViewerInput(path, "serial", args.root_id, args.validated_execution)
                for path in args.serial
            ) + tuple(
                ViewerInput(path, "scheduled", args.root_id, args.validated_execution)
                for path in args.scheduled
            )
            catalog = build_archive(args.output, inputs, authorized=args.include_authorized_details)
            print(f"{identity(catalog)}  ({len(catalog.groups)} comparison groups)")
            return 0
        if not 0 <= args.port <= 65535:
            raise ConfigError("port must be between 0 and 65535")
        archive = (
            ExecutionArchive(args.archive)
            if (args.archive / EXECUTION_MANIFEST).exists()
            else Archive(args.archive)
        )
        with ViewerServer(archive, args.port) as server:
            print(f"http://127.0.0.1:{server.server_port}/", flush=True)
            try:
                server.serve_forever()
            except KeyboardInterrupt:
                pass
        return 0
    except (ContinuumError, ValidationError, ValueError) as error:
        print(f"viewer failed: {error}", file=sys.stderr)
        return 2
    except OSError as error:
        print(f"viewer could not operate: {error}", file=sys.stderr)
        return 4


if __name__ == "__main__":
    raise SystemExit(main())
