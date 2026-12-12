"""Run the local Inspect and Verifiers acceptance fixture."""

import argparse
import sys
from contextlib import redirect_stdout
from pathlib import Path
from typing import cast

from pydantic import ValidationError

from ..core.canonical import encode
from ..core.errors import ContinuumError
from .fixture import run_fixture
from .open_state import Method


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m continuum.integrations")
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--method", choices=("count", "sum"), default="sum")
    args = parser.parse_args(argv)
    try:
        with redirect_stdout(sys.stderr):
            result = run_fixture(args.output, cast(Method, args.method))
    except (ContinuumError, OSError, ValidationError) as error:
        print(f"integration fixture failed: {error}", file=sys.stderr)
        return 2
    print(encode(result).decode("utf-8"))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
