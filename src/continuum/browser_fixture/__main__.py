"""Command-line entry point for the opt-in local inventory pilot."""

import argparse
from pathlib import Path

from ..core.errors import ContinuumError
from ..integrations._sdk import require_sdk
from .records import PLAYWRIGHT_VERSION


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True, help="fresh evidence directory")
    parser.add_argument("--trials", type=int, default=30)
    args = parser.parse_args()
    try:
        require_sdk("playwright", PLAYWRIGHT_VERSION, "browser")
        from .pilot import run_pilot

        report = run_pilot(args.output, trial_count=args.trials)
    except (ContinuumError, OSError, RuntimeError, ValueError) as error:
        parser.exit(1, f"browser fixture failed: {error}\n")
    print(
        f"{report.composite_passed}/{len(report.trials)} composite trials passed. "
        f"{report.storage_only_detected}/{len(report.trials)} storage-only divergences detected."
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
