"""Run the synthetic provider and pinned SWG-format conformance fixtures."""

import argparse
from pathlib import Path

from continuum.core.canonical import encode
from continuum.m5_fixture import run_adapter_fixtures

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    print(encode(run_adapter_fixtures(args.output)).decode("utf-8"))
