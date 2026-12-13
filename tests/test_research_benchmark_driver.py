import json
import subprocess
import sys
from pathlib import Path

import pytest

DRIVER = Path(__file__).resolve().parents[1] / "scripts" / "measure_research_baseline.py"


def invoke(*args):
    return subprocess.run(
        [sys.executable, str(DRIVER), *map(str, args)],
        capture_output=True,
        text=True,
        check=False,
        timeout=60,
    )


@pytest.mark.parametrize(
    "profile, raw_name", [("campaign", "attempts.jsonl"), ("workspace", "workers-2.jsonl")]
)
def test_research_benchmark_reopens_authoritative_receipts(tmp_path, profile, raw_name):
    trial = tmp_path / "trial"
    completed = invoke(
        "run",
        "--profile",
        profile,
        "--output",
        trial,
        "--jobs",
        8,
        "--workers",
        2,
        "--repetition",
        1,
        "--revision",
        "a" * 40,
        "--archive-sha256",
        "b" * 64,
        "--filesystem",
        "test-volume",
    )
    assert completed.returncode == 0, completed.stderr
    assert json.loads(completed.stdout)["verified_outcomes"] == 8
    audited = invoke("audit", "--source", trial)
    assert audited.returncode == 0, audited.stderr
    assert audited.stdout == completed.stdout

    raw = trial / raw_name
    raw.write_bytes(raw.read_bytes() + b"{}\n")
    refused = invoke("audit", "--source", trial)
    assert refused.returncode == 2
    assert "raw rows differ from the authoritative source" in refused.stderr
