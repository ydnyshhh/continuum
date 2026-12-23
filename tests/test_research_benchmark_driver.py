import json
import subprocess
import sys
from pathlib import Path

import pytest

from continuum.config import RunConfig
from continuum.jobs import JobRegistry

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
    protocol = json.loads((trial / "protocol.json").read_bytes())
    if profile == "workspace":
        assert protocol["workspace_registry_clock"] == "realtime_epoch_plus_monotonic_elapsed_ns"
    else:
        assert "workspace_registry_clock" not in protocol
    audited = invoke("audit", "--source", trial)
    assert audited.returncode == 0, audited.stderr
    assert audited.stdout == completed.stdout

    raw = trial / raw_name
    raw.write_bytes(raw.read_bytes() + b"{}\n")
    refused = invoke("audit", "--source", trial)
    assert refused.returncode == 2
    assert "raw rows differ from the authoritative source" in refused.stderr


def test_workspace_registry_uses_one_anchor_and_ignores_realtime_steps(tmp_path, monkeypatch):
    monkeypatch.syspath_prepend(str(DRIVER.parent))
    import measure_research_baseline as driver

    anchor_ns = 1_700_000_000_000_000_000
    clock_reads = 0

    def regressing_realtime_ns():
        nonlocal clock_reads
        timestamp = anchor_ns - clock_reads * 2_000_000_000
        clock_reads += 1
        return timestamp

    def registry_with_realtime_step(directory, *, wall_clock_ns=regressing_realtime_ns):
        return JobRegistry(directory, wall_clock_ns=wall_clock_ns)

    monkeypatch.setattr(driver, "time_ns", regressing_realtime_ns)
    monkeypatch.setattr(driver, "JobRegistry", registry_with_realtime_step)
    monkeypatch.setattr(driver.orchestration, "JobRegistry", registry_with_realtime_step)

    measurement = driver.measure_workspace_trial(tmp_path, RunConfig(repeats=2), workers=2)
    assert measurement["gate_passed"]
    assert measurement["valid"] == 8
    assert measurement["spent_actions"] == 16
    assert clock_reads == 1
    assert driver.orchestration.JobRegistry is registry_with_realtime_step

    events = JobRegistry(tmp_path / "workers-2").verify_events()
    timestamps = [event.at_ns for event in events]
    assert timestamps[0] >= anchor_ns
    assert timestamps == sorted(timestamps)
