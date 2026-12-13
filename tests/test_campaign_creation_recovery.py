"""Recover a campaign registry interrupted during its initial transaction."""

import os
import sqlite3
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from pathlib import Path
from threading import Barrier

import pytest

from continuum.campaign import Campaign, CampaignJob, CampaignPolicy, Usage
from continuum.core.errors import ConfigError
from continuum.v2 import ImplementationRef, SchemaRef, bytes_identity

_INITIALIZER_DIED = 43
_PLAN_BYTES = b"campaign initialization crash control"


def _plan(path: Path) -> tuple[CampaignPolicy, CampaignJob]:
    usage = Usage(actions=1)
    implementation = ImplementationRef(
        implementation=SchemaRef(namespace="continuum.test", name="campaign_creation", version=1),
        configuration_digest=bytes_identity(_PLAN_BYTES),
    )
    plan = Campaign(path).store.put_blob(_PLAN_BYTES)
    job = CampaignJob(slot="initial", plan=plan, implementation=implementation, allowance=usage)
    policy = CampaignPolicy(budget=usage, workers=1)
    return policy, job


def _start(path: Path) -> Campaign:
    policy, job = _plan(path)
    return Campaign.create(path, policy, (job,))


def _crash_during_start(path: Path) -> None:
    append = Campaign._append

    def crash_after_first_event(*args, **kwargs):
        append(*args, **kwargs)
        if kwargs.get("kind") == "queued":
            os._exit(_INITIALIZER_DIED)

    Campaign._append = crash_after_first_event
    _start(path)
    raise RuntimeError("initializer did not reach the crash boundary")


def test_can_retry_the_same_campaign_after_process_death_during_creation(tmp_path):
    child = subprocess.run(
        (sys.executable, str(Path(__file__).resolve()), str(tmp_path)),
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )
    assert child.returncode == _INITIALIZER_DIED, (child.stdout, child.stderr)

    registry = (tmp_path / "campaign.sqlite3").as_uri()
    with closing(sqlite3.connect(f"{registry}?mode=ro", uri=True)) as db:
        assert db.execute("PRAGMA user_version").fetchone() == (0,)
        assert db.execute("SELECT name FROM sqlite_master").fetchall() == []

    campaign = _start(tmp_path)
    status = campaign.status()
    assert (status.planned, status.queued, status.attempts) == (1, 1, 0)
    assert [event.kind for event in campaign.audit()] == ["queued"]
    with pytest.raises(ConfigError):
        _start(tmp_path)
    assert Campaign(tmp_path).status() == status


def test_concurrent_initializers_publish_once(tmp_path):
    policy, job = _plan(tmp_path)
    start = Barrier(2, timeout=10)

    def initialize() -> Campaign | None:
        start.wait()
        try:
            return Campaign.create(tmp_path, policy, (job,))
        except ConfigError:
            return None

    with ThreadPoolExecutor(max_workers=2) as pool:
        running = [pool.submit(initialize) for _ in range(2)]
        (campaign,) = [outcome for future in running if (outcome := future.result()) is not None]
    (queued,) = campaign.audit()
    assert (queued.kind, queued.subject) == ("queued", job.identity)


def test_creation_preserves_an_existing_foreign_sqlite_file(tmp_path):
    policy, job = _plan(tmp_path)
    registry = tmp_path / "campaign.sqlite3"
    with closing(sqlite3.connect(registry)) as db:
        db.execute("CREATE TABLE independent_records (retained TEXT)")
        db.execute("INSERT INTO independent_records VALUES ('preserve')")
        db.commit()
    original = registry.read_bytes()

    with pytest.raises(ConfigError):
        Campaign.create(tmp_path, policy, (job,))

    assert registry.read_bytes() == original


if __name__ == "__main__":
    _crash_during_start(Path(sys.argv[1]))
