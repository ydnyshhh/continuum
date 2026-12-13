"""Independently inspect the matched systems' retained workspace results."""

import argparse
import json
import sqlite3
from collections import Counter
from contextlib import closing
from csv import DictReader
from hashlib import sha256
from io import StringIO
from itertools import product
from pathlib import Path


def digest(raw):
    return sha256(raw).hexdigest()


def cas(root, ref):
    key = ref["digest"][7:]
    content = (root / key[:2] / key).read_bytes()
    assert len(content) == ref["size"] and digest(content) == key
    return content


def verify(base):
    protocol_raw = (base / "protocol.json").read_bytes()
    protocol = json.loads(protocol_raw)
    report_raw = (base / "report.json").read_bytes()
    report = json.loads(report_raw)
    workers, jobs = protocol["workers"], protocol["jobs"]
    assert protocol["profile"] == "workspace" and report["verified_outcomes"] == jobs
    assert protocol["paid_provider_calls"] == 0 and report["protocol_sha256"] == digest(
        protocol_raw
    )
    clock = protocol.get("workspace_registry_clock")
    assert clock is None or clock == "realtime_epoch_plus_monotonic_elapsed_ns"
    label = f"workers-{workers}"
    raw = (base / (label + ".jsonl")).read_bytes()
    assert raw.endswith(b"\n") and report["raw"] == {
        "name": label + ".jsonl",
        "bytes": len(raw),
        "sha256": digest(raw),
    }
    expected = iter(json.loads(line) for line in raw.splitlines())
    tree = base / label
    database = tree / "jobs.sqlite3"
    for suffix in ("-wal", "-journal"):
        sibling = database.with_name(database.name + suffix)
        assert not sibling.exists() or sibling.stat().st_size == 0
    with closing(
        sqlite3.connect(database.resolve().as_uri() + "?mode=ro&immutable=1", uri=True)
    ) as sql:
        assert sql.execute("PRAGMA quick_check").fetchall() == [("ok",)]
        assert sql.execute("PRAGMA foreign_key_check").fetchall() == []
        policy, campaign, cancelled, reserved, spent, unresolved = sql.execute(
            "SELECT policy,campaign,cancelled,reserved,spent,unresolved FROM settings"
        ).fetchone()
        policy = json.loads(policy)
        assert policy["workers"] == workers and spent == policy["action_cap"] == 2 * jobs
        assert (
            cancelled,
            reserved,
            unresolved,
            policy["cost_microusd"],
            policy["model_calls"],
        ) == (0,) * 5
        assert sql.execute("SELECT COUNT(*) FROM attempts").fetchone() == (jobs,)
        spec = sql.execute(
            "SELECT j.ordinal,j.rollout_id,j.spec,j.state,j.result,j.generation,j.attempt_id,"
            "a.charged,a.disposition,a.unresolved FROM jobs j JOIN attempts a "
            "ON a.id=j.attempt_id AND a.ordinal=j.ordinal AND a.generation=j.generation "
            "ORDER BY j.ordinal"
        )
        accepted = {}
        score = Counter()
        for index, (setting, row) in enumerate(
            zip(product(("original", "sum", "open", "noop"), range(jobs // 4)), spec, strict=True)
        ):
            arm, repeat = setting
            (
                ordinal,
                rollout,
                job_raw,
                state,
                result,
                generation,
                attempt,
                charged,
                disposition,
                unknown,
            ) = row
            assert ordinal == index and state == "COMPLETED" and disposition == "completed"
            assert generation == 1 and charged == 2 and unknown == 0
            job = json.loads(job_raw)
            assert (job["arm"], job["repeat"], job["ordinal"], job["rollout_id"]) == (
                arm,
                repeat,
                ordinal,
                rollout,
            )
            ref = json.loads(result)["ref"]
            outcome = json.loads(cas(tree / "artifacts" / "sha256", ref))
            assert (
                outcome["rollout_id"],
                outcome["attempt_id"],
                outcome["arm"],
                outcome["repeat"],
            ) == (rollout, attempt, arm, repeat)
            assert (
                outcome["invalid_reason"] is None
                and outcome["charged_actions"] == len(outcome["receipts"]) == 2
            )
            assert json.loads(cas(tree / "artifacts" / "sha256", outcome["restore_evidence"]))
            terminal_path = tree / "cas" / "manifests" / "sha256"
            terminal = json.loads(cas(terminal_path, outcome["terminal"]))
            assert (
                terminal["reason"] == "submitted" and terminal["budget"]["remaining_actions"] == 0
            )
            manifest = json.loads(cas(terminal_path, terminal["environment"]))
            files = {
                entry["path"]: cas(tree / "objects" / "sha256", entry["blob"]).decode()
                for entry in manifest["entries"]
            }
            total = sum(int(item["quantity"]) for item in DictReader(StringIO(files["orders.csv"])))
            rewards = files.get("report.csv") == f"total_units,{total}\n"
            assert outcome["reward"] == int(rewards) == int(arm == "sum")
            score[arm] += rewards
            accepted[rollout] = attempt, ref["digest"]
        assert len(accepted) == jobs
        seen = set()
        leases = {}
        old = None
        n_events = 0
        n_actions = 0
        for seq, (ordinal, data, key) in enumerate(
            sql.execute("SELECT sequence,data,digest FROM events ORDER BY sequence")
        ):
            event = json.loads(data)
            assert seq == ordinal == event["sequence"] and event["campaign"] == campaign
            assert (
                key == "sha256:" + digest(data)
                and event["previous"] == old
                and event["unresolved"] == 0
            )
            old = key
            kind, attempt, rollout = event["kind"], event["attempt_id"], event["rollout_id"]
            n_events += 1
            n_actions += event["charged"]
            if kind == "leased":
                assert attempt not in leases
                leases[attempt] = event["at_ns"]
            if kind == "completed":
                assert rollout not in seen and event["generation"] == 1 and event["charged"] == 2
                assert accepted[rollout] == (attempt, event["result"])
                elapsed = event["at_ns"] - leases[attempt]
                assert elapsed >= 0, "negative claim-to-commit duration"
                assert next(expected) == {
                    "rollout_id": rollout,
                    "attempt_id": attempt,
                    "result_digest": event["result"],
                    "status": kind,
                    "charged_actions": 2,
                    "claim_to_commit_ms": elapsed / 1_000_000,
                }
                seen.add(rollout)
        assert seen == set(accepted) and next(expected, None) is None and n_actions == 2 * jobs
    return {
        "report_sha256": "sha256:" + digest(report_raw),
        "receipt_sha256": "sha256:" + digest(raw),
        "protocol_sha256": "sha256:" + digest(protocol_raw),
        "runtime_revision": protocol["revision"],
        "runtime_archive_sha256": protocol["archive_sha256"],
        "driver_sha256": protocol["driver_sha256"],
        "workspace_registry_clock": clock,
        "jobs": jobs,
        "workers": workers,
        "actions": n_actions,
        "journal_rows": n_events,
        "paid_provider_calls": 0,
        "score_totals": score,
        "ledger_head": old,
    }


def main():
    if not __debug__:
        raise SystemExit("run without Python optimization to enable verification checks")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    raw = json.dumps(verify(args.directory), indent=2, sort_keys=True) + "\n"
    if args.output:
        with args.output.open("x", encoding="utf-8", newline="\n") as handle:
            handle.write(raw)
    print(raw, end="")


if __name__ == "__main__":
    main()
