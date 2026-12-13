"""Read a retained completed offline campaign directly from SQLite and the CAS."""

from __future__ import annotations

import argparse
import json
import re
import sqlite3
from collections import Counter, defaultdict
from contextlib import closing
from hashlib import file_digest, sha256
from pathlib import Path

PHASES = (
    "queued",
    "leased",
    "restoring",
    "validating",
    "running",
    "action_admitted",
    "freezing",
    "evaluating",
    "cleanup",
    "committing",
    "succeeded",
)
USAGE_FIELDS = (
    "actions",
    "model_requests",
    "input_tokens",
    "output_tokens",
    "active_ms",
    "environment_ms",
)


def require(condition, description):
    if not condition:
        raise ValueError(description)


def digest(data):
    return "sha256:" + sha256(data).hexdigest()


def ref_data(root, ref):
    identifier = ref["digest"]
    require(re.fullmatch("sha256:[0-9a-f]{64}", identifier), "invalid CAS identity")
    leaf = identifier[7:]
    path = root / "execution" / "objects" / "sha256" / leaf[:2] / leaf
    data = path.read_bytes()
    require(digest(data) == identifier and len(data) == ref["size"], "CAS bytes or length differ")
    return leaf, data


def use(count=0):
    return {field: count if field == "actions" else 0 for field in USAGE_FIELDS}


def quantiles(observations):
    ordered = sorted(observations)
    return {
        "samples": len(ordered),
        **{
            f"p{position}_ms": round(ordered[(len(ordered) - 1) * position // 100] / 1e6, 6)
            for position in (50, 95, 99)
        },
    }


def audit(root, mock_payload=False, trial=None):
    db = root / "campaign.sqlite3"
    sidecars = tuple(db.with_name(db.name + suffix) for suffix in ("-wal", "-shm", "-journal"))
    require(
        db.is_file() and not any(path.exists() for path in sidecars),
        "retain a closed quiescent database",
    )
    before = db.stat()
    slots = {}
    jobs = {}
    observations = defaultdict(list)
    alive = set()
    maximum = 0
    chain = None
    event_counts = Counter()
    result_cas = set()
    plan_cas = set()
    artifacts = {}

    with closing(
        sqlite3.connect(f"{db.resolve().as_uri()}?mode=ro&immutable=1", uri=True)
    ) as connection:
        require(
            connection.execute("PRAGMA quick_check").fetchall() == [("ok",)],
            "integrity check failed",
        )
        require(
            connection.execute("PRAGMA foreign_key_check").fetchall() == [],
            "broken foreign reference",
        )
        header = connection.execute(
            "SELECT id,policy,policy_hash,reserved,spent,unresolved,"
            "unattributed,cancelled,overage FROM campaign"
        ).fetchall()
        require(len(header) == 1, "one campaign header is required")
        (
            identity,
            policy,
            policy_hash,
            reserved,
            spent,
            unresolved,
            unattributed,
            cancelled,
            overage,
        ) = header[0]
        require(digest(policy) == policy_hash, "policy digest differs")
        require((unattributed, cancelled, overage) == (0, 0, 0), "unexpected campaign state")
        policy = json.loads(policy)
        require(json.loads(reserved) == json.loads(unresolved) == use(), "budget exposure remains")
        require(
            connection.execute("SELECT COUNT(*) FROM provider").fetchone() == (0,),
            "provider usage is present",
        )

        entries = connection.execute("""
            SELECT j.slot,j.spec,j.state,j.generation,j.attempt,j.expires,a.slot,a.generation,
                   a.active,a.local_usage,a.result
            FROM jobs j JOIN attempts a ON a.id = j.attempt ORDER BY j.ordinal
        """)
        for (
            slot,
            spec,
            state,
            generation,
            attempt,
            expires,
            a_slot,
            a_generation,
            active,
            usage,
            result,
        ) in entries:
            require(
                slot not in slots
                and state == "succeeded"
                and generation == a_generation == 1
                and slot == a_slot
                and expires == 0
                and active == 2
                and json.loads(usage) == use(1),
                "invalid final slot or attempt record",
            )
            job = json.loads(spec)
            require(job["slot"] == slot, "queued immutable spec differs")
            leaf = job["plan"]["digest"][7:]
            if leaf not in plan_cas:
                leaf, _ = ref_data(root, job["plan"])
                plan_cas.add(leaf)
            parsed = json.loads(result)
            require(
                parsed["status"] == "succeeded" and parsed["reason"] is None, "accepted failure"
            )
            leaf, payload = ref_data(root, parsed["artifact"])
            result_cas.add(leaf)
            if mock_payload:
                require(
                    payload == f"synthetic-validated:{slot}:{attempt}".encode(),
                    "mock result differs",
                )
            slots[slot] = (attempt, digest(result))
            artifacts[slot] = parsed["artifact"]
            jobs[slot] = digest(spec)
        count = len(slots)
        require(count > 0 and json.loads(spent) == use(count), "booked usages differ")
        require(
            connection.execute("SELECT COUNT(*) FROM attempts").fetchone()
            == connection.execute("SELECT COUNT(*) FROM jobs").fetchone()
            == (count,),
            "missing or duplicate attempts",
        )

        for ordinal, (sequence, fingerprint, body) in enumerate(
            connection.execute("SELECT sequence,hash,body FROM events ORDER BY sequence"), 1
        ):
            row = json.loads(body)
            require(
                ordinal == sequence == row["sequence"]
                and fingerprint == digest(body)
                and row["previous"] == chain
                and row["campaign_id"] == identity,
                "broken event-chain identity",
            )
            chain = fingerprint
            slot = row["slot"]
            kind = row["kind"]
            require(slot in slots, "unexpected unbound event")
            index = len(observations[slot])
            require(index < len(PHASES) and kind == PHASES[index], "event phase differs")
            if not index:
                require(
                    row["attempt_id"] is None and row["subject"] == jobs[slot],
                    "queued event differs",
                )
                rollout_id = digest(
                    json.dumps([identity, jobs[slot]], separators=(",", ":")).encode()
                )
                require(row["rollout_id"] == rollout_id, "queued rollout ID differs")
            else:
                require(
                    row["attempt_id"] == slots[slot][0]
                    and row["generation"] == 1
                    and row["rollout_id"] == observations[slot][0][2],
                    "event belongs to a different attempt or rollout",
                )
            if kind == "leased":
                require(slot not in alive, "double lease")
                alive.add(slot)
                maximum = max(maximum, len(alive))
            elif kind == "action_admitted":
                require(row["usage"] == use(1), "charged action differs")
            elif kind == "succeeded":
                require(
                    slot in alive and row["subject"] == slots[slot][1], "success receipt differs"
                )
                alive.remove(slot)
            event_counts[kind] += 1
            observations[slot].append((kind, row["at_ns"], row["rollout_id"]))
        require(not alive and 1 <= maximum <= policy["workers"], "unbalanced concurrency")
        require(event_counts == Counter({phase: count for phase in PHASES}), "event census differs")
    after = db.stat()
    require(
        (before.st_size, before.st_mtime_ns) == (after.st_size, after.st_mtime_ns)
        and not any(path.exists() for path in sidecars),
        "read-only audit modified the ledger",
    )
    pairs = {
        "queue_to_lease": (0, 1),
        "lease_to_commit": (1, -1),
        "cleanup": (8, 9),
        "commit": (9, -1),
    }
    require(
        all(
            times[b][1] >= times[a][1] for a, b in pairs.values() for times in observations.values()
        ),
        "negative ledger latency",
    )
    trial_hashes = {}
    if trial is not None:
        report_raw = (trial / "report.json").read_bytes()
        protocol_raw = (trial / "protocol.json").read_bytes()
        raw = (trial / "attempts.jsonl").read_bytes()
        report, protocol = json.loads(report_raw), json.loads(protocol_raw)
        require(
            protocol["profile"] == "campaign"
            and protocol["jobs"] == count
            and protocol["workers"] == policy["workers"]
            and protocol["paid_provider_calls"] == 0,
            "protocol differs from the ledger",
        )
        require(
            raw.endswith(b"\n")
            and report["verified_outcomes"] == count
            and report["protocol_sha256"] == digest(protocol_raw)[7:]
            and report["raw"]
            == {"name": "attempts.jsonl", "bytes": len(raw), "sha256": digest(raw)[7:]},
            "report digests or counts disagree with retained data",
        )
        for row, slot in zip(raw.splitlines(), sorted(slots), strict=True):
            times = observations[slot]
            attempt, fingerprint = slots[slot]
            require(
                json.loads(row)
                == {
                    "slot": slot,
                    "attempt": attempt,
                    "generation": 1,
                    "result": fingerprint,
                    "artifact": artifacts[slot],
                    "charged_actions": 1,
                    "queue_to_lease_ns": times[1][1] - times[0][1],
                    "lease_to_commit_ns": times[-1][1] - times[1][1],
                },
                "raw receipt differs from the ledger",
            )
        trial_hashes = {
            "trial_report_sha256": digest(report_raw),
            "trial_protocol_sha256": digest(protocol_raw),
            "trial_receipts_sha256": digest(raw),
            "trial_runtime_revision": protocol["revision"],
            "trial_runtime_archive_sha256": protocol["archive_sha256"],
        }
    with db.open("rb") as handle:
        db_digest = "sha256:" + file_digest(handle, "sha256").hexdigest()
    return {
        **trial_hashes,
        "database_sha256": db_digest,
        "event_head": chain,
        "jobs": count,
        "workers": policy["workers"],
        "audited_events": sum(event_counts.values()),
        "unique_plan_objects": len(plan_cas),
        "unique_result_objects": len(result_cas),
        "peak_concurrent_leases": maximum,
        "actions": count,
        "terminal_duplicates": 0,
        "paid_provider_calls": 0,
        "ledger_latency": {
            name: quantiles([times[b][1] - times[a][1] for times in observations.values()])
            for name, (a, b) in pairs.items()
        },
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    parser.add_argument("--mock-payload", action="store_true")
    parser.add_argument(
        "--trial", action="store_true", help="verify benchmark attempt rows as well as the ledger"
    )
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    root = args.directory / "campaign" if args.trial else args.directory
    result = (
        json.dumps(
            audit(root, args.mock_payload, args.directory if args.trial else None),
            indent=2,
            sort_keys=True,
        )
        + "\n"
    )
    if args.output:
        with args.output.open("x", encoding="utf-8", newline="\n") as handle:
            handle.write(result)
    print(result, end="")


if __name__ == "__main__":
    main()
