import json
import sys
from datetime import UTC, datetime
from pathlib import Path

from continuum.jobs import JobRegistry
from continuum.orchestration import audit

run = Path(sys.argv[1])
report = audit(run)
registry = JobRegistry(run)
events = registry.verify_events()
status = registry.status()
leases = {event.attempt_id: event for event in events if event.kind == "leased"}
commits = tuple(event for event in events if event.kind in ("completed", "invalid"))
by_duration = sorted(
    (
        (
            event.at_ns - leases[event.attempt_id].at_ns,
            event.sequence,
            event,
            leases[event.attempt_id],
        )
        for event in commits
    ),
    key=lambda entry: entry[:2],
)
negative = [
    dict(
        delta_ns=delta_ns,
        lease_seq=lease.sequence,
        lease_ns=lease.at_ns,
        commit_seq=commit.sequence,
        commit_ns=commit.at_ns,
        attempt_id=commit.attempt_id,
    )
    for delta_ns, _, commit, lease in by_duration
    if delta_ns < 0
]
backsteps = [
    dict(
        before_seq=earlier.sequence,
        before_kind=earlier.kind,
        before_ns=earlier.at_ns,
        before_utc=datetime.fromtimestamp(earlier.at_ns / 1_000_000_000, UTC).isoformat(),
        after_seq=later.sequence,
        after_kind=later.kind,
        after_ns=later.at_ns,
        after_utc=datetime.fromtimestamp(later.at_ns / 1_000_000_000, UTC).isoformat(),
        delta_ns=later.at_ns - earlier.at_ns,
    )
    for earlier, later in zip(events, events[1:], strict=False)
    if later.at_ns < earlier.at_ns
]
print(
    json.dumps(
        dict(
            valid=report.n_valid,
            invalid=report.n_invalid,
            tested_regret=report.tested_regret,
            ledger_events=len(events),
            leases=len(leases),
            commits=len(commits),
            unique_result_digests=len({event.result for event in commits}),
            status=status.model_dump(mode="json"),
            min_duration_ns=by_duration[0][0] if by_duration else None,
            negative=negative,
            adjacent_backsteps=backsteps,
        ),
        sort_keys=True,
        indent=2,
    )
)
