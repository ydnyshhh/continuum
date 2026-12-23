"""Baseline studies exercise real fixtures, cold audits, and evidence corruption checks."""

from pathlib import Path

import pytest

from continuum.analysis.r0 import R0Protocol, run_r0
from continuum.analysis.r3 import R3Protocol, run_r3
from continuum.core.canonical import decode, digest, encode, json_bytes
from continuum.core.errors import ArtifactIntegrityError
from continuum.research import r0, r1
from continuum.research.existing import WorkspaceJob, audit_allocation, audit_workspace


def test_r0_prefix_audit_reproduces_raw_and_refuses_changed_reward(tmp_path: Path) -> None:
    output = tmp_path / "r0"
    run_r0(output, R0Protocol(roots=2, repeats=16))
    settings = r0.Settings(
        roots=2, prefixes=(2, 16), seed=8279, bootstrap_repeats=100, max_q_mae=0.10
    )
    report = r0.audit(output, settings)
    assert (report["observed_outcomes"], report["invalid_outcomes"]) == (768, 0)
    assert report["charged_actions"] == 1536
    plans = output / "plans.jsonl"
    plan_bytes = plans.read_bytes()
    plans.write_bytes(plan_bytes + plan_bytes.splitlines(keepends=True)[0])
    with pytest.raises(ArtifactIntegrityError, match="duplicate design"):
        r0.audit(output, settings)
    plans.write_bytes(plan_bytes)
    path = output / "outcomes.jsonl"
    raw = path.read_bytes()
    if b'"reward":0' in raw:
        path.write_bytes(raw.replace(b'"reward":0', b'"reward":1', 1))
    else:
        path.write_bytes(raw.replace(b'"reward":1', b'"reward":0', 1))
    with pytest.raises(ArtifactIntegrityError, match="outcomes do not replay"):
        r0.audit(output, settings)


def test_r0_audit_rejects_stale_pass_flag_for_failed_gate(tmp_path: Path) -> None:
    output = tmp_path / "r0"
    protocol = R0Protocol(roots=1, repeats=16, seed=1)
    settings = r0.Settings(
        roots=protocol.roots,
        prefixes=(protocol.repeats,),
        seed=protocol.seed,
        bootstrap_repeats=100,
        max_q_mae=protocol.primary_max_q_mae,
    )
    report = run_r0(output, protocol)
    assert report.exact_q_mae == 0.1142578125
    assert report.exact_q_mae > protocol.primary_max_q_mae
    assert not report.gate_passed
    assert report.maximum_negative_control_effect == 0
    assert report.invalid_outcomes == report.zero_effect_confirmations == 0
    with pytest.raises(ArtifactIntegrityError, match="did not reproduce the gate"):
        r0.audit(output, settings)

    (output / "report.json").write_bytes(encode(report.model_copy(update={"gate_passed": True})))

    with pytest.raises(ArtifactIntegrityError, match="did not reproduce the gate"):
        r0.audit(output, settings)


@pytest.fixture
def r1_bundle(tmp_path: Path) -> tuple[Path, tuple[r1.Fixture, ...], dict[str, object]]:
    fixtures = tmp_path / "fixtures.json"
    fixtures.write_bytes(
        json_bytes(
            [
                {
                    "name": "equivalent",
                    "partition": "development",
                    "quantities": [1, 1],
                    "expected": 2,
                },
                {"name": "repair", "partition": "held_out", "quantities": [2, 4], "expected": 6},
            ]
        )
    )
    config = r1.Protocol(
        config_digest=digest(b"unit config"),
        protocol_digest=digest(b"unit protocol"),
        fixture_digest=digest(fixtures.read_bytes()),
        discovery_repeats=2,
        reference_repeats=3,
        seed=3127,
        bootstrap_repeats=100,
    )
    output = tmp_path / "r1"
    report = r1.run(output, fixtures, config)
    return output, r1.load_fixtures(fixtures), report


def test_r1_real_workspace_cuts_and_usage_are_auditable(r1_bundle) -> None:
    output, fixtures, report = r1_bundle
    assert (report["roots"], report["cut_count"], report["outcomes"]) == (2, 4, 80)
    assert report["held_out_early_minus_late_mean"] == 1.0
    assert report["held_out_early_minus_late_root_interval"] is None
    assert (
        report["ref_disagreements"] == report["invalid_outcomes"] == report["provider_calls"] == 0
    )
    assert r1.audit(output, fixtures) == report
    usage = output / "usage.jsonl"
    usage.write_bytes(usage.read_bytes().replace(b'"charged_actions":2', b'"charged_actions":1', 1))
    with pytest.raises(ArtifactIntegrityError, match="usage does not match"):
        r1.audit(output, fixtures)


def test_r1_audit_rejects_swapped_cut_labels(r1_bundle) -> None:
    output, fixtures, report = r1_bundle
    assert report["held_out_early_minus_late_mean"] == 1.0
    swapped = {"before_write": "before_submit", "before_submit": "before_write"}
    plan_path = output / "plan.json"
    plan = decode(r1.Plan, plan_path.read_bytes())
    rows = tuple(row.model_copy(update={"cut": swapped[row.cut]}) for row in plan.rows)
    plan_path.write_bytes(encode(plan.model_copy(update={"rows": rows})))

    outcomes_path = output / "outcomes.jsonl"
    outcomes = [
        decode(r1.WorkspaceOutcome, line) for line in outcomes_path.read_bytes().splitlines()
    ]
    outcomes_path.write_bytes(
        b"".join(
            encode(row.model_copy(update={"cut": swapped[row.cut]})) + b"\n" for row in outcomes
        )
    )

    with pytest.raises(ArtifactIntegrityError, match="R1 cut label differs from its checkpoint"):
        r1.audit(output, fixtures)


def test_r3_allocation_audit_rebuilds_policy_summaries(tmp_path: Path) -> None:
    output = tmp_path / "r3"
    report = run_r3(output, R3Protocol(roots=8, allocation_seeds=20, fresh_seeds=4))
    audited = audit_allocation(output, report.protocol_id, report.reference_id)
    assert audited["comparisons"] == [row.model_dump(mode="json") for row in report.report]

    first, *remaining = report.report
    assert first.discovery_attempts > 0
    stale = first.model_copy(update={"discovery_attempts": 0})
    report_path = output / "report.json"
    report_path.write_bytes(encode(report.model_copy(update={"report": (stale, *remaining)})))
    with pytest.raises(ArtifactIntegrityError, match="R3 policy summaries"):
        audit_allocation(output, report.protocol_id, report.reference_id)

    roots_path = output / "roots.jsonl"
    first_root, _, *remaining_roots = roots_path.read_bytes().splitlines(keepends=True)
    duplicate_roster = b"".join((first_root, first_root, *remaining_roots))
    roots_path.write_bytes(duplicate_roster)
    evidence = {**report.evidence, "roots.jsonl": digest(duplicate_roster)}
    report_path.write_bytes(encode(report.model_copy(update={"evidence": evidence})))
    with pytest.raises(ArtifactIntegrityError, match="registered root roster"):
        audit_allocation(output, report.protocol_id, report.reference_id)


def test_r6_workspace_stream_binds_slot_count_charge_and_percentiles(tmp_path: Path) -> None:
    source = tmp_path / "workers-1.jsonl"
    rows = [
        WorkspaceJob(
            attempt_id=f"att_{i:032x}",
            rollout_id=digest(f"rollout-{i}".encode()),
            result_digest=digest(f"result-{i}".encode()),
            charged_actions=2,
            claim_to_commit_ms=float(i + 1),
            status="completed",
        )
        for i in range(2)
    ]
    source.write_bytes(b"".join(encode(row) + b"\n" for row in rows))
    protocol = b'{"worker_counts":[1]}'
    (tmp_path / "protocol.json").write_bytes(protocol)
    report = {
        "worker_counts": [1],
        "protocol_digest": digest(protocol),
        "gate_passed": True,
        "trials": [
            {
                "workers": 1,
                "valid": 2,
                "invalid": 0,
                "attempts": 2,
                "failed": 0,
                "duplicate_commits": 0,
                "spent_actions": 4,
                "provider_calls": 0,
                "unresolved_actions": 0,
                "raw_jobs_digest": digest(source.read_bytes()),
                "claim_to_commit_ms": {"p50": 1.0, "p95": 1.0, "p99": 1.0},
                "gate_passed": True,
            }
        ],
    }
    (tmp_path / "report.json").write_bytes(json_bytes(report))
    assert audit_workspace(tmp_path, (1,), 2)["audited_raw_jobs"] == 2
    source.write_bytes(
        source.read_bytes().replace(b'"charged_actions":2', b'"charged_actions":7', 1)
    )
    with pytest.raises(ArtifactIntegrityError, match="stream digest changed"):
        audit_workspace(tmp_path, (1,), 2)
