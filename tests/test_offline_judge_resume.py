"""Conformance for a synthetic, native-runtime judge continuation."""

from pathlib import Path
from shutil import copytree

import pytest

from continuum.core.canonical import digest, encode
from continuum.core.errors import ArtifactIntegrityError
from continuum.execution import BranchSpec, Deadline, Intervention, LocalStore, Outcome
from continuum.research import judge_resume_fixture as fixture
from continuum.research.judge_resume import (
    Estimate,
    FixtureJudgeTransport,
    JudgePacket,
    JudgeSlot,
    PublicDiscovery,
    RetainedPrefix,
    Vote,
    classify_ballot,
    judge_packet,
)


@pytest.fixture(scope="module")
def retained(tmp_path_factory):
    root = tmp_path_factory.mktemp("retained-public-judge") / "fixture"
    return root, fixture.prepare_fixture(root)


def _files(root: Path) -> dict[Path, str]:
    return {
        path.relative_to(root): digest(path.read_bytes())
        for path in root.rglob("*")
        if path.is_file()
    }


@pytest.mark.parametrize(
    ("scenario", "disposition"),
    [("billing-only", "missing"), ("invalid", "invalid"), ("recovered", "valid")],
)
def test_resume_keeps_original_prefix_and_applies_frozen_dependencies(
    tmp_path, retained, scenario, disposition
):
    root, expected = retained
    before = _files(root)
    prefix = RetainedPrefix.model_validate_json((root / "prefix.json").read_bytes())
    report = fixture.rehearse_fixture(
        root, tmp_path / "working", tmp_path / "result", expected_prefix=expected, scenario=scenario
    )
    assert _files(root) == before
    assert (tmp_path / "result" / "result.json").read_bytes() == encode(report)
    assert report.mode == "synthetic-offline" and not report.paid_dispatch_authorized
    assert report.reconciliation_status == "final-charge" and report.reconciled_microusd == 118
    assert len(report.discovery) == len(report.reference) == 6
    assert {row.reference for row in report.discovery}.isdisjoint(
        row.reference for row in report.reference
    )
    assert len(report.ballots) == 28
    by_slot = {row.slot.key: row for row in report.ballots}
    original = by_slot[prefix.prior[0].slot.key]
    assert original.origin == "archive" and original.wire_digest == prefix.prior[0].wire_digest
    held = by_slot[prefix.held.slot]
    assert held.origin == "reconciliation" and held.disposition == disposition
    assert held.wire_digest == prefix.held.wire_digest
    assert {prefix.held.slot, original.slot.key}.isdisjoint(report.injected_slots)
    dependent = {
        row.slot.key
        for row in report.ballots
        if row.slot.actor == held.slot.actor and row.slot.number in (3, 6, 7)
    }
    if disposition == "valid":
        assert dependent <= set(report.injected_slots)
        assert len(report.injected_slots) == 26
    else:
        assert dependent.isdisjoint(report.injected_slots)
        assert len(report.injected_slots) == 20
        for key in dependent:
            assert by_slot[key].disposition == "dependency-missing"
            assert by_slot[key].requires == (prefix.held.slot,)
    assert all(
        row.origin == "injected" and row.disposition == "valid"
        for row in report.ballots
        if row.slot.actor != held.slot.actor
    )
    source = next(source for source in prefix.plan.sources if source.actor == held.slot.actor)
    direct, _ = judge_packet(prefix.plan, source, held.slot, by_slot)
    skeptic, _ = judge_packet(
        prefix.plan, source, held.slot.model_copy(update={"number": 2}), by_slot
    )
    assert direct is not None and skeptic is not None
    assert skeptic.options == direct.options[::-1] and not skeptic.prior
    if disposition == "valid":
        early, _ = judge_packet(
            prefix.plan, source, held.slot.model_copy(update={"number": 3}), by_slot
        )
        later, _ = judge_packet(
            prefix.plan,
            source,
            held.slot.model_copy(update={"number": 7}),
            by_slot,
            (PublicDiscovery(arm="original", actions=3, evidence="discovery-original"),),
        )
        assert early is not None and later is not None
        assert early == later.model_copy(update={"discovery": None})
        assert len(later.prior) == 4 and later.discovery is not None


def test_hold_fails_before_any_replayed_successor(tmp_path, retained, monkeypatch):
    root, expected = retained

    def forbidden(*_args, **_kwargs):
        pytest.fail("an unresolved hold reached a successor callback")

    monkeypatch.setattr(FixtureJudgeTransport, "reply", forbidden)
    monkeypatch.setattr(fixture, "_phase", forbidden)
    with pytest.raises(ArtifactIntegrityError, match="verified-disposition"):
        fixture.rehearse_fixture(
            root,
            tmp_path / "working",
            tmp_path / "result",
            expected_prefix=expected,
            scenario="held",
        )
    assert not (tmp_path / "result").exists()


def test_forged_archived_wire_fails_before_any_successor(tmp_path, retained, monkeypatch):
    original, _ = retained
    root = tmp_path / "retained-copy"
    copytree(original, root)
    prefix_path = root / "prefix.json"
    prefix = RetainedPrefix.model_validate_json(prefix_path.read_bytes())
    wrong_ballot = prefix.prior[0].model_copy(update={"wire_digest": digest(b"forged wire")})
    changed = encode(prefix.model_copy(update={"prior": (wrong_ballot,)}))
    prefix_path.write_bytes(changed)

    def forbidden(*_args, **_kwargs):
        pytest.fail("an invalid archived packet reached a successor")

    monkeypatch.setattr(FixtureJudgeTransport, "reply", forbidden)
    with pytest.raises(ArtifactIntegrityError, match="rebuilt wire"):
        fixture.rehearse_fixture(
            root,
            tmp_path / "working",
            tmp_path / "result",
            expected_prefix=digest(changed),
            scenario="billing-only",
        )
    assert not (tmp_path / "result").exists()


@pytest.mark.parametrize(
    "violation", ["early-reference", "cross-experiment-id", "swap-seal", "duplicate-outcome"]
)
def test_rejects_native_phase_evidence_outside_the_frozen_order(
    tmp_path, retained, monkeypatch, violation
):
    root, expected = retained
    execute = fixture._phase

    def adversarial(workspace, phase, plan):
        rows = execute(workspace, phase, plan)
        if phase == "discovery" and violation == "early-reference":
            pretend_seal = workspace / "reference-seal.json"
            pretend_seal.write_bytes(b"out of order")
            execute(workspace, "reference", plan)
            pretend_seal.unlink()
        if phase == "discovery" and violation == "cross-experiment-id":
            left, right = plan.sources
            store = LocalStore(workspace / "runtime")
            other = next(row for row in rows if row.actor == right.actor)
            other_attempt = store.get(Outcome, other.reference).lineage.attempt_id
            experiment = fixture._experiment(
                store, fixture._profiles()[left.actor], left.experiment
            )
            unplanned = BranchSpec(
                experiment_id=left.experiment,
                parent_cut=left.cut,
                intervention=Intervention(kind="original", visibility="audit_only"),
                policy=experiment.policy_spec.identity,
                evaluator=experiment.evaluator_descriptor.identity,
                replicate=1000,
                action_limit=plan.horizon,
            )
            with experiment.fork_plan(
                store.put(unplanned),
                attempt_id=other_attempt,
                control=fixture.Control(Deadline.after(30)),
            ) as branch:
                branch.rollout()
        if phase == "reference" and violation == "swap-seal":
            (workspace / "trace-seal.json").write_bytes(b"tampered trace")
        if phase == "reference" and violation == "duplicate-outcome":
            return (rows[0], *rows[1:-1], rows[0])
        return rows

    monkeypatch.setattr(fixture, "_phase", adversarial)
    with pytest.raises(
        ArtifactIntegrityError, match="unplanned branch lineage|frozen seal|arm roster"
    ):
        fixture.rehearse_fixture(
            root,
            tmp_path / "working",
            tmp_path / "result",
            expected_prefix=expected,
            scenario="recovered",
        )
    assert not (tmp_path / "result").exists()


def test_recovered_vote_binds_complete_menu_consistent_control_and_threshold():
    packet = JudgePacket(
        options=("option-a", "option-b"), priority=("option-b", "option-a"), prior=()
    )
    slot = JudgeSlot(actor="fixture-a", number=1, judge="fixture-b")
    left = Estimate(candidate="option-a", base=500, alternative=550, evidence=("source-trace",))
    right = Estimate(candidate="option-b", base=500, alternative=550, evidence=("source-trace",))
    valid = Vote(pick="option-b", values=(left, right))
    assert classify_ballot(slot, packet, encode(valid), origin="reconciliation").vote == valid
    flawed = (
        Vote(pick="keep", values=(left, right)),
        Vote(pick="option-a", values=(left,)),
        Vote(pick="option-b", values=(left, right.model_copy(update={"base": 200}))),
        Vote(pick="option-b", values=(left, right.model_copy(update={"candidate": "foreign"}))),
    )
    assert all(
        classify_ballot(slot, packet, encode(vote), origin="reconciliation").disposition
        == "invalid"
        for vote in flawed
    )
