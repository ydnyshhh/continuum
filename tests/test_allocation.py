from collections import Counter, defaultdict
from hashlib import file_digest

import pytest

from continuum.analysis.allocation import (
    POLICIES,
    AllocationDecision,
    Candidate,
    PairObservation,
    allocate,
)
from continuum.analysis.models import FixedDesign
from continuum.analysis.r3 import R3Protocol, TrialCost, TrialPair, run_r3
from continuum.core.canonical import decode, digest, encode, identity


def _candidate(name, unit_cost):
    return Candidate(
        state_id=digest(name.encode()),
        root_id=digest(b"root"),
        mutation=30,
        boundary="first_mutation",
        alternative_proposal_probability=0.25,
        pair_cost=unit_cost,
    )


@pytest.mark.parametrize("policy", POLICIES)
def test_allocator_respects_candidate_and_invalid_attempt_charges(policy):
    decisions: list[AllocationDecision] = []

    def sample(candidate, decision):
        assert decision.state_id == candidate.state_id
        decisions.append(decision)
        return PairObservation(original=None, alternative=1)

    candidates = (_candidate("cheap", 2), _candidate("expensive", 8))
    result = allocate(candidates, policy=policy, budget=40, seed=82, sample=sample)
    assert result.candidate_cost == 2
    assert result.rollout_cost == sum(row.cost for row in decisions) == 38
    assert len(decisions) == sum(len(pairs) for pairs in result.observations.values())
    assert all(
        decision.conditional_probability == 1 / decision.tied_choices for decision in decisions
    )
    assert [row.reason for row in decisions[:4]] == ["mandatory_pilot"] * 4
    assert all(row.reason == policy for row in decisions[4:])
    assert all(pair.difference is None for pairs in result.observations.values() for pair in pairs)
    for candidate in candidates:
        repeats = [row.repeat for row in decisions if row.state_id == candidate.state_id]
        assert repeats == list(range(len(repeats)))


def test_insufficient_budget_has_no_allocations():
    candidates = (_candidate("required", 8),)
    with pytest.raises(ValueError, match="mandatory"):
        allocate(candidates, policy="uniform", budget=16, seed=9, sample=lambda *_: pytest.fail())
    with pytest.raises(ValueError, match="unique"):
        allocate(
            candidates * 2, policy="uniform", budget=50, seed=9, sample=lambda *_: pytest.fail()
        )
    opaque = (candidates[0].model_copy(update={"alternative_proposal_probability": None}),)
    with pytest.raises(ValueError, match="exposed"):
        allocate(opaque, policy="uncertainty", budget=50, seed=9, sample=lambda *_: pytest.fail())


def test_uniform_probability_covers_all_affordable_candidates_even_after_unequal_counts():
    candidates = tuple(_candidate(name, 2) for name in ("one", "two", "three"))
    decisions = []

    def sample(_candidate, decision):
        decisions.append(decision)
        return PairObservation(original=0, alternative=1)

    allocate(candidates, policy="uniform", budget=39, seed=82, sample=sample)
    extra = decisions[6:]
    assert all(row.tied_choices == 3 and row.conditional_probability == 1 / 3 for row in extra)
    assert any(row.repeat >= 4 for row in extra)


def test_r3_keeps_reference_fixed_and_separates_discovery_confirmation_and_fresh(tmp_path):
    protocol = R3Protocol(roots=2, allocation_seeds=2, fresh_seeds=1)
    first = tmp_path / "first"
    result = run_r3(first, protocol)
    assert not result.complete_protocol
    assert result.provider_calls == 0
    assert (result.roots, result.states, result.rare_states) == (2, 8, 2)
    assert len(result.report) == len(POLICIES) * 2
    for name, expected in result.evidence.items():
        with (first / name).open("rb") as file:
            assert "sha256:" + file_digest(file, "sha256").hexdigest() == expected
    plans = [
        decode(FixedDesign, line) for line in (first / "designs.jsonl").read_bytes().splitlines()
    ]
    bank = {identity(plan): plan for plan in plans}
    holdout_streams = {plan.sample_namespace for plan in plans if plan.cohort == "confirmation"}
    discovery_streams = {plan.sample_namespace for plan in plans if plan.cohort == "discovery"}
    assert holdout_streams and discovery_streams and not holdout_streams & discovery_streams
    n = Counter()
    bad = Counter()
    charges = Counter()
    phases_by_rollout = defaultdict(set)
    holding = Counter()
    with (first / "pairs.jsonl").open("rb") as stream:
        for line in stream:
            row = decode(TrialPair, line.removesuffix(b"\n"))
            plan = bank[row.design_id]
            key = (row.phase, row.policy, row.seed, plan.cohort)
            n[key] += 2
            bad[key] += (row.original.reward is None) + (row.alternative.reward is None)
            charges[key] += row.decision.cost
            if plan.cohort == "confirmation":
                assert row.decision.reason == "fixed_confirmation"
                assert plan.selection_id is not None
                holding[(key, row.decision.state_id)] += 1
            else:
                assert row.decision.reason in ("mandatory_pilot", row.policy)
            for arm in (row.original, row.alternative):
                assert arm.design_id == row.design_id
                assert arm.repeat == row.decision.repeat
                phases_by_rollout[arm.rollout_id].add((row.phase, plan.cohort))
    assert set(holding.values()) == {16}
    assert all(len(phases) == 1 for phases in phases_by_rollout.values())
    for line in (first / "costs.jsonl").read_bytes().splitlines():
        cost = decode(TrialCost, line)
        key = cost.phase, cost.policy, cost.seed
        assert charges[(*key, "discovery")] + cost.candidate_units == cost.discovery_budget
        assert charges[(*key, "confirmation")] <= cost.confirmation_budget
        assert cost.discovery_attempts == n[(*key, "discovery")]
        assert cost.discovery_invalid == bad[(*key, "discovery")]
        assert cost.confirmation_attempts == n[(*key, "confirmation")]
        assert cost.confirmation_invalid == bad[(*key, "confirmation")]
    assert any(bad.values())
    rerun = run_r3(tmp_path / "repeat", protocol)
    assert encode(result) == encode(rerun)
    varied = run_r3(tmp_path / "varied", R3Protocol(roots=2, allocation_seeds=3, fresh_seeds=1))
    assert result.reference_id == varied.reference_id
    assert result.protocol_id != varied.protocol_id
