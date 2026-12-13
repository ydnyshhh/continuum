"""Exact receipts for bounded allocation and the frozen cost pilot."""

import json

import pytest

from continuum.analysis.budget import (
    AllocationPlan,
    CostCandidate,
    PairReading,
    ScoreReading,
    allocate_cost,
)
from continuum.analysis.r3b import audit_r3b, pilot_protocol, run_r3b
from continuum.core.errors import ArtifactIntegrityError
from continuum.v2 import bytes_identity


def test_allocator_charges_invalid_pairs_and_reports_mixture_probability():
    candidates = tuple(
        CostCandidate(
            candidate_id=bytes_identity(f"candidate {i}".encode()),
            root_id=bytes_identity(b"one root"),
            family="fixture",
            pair_units=i + 2,
        )
        for i in range(2)
    )
    plan = AllocationPlan(seed=188, budget=16, minimum_pairs=1, exploration=0.25)

    def prioritize(candidate, history):
        return float(candidate.pair_units)

    def sample(candidate, selection):
        return PairReading(
            original=ScoreReading(status="invalid"),
            alternative=ScoreReading(status="scored", value=0.75),
        )

    first = allocate_cost(candidates, plan, priority=prioritize, sample=sample)
    assert first == allocate_cost(candidates[::-1], plan, priority=prioritize, sample=sample)
    assert first.scan_units == 2
    assert first.attempt_units == sum(event.selection.charge for event in first.observations)
    assert first.attempt_units + first.scan_units <= plan.budget
    assert all(event.reading.difference is None for event in first.observations)

    remaining = plan.budget - first.scan_units
    for ordinal, event in enumerate(first.observations):
        selection = event.selection
        assert selection.ordinal == ordinal
        assert selection.remaining_before == remaining
        assert selection.charge <= remaining
        remaining -= selection.charge
        assert selection.conditional_probability == pytest.approx(
            1.0
            if selection.stage == "mandatory-pilot"
            else (0.25 / selection.eligible + (0.75 / selection.best if selection.preferred else 0))
        )
    with pytest.raises(ValueError, match="cannot fund"):
        allocate_cost(
            candidates,
            AllocationPlan(seed=188, budget=6, minimum_pairs=1),
            priority=prioritize,
            sample=lambda *args: pytest.fail("must preflight"),
        )


def test_registered_cost_pilot_smoke_and_raw_replay(tmp_path):
    protocol = pilot_protocol()
    full = pilot_protocol("registered")
    assert len(full.budgets) == 4 and len(full.seeds) == 20
    assert set(protocol.seeds).isdisjoint(full.seeds)
    assert min(full.held_out_roots) >= 48
    assert set(protocol.held_out_roots).isdisjoint(full.held_out_roots)
    run = tmp_path / "pilot"
    result = run_r3b(run, protocol)
    assert result == audit_r3b(run)
    assert (result.cells, result.selected_cells, result.paid_provider_calls) == (20, 20, 0)
    assert len(result.cost_curve) == 10
    assert result.confirmation_units <= result.selected_cells * protocol.confirmation_reserve_units
    rows = [json.loads(line) for line in (run / "cells.jsonl").read_bytes().splitlines()]
    for row in rows:
        assert row["scan_units"] + row["discovery_pair_units"] <= row["discovery_budget"]
        assert row["confirmation_units"] in (32, 48, 64)
        assert row["confirmation_interval"][0] <= row["confirmation_interval"][1]
    discovery = run / "cells" / "0" / "discovery.jsonl"
    original = discovery.read_bytes()
    discovery.write_bytes(original[:-1])
    with pytest.raises(ArtifactIntegrityError, match="receipts differ"):
        audit_r3b(run)
