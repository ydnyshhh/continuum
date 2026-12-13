"""Frozen, provider-free feasibility pilot for adaptive replay cost curves."""

from collections import Counter, defaultdict
from collections.abc import Callable
from itertools import combinations
from math import fsum, log, sqrt
from pathlib import Path
from random import Random
from typing import Literal, Self

from pydantic import model_validator

from ..artifacts import MAX_ARTIFACT_BYTES, ArtifactStore, staged_output
from ..core.canonical import json_bytes
from ..core.errors import ArtifactIntegrityError
from ..v2 import MAX_RECORD_BYTES, DomainPayload, bytes_identity, decode_record, encode_record
from ..v2.records import Digest, V2Record
from .budget import (
    AllocationPlan,
    ChargedPair,
    CostCandidate,
    Feature,
    PairReading,
    Priority,
    ScoreReading,
    Selection,
    allocate_cost,
)

type Preset = Literal["smoke", "registered"]
type Method = Literal["uniform", "mutation", "boundary", "variance-cost", "confidence"]

_METHODS: tuple[Method, ...] = ("uniform", "mutation", "boundary", "variance-cost", "confidence")
_BUDGETS = (240, 480, 960, 1920)
_SMOKE = (_BUDGETS[:2], (701, 702), tuple(range(60, 64)))
_REGISTERED = (_BUDGETS, tuple(range(4100, 4120)), tuple(range(48, 60)))
_CONFIRMATION_PAIRS = 8
_MAX_CONFIRMATION_UNITS = _CONFIRMATION_PAIRS * 8
_ALPHA = 0.05
_TARGET_RMSE = 0.15
_TARGET_COVERAGE = 0.90


class PilotProtocol(V2Record):
    """Frozen settings for the local feasibility run and the preregistered grid."""

    record_kind: Literal["adaptive-cost-pilot-protocol"] = "adaptive-cost-pilot-protocol"
    preset: Preset
    budgets: tuple[int, ...]
    seeds: tuple[int, ...]
    held_out_roots: tuple[int, ...]
    methods: tuple[Method, ...] = _METHODS
    fixture: Literal["held-out-paired-bernoulli-v1"] = "held-out-paired-bernoulli-v1"
    confirmation_pairs: Literal[8] = _CONFIRMATION_PAIRS
    confirmation_reserve_units: Literal[64] = _MAX_CONFIRMATION_UNITS
    target_rmse: float = _TARGET_RMSE
    target_coverage: float = _TARGET_COVERAGE

    @model_validator(mode="after")
    def frozen_grid(self) -> Self:
        prescribed = _SMOKE if self.preset == "smoke" else _REGISTERED
        if (
            (self.budgets, self.seeds, self.held_out_roots) != prescribed
            or self.methods != _METHODS
            or self.target_rmse != _TARGET_RMSE
            or self.target_coverage != _TARGET_COVERAGE
        ):
            raise ValueError("pilot configuration differs from the frozen grid")
        return self


def pilot_protocol(preset: Preset = "smoke") -> PilotProtocol:
    budgets, seeds, roots = _SMOKE if preset == "smoke" else _REGISTERED
    return PilotProtocol(preset=preset, budgets=budgets, seeds=seeds, held_out_roots=roots)


class _Reference(DomainPayload):
    candidate: CostCandidate
    original_tenths: int
    alternative_tenths: int

    @property
    def effect(self) -> float:
        return (self.alternative_tenths - self.original_tenths) / 10


def _fixture(protocol: PilotProtocol) -> tuple[_Reference, ...]:
    references: list[_Reference] = []
    for root in protocol.held_out_roots:
        root_id = bytes_identity(json_bytes(("adaptive-pilot-held-out-root-v1", root)))
        original = 2 + root % 4
        effect = (0, 3, -1, 1, 2, 0)[root % 6]
        references.append(
            _Reference(
                candidate=CostCandidate(
                    candidate_id=bytes_identity(json_bytes((root_id, "registered-alternative"))),
                    root_id=root_id,
                    family=("delayed", "sparse", "interacting")[root % 3],
                    pair_units=(4, 6, 8)[root % 3],
                    features=(
                        Feature(name="boundary", value=float((root * 7) % 5 == 0)),
                        Feature(name="mutation", value=float((root * 5 + 9) % 7)),
                    ),
                ),
                original_tenths=original,
                alternative_tenths=original + effect,
            )
        )
    return tuple(references)


def _selector(method: Method) -> Priority:
    def priority(candidate: CostCandidate, history: tuple[PairReading, ...]) -> float:
        if method == "uniform":
            return 0.0
        count = len(history) + 1
        if method in ("mutation", "boundary"):
            feature = next(item.value for item in candidate.features if item.name == method)
            return (1 + feature) / count
        effects = tuple(value for item in history if (value := item.difference) is not None)
        mean = fsum(effects) / len(effects) if effects else 0.0
        if method == "confidence":
            # A bounded sequential priority heuristic, not a confidence sequence.
            return (mean + sqrt(2 * log(2 + count) / count)) / sqrt(candidate.pair_units)
        variance = (fsum((score - mean) ** 2 for score in effects) + 0.5) / (len(effects) + 2)
        return variance / (count * (count + 1) * candidate.pair_units)

    return priority


type Phase = Literal["discovery", "confirmation"]


def _sampler(
    references: dict[str, _Reference], seed: int, phase: Phase
) -> Callable[[CostCandidate, Selection], PairReading]:
    def sample(candidate: CostCandidate, selection: Selection) -> PairReading:
        reference = references[candidate.candidate_id]
        payload = json_bytes(
            ("adaptive-cost-samples-v1", phase, seed, candidate.candidate_id, selection.repeat)
        )
        stream = Random(int(bytes_identity(payload)[7:], 16))
        paired = stream.randrange(10)
        bad = stream.randrange(20)
        return PairReading(
            original=(
                ScoreReading(status="invalid")
                if bad == 0
                else ScoreReading(status="scored", value=float(paired < reference.original_tenths))
            ),
            alternative=(
                ScoreReading(status="missing")
                if bad == 1
                else ScoreReading(
                    status="scored", value=float(paired < reference.alternative_tenths)
                )
            ),
        )

    return sample


class _Cell(V2Record):
    record_kind: Literal["adaptive-cost-pilot-cell"] = "adaptive-cost-pilot-cell"
    method: Method
    seed: int
    discovery_budget: int
    scan_units: int
    discovery_pair_units: int
    confirmation_units: int
    paid_provider_calls: Literal[0] = 0
    discovery_complete_pairs: int
    discovery_invalid_arms: int
    discovery_missing_arms: int
    covered_roots: int
    covered_families: int
    covered_rmse: float | None
    ranking_agreement: float | None
    rare_state_recall: float | None
    selected: Digest | None
    confirmation_complete_pairs: int
    confirmation_interval: tuple[float, float] | None
    confirmation_contains_exact_effect: bool | None
    discovery_digest: Digest
    confirmation_digest: Digest


class CurvePoint(DomainPayload):
    method: Method
    discovery_budget: int
    allocation_seeds: int
    mean_total_units: float
    mean_covered_rmse: float | None
    confirmation_intervals: int
    empirical_confirmation_coverage: float | None
    met_cost_target: bool


class CostTarget(DomainPayload):
    method: Method
    discovery_budget: int | None
    mean_total_units: float | None


class PilotReport(V2Record):
    record_kind: Literal["adaptive-cost-pilot-report"] = "adaptive-cost-pilot-report"
    protocol: PilotProtocol
    cells: int
    selected_cells: int
    confirmation_intervals_covering_exact_effect: int
    discovery_units: int
    confirmation_units: int
    paid_provider_calls: Literal[0] = 0
    reference_digest: Digest
    cells_digest: Digest
    cost_curve: tuple[CurvePoint, ...]
    cost_to_target: tuple[CostTarget, ...]
    inference_scope: Literal["selected-fixture-states"] = "selected-fixture-states"


def _pair_stream(items: tuple[ChargedPair, ...]) -> bytes:
    return b"".join(encode_record(item) + b"\n" for item in items)


def _rank(estimates: dict[str, float], references: dict[str, _Reference]) -> float | None:
    credits: list[float] = []
    for left, right in combinations(sorted(estimates), 2):
        truth = references[left].effect - references[right].effect
        difference = estimates[left] - estimates[right]
        if truth != 0:
            credits.append(0.5 if difference == 0 else float((truth > 0) == (difference > 0)))
    return fsum(credits) / len(credits) if credits else None


def _confirmation_interval(values: list[float]) -> tuple[float, float]:
    # Hoeffding for independent bounded differences, widened over all missing pairs.
    n = _CONFIRMATION_PAIRS
    center = fsum(values) / n
    attrition = (n - len(values)) / n
    radius = sqrt(2 * log(2 / _ALPHA) / n)
    return max(-1, center - attrition - radius), min(1, center + attrition + radius)


def _cell(
    method: Method,
    seed: int,
    budget: int,
    candidates: tuple[CostCandidate, ...],
    references: dict[str, _Reference],
) -> tuple[_Cell, bytes, bytes]:
    discovery = allocate_cost(
        candidates,
        AllocationPlan(seed=seed, budget=budget),
        priority=_selector(method),
        sample=_sampler(references, seed, "discovery"),
    )
    outcomes: dict[str, list[float]] = defaultdict(list)
    states: Counter[str] = Counter()
    for event in discovery.observations:
        states.update((event.reading.original.status, event.reading.alternative.status))
        if (value := event.reading.difference) is not None:
            outcomes[event.selection.candidate_id].append(value)
    estimates = {key: fsum(values) / len(values) for key, values in outcomes.items()}
    selected = min(estimates, key=lambda key: (-estimates[key], key)) if estimates else None
    confirmation_units = 0
    confirmed: tuple[ChargedPair, ...] = ()
    if selected is not None:
        confirmation = allocate_cost(
            (references[selected].candidate,),
            AllocationPlan(
                seed=seed,
                budget=_MAX_CONFIRMATION_UNITS,
                scan_units_per_candidate=0,
                minimum_pairs=_CONFIRMATION_PAIRS,
                maximum_pairs=_CONFIRMATION_PAIRS,
            ),
            priority=_selector("uniform"),
            sample=_sampler(references, seed, "confirmation"),
        )
        confirmation_units = confirmation.attempt_units
        confirmed = confirmation.observations

    valid_confirmation = [
        value for event in confirmed if (value := event.reading.difference) is not None
    ]
    interval = _confirmation_interval(valid_confirmation) if selected is not None else None
    rare = tuple(key for key, reference in references.items() if reference.effect >= 0.3)
    discover_bytes = _pair_stream(discovery.observations)
    confirm_bytes = _pair_stream(confirmed)
    return (
        _Cell(
            method=method,
            seed=seed,
            discovery_budget=budget,
            scan_units=discovery.scan_units,
            discovery_pair_units=discovery.attempt_units,
            confirmation_units=confirmation_units,
            discovery_complete_pairs=sum(map(len, outcomes.values())),
            discovery_invalid_arms=states["invalid"],
            discovery_missing_arms=states["missing"],
            covered_roots=len({references[key].candidate.root_id for key in estimates}),
            covered_families=len({references[key].candidate.family for key in estimates}),
            covered_rmse=(
                sqrt(
                    fsum(
                        (result - references[key].effect) ** 2 for key, result in estimates.items()
                    )
                    / len(estimates)
                )
                if estimates
                else None
            ),
            ranking_agreement=_rank(estimates, references),
            rare_state_recall=(
                sum(estimates.get(key, -1.0) >= 0.2 for key in rare) / len(rare) if rare else None
            ),
            selected=selected,
            confirmation_complete_pairs=len(valid_confirmation),
            confirmation_interval=interval,
            confirmation_contains_exact_effect=(
                interval[0] <= references[selected].effect <= interval[1]
                if selected is not None and interval is not None
                else None
            ),
            discovery_digest=bytes_identity(discover_bytes),
            confirmation_digest=bytes_identity(confirm_bytes),
        ),
        discover_bytes,
        confirm_bytes,
    )


def _curves(
    cells: list[_Cell], protocol: PilotProtocol
) -> tuple[tuple[CurvePoint, ...], tuple[CostTarget, ...]]:
    groups: dict[tuple[Method, int], list[_Cell]] = defaultdict(list)
    for cell in cells:
        groups[cell.method, cell.discovery_budget].append(cell)
    points: list[CurvePoint] = []
    targets: list[CostTarget] = []
    for method in protocol.methods:
        first_met: CurvePoint | None = None
        for budget in protocol.budgets:
            group = groups[method, budget]
            rmse = [r.covered_rmse for r in group if r.covered_rmse is not None]
            coverage = [
                r.confirmation_contains_exact_effect
                for r in group
                if r.confirmation_contains_exact_effect is not None
            ]
            mean_rmse = fsum(rmse) / len(rmse) if rmse else None
            empirical = sum(coverage) / len(coverage) if coverage else None
            # The preregistered target is descriptive on this selected-fixture grid.
            met = (
                len(rmse) == len(coverage) == len(group)
                and mean_rmse is not None
                and mean_rmse <= protocol.target_rmse
                and empirical is not None
                and empirical >= protocol.target_coverage
            )
            point = CurvePoint(
                method=method,
                discovery_budget=budget,
                allocation_seeds=len(group),
                mean_total_units=fsum(
                    item.scan_units + item.discovery_pair_units + item.confirmation_units
                    for item in group
                )
                / len(group),
                mean_covered_rmse=mean_rmse,
                confirmation_intervals=len(coverage),
                empirical_confirmation_coverage=empirical,
                met_cost_target=met,
            )
            points.append(point)
            if met and first_met is None:
                first_met = point
        targets.append(
            CostTarget(
                method=method,
                discovery_budget=first_met.discovery_budget if first_met is not None else None,
                mean_total_units=first_met.mean_total_units if first_met is not None else None,
            )
        )
    return tuple(points), tuple(targets)


def _assemble(
    protocol: PilotProtocol, retain: Callable[[bytes, tuple[str, ...]], None]
) -> PilotReport:
    references = _fixture(protocol)
    truth = {row.candidate.candidate_id: row for row in references}
    candidates = tuple(row.candidate for row in references)
    reference_data = json_bytes([row.model_dump(mode="json") for row in references])
    retain(reference_data, ("references.json",))
    cells: list[_Cell] = []
    for budget in protocol.budgets:
        for seed in protocol.seeds:
            for method in protocol.methods:
                row, discovery, confirmation = _cell(method, seed, budget, candidates, truth)
                path = ("cells", str(len(cells)))
                retain(discovery, (*path, "discovery.jsonl"))
                retain(confirmation, (*path, "confirmation.jsonl"))
                cells.append(row)
    table = b"".join(encode_record(cell) + b"\n" for cell in cells)
    retain(table, ("cells.jsonl",))
    curve, targets = _curves(cells, protocol)
    return PilotReport(
        protocol=protocol,
        cells=len(cells),
        selected_cells=sum(cell.selected is not None for cell in cells),
        confirmation_intervals_covering_exact_effect=sum(
            cell.confirmation_contains_exact_effect is True for cell in cells
        ),
        discovery_units=sum(cell.scan_units + cell.discovery_pair_units for cell in cells),
        confirmation_units=sum(cell.confirmation_units for cell in cells),
        reference_digest=bytes_identity(reference_data),
        cells_digest=bytes_identity(table),
        cost_curve=curve,
        cost_to_target=targets,
    )


def run_r3b(output: Path, protocol: PilotProtocol) -> PilotReport:
    """Publish a bounded deterministic synthetic pilot, then verify replayed receipts."""
    protocol = PilotProtocol.model_validate(protocol)
    with staged_output(output) as stage:
        store = ArtifactStore(stage)

        def retain(data: bytes, path: tuple[str, ...]) -> None:
            store.write_named(*path, data=data)

        result = _assemble(protocol, retain)
        store.write_named("report.json", data=encode_record(result))
        audit_r3b(stage)
    return result


def audit_r3b(output: Path) -> PilotReport:
    """Reopen and deterministically replay the saved synthetic receipts."""
    store = ArtifactStore(output)
    published = decode_record(PilotReport, store.read_named("report.json", limit=MAX_RECORD_BYTES))

    def compare(data: bytes, path: tuple[str, ...]) -> None:
        if len(data) > MAX_ARTIFACT_BYTES or store.read_named(*path, limit=len(data)) != data:
            raise ArtifactIntegrityError("adaptive cost pilot receipts differ from frozen replay")

    verified = _assemble(published.protocol, compare)
    if verified != published:
        raise ArtifactIntegrityError("adaptive cost pilot report differs from frozen replay")
    return verified
