"""A bounded offline allocator with explicit, replayable selection receipts."""

from collections.abc import Callable
from dataclasses import dataclass
from math import isfinite
from random import Random
from typing import Annotated, Literal, Self

from pydantic import Field, model_validator

from ..v2 import DomainPayload
from ..v2.records import Digest, Name, V2Record

type Charge = Annotated[int, Field(ge=0, le=250_000)]
type Repeats = Annotated[int, Field(ge=0, le=128)]


class Feature(DomainPayload):
    name: Name
    value: float


class CostCandidate(DomainPayload):
    """The declared observation-free view available to a discovery selector."""

    candidate_id: Digest
    root_id: Digest
    family: Name
    pair_units: Annotated[int, Field(ge=1, le=1000)]
    features: Annotated[tuple[Feature, ...], Field(max_length=16)] = ()

    @model_validator(mode="after")
    def unique_features(self) -> Self:
        names = tuple(feature.name for feature in self.features)
        if names != tuple(sorted(set(names))):
            raise ValueError("allocate with features in unique canonical order")
        return self


class ScoreReading(DomainPayload):
    status: Literal["scored", "invalid", "missing"]
    value: float | None = None

    @model_validator(mode="after")
    def consistent(self) -> Self:
        if (self.status == "scored") != (self.value is not None):
            raise ValueError("only a scored observation can carry a value")
        return self


class PairReading(DomainPayload):
    original: ScoreReading
    alternative: ScoreReading

    @property
    def difference(self) -> float | None:
        original = self.original.value
        alternative = self.alternative.value
        return alternative - original if alternative is not None and original is not None else None


class AllocationPlan(V2Record):
    record_kind: Literal["cost-allocation-plan"] = "cost-allocation-plan"
    seed: Annotated[int, Field(ge=0, le=(2**63 - 1))]
    budget: Annotated[int, Field(ge=1, le=250_000)]
    scan_units_per_candidate: Annotated[int, Field(ge=0, le=1000)] = 1
    minimum_pairs: Repeats = 2
    maximum_pairs: Annotated[int, Field(ge=1, le=128)] = 64
    exploration: Annotated[float, Field(gt=0, le=1)] = 0.1
    lower: float = 0.0
    upper: float = 1.0

    @model_validator(mode="after")
    def common_bounds(self) -> Self:
        if (
            self.minimum_pairs > self.maximum_pairs
            or self.upper <= self.lower
            or not isfinite(self.upper - self.lower)
        ):
            raise ValueError("invalid pair bounds or reward interval")
        return self


class Selection(V2Record):
    """The charge and conditional probability before a requested pair is sampled."""

    record_kind: Literal["cost-allocation-selection"] = "cost-allocation-selection"
    ordinal: Annotated[int, Field(ge=0, lt=8192)]
    candidate_id: Digest
    repeat: Repeats
    stage: Literal["mandatory-pilot", "adaptive"]
    charge: Annotated[int, Field(ge=1, le=1000)]
    remaining_before: Charge
    eligible: Annotated[int, Field(ge=1, le=64)]
    best: Annotated[int, Field(ge=1, le=64)]
    preferred: bool
    conditional_probability: Annotated[float, Field(gt=0, le=1)]


class ChargedPair(V2Record):
    record_kind: Literal["cost-allocation-observation"] = "cost-allocation-observation"
    selection: Selection
    reading: PairReading


@dataclass(frozen=True, slots=True)
class CostAllocation:
    scan_units: int
    attempt_units: int
    observations: tuple[ChargedPair, ...]


type Priority = Callable[[CostCandidate, tuple[PairReading, ...]], float]
type PairSampler = Callable[[CostCandidate, Selection], PairReading]


def allocate_cost(
    candidates: tuple[CostCandidate, ...],
    plan: AllocationPlan,
    *,
    priority: Priority,
    sample: PairSampler,
) -> CostAllocation:
    """Charge every selected pair, including invalid attempts and missing readings.

    The trusted callbacks run synchronously. An exception aborts the offline
    operation. This function does not admit or recover external execution.
    """
    plan = AllocationPlan.model_validate(plan)
    if not 1 <= len(candidates) <= 64:
        raise ValueError("allocation requires one to 64 declared candidates")
    ordered = tuple(
        sorted(
            (CostCandidate.model_validate(candidate) for candidate in candidates),
            key=lambda candidate: candidate.candidate_id,
        )
    )
    histories: dict[str, list[PairReading]] = {candidate.candidate_id: [] for candidate in ordered}
    if len(histories) != len(ordered):
        raise ValueError("allocation candidate identities must be unique")
    scan_cost = plan.scan_units_per_candidate * len(ordered)
    if scan_cost + plan.minimum_pairs * sum(c.pair_units for c in ordered) > plan.budget:
        raise ValueError("budget cannot fund all declared scan and pilot charges")

    random = Random(plan.seed)
    events: list[ChargedPair] = []
    spent = 0

    def observe(
        candidate: CostCandidate,
        stage: Literal["mandatory-pilot", "adaptive"],
        eligible: int,
        best: int,
        preferred: bool,
        probability: float,
    ) -> None:
        nonlocal spent
        history = histories[candidate.candidate_id]
        selection = Selection(
            ordinal=len(events),
            candidate_id=candidate.candidate_id,
            repeat=len(history),
            stage=stage,
            charge=candidate.pair_units,
            remaining_before=plan.budget - scan_cost - spent,
            eligible=eligible,
            best=best,
            preferred=preferred,
            conditional_probability=probability,
        )
        spent += selection.charge
        reading = PairReading.model_validate(sample(candidate, selection))
        for arm in (reading.original, reading.alternative):
            if arm.value is not None and not plan.lower <= arm.value <= plan.upper:
                raise ValueError("allocated outcome is outside its declared reward bounds")
        events.append(ChargedPair(selection=selection, reading=reading))
        history.append(reading)

    for candidate in ordered:
        for _ in range(plan.minimum_pairs):
            observe(candidate, "mandatory-pilot", 1, 1, True, 1.0)

    while True:
        eligible = tuple(
            candidate
            for candidate in ordered
            if candidate.pair_units <= plan.budget - scan_cost - spent
            and len(histories[candidate.candidate_id]) < plan.maximum_pairs
        )
        if not eligible:
            break
        priorities = tuple(
            priority(candidate, tuple(histories[candidate.candidate_id])) for candidate in eligible
        )
        if not all(isfinite(score) for score in priorities):
            raise ValueError("allocator requires finite priority values")
        maximum = max(priorities)
        best = tuple(
            candidate
            for candidate, value in zip(eligible, priorities, strict=True)
            if value == maximum
        )
        selected = random.choice(eligible if random.random() < plan.exploration else best)
        preferred = selected in best
        probability = plan.exploration / len(eligible)
        if preferred:
            probability += (1 - plan.exploration) / len(best)
        observe(selected, "adaptive", len(eligible), len(best), preferred, probability)
    return CostAllocation(scan_cost, spent, tuple(events))
