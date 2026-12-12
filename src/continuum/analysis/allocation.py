"""Fixed-budget allocation using checkpoint metadata and charged paired observations."""

from collections import Counter
from collections.abc import Callable
from dataclasses import dataclass
from math import fsum, log2, sqrt
from random import Random
from typing import Annotated, Literal

from pydantic import Field

from ..core.models import Digest, Reward, VersionedRecord

PolicyName = Literal[
    "uniform", "mutation", "boundary", "uncertainty", "pilot_spread", "variance_cost"
]
POLICIES: tuple[PolicyName, ...] = (
    "uniform",
    "mutation",
    "boundary",
    "uncertainty",
    "pilot_spread",
    "variance_cost",
)
PILOT_PAIRS = 2
MAX_PAIRS = 64


class Candidate(VersionedRecord):
    root_id: Digest
    state_id: Digest
    mutation: Annotated[int, Field(ge=0, le=100)]
    boundary: Literal["first_mutation", "before_submit", "ordinary"]
    alternative_proposal_probability: Annotated[float, Field(gt=0, lt=1)] | None = None
    pair_cost: Annotated[int, Field(ge=2, le=8, multiple_of=2)]


class PairObservation(VersionedRecord):
    original: Reward | None
    alternative: Reward | None

    @property
    def difference(self) -> int | None:
        if self.original is None or self.alternative is None:
            return None
        return self.alternative - self.original


class AllocationDecision(VersionedRecord):
    state_id: Digest
    repeat: int
    cost: int
    reason: Literal[
        "mandatory_pilot",
        "fixed_confirmation",
        "uniform",
        "mutation",
        "boundary",
        "uncertainty",
        "pilot_spread",
        "variance_cost",
    ]
    conditional_probability: float
    tied_choices: int


@dataclass(frozen=True, slots=True)
class Allocation:
    observations: dict[str, tuple[PairObservation, ...]]
    candidate_cost: int
    rollout_cost: int
    budget: int


def _priority(policy: PolicyName, candidate: Candidate, history: list[PairObservation]) -> float:
    count = len(history)
    match policy:
        case "uniform":
            return 0
        case "mutation":
            return (1 + candidate.mutation) / count
        case "boundary":
            return (2 if candidate.boundary != "ordinary" else 1) / count
        case "uncertainty":
            p = candidate.alternative_proposal_probability
            if p is None:
                raise ValueError("uncertainty requires an exposed proposal probability")
            entropy = -p * log2(p) - (1 - p) * log2(1 - p)
            return (0.1 + entropy) / count
        case "pilot_spread":
            pilot = [
                value for pair in history[:PILOT_PAIRS] if (value := pair.difference) is not None
            ]
            spread = abs(fsum(pilot) / len(pilot)) if pilot else 0.0
            return (0.1 + spread) / sqrt(count)
        case "variance_cost":
            contrasts = [value for pair in history if (value := pair.difference) is not None]
            # A fixed prior stabilizes variance for short or invalid histories.
            mean = fsum(contrasts) / (len(contrasts) + 2)
            squared = fsum((value - mean) ** 2 for value in contrasts)
            variance = (squared + 0.5) / (len(contrasts) + 2)
            return variance / (count * (count + 1) * candidate.pair_cost)


Sampler = Callable[[Candidate, AllocationDecision], PairObservation]


def allocate(
    candidates: tuple[Candidate, ...],
    *,
    policy: PolicyName,
    budget: int,
    seed: int,
    sample: Sampler,
) -> Allocation:
    """Charge discovery and every attempted pair, including invalid attempts."""
    if policy not in POLICIES:
        raise ValueError("unknown allocation policy")
    if not candidates or len(Counter(c.state_id for c in candidates)) != len(candidates):
        raise ValueError("allocation candidates must be nonempty and unique")
    if policy == "uncertainty" and any(
        c.alternative_proposal_probability is None for c in candidates
    ):
        raise ValueError("uncertainty requires an exposed proposal probability")
    ordered = tuple(sorted(candidates, key=lambda candidate: candidate.state_id))
    histories: dict[str, list[PairObservation]] = {c.state_id: [] for c in ordered}
    candidate_cost = len(ordered)  # One unit to inspect each candidate in the frozen inventory.
    pilot_cost = PILOT_PAIRS * sum(c.pair_cost for c in ordered)
    if budget < candidate_cost + pilot_cost:
        raise ValueError("budget cannot fund the mandatory paired pilot and candidate generation")
    rollout_cost = 0
    random = Random(seed)

    def charge(
        candidate: Candidate, reason: Literal["mandatory_pilot"] | PolicyName, tied: int
    ) -> None:
        nonlocal rollout_cost
        history = histories[candidate.state_id]
        rollout_cost += candidate.pair_cost
        decision = AllocationDecision(
            state_id=candidate.state_id,
            repeat=len(history),
            cost=candidate.pair_cost,
            reason=reason,
            conditional_probability=1 / tied,
            tied_choices=tied,
        )
        history.append(sample(candidate, decision))

    for candidate in ordered:
        for _ in range(PILOT_PAIRS):
            charge(candidate, "mandatory_pilot", 1)
    while True:
        remaining = budget - candidate_cost - rollout_cost
        priorities = [
            (_priority(policy, c, histories[c.state_id]), c)
            for c in ordered
            if c.pair_cost <= remaining and len(histories[c.state_id]) < MAX_PAIRS
        ]
        if not priorities:
            break
        best = max(value for value, _ in priorities)
        ties = [c for value, c in priorities if value == best]
        charge(random.choice(ties), policy, len(ties))
    return Allocation(
        observations={state: tuple(history) for state, history in histories.items()},
        candidate_cost=candidate_cost,
        rollout_cost=rollout_cost,
        budget=budget,
    )
