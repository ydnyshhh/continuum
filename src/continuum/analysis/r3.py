"""Preregistered R3 study over an exact R0 reference and fresh fixture streams."""

from collections import Counter, defaultdict
from collections.abc import Iterator
from dataclasses import dataclass, field
from fractions import Fraction
from hashlib import file_digest, sha256
from itertools import combinations
from math import fsum, sqrt
from pathlib import Path
from random import Random
from typing import Annotated, BinaryIO, Literal

from pydantic import Field

from ..artifacts import staged_output
from ..core.canonical import digest, encode, identity, json_bytes
from ..core.models import Digest, Reward, VersionedRecord
from .allocation import (
    MAX_PAIRS,
    POLICIES,
    AllocationDecision,
    Candidate,
    PairObservation,
    PolicyName,
    allocate,
)
from .estimates import analyze
from .models import ConfidenceInterval, FixedDesign, FixedSample, Interval, RawOutcome
from .r0 import ARMS, Cut, Family, cuts, exact_q, simulate_rollout

Phase = Literal["offline", "fresh"]
HOLDOUT_PAIRS = 16
RARE_THRESHOLD = 0.4


class R3Protocol(VersionedRecord):
    design_revision: Literal["uniform_eligible_v1"] = "uniform_eligible_v1"
    roots: Annotated[int, Field(ge=2, le=24)] = 12
    allocation_seeds: Annotated[int, Field(ge=2, le=40)] = 24
    fresh_seeds: Annotated[int, Field(ge=1, le=8)] = 4
    seed: int = 93571
    discovery_budget_per_root: Literal[80] = 80
    confirmation_budget_per_root: Literal[128] = 128
    target_effect_rmse: Annotated[float, Field(ge=0.25, le=0.25)] = 0.25
    minimum_coverage: Annotated[float, Field(ge=0.95, le=0.95)] = 0.95


class Reference(VersionedRecord):
    state_id: Digest
    root_id: Digest
    family: Family
    q_original: str  # Exact rational values, kept outside the selector interface.
    q_alternative: str
    effect: float


class TrialPair(VersionedRecord):
    phase: Phase
    seed: int
    policy: PolicyName
    design_id: Digest
    decision: AllocationDecision
    original: RawOutcome
    alternative: RawOutcome


class ChosenState(VersionedRecord):
    phase: Phase
    seed: int
    policy: PolicyName
    root_id: Digest
    discovery_design_id: Digest
    discovery_observations_id: Digest
    chosen_state: Digest
    confirmation_namespace: Digest
    confirmation_pairs: Literal[16] = 16


class Confirmation(VersionedRecord):
    selection_id: Digest
    sample_id: Digest
    root_id: Digest
    phase: Phase
    seed: int
    policy: PolicyName
    effect: float | None
    interval: ConfidenceInterval | None
    complete_pairs: int
    invalid_arms: int
    positive_effect: bool


class RootResult(VersionedRecord):
    phase: Phase
    seed: int
    policy: PolicyName
    root_id: Digest
    q_squared_error: float
    q_estimated: int
    effect_squared_error: float
    estimated: int
    states: int
    rank_agreement: float
    comparable_ranks: int
    top1_correct: bool
    rare_recalled: int
    rare_total: int


class TrialCost(VersionedRecord):
    phase: Phase
    seed: int
    policy: PolicyName
    discovery_budget: int
    candidate_units: int
    discovery_rollout_units: int
    discovery_attempts: int
    discovery_invalid: int
    confirmation_budget: int
    confirmation_rollout_units: int
    confirmation_attempts: int
    confirmation_invalid: int
    discoveries_by_family: dict[Family, int]
    confirmations: int
    positive_confirmations: int


class PolicyResult(VersionedRecord):
    phase: Phase
    policy: PolicyName
    allocation_seeds: int
    q_rmse: float | None
    effect_rmse: float | None
    effect_rmse_root_interval: Interval | None
    paired_rmse_difference_from_uniform: Interval | None
    state_coverage: float
    coverage_root_interval: Interval | None
    rank_agreement: float | None
    top1_recall: float
    rare_state_recall: float | None
    mean_discovery_units: float
    mean_confirmation_units: float
    discovery_attempts: int
    discovery_invalid: int
    confirmation_attempts: int
    confirmation_invalid: int
    confirmations: int
    positive_confirmations: int
    discoveries_by_family: dict[Family, int]
    target_reached: bool


class R3Report(VersionedRecord):
    protocol_id: Digest
    reference_id: Digest
    roots: int
    states: int
    rare_states: int
    report: tuple[PolicyResult, ...]
    evidence: dict[str, Digest]
    complete_protocol: bool
    provider_calls: Literal[0] = 0


def _key(*parts: object) -> str:
    return digest(json_bytes(parts))


def _mean(values: tuple[int, ...]) -> float | None:
    return fsum(values) / len(values) if values else None


def _mean_rewards(values: Iterator[Reward | None]) -> float | None:
    return _mean(tuple(value for value in values if value is not None))


def _write(row: VersionedRecord, stream: BinaryIO) -> None:
    stream.write(encode(row) + b"\n")


def _file_digest(path: Path) -> str:
    with path.open("rb") as file:
        return "sha256:" + file_digest(file, "sha256").hexdigest()


def _candidate(cut: Cut, position: int) -> Candidate:
    state_id = identity(cut)
    noise = sha256(json_bytes(("r3_observable_features_v1", cut.root_id, position))).digest()
    offset = sha256(json_bytes(("r3_boundary_order_v1", cut.root_id))).digest()[0] % 4
    boundaries: tuple[Literal["first_mutation", "before_submit", "ordinary"], ...] = (
        "first_mutation",
        "ordinary",
        "ordinary",
        "before_submit",
    )
    # Synthetic recorded telemetry derived from trajectory slots and pre-action nuisance draws.
    # The selector receives no R0 transition thresholds or oracle results.
    return Candidate(
        root_id=cut.root_id,
        state_id=state_id,
        mutation=(noise[0] + position * 17) % 101,
        boundary=boundaries[(position + offset) % 4],
        alternative_proposal_probability=(1 + noise[2] % 7) / 8,
        pair_cost=2 * (1 + noise[3] % 4),
    )


@dataclass(frozen=True, slots=True)
class Tape:
    cut_bytes: bytes
    plan: FixedDesign

    def draw(self, repeat: int, arm_index: int, cost: int) -> RawOutcome:
        arm = self.plan.arms[arm_index]
        raw = simulate_rollout(self.cut_bytes, self.plan, arm, repeat)
        # Attrition is independent of reward draws and can differ by cost and treatment.
        attrition = sha256(
            json_bytes(("r3_attrition_v1", self.plan.sample_namespace, repeat, arm_index))
        ).digest()[0]
        if attrition >= 3 + cost + 4 * arm_index:
            return raw
        return RawOutcome(
            design_id=raw.design_id,
            arm=raw.arm,
            repeat=raw.repeat,
            rollout_id=raw.rollout_id,
            attempt_id=raw.attempt_id,
            outcome_id=_key("r3_simulated_invalid", raw.rollout_id),
            invalid_reason="simulated_restore_loss",
            reward=None,
            charged_actions=raw.charged_actions,
        )


@dataclass(slots=True)
class DiscoveryRecorder:
    phase: Phase
    seed: int
    policy: PolicyName
    tapes: dict[str, Tape]
    cache: dict[tuple[str, int], tuple[RawOutcome, RawOutcome]]
    stream: BinaryIO
    attempts: int = 0
    invalid: int = 0
    observations: dict[str, list[str]] = field(default_factory=lambda: defaultdict(list))

    def sample(self, candidate: Candidate, decision: AllocationDecision) -> PairObservation:
        tape = self.tapes[candidate.state_id]
        key = (candidate.state_id, decision.repeat)
        cached = self.cache.get(key)
        if cached is None:
            cached = (
                tape.draw(decision.repeat, 0, candidate.pair_cost),
                tape.draw(decision.repeat, 1, candidate.pair_cost),
            )
            if self.phase == "offline":
                self.cache[key] = cached
        original, alternative = cached
        self.attempts += 2
        self.invalid += (original.reward is None) + (alternative.reward is None)
        self.observations[candidate.state_id].extend((original.outcome_id, alternative.outcome_id))
        _write(
            TrialPair(
                phase=self.phase,
                seed=self.seed,
                policy=self.policy,
                design_id=original.design_id,
                decision=decision,
                original=original,
                alternative=alternative,
            ),
            self.stream,
        )
        return PairObservation(original=original.reward, alternative=alternative.reward)


def _design(
    protocol: R3Protocol,
    candidate: Candidate,
    phase: Phase,
    seed: int,
    selection: ChosenState | None = None,
) -> FixedDesign:
    return FixedDesign(
        root_id=candidate.root_id,
        state_id=candidate.state_id,
        protocol_id=identity(protocol),
        source_plan_id=_key("r3_fixture", candidate.state_id),
        sample_namespace=(
            selection.confirmation_namespace
            if selection is not None
            else _key("r3_discovery", protocol.seed, phase, seed, candidate.state_id)
        ),
        cohort="confirmation" if selection is not None else "discovery",
        sampling="paired",
        evidence_scope="synthetic_fixture",
        arms=ARMS[:2],
        repeats=HOLDOUT_PAIRS if selection is not None else MAX_PAIRS,
        selection_id=identity(selection) if selection is not None else None,
    )


def _root_result(
    phase: Phase,
    seed: int,
    policy: PolicyName,
    states: tuple[Candidate, ...],
    reference: dict[str, Reference],
    observations: dict[str, tuple[PairObservation, ...]],
    chosen: Candidate | None,
) -> RootResult:
    effects: dict[str, float] = {}
    q_errors: list[float] = []
    for candidate in states:
        state = candidate.state_id
        rows = observations[state]
        for estimate, truth in (
            (_mean_rewards(pair.original for pair in rows), reference[state].q_original),
            (_mean_rewards(pair.alternative for pair in rows), reference[state].q_alternative),
        ):
            if estimate is not None:
                q_errors.append((estimate - float(Fraction(truth))) ** 2)
        effect = _effect(rows)
        if effect is not None:
            effects[state] = effect
    errors = [(estimate - reference[state].effect) ** 2 for state, estimate in effects.items()]
    ranks: list[float] = []
    for left, right in combinations(effects, 2):
        true_difference = reference[left].effect - reference[right].effect
        if true_difference:
            observed_difference = effects[left] - effects[right]
            ranks.append(
                float(observed_difference * true_difference > 0) if observed_difference else 0.5
            )
    top = max(reference[c.state_id].effect for c in states)
    chosen_effect = reference[chosen.state_id].effect if chosen is not None else None
    return RootResult(
        phase=phase,
        seed=seed,
        policy=policy,
        root_id=states[0].root_id,
        q_squared_error=fsum(q_errors),
        q_estimated=len(q_errors),
        effect_squared_error=fsum(errors),
        estimated=len(errors),
        states=len(states),
        rank_agreement=fsum(ranks),
        comparable_ranks=len(ranks),
        top1_correct=chosen_effect is not None and chosen_effect == top,
        rare_recalled=int(chosen_effect is not None and chosen_effect >= RARE_THRESHOLD),
        rare_total=sum(reference[c.state_id].effect >= RARE_THRESHOLD for c in states),
    )


def _effect(rows: tuple[PairObservation, ...]) -> float | None:
    return _mean(tuple(value for pair in rows if (value := pair.difference) is not None))


def _ratio(numerator: float, denominator: int) -> float | None:
    return numerator / denominator if denominator else None


def _rmse(error: float, count: int) -> float | None:
    return sqrt(error / count) if count else None


def _percentiles(values: list[float]) -> Interval | None:
    if not values:
        return None
    ordered = sorted(values)
    return Interval(
        lower=ordered[int(0.025 * (len(values) - 1))], upper=ordered[int(0.975 * (len(values) - 1))]
    )


def _root_totals(rows: list[RootResult]) -> tuple[tuple[float, int, int], ...]:
    grouped: dict[str, list[RootResult]] = defaultdict(list)
    for row in rows:
        grouped[row.root_id].append(row)
    return tuple(
        (
            fsum(r.effect_squared_error for r in group),
            sum(r.estimated for r in group),
            sum(r.states for r in group),
        )
        for _, group in sorted(grouped.items())
    )


def summarize_policy(
    rows: list[RootResult],
    costs: list[TrialCost],
    uniform: list[RootResult],
    protocol: R3Protocol,
) -> PolicyResult:
    """Summarize one phase and policy over its registered root and trial records."""
    totals = _root_totals(rows)
    baseline = _root_totals(uniform)
    random = Random(protocol.seed)
    effect_draws: list[float] = []
    difference_draws: list[float] = []
    coverage_draws: list[float] = []
    if len(totals) >= 8:
        for _ in range(1000):
            indices = random.choices(range(len(totals)), k=len(totals))
            estimates = [totals[index] for index in indices]
            controls = [baseline[index] for index in indices]
            estimated = sum(n for _, n, _ in estimates)
            effect = _rmse(fsum(error for error, _, _ in estimates), estimated)
            control = _rmse(fsum(error for error, _, _ in controls), sum(n for _, n, _ in controls))
            coverage_draws.append(estimated / sum(total for _, _, total in estimates))
            if effect is not None:
                effect_draws.append(effect)
                if control is not None:
                    difference_draws.append(effect - control)
    effect = _rmse(fsum(r.effect_squared_error for r in rows), sum(r.estimated for r in rows))
    coverage = sum(r.estimated for r in rows) / sum(r.states for r in rows)
    families: Counter[Family] = Counter()
    for cost in costs:
        families.update(cost.discoveries_by_family)
    return PolicyResult(
        phase=rows[0].phase,
        policy=rows[0].policy,
        allocation_seeds=len(costs),
        q_rmse=_rmse(fsum(r.q_squared_error for r in rows), sum(r.q_estimated for r in rows)),
        effect_rmse=effect,
        effect_rmse_root_interval=_percentiles(effect_draws),
        paired_rmse_difference_from_uniform=_percentiles(difference_draws),
        state_coverage=coverage,
        coverage_root_interval=_percentiles(coverage_draws),
        rank_agreement=_ratio(
            fsum(r.rank_agreement for r in rows), sum(r.comparable_ranks for r in rows)
        ),
        top1_recall=sum(r.top1_correct for r in rows) / len(rows),
        rare_state_recall=_ratio(
            sum(r.rare_recalled for r in rows), sum(r.rare_total for r in rows)
        ),
        mean_discovery_units=fsum(c.candidate_units + c.discovery_rollout_units for c in costs)
        / len(costs),
        mean_confirmation_units=fsum(c.confirmation_rollout_units for c in costs) / len(costs),
        discovery_attempts=sum(c.discovery_attempts for c in costs),
        discovery_invalid=sum(c.discovery_invalid for c in costs),
        confirmation_attempts=sum(c.confirmation_attempts for c in costs),
        confirmation_invalid=sum(c.confirmation_invalid for c in costs),
        confirmations=sum(c.confirmations for c in costs),
        positive_confirmations=sum(c.positive_confirmations for c in costs),
        discoveries_by_family=dict(families),
        target_reached=effect is not None
        and effect <= protocol.target_effect_rmse
        and coverage >= protocol.minimum_coverage,
    )


def _confirm(
    tape: Tape,
    candidate: Candidate,
    selected: ChosenState,
    raw: BinaryIO,
) -> Confirmation:
    outcomes: list[RawOutcome] = []
    for repeat in range(HOLDOUT_PAIRS):
        original, alternative = (
            tape.draw(repeat, index, candidate.pair_cost) for index in range(2)
        )
        outcomes.extend((original, alternative))
        _write(
            TrialPair(
                phase=selected.phase,
                seed=selected.seed,
                policy=selected.policy,
                design_id=original.design_id,
                decision=AllocationDecision(
                    state_id=candidate.state_id,
                    repeat=repeat,
                    cost=candidate.pair_cost,
                    reason="fixed_confirmation",
                    conditional_probability=1,
                    tied_choices=1,
                ),
                original=original,
                alternative=alternative,
            ),
            raw,
        )
    sample = FixedSample(design=tape.plan, outcomes=tuple(outcomes))
    effect = analyze(sample).effects[0]
    complete = effect.pairs.complete if effect.pairs is not None else 0
    return Confirmation(
        selection_id=identity(selected),
        sample_id=identity(sample),
        root_id=candidate.root_id,
        phase=selected.phase,
        seed=selected.seed,
        policy=selected.policy,
        effect=effect.effect,
        interval=effect.interval,
        complete_pairs=complete,
        invalid_arms=sum(outcome.reward is None for outcome in outcomes),
        positive_effect=(
            complete == HOLDOUT_PAIRS and effect.interval is not None and effect.interval.lower > 0
        ),
    )


def _run_study(
    protocol: R3Protocol,
    stage: Path,
    roots: tuple[tuple[Candidate, ...], ...],
    reference: dict[str, Reference],
    cut_data: dict[str, bytes],
) -> tuple[PolicyResult, ...]:
    summaries: list[PolicyResult] = []
    candidates = tuple(candidate for states in roots for candidate in states)
    phases: tuple[tuple[Phase, int], ...] = (
        ("offline", protocol.allocation_seeds),
        ("fresh", protocol.fresh_seeds),
    )
    with (
        (stage / "pairs.jsonl").open("xb") as raw,
        (stage / "roots.jsonl").open("xb") as roots_file,
        (stage / "costs.jsonl").open("xb") as costs_file,
        (stage / "selections.jsonl").open("xb") as selections,
        (stage / "confirmations.jsonl").open("xb") as confirmations,
        (stage / "designs.jsonl").open("xb") as designs,
    ):
        for phase, seed_count in phases:
            root_rows: dict[PolicyName, list[RootResult]] = defaultdict(list)
            cost_rows: dict[PolicyName, list[TrialCost]] = defaultdict(list)
            for seed in range(seed_count):
                tapes = {
                    c.state_id: Tape(cut_data[c.state_id], _design(protocol, c, phase, seed))
                    for c in candidates
                }
                for tape in tapes.values():
                    _write(tape.plan, designs)
                # Offline selectors replay a shared tape. Fresh trials call the simulator anew
                # in a separate namespace, preserving matched draws across policies.
                cache: dict[tuple[str, int], tuple[RawOutcome, RawOutcome]] = {}
                for policy in POLICIES:
                    recorder = DiscoveryRecorder(phase, seed, policy, tapes, cache, raw)
                    allocation = allocate(
                        candidates,
                        policy=policy,
                        budget=protocol.roots * protocol.discovery_budget_per_root,
                        seed=protocol.seed + seed,
                        sample=recorder.sample,
                    )
                    families: Counter[Family] = Counter()
                    for state_id, pairs in allocation.observations.items():
                        families[reference[state_id].family] += 2 * len(pairs)
                    confirm_cost = confirm_invalid = confirm_count = positives = 0
                    for states in roots:
                        ranked = [
                            (value, c.state_id, c)
                            for c in states
                            if (value := _effect(allocation.observations[c.state_id])) is not None
                        ]
                        chosen = max(ranked)[2] if ranked else None
                        row = _root_result(
                            phase, seed, policy, states, reference, allocation.observations, chosen
                        )
                        _write(row, roots_file)
                        root_rows[policy].append(row)
                        if chosen is None:
                            continue
                        selection = ChosenState(
                            phase=phase,
                            seed=seed,
                            policy=policy,
                            root_id=chosen.root_id,
                            discovery_design_id=identity(tapes[chosen.state_id].plan),
                            discovery_observations_id=_key(
                                tuple(
                                    (c.state_id, recorder.observations[c.state_id]) for c in states
                                )
                            ),
                            chosen_state=chosen.state_id,
                            confirmation_namespace=_key(
                                "r3_confirmation", protocol.seed, phase, seed, chosen.state_id
                            ),
                        )
                        _write(selection, selections)
                        tape = Tape(
                            cut_data[chosen.state_id],
                            _design(protocol, chosen, phase, seed, selection),
                        )
                        _write(tape.plan, designs)
                        confirmation = _confirm(tape, chosen, selection, raw)
                        _write(confirmation, confirmations)
                        confirm_cost += HOLDOUT_PAIRS * chosen.pair_cost
                        confirm_count += 1
                        positives += confirmation.positive_effect
                        confirm_invalid += confirmation.invalid_arms
                    cost = TrialCost(
                        phase=phase,
                        seed=seed,
                        policy=policy,
                        discovery_budget=allocation.budget,
                        candidate_units=allocation.candidate_cost,
                        discovery_rollout_units=allocation.rollout_cost,
                        discovery_attempts=recorder.attempts,
                        discovery_invalid=recorder.invalid,
                        confirmation_budget=protocol.roots * protocol.confirmation_budget_per_root,
                        confirmation_rollout_units=confirm_cost,
                        confirmation_attempts=confirm_count * 2 * HOLDOUT_PAIRS,
                        confirmation_invalid=confirm_invalid,
                        confirmations=confirm_count,
                        positive_confirmations=positives,
                        discoveries_by_family=dict(families),
                    )
                    _write(cost, costs_file)
                    cost_rows[policy].append(cost)
            summaries.extend(
                summarize_policy(root_rows[p], cost_rows[p], root_rows["uniform"], protocol)
                for p in POLICIES
            )
    return tuple(summaries)


def run_r3(output: Path, protocol: R3Protocol) -> R3Report:
    """Commit raw allocation, cost, root and held-out evidence from a frozen R0 fixture."""
    with staged_output(output) as stage:
        (stage / "protocol.json").write_bytes(encode(protocol))
        reference: dict[str, Reference] = {}
        cut_data: dict[str, bytes] = {}
        roots: list[tuple[Candidate, ...]] = []
        with (
            (stage / "reference.jsonl").open("xb") as oracle,
            (stage / "candidates.jsonl").open("xb") as inventory,
            (stage / "cuts.jsonl").open("xb") as cuts_file,
        ):
            for index in range(protocol.roots):
                states: list[Candidate] = []
                for position, cut in enumerate(cuts(_key("r3_root", protocol.seed, index))):
                    state = _candidate(cut, position)
                    states.append(state)
                    q0, q1 = (exact_q(cut, arm) for arm in ARMS[:2])
                    truth = Reference(
                        state_id=state.state_id,
                        root_id=state.root_id,
                        family=cut.family,
                        q_original=str(q0),
                        q_alternative=str(q1),
                        effect=float(q1 - q0),
                    )
                    cut_data[state.state_id] = encode(cut)
                    reference[state.state_id] = truth
                    _write(truth, oracle)
                    _write(state, inventory)
                    _write(cut, cuts_file)
                roots.append(tuple(states))
        reference_id = _file_digest(stage / "reference.jsonl")
        summaries = _run_study(protocol, stage, tuple(roots), reference, cut_data)
        evidence = {file.name: _file_digest(file) for file in sorted(stage.iterdir())}
        result = R3Report(
            protocol_id=identity(protocol),
            reference_id=reference_id,
            roots=protocol.roots,
            states=len(reference),
            rare_states=sum(r.effect >= RARE_THRESHOLD for r in reference.values()),
            report=summaries,
            evidence=evidence,
            complete_protocol=protocol.allocation_seeds >= 20
            and protocol.roots >= 8
            and protocol.fresh_seeds >= 4,
        )
        (stage / "report.json").write_bytes(encode(result))
    return result
