"""Frozen finite-state root generation and exact references for attribution."""

from collections import Counter
from fractions import Fraction
from hashlib import sha256
from typing import Annotated, Literal, Self

from pydantic import Field, model_validator

from ..core.canonical import json_bytes
from ..v2 import DomainPayload, bytes_identity
from ..v2.records import Digest, V2Record

type Family = Literal["delayed", "interaction", "recovery", "null"]
type Split = Literal["dev", "test"]
type Arm = Literal["original", "change", "equivalent", "boost"]
type Preset = Literal["smoke", "registered"]
type Phase = Literal["discovery", "confirmation"]

FAMILIES: tuple[Family, ...] = ("delayed", "interaction", "recovery", "null")
ARMS: tuple[Arm, ...] = ("original", "change", "equivalent", "boost")
PREFIXES = (2, 4, 8, 16, 32, 64)
DENOMINATOR = 16


class Protocol(V2Record):
    """Frozen root-generation and sampling parameters."""

    record_kind: Literal["attribution-calibration-protocol"] = "attribution-calibration-protocol"
    preset: Preset
    dev_per_family: int
    test_per_family: int
    root_seed: Literal[703119] = 703119
    historical_seed: Literal[701371] = 701371
    discovery_seed: Literal[390653] = 390653
    confirmation_seed: Literal[930553] = 930553
    ranking_seed: Literal[518047] = 518047
    bootstrap_seed: Literal[292007] = 292007
    prefixes: tuple[int, ...] = PREFIXES
    confirmation_pairs: Literal[64] = 64
    bootstrap_draws: Literal[1000] = 1000
    confidence: float = 0.95
    stochastic_null_max_exclusion_rate: float = 0.05
    population: Literal["held-out-finite-state-v1"] = "held-out-finite-state-v1"

    @model_validator(mode="after")
    def frozen_grid(self) -> Self:
        expected = (1, 2) if self.preset == "smoke" else (3, 9)
        if (
            (self.dev_per_family, self.test_per_family) != expected
            or self.prefixes != PREFIXES
            or self.confidence != 0.95
            or self.stochastic_null_max_exclusion_rate != 0.05
        ):
            raise ValueError("attribution calibration does not match its frozen protocol")
        return self


def protocol(preset: Preset = "registered") -> Protocol:
    dev, test = (1, 2) if preset == "smoke" else (3, 9)
    return Protocol(preset=preset, dev_per_family=dev, test_per_family=test)


class Root(V2Record):
    record_kind: Literal["attribution-calibration-root"] = "attribution-calibration-root"
    root_id: Digest
    split: Split
    family: Family
    ordinal: Annotated[int, Field(ge=0, le=8)]
    horizon: Annotated[int, Field(ge=3, le=6)]
    consequential: Annotated[int, Field(ge=0, le=4)]
    reward_floor: Annotated[int, Field(ge=2, le=4)]
    original_signal: Annotated[int, Field(ge=3, le=5)]
    original_support: Annotated[int, Field(ge=4, le=7)]
    candidates: tuple[tuple[Arm, ...], ...]
    mutations: tuple[int, ...]

    @model_validator(mode="after")
    def validate_menu(self) -> Self:
        menus = (ARMS[:2], ARMS[:3], ARMS)
        if (
            self.consequential >= self.horizon - 1
            or len(self.candidates) != self.horizon
            or any(menu not in menus for menu in self.candidates)
            or len(self.mutations) != self.horizon
            or any(not 0 <= mutation <= 7 for mutation in self.mutations)
        ):
            raise ValueError("invalid root horizon, menu or observable metadata")
        return self


class State(DomainPayload):
    signal: bool = False
    support: bool = False


class Cut(V2Record):
    record_kind: Literal["attribution-calibration-cut"] = "attribution-calibration-cut"
    root_id: Digest
    ordinal: Annotated[int, Field(ge=0, le=5)]
    state: State
    historical_reward: Literal[0, 1]
    candidates: tuple[Arm, ...]
    mutation: Annotated[int, Field(ge=0, le=7)]


class Reference(V2Record):
    record_kind: Literal["attribution-calibration-reference"] = "attribution-calibration-reference"
    root_id: Digest
    cut_id: Digest
    arm: Arm
    numerator: Annotated[int, Field(ge=0, le=DENOMINATOR**3)]
    denominator: Annotated[int, Field(ge=1, le=DENOMINATOR**3)]


def _seed(*domain: object) -> bytes:
    return sha256(json_bytes(domain)).digest()


def roots(design: Protocol) -> tuple[Root, ...]:
    result: list[Root] = []
    splits: tuple[tuple[Split, int], ...] = (
        ("dev", design.dev_per_family),
        ("test", design.test_per_family),
    )
    for split, count in splits:
        for family in FAMILIES:
            for ordinal in range(count):
                identity = ("r0b-root-v1", design.preset, design.root_seed, split, family, ordinal)
                draws = _seed(*identity)
                horizon = 3 + (draws[0] & 3)
                candidates = tuple(ARMS[: 2 + (draw % 3)] for draw in draws[5 : 5 + horizon])
                result.append(
                    Root(
                        root_id=bytes_identity(json_bytes(identity)),
                        split=split,
                        family=family,
                        ordinal=ordinal,
                        horizon=horizon,
                        consequential=draws[1] % (horizon - 1),
                        reward_floor=2 + (draws[2] % 3),
                        original_signal=3 + (draws[3] % 3),
                        original_support=4 + (draws[4] & 3),
                        candidates=candidates,
                        mutations=tuple(draw & 7 for draw in draws[11 : 11 + horizon]),
                    )
                )
    return tuple(result)


def _threshold(base: int, arm: Arm) -> int:
    if arm == "change":
        return base + 5
    if arm == "boost":
        return base + 8
    return base


def step(root: Root, state: State, ordinal: int, arm: Arm, draw: int) -> State:
    """Advance one decision slot. Draws are integer uniforms on [0, 15]."""
    if ordinal == root.consequential:
        return State(signal=draw < _threshold(root.original_signal, arm), support=state.support)
    if ordinal == root.consequential + 1:
        return State(signal=state.signal, support=draw < _threshold(root.original_support, arm))
    return state


def reward(root: Root, state: State, draw: int) -> Literal[0, 1]:
    if root.family == "null":
        # Equal Bernoulli marginals, but changing an earlier bit flips the
        # sample's orientation. This null is weaker than identical potential outcomes.
        observed = 15 - draw if state.signal != state.support else draw
        return 1 if observed < root.reward_floor else 0
    match root.family:
        case "delayed":
            effective = state.signal
        case "interaction":
            effective = state.signal and state.support
        case "recovery":
            effective = state.signal or state.support
    return 1 if draw < root.reward_floor + 9 * effective else 0


def historical(root: Root, design: Protocol) -> tuple[Cut, ...]:
    """Replay the original policy once and retain each realized before-action state."""
    draws = _seed("r0b-historical-v1", design.historical_seed, root.root_id)
    states: list[State] = []
    state = State()
    for ordinal in range(root.horizon):
        states.append(state)
        state = step(root, state, ordinal, "original", draws[ordinal] & 15)
    terminal = reward(root, state, draws[root.horizon] & 15)
    return tuple(
        Cut(
            root_id=root.root_id,
            ordinal=ordinal,
            state=before,
            historical_reward=terminal,
            candidates=root.candidates[ordinal],
            mutation=root.mutations[ordinal],
        )
        for ordinal, before in enumerate(states)
    )


def exact_q(root: Root, cut: Cut, arm: Arm) -> Fraction:
    """Integrate the two independent state bits and terminal draw analytically."""
    if cut.root_id != root.root_id or arm not in cut.candidates:
        raise ValueError("exact calculation requires a registered root, cut and arm")
    if root.family == "null":
        return Fraction(root.reward_floor, DENOMINATOR)
    signal = Fraction(cut.state.signal)
    support = Fraction(cut.state.support)
    if cut.ordinal <= root.consequential:
        treatment = arm if cut.ordinal == root.consequential else "original"
        signal = Fraction(_threshold(root.original_signal, treatment), DENOMINATOR)
    if cut.ordinal <= root.consequential + 1:
        treatment = arm if cut.ordinal == root.consequential + 1 else "original"
        support = Fraction(_threshold(root.original_support, treatment), DENOMINATOR)
    match root.family:
        case "delayed":
            success = signal
        case "interaction":
            success = signal * support
        case "recovery":
            success = signal + support - signal * support
    return (root.reward_floor + 9 * success) / DENOMINATOR


def enumerate_q(root: Root, cut: Cut, arm: Arm) -> Fraction:
    """Enumerate every transition draw, combining counts at equal states."""
    counts: Counter[tuple[bool, bool]] = Counter({(cut.state.signal, cut.state.support): 1})
    for ordinal in range(cut.ordinal, root.horizon):
        if ordinal not in (root.consequential, root.consequential + 1):
            continue  # Other stages are deterministic identities with irrelevant draws.
        current: Counter[tuple[bool, bool]] = Counter()
        treatment = arm if ordinal == cut.ordinal else "original"
        for (signal, support), multiplicity in counts.items():
            state = State(signal=signal, support=support)
            for draw in range(DENOMINATOR):
                following = step(root, state, ordinal, treatment, draw)
                current[following.signal, following.support] += multiplicity
        counts = current
    successes = sum(
        multiplicity
        * sum(
            reward(root, State(signal=signal, support=support), draw) for draw in range(DENOMINATOR)
        )
        for (signal, support), multiplicity in counts.items()
    )
    return Fraction(successes, counts.total() * DENOMINATOR)


def sample_tapes(
    root: Root, cut: Cut, seed: int, phase: Phase, selection_prefix: int
) -> tuple[bytes, ...]:
    """Give every arm identical exogenous draws at a cut and repeat."""
    return tuple(
        _seed("r0b-tape-v1", phase, seed, root.root_id, cut.ordinal, selection_prefix, repeat)
        for repeat in range(64)
    )


def simulate(root: Root, cut: Cut, arm: Arm, tapes: tuple[bytes, ...]) -> str:
    """Restore the observed state independently for each outcome in a cohort."""
    if cut.root_id != root.root_id or arm not in cut.candidates:
        raise ValueError("rollout requires a registered root, cut and arm")
    outcomes: list[str] = []
    for draws in tapes:
        current = cut.state
        for ordinal in range(cut.ordinal, root.horizon):
            current = step(
                root,
                current,
                ordinal,
                arm if ordinal == cut.ordinal else "original",
                draws[ordinal] & 15,
            )
        outcomes.append(str(reward(root, current, draws[root.horizon] & 15)))
    return "".join(outcomes)


def stable_rank(seed: int, cut_id: str) -> int:
    return int.from_bytes(_seed("r0b-rank-v1", seed, cut_id)[:8], "big")
