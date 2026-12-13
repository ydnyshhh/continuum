"""Run and audit a provider-free, held-out attribution calibration study."""

import argparse
import sys
from collections import Counter, defaultdict
from collections.abc import Callable, Iterable, Sequence
from dataclasses import dataclass
from fractions import Fraction
from math import fsum, sqrt
from pathlib import Path
from statistics import fmean
from typing import Annotated, Literal, cast

from pydantic import StringConstraints, ValidationError

from ..analysis._binary import difference_interval
from ..artifacts import MAX_ARTIFACT_BYTES, ArtifactStore, check_directory, staged_output
from ..core.errors import ArtifactIntegrityError, ContinuumError
from ..v2 import MAX_RECORD_BYTES, DomainPayload, bytes_identity, decode_record, encode_record
from ..v2.records import Digest, V2Record
from ._r0b_fixture import (
    Arm,
    Cut,
    Family,
    Preset,
    Protocol,
    Reference,
    Root,
    enumerate_q,
    exact_q,
    historical,
    protocol,
    roots,
    sample_tapes,
    simulate,
    stable_rank,
)
from .records import root_interval

type Outcomes = Annotated[str, StringConstraints(pattern=r"^[01]{64}$")]
type Ranking = Literal["terminal", "random", "mutation", "position", "replay"]
type Retain = Callable[[str, bytes], None]


class Discovery(V2Record):
    record_kind: Literal["attribution-calibration-discovery"] = "attribution-calibration-discovery"
    root_id: Digest
    cut_id: Digest
    arm: Arm
    outcomes: Outcomes


class Confirmation(V2Record):
    record_kind: Literal["attribution-calibration-confirmation"] = (
        "attribution-calibration-confirmation"
    )
    root_id: Digest
    cut_id: Digest
    discovery_prefix: int
    arm: Literal["change", "boost"]
    original: Outcomes
    alternative: Outcomes


class Error(DomainPayload):
    mae: float
    rmse: float
    root_bootstrap_mae_95: tuple[float, float]


class Rank(DomainPayload):
    method: Ranking
    spearman: float | None
    top_k: int
    top_k_recall: float


class ConfirmationResult(DomainPayload):
    selected: int
    positive: int
    covered: int
    exact_positive: int
    false_positive: int
    selected_null: int
    null_positive: int
    action_units: int


class PrefixResult(DomainPayload):
    paired_repeats: int
    terminal_q: Error
    replay_q: Error
    paired_root_bootstrap_replay_minus_terminal_mae_95: tuple[float, float]
    effect_mae: float
    sign_correct: int
    contrasts: int
    effect_intervals_covering_truth: int
    null_contrasts: int
    null_excluded_zero: int
    stochastic_null_contrasts: int
    stochastic_null_excluded_zero: int
    null_mean_estimate: float
    null_mean_absolute_estimate: float
    discovery_action_units: int
    ranking: tuple[Rank, ...]
    confirmation: ConfirmationResult


class Manifest(V2Record):
    record_kind: Literal["attribution-calibration-manifest"] = "attribution-calibration-manifest"
    files: dict[str, Digest]


class Report(V2Record):
    record_kind: Literal["attribution-calibration-report"] = "attribution-calibration-report"
    protocol: Protocol
    dev_roots: int
    test_roots: int
    test_families: dict[Family, int]
    test_cuts: int
    exact_values: int
    enumerated_reference_matches: int
    stochastic_null_gate_met: bool
    discovery_rollouts: int
    confirmation_rollouts: int
    historical_action_units: int
    confirmation_action_units: int
    invalid_attempts: Literal[0] = 0
    paid_provider_calls: Literal[0] = 0
    prefixes: tuple[PrefixResult, ...]
    boundary: Literal["one-forced-decision-original-continuation"] = (
        "one-forced-decision-original-continuation"
    )
    manifest: Digest


@dataclass(frozen=True, slots=True)
class _CutResults:
    root: Root
    cut: Cut
    cut_id: str
    q: dict[Arm, Fraction]
    sampled: dict[Arm, str]

    def q_hat(self, arm: Arm, prefix: int) -> float:
        return self.sampled[arm].count("1", 0, prefix) / prefix

    def regret(self) -> float:
        return float(max(self.q.values()) - self.q["original"])

    def observed_regret(self, prefix: int) -> float:
        return max(self.q_hat(arm, prefix) for arm in self.q) - self.q_hat("original", prefix)


@dataclass(frozen=True, slots=True)
class _Effect:
    truth: float
    estimate: float
    lower: float
    upper: float

    @property
    def covered(self) -> bool:
        return self.lower <= self.truth <= self.upper

    @property
    def excludes_zero(self) -> bool:
        return self.lower > 0 or self.upper < 0


def _effect(
    original: str,
    alternative: str,
    truth: float,
    prefix: int,
    confidence: float,
    contrasts: int,
) -> _Effect:
    paired = tuple(zip(original[:prefix], alternative[:prefix], strict=True))
    wins = paired.count(("0", "1"))
    losses = paired.count(("1", "0"))
    limits = difference_interval(
        (wins, prefix), (losses, prefix), confidence, contrasts, paired=True
    )
    return _Effect(truth, (wins - losses) / prefix, limits.lower, limits.upper)


def _jsonl(records: Iterable[V2Record]) -> bytes:
    result = b"".join(encode_record(record) + b"\n" for record in records)
    if len(result) > MAX_ARTIFACT_BYTES:
        raise ArtifactIntegrityError("attribution calibration stream exceeds its artifact bound")
    return result


def _measure(
    cases: tuple[_CutResults, ...], prefix: int, seed: int, draws: int
) -> tuple[Error, Error, tuple[float, float]]:
    roots_absolute: dict[str, list[tuple[float, float]]] = defaultdict(list)
    for case in cases:
        for arm, truth in case.q.items():
            baseline_error = case.cut.historical_reward - float(truth)
            replay_error = case.q_hat(arm, prefix) - float(truth)
            roots_absolute[case.root.root_id].append((abs(baseline_error), abs(replay_error)))
    root_terminal = [fmean(row[0] for row in group) for group in roots_absolute.values()]
    root_replay = [fmean(row[1] for row in group) for group in roots_absolute.values()]
    pairs = [replay - terminal for terminal, replay in zip(root_terminal, root_replay, strict=True)]
    limits = root_interval(pairs, repeats=draws, seed=seed)
    terminal = root_interval(root_terminal, repeats=draws, seed=seed)
    replay = root_interval(root_replay, repeats=draws, seed=seed)
    return (
        Error(
            mae=fmean(root_terminal),
            rmse=sqrt(
                fmean(fmean(row[0] ** 2 for row in group) for group in roots_absolute.values())
            ),
            root_bootstrap_mae_95=(terminal[0], terminal[1]),
        ),
        Error(
            mae=fmean(root_replay),
            rmse=sqrt(
                fmean(fmean(row[1] ** 2 for row in group) for group in roots_absolute.values())
            ),
            root_bootstrap_mae_95=(replay[0], replay[1]),
        ),
        (limits[0], limits[1]),
    )


def _ranks(values: Sequence[float]) -> tuple[float, ...]:
    counts = Counter(values)
    below = 0
    ranks: dict[float, float] = {}
    for value, ties in sorted(counts.items()):
        ranks[value] = below + (ties - 1) / 2
        below += ties
    return tuple(ranks[value] for value in values)


def _correlation(left: Sequence[float], right: Sequence[float]) -> float | None:
    ranks_a, ranks_b = _ranks(left), _ranks(right)
    am, bm = fmean(ranks_a), fmean(ranks_b)
    variance = sqrt(fsum((x - am) ** 2 for x in ranks_a) * fsum((y - bm) ** 2 for y in ranks_b))
    if not variance:
        return None
    return fsum((x - am) * (y - bm) for x, y in zip(ranks_a, ranks_b, strict=True)) / variance


def _inclusion(values: Sequence[float], count: int) -> tuple[float, ...]:
    threshold = sorted(values, reverse=True)[count - 1]
    higher = sum(value > threshold for value in values)
    shared = (count - higher) / sum(value == threshold for value in values)
    return tuple(
        1.0 if value > threshold else shared if value == threshold else 0.0 for value in values
    )


def _rankings(cases: tuple[_CutResults, ...], prefix: int, seed: int) -> tuple[Rank, ...]:
    truth = tuple(case.regret() for case in cases)
    top_k = max(1, len(truth) // 5)
    target = _inclusion(truth, top_k)
    choices: tuple[tuple[Ranking, tuple[float, ...]], ...] = (
        ("terminal", tuple(float(case.cut.historical_reward) for case in cases)),
        ("random", tuple(float(stable_rank(seed, case.cut_id)) for case in cases)),
        ("mutation", tuple(float(case.cut.mutation) for case in cases)),
        ("position", tuple(-float(case.cut.ordinal) for case in cases)),
        ("replay", tuple(case.observed_regret(prefix) for case in cases)),
    )
    return tuple(
        Rank(
            method=method,
            spearman=_correlation(values, truth),
            top_k=top_k,
            top_k_recall=fsum(
                measured * expected
                for measured, expected in zip(_inclusion(values, top_k), target, strict=True)
            )
            / top_k,
        )
        for method, values in choices
    )


def _confirm(
    cases: tuple[_CutResults, ...],
    design: Protocol,
    prefix: int,
) -> tuple[ConfirmationResult, tuple[Confirmation, ...]]:
    candidates: dict[str, list[tuple[_CutResults, Literal["change", "boost"]]]] = defaultdict(list)
    for case in cases:
        for arm in ("change", "boost"):
            if arm in case.q:
                candidates[case.root.root_id].append((case, arm))
    outputs: list[Confirmation] = []
    effects: list[_Effect] = []
    action_units = 0
    for alternatives in candidates.values():
        case, arm = min(
            alternatives,
            key=lambda item: (
                -(item[0].q_hat(item[1], prefix) - item[0].q_hat("original", prefix)),
                item[0].cut_id,
                item[1],
            ),
        )
        tapes = sample_tapes(case.root, case.cut, design.confirmation_seed, "confirmation", prefix)
        original = simulate(case.root, case.cut, "original", tapes)
        alternative = simulate(case.root, case.cut, arm, tapes)
        outputs.append(
            Confirmation(
                root_id=case.root.root_id,
                cut_id=case.cut_id,
                discovery_prefix=prefix,
                arm=arm,
                original=original,
                alternative=alternative,
            )
        )
        effects.append(
            _effect(
                original,
                alternative,
                float(case.q[arm] - case.q["original"]),
                design.confirmation_pairs,
                design.confidence,
                1,
            )
        )
        action_units += 2 * design.confirmation_pairs * (case.root.horizon - case.cut.ordinal)
    return (
        ConfirmationResult(
            selected=len(effects),
            positive=sum(effect.lower > 0 for effect in effects),
            covered=sum(effect.covered for effect in effects),
            exact_positive=sum(effect.truth > 0 for effect in effects),
            false_positive=sum(effect.truth <= 0 and effect.lower > 0 for effect in effects),
            selected_null=sum(effect.truth == 0 for effect in effects),
            null_positive=sum(effect.truth == 0 and effect.lower > 0 for effect in effects),
            action_units=action_units,
        ),
        tuple(outputs),
    )


def _prefix(
    cases: tuple[_CutResults, ...],
    design: Protocol,
    k: int,
) -> tuple[PrefixResult, tuple[Confirmation, ...]]:
    effects: list[_Effect] = []
    stochastic_null: list[_Effect] = []
    for case in cases:
        for arm, expected in case.q.items():
            if arm == "original":
                continue
            effect = _effect(
                case.sampled["original"],
                case.sampled[arm],
                float(expected - case.q["original"]),
                k,
                design.confidence,
                len(case.q) - 1,
            )
            effects.append(effect)
            if (
                case.root.family == "null"
                and arm in ("change", "boost")
                and case.cut.ordinal in (case.root.consequential, case.root.consequential + 1)
            ):
                stochastic_null.append(effect)
    null = tuple(effect for effect in effects if effect.truth == 0)
    terminal, replay, paired = _measure(cases, k, design.bootstrap_seed + k, design.bootstrap_draws)
    confirm, rows = _confirm(cases, design, k)
    return (
        PrefixResult(
            paired_repeats=k,
            terminal_q=terminal,
            replay_q=replay,
            paired_root_bootstrap_replay_minus_terminal_mae_95=paired,
            effect_mae=fmean(abs(effect.estimate - effect.truth) for effect in effects),
            sign_correct=sum(
                (effect.estimate > 0, effect.estimate < 0) == (effect.truth > 0, effect.truth < 0)
                for effect in effects
            ),
            contrasts=len(effects),
            effect_intervals_covering_truth=sum(effect.covered for effect in effects),
            null_contrasts=len(null),
            null_excluded_zero=sum(effect.excludes_zero for effect in null),
            stochastic_null_contrasts=len(stochastic_null),
            stochastic_null_excluded_zero=sum(effect.excludes_zero for effect in stochastic_null),
            null_mean_estimate=fmean(effect.estimate for effect in null),
            null_mean_absolute_estimate=fmean(abs(effect.estimate) for effect in null),
            discovery_action_units=k
            * sum(len(case.q) * (case.root.horizon - case.cut.ordinal) for case in cases),
            ranking=_rankings(cases, k, design.ranking_seed),
            confirmation=confirm,
        ),
        rows,
    )


def _cases(design: Protocol, known_roots: tuple[Root, ...]) -> tuple[_CutResults, ...]:
    computed: list[_CutResults] = []
    for root in known_roots:
        if root.split != "test":
            continue
        for cut in historical(root, design):
            identity = bytes_identity(encode_record(cut))
            tapes = sample_tapes(root, cut, design.discovery_seed, "discovery", 0)
            exact: dict[Arm, Fraction] = {arm: exact_q(root, cut, arm) for arm in cut.candidates}
            if any(value != enumerate_q(root, cut, arm) for arm, value in exact.items()):
                raise ArtifactIntegrityError("analytical and enumerated reward references diverge")
            computed.append(
                _CutResults(
                    root,
                    cut,
                    identity,
                    exact,
                    {arm: simulate(root, cut, arm, tapes) for arm in cut.candidates},
                )
            )
    return tuple(computed)


def _replay(design: Protocol, retain: Retain) -> Report:
    known_roots = roots(design)
    cases = _cases(design, known_roots)
    manifest: dict[str, str] = {}

    def write(name: str, payload: bytes) -> None:
        manifest[name] = bytes_identity(payload)
        retain(name, payload)

    write("protocol.json", encode_record(design))
    write("roots.jsonl", _jsonl(known_roots))
    write("cuts.jsonl", _jsonl(case.cut for case in cases))
    write(
        "exact.jsonl",
        _jsonl(
            Reference(
                root_id=case.root.root_id,
                cut_id=case.cut_id,
                arm=arm,
                numerator=value.numerator,
                denominator=value.denominator,
            )
            for case in cases
            for arm, value in case.q.items()
        ),
    )
    write(
        "discovery.jsonl",
        _jsonl(
            Discovery(root_id=case.root.root_id, cut_id=case.cut_id, arm=arm, outcomes=outcomes)
            for case in cases
            for arm, outcomes in case.sampled.items()
        ),
    )
    results = tuple(_prefix(cases, design, k) for k in design.prefixes)
    write("confirmation.jsonl", _jsonl(row for _, rows in results for row in rows))
    inventory = encode_record(Manifest(files=manifest))
    retain("manifest.json", inventory)
    reference_count = sum(len(case.q) for case in cases)
    final = results[-1][0]
    null_gate = (
        final.stochastic_null_contrasts > 0
        and final.stochastic_null_excluded_zero / final.stochastic_null_contrasts
        <= design.stochastic_null_max_exclusion_rate
    )
    report = Report(
        protocol=design,
        dev_roots=sum(root.split == "dev" for root in known_roots),
        test_roots=sum(root.split == "test" for root in known_roots),
        test_families=dict(Counter(root.family for root in known_roots if root.split == "test")),
        test_cuts=len(cases),
        exact_values=reference_count,
        enumerated_reference_matches=reference_count,
        stochastic_null_gate_met=null_gate,
        discovery_rollouts=design.prefixes[-1] * reference_count,
        confirmation_rollouts=2 * design.confirmation_pairs * sum(len(rows) for _, rows in results),
        historical_action_units=sum(root.horizon for root in known_roots if root.split == "test"),
        confirmation_action_units=sum(result.confirmation.action_units for result, _ in results),
        prefixes=tuple(result for result, _ in results),
        manifest=bytes_identity(inventory),
    )
    retain("report.json", encode_record(report))
    return report


def run(output: Path, design: Protocol) -> Report:
    """Generate canonical, bounded offline evidence in an atomic fresh directory."""
    with staged_output(output) as stage:
        store = ArtifactStore(stage)

        def retain(name: str, payload: bytes) -> None:
            store.write_named(name, data=payload)

        result = _replay(Protocol.model_validate(design), retain)
        audit(stage)
    return result


def audit(source: Path) -> Report:
    """Verify a frozen run without altering its source bytes."""
    expected = {
        "protocol.json",
        "roots.jsonl",
        "cuts.jsonl",
        "exact.jsonl",
        "discovery.jsonl",
        "confirmation.jsonl",
        "manifest.json",
        "report.json",
    }
    check_directory(source.absolute(), create=False)
    if {path.name for path in source.iterdir()} != expected:
        raise ArtifactIntegrityError("unexpected attribution calibration evidence inventory")
    store = ArtifactStore(source)
    design = decode_record(Protocol, store.read_named("protocol.json", limit=MAX_RECORD_BYTES))

    def compare(name: str, payload: bytes) -> None:
        if store.read_named(name, limit=len(payload)) != payload:
            raise ArtifactIntegrityError(f"attribution calibration replay differs from {name}")

    return _replay(design, compare)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m continuum.research.r0b")
    commands = parser.add_subparsers(dest="command", required=True)
    runner = commands.add_parser("run", help="run the frozen synthetic attribution calibration")
    runner.add_argument("--output", type=Path, required=True)
    runner.add_argument("--preset", choices=("registered", "smoke"), default="registered")
    auditor = commands.add_parser("audit", help="verify directly against the frozen protocol")
    auditor.add_argument("--source", type=Path, required=True)
    args = parser.parse_args(argv)
    try:
        report = (
            run(args.output, protocol(cast(Preset, args.preset)))
            if args.command == "run"
            else audit(args.source)
        )
    except (ContinuumError, OSError, ValidationError, ValueError) as error:
        print(f"attribution calibration failed: {error}", file=sys.stderr)
        return 2
    print(bytes_identity(encode_record(report)))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
