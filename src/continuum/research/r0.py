"""Read, reproduce, and ablate M8 finite-state evidence at registered prefixes."""

from collections import defaultdict
from decimal import Decimal
from math import sqrt
from pathlib import Path
from statistics import fmean
from typing import Annotated

from pydantic import Field

from ..analysis.estimates import analyze, confirm, confirmation_design, freeze_selection
from ..analysis.models import FixedDesign, FixedSample, RawOutcome
from ..analysis.r0 import (
    ARMS,
    Cut,
    R0Protocol,
    R0Report,
    cuts,
    discovery_design,
    exact_q,
    simulate_rollout,
)
from ..core.canonical import decode, digest, encode, identity, json_bytes
from ..core.errors import ArtifactIntegrityError
from ..core.models import VersionedRecord
from .records import file_sha, root_interval, rows


class Settings(VersionedRecord):
    seed: int
    roots: Annotated[int, Field(ge=1, le=50)]
    prefixes: tuple[int, ...]
    bootstrap_repeats: Annotated[int, Field(ge=100, le=10_000)]
    max_q_mae: float


def _key(*values: object) -> str:
    return digest(json_bytes(values))


def _ranks(values: list[float]) -> list[float]:
    return [
        sum(other < value for other in values) + (sum(other == value for other in values) - 1) / 2
        for value in values
    ]


def _spearman(estimates: list[float], expected: list[float]) -> float | None:
    a, b = _ranks(estimates), _ranks(expected)
    am, bm = fmean(a), fmean(b)
    denominator = sqrt(sum((x - am) ** 2 for x in a) * sum((y - bm) ** 2 for y in b))
    return (
        sum((x - am) * (y - bm) for x, y in zip(a, b, strict=True)) / denominator
        if denominator
        else None
    )


def _credit(estimates: list[float], expected: list[float]) -> float:
    selected = [i for i, value in enumerate(estimates) if value == max(estimates)]
    return sum(expected[i] == max(expected) for i in selected) / len(selected)


def _interval_covers(lower: float, upper: float, target: float) -> bool:
    # Canonical exact probabilities here are binary fractions.
    return Decimal(str(lower)) <= Decimal(str(target)) <= Decimal(str(upper))


def audit(source: Path, settings: Settings) -> dict[str, object]:
    if settings.prefixes != tuple(sorted(set(settings.prefixes))) or not settings.prefixes:
        raise ValueError("R0 prefixes must be unique and increasing")
    if min(settings.prefixes) < 2:
        raise ValueError("R0 prefixes require at least two matched continuations")
    protocol = decode(R0Protocol, (source / "protocol.json").read_bytes())
    if (protocol.roots, protocol.repeats, protocol.seed, protocol.primary_max_q_mae) != (
        settings.roots,
        settings.prefixes[-1],
        settings.seed,
        settings.max_q_mae,
    ):
        raise ArtifactIntegrityError("R0 fixture protocol differs from the registered study")
    report = decode(R0Report, (source / "report.json").read_bytes())
    designs: dict[str, FixedDesign] = {}
    for plan in rows(source / "plans.jsonl", FixedDesign):
        plan_id = identity(plan)
        if plan_id in designs:
            raise ArtifactIntegrityError("R0 source contains a duplicate design")
        designs[plan_id] = plan
    observed: dict[str, list[RawOutcome]] = defaultdict(list)
    for outcome in rows(source / "outcomes.jsonl", RawOutcome):
        observed[outcome.design_id].append(outcome)
    grouped: dict[str, list[tuple[Cut, FixedSample]]] = defaultdict(list)
    confirmations = source / "confirmations.jsonl"
    exact_results = source / "exact.jsonl"
    n_confirmed = n_false_confirmed = n_outcomes = n_invalid = 0
    with confirmations.open("rb") as reported, exact_results.open("rb") as oracle:
        expected_cuts = (
            cut
            for ordinal in range(protocol.roots)
            for cut in cuts(_key("r0_root", protocol.seed, ordinal))
        )
        for cut, expected in zip(rows(source / "cuts.jsonl", Cut), expected_cuts, strict=True):
            if cut != expected:
                raise ArtifactIntegrityError(
                    "R0 finite-state cut differs from the registered design"
                )
            plan = discovery_design(protocol, cut)
            discovery = _check_sample(cut, plan, designs, observed)
            selection = freeze_selection(
                discovery,
                confirmation_namespace=_key(
                    "r0_stream", protocol.seed, plan.state_id, "confirmation"
                ),
                confirmation_repeats=protocol.repeats,
            )
            holdout = _check_sample(
                cut, confirmation_design(discovery, selection), designs, observed
            )
            held = confirm(discovery, selection, holdout)
            evidence = json_bytes(
                {
                    "selection": selection.model_dump(mode="json"),
                    "report": held.model_dump(mode="json"),
                }
            )
            truth = {arm.name: str(exact_q(cut, arm)) for arm in ARMS}
            if (
                reported.readline() != evidence + b"\n"
                or oracle.readline()
                != json_bytes({"design_id": identity(plan), "q": truth}) + b"\n"
            ):
                raise ArtifactIntegrityError("R0 exact truth or confirmation evidence differs")
            exact_effect = exact_q(cut, ARMS[1]) - exact_q(cut, ARMS[0])
            n_confirmed += held.positive_effect and exact_effect > 0
            n_false_confirmed += held.positive_effect and exact_effect == 0
            for sample in (discovery, holdout):
                n_outcomes += len(sample.outcomes)
                n_invalid += sum(row.invalid_reason is not None for row in sample.outcomes)
            grouped[cut.root_id].append((cut, discovery))
        if designs or observed or reported.read(1) or oracle.read(1):
            raise ArtifactIntegrityError(
                "R0 outcome, plan or auxiliary evidence has unexpected rows"
            )
    curves: list[dict[str, object]] = []
    for prefix in settings.prefixes:
        root_stats = [_score_root(samples, prefix) for samples in grouped.values()]
        curves.append(_aggregate(prefix, root_stats, settings))
    q_mae = curves[-1]["mean_q_mae"]
    # Prefix scoring verifies that both controls match every original reward.
    negative_control_effect = 0.0
    if (
        len(grouped) != report.roots
        or report.states != sum(len(samples) for samples in grouped.values())
        or n_outcomes != report.observed_outcomes
        or n_confirmed != report.confirmed_positive
        or n_false_confirmed != report.zero_effect_confirmations
        or n_invalid != report.invalid_outcomes
        or negative_control_effect != report.maximum_negative_control_effect
        or q_mae != report.exact_q_mae
        or not isinstance(q_mae, float)
        or not protocol.passes_gate(
            q_mae=q_mae,
            negative_control_effect=negative_control_effect,
            invalid_outcomes=n_invalid,
            zero_effect_confirmations=n_false_confirmed,
        )
        or not report.gate_passed
    ):
        raise ArtifactIntegrityError("R0 analytical replay did not reproduce the gate")
    return {
        "schema_version": 1,
        "source_report": file_sha(source / "report.json"),
        "protocol_id": identity(protocol),
        "roots": report.roots,
        "states": report.states,
        "observed_outcomes": n_outcomes,
        "invalid_outcomes": n_invalid,
        "confirmation_positives": n_confirmed,
        "zero_effect_confirmations": n_false_confirmed,
        "provider_calls": 0,
        "charged_actions": n_outcomes * 2,
        "curves": curves,
    }


def _check_sample(
    cut: Cut,
    design: FixedDesign,
    designs: dict[str, FixedDesign],
    observed: dict[str, list[RawOutcome]],
) -> FixedSample:
    plan_id = identity(design)
    if designs.pop(plan_id, None) != design or plan_id not in observed:
        raise ArtifactIntegrityError("R0 raw sample is missing its fixed plan")
    sample = FixedSample(design=design, outcomes=tuple(observed.pop(plan_id)))
    expected = tuple(
        simulate_rollout(encode(cut), design, arm, repeat)
        for arm in design.arms
        for repeat in range(design.repeats)
    )
    if sample.outcomes != expected:
        raise ArtifactIntegrityError("R0 raw outcomes do not replay from their declared state")
    return sample


def _score_root(samples: list[tuple[Cut, FixedSample]], prefix: int) -> dict[str, float | None]:
    sq_error: list[float] = []
    abs_error: list[float] = []
    q_coverage: list[bool] = []
    effect_errors: list[float] = []
    effect_coverage: list[bool] = []
    null_false: list[bool] = []
    signs: list[bool] = []
    estimates: list[float] = []
    truths: list[float] = []
    terminal_only: list[float] = []
    family_errors: dict[str, float] = {}
    for cut, sample in samples:
        observed = tuple(row for row in sample.outcomes if row.repeat < prefix)
        result = analyze(FixedSample(design=sample.design, outcomes=observed))
        truth = {arm.name: float(exact_q(cut, arm)) for arm in ARMS}
        for arm in result.arms:
            oracle = truth[arm.treatment.name]
            if arm.q is None or arm.interval is None:
                raise ArtifactIntegrityError("sample prefix lacks a declared treatment or interval")
            error = arm.q - oracle
            sq_error.append(error * error)
            abs_error.append(abs(error))
            q_coverage.append(_interval_covers(arm.interval.lower, arm.interval.upper, oracle))
        effect = next(item for item in result.effects if item.alternative == "alternative")
        if effect.effect is None or effect.interval is None:
            raise ArtifactIntegrityError("R0 declared pairing did not yield an effect interval")
        true_effect = truth["alternative"] - truth["original"]
        estimates.append(effect.effect)
        truths.append(true_effect)
        effect_errors.append((effect.effect - true_effect) ** 2)
        family_errors[cut.family] = abs(effect.effect - true_effect)
        effect_coverage.append(
            _interval_covers(effect.interval.lower, effect.interval.upper, true_effect)
        )
        if true_effect:
            signs.append(effect.effect > 0)
        else:
            null_false.append(effect.interval.lower > 0 or effect.interval.upper < 0)
        original = [row.reward for row in observed if row.arm == "original"]
        for control in ("noop", "equivalent"):
            if [row.reward for row in observed if row.arm == control] != original:
                raise ArtifactIntegrityError("R0 control differs from the matched original")
        terminal_only.append(1.0 if original[0] == 0 else 0.0)
    natural = [float(index) for index in range(len(samples))]
    random_order = [
        float(int(_key("r0_rank", samples[0][0].root_id, index)[7:19], 16))
        for index in range(len(samples))
    ]
    return {
        "q_mse": fmean(sq_error),
        "q_mae": fmean(abs_error),
        "q_interval_coverage": fmean(q_coverage),
        "effect_mse": fmean(effect_errors),
        "effect_interval_coverage": fmean(effect_coverage),
        "effect_sign_accuracy": fmean(signs),
        "null_effect_false_positive_fraction": fmean(null_false),
        "rank_spearman": _spearman(estimates, truths),
        "top_one_replay": _credit(estimates, truths),
        "top_one_terminal_only": _credit(terminal_only, truths),
        "top_one_earliest": _credit(list(reversed(natural)), truths),
        "top_one_latest": _credit(natural, truths),
        "top_one_random": _credit(random_order, truths),
        "top_one_oracle": _credit(truths, truths),
        **{f"effect_mae_{family}": error for family, error in family_errors.items()},
    }


def _aggregate(
    prefix: int, roots: list[dict[str, float | None]], settings: Settings
) -> dict[str, object]:
    result: dict[str, object] = {"prefix": prefix}
    for metric in roots[0]:
        available = [root[metric] for root in roots if root[metric] is not None]
        numbers = [value for value in available if value is not None]
        result[f"roots_{metric}"] = len(numbers)
        if metric.endswith("_mse"):
            label = metric.replace("_mse", "_rmse")
            result[f"mean_{label}"] = sqrt(fmean(numbers))
            result[f"root_interval_{label}"] = (
                root_interval(
                    numbers, repeats=settings.bootstrap_repeats, seed=settings.seed, rmse=True
                )
                if len(numbers) > 1
                else None
            )
        else:
            result[f"mean_{metric}"] = fmean(numbers) if numbers else None
            result[f"root_interval_{metric}"] = (
                root_interval(numbers, repeats=settings.bootstrap_repeats, seed=settings.seed)
                if len(numbers) > 1
                else None
            )
    return result
