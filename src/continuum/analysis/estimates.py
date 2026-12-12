"""Descriptive and finite-sample estimates from predeclared binary outcomes."""

from collections import Counter, defaultdict
from functools import lru_cache
from math import comb, fsum, isfinite, sqrt
from random import Random
from statistics import stdev

from ..core.canonical import digest, identity, json_bytes
from ..core.models import Reward
from .models import (
    AnalysisReport,
    ArmEstimate,
    ClusterReport,
    ConfidenceInterval,
    ConfirmationReport,
    EffectEstimate,
    FixedDesign,
    FixedSample,
    Interval,
    InvalidCount,
    PairCoverage,
    RawOutcome,
    RootValue,
    Selection,
    Treatment,
)


def _require_confidence(confidence: float) -> None:
    if not isfinite(confidence) or not 0.5 <= confidence <= 0.999:
        raise ValueError("confidence must lie in [0.5, 0.999]")


@lru_cache(maxsize=4096)
def _binomial_bounds(successes: int, n: int, alpha: float) -> tuple[float, float]:
    """Equal-tailed Clopper–Pearson bounds using binomial-tail inversion."""

    def lower(count: int) -> float:
        if count == 0:
            return 0.0
        coefficients = tuple(comb(n, k) for k in range(count, n + 1))
        low, high = 0.0, 1.0
        for _ in range(55):
            p = (low + high) / 2
            tail = fsum(
                coefficient * p**k * (1 - p) ** (n - k)
                for k, coefficient in enumerate(coefficients, start=count)
            )
            if tail < alpha / 2:
                low = p
            else:
                high = p
        return low

    return lower(successes), 1 - lower(n - successes)


def _arm_estimate(
    treatment: Treatment,
    rows: dict[int, RawOutcome],
    plan: FixedDesign,
    confidence: float,
) -> ArmEstimate:
    rewards: tuple[Reward, ...] = tuple(
        row.reward for _, row in sorted(rows.items()) if row.reward is not None
    )
    invalid = Counter(row.invalid_reason for row in rows.values() if row.invalid_reason is not None)
    n = len(rewards)
    successes = sum(rewards)
    interval = None
    if n and plan.sampling != "deterministic":
        lower, upper = _binomial_bounds(successes, n, 1 - confidence)
        interval = ConfidenceInterval(
            lower=lower, upper=upper, confidence=confidence, method="exact_binomial"
        )
    sd = stdev(rewards) if n > 1 else None
    return ArmEstimate(
        treatment=treatment,
        n_planned=plan.repeats,
        n_attempted=len(rows),
        n_completed=sum(row.terminal_id is not None for row in rows.values()),
        n_valid=n,
        n_invalid=len(rows) - n,
        n_missing=plan.repeats - len(rows),
        invalid_reasons=tuple(
            InvalidCount(reason=reason, count=count) for reason, count in sorted(invalid.items())
        ),
        rewards=rewards,
        successes=successes,
        score_range=(min(rewards), max(rewards)) if rewards else None,
        q=successes / n if n else None,
        standard_deviation=sd,
        standard_error=sd / sqrt(n)
        if sd is not None and plan.sampling != "deterministic"
        else None,
        interval=interval,
        attrition_bounds=Interval(
            lower=successes / plan.repeats,
            upper=(successes + plan.repeats - n) / plan.repeats,
        ),
    )


def _difference_interval(
    a: tuple[int, int],
    b: tuple[int, int],
    confidence: float,
    contrasts: int,
    *,
    paired: bool,
) -> ConfidenceInterval:
    # Union-bound both marginal intervals for every reported contrast.
    alpha = (1 - confidence) / (2 * contrasts)
    lo_a, hi_a = _binomial_bounds(*a, alpha)
    lo_b, hi_b = _binomial_bounds(*b, alpha)
    return ConfidenceInterval(
        lower=lo_a - hi_b,
        upper=hi_a - lo_b,
        confidence=confidence,
        method="bonferroni_paired_win_loss" if paired else "bonferroni_binomial_difference",
    )


def _paired_effect(
    original: dict[int, RawOutcome],
    alternate: dict[int, RawOutcome],
    arm: ArmEstimate,
    difference: float | None,
    repeats: int,
    confidence: float,
    contrasts: int,
) -> EffectEstimate:
    complete: list[int] = []
    differences: list[int] = []
    original_only = alternative_only = neither = 0
    lower = upper = 0
    for index in range(repeats):
        o = original[index].reward if index in original else None
        a = alternate[index].reward if index in alternate else None
        if o is not None and a is not None:
            complete.append(index)
            differences.append(a - o)
            lower += a - o
            upper += a - o
        elif o is not None:
            original_only += 1
            lower -= o
            upper += 1 - o
        elif a is not None:
            alternative_only += 1
            lower += a - 1
            upper += a
        else:
            neither += 1
            lower -= 1
            upper += 1
    n = len(complete)
    wins, losses = differences.count(1), differences.count(-1)
    return EffectEstimate(
        alternative=arm.treatment.name,
        difference_of_arm_means=difference,
        effect=sum(differences) / n if n else None,
        standard_error=stdev(differences) / sqrt(n) if n > 1 else None,
        interval=_difference_interval((wins, n), (losses, n), confidence, contrasts, paired=True)
        if n
        else None,
        attrition_bounds=Interval(lower=lower / repeats, upper=upper / repeats),
        pairs=PairCoverage(
            planned=repeats,
            complete=n,
            original_only=original_only,
            alternative_only=alternative_only,
            neither=neither,
            wins=wins,
            losses=losses,
            ties=differences.count(0),
            complete_repeats=tuple(complete),
        ),
    )


def _effect(
    original: ArmEstimate,
    arm: ArmEstimate,
    by_arm: dict[str, dict[int, RawOutcome]],
    plan: FixedDesign,
    confidence: float,
) -> EffectEstimate:
    difference = arm.q - original.q if arm.q is not None and original.q is not None else None
    contrasts = len(plan.arms) - 1
    if plan.sampling == "paired":
        return _paired_effect(
            by_arm[original.treatment.name],
            by_arm[arm.treatment.name],
            arm,
            difference,
            plan.repeats,
            confidence,
            contrasts,
        )
    interval = se = None
    if plan.sampling == "independent" and arm.n_valid and original.n_valid:
        interval = _difference_interval(
            (arm.successes, arm.n_valid),
            (original.successes, original.n_valid),
            confidence,
            contrasts,
            paired=False,
        )
        if arm.standard_error is not None and original.standard_error is not None:
            se = sqrt(arm.standard_error**2 + original.standard_error**2)
    return EffectEstimate(
        alternative=arm.treatment.name,
        difference_of_arm_means=difference,
        effect=difference,
        standard_error=se,
        interval=interval,
        attrition_bounds=Interval(
            lower=arm.attrition_bounds.lower - original.attrition_bounds.upper,
            upper=arm.attrition_bounds.upper - original.attrition_bounds.lower,
        ),
        pairs=None,
    )


def analyze(sample: FixedSample, *, confidence: float = 0.95) -> AnalysisReport:
    """Estimate prespecified comparisons while retaining the fixed slot denominator."""
    _require_confidence(confidence)
    design = sample.design
    by_arm: dict[str, dict[int, RawOutcome]] = {arm.name: {} for arm in design.arms}
    for row in sample.outcomes:
        by_arm[row.arm][row.repeat] = row
    arms = tuple(_arm_estimate(t, by_arm[t.name], design, confidence) for t in design.arms)
    effects = tuple(_effect(arms[0], arm, by_arm, design, confidence) for arm in arms[1:])
    decision_arms = tuple(arm for arm in arms if arm.treatment.kind in ("original", "alternative"))
    observed = [
        arm for arm in decision_arms if arm.treatment.kind == "alternative" and arm.q is not None
    ]
    chosen = (
        min(observed, key=lambda arm: (-(arm.q or 0), arm.treatment.name)) if observed else None
    )
    regret = None
    if design.cohort != "confirmation" and all(
        arm.n_valid == design.repeats for arm in decision_arms
    ):
        if chosen is not None and chosen.q is not None and arms[0].q is not None:
            regret = max(0.0, chosen.q - arms[0].q)
    notes = [
        "Q conditions on valid rewards. Attrition bounds retain every scheduled slot.",
        "Tested regret is exploratory and limited to the tested actions.",
    ]
    if design.evidence_scope == "declared_sample":
        notes.append("The supplied sample declares its evidence and sampling design.")
    if design.sampling == "deterministic":
        notes.append("Repeat identity provides descriptive replication of a deterministic fixture.")
    else:
        notes.append("Confidence intervals require the declared sampling assumptions.")
    if design.sampling == "paired":
        notes.append("Paired effects use complete aligned pairs. Arm Q uses available rewards.")
    return AnalysisReport(
        design_id=identity(design),
        sample_id=identity(sample),
        cohort=design.cohort,
        sampling=design.sampling,
        evidence_scope=design.evidence_scope,
        historical_reward=design.historical_reward,
        original_q=arms[0].q,
        arms=arms,
        effects=effects,
        tested_regret=regret,
        selected_from_sample=chosen.treatment.name
        if chosen is not None and design.cohort != "confirmation"
        else None,
        limitations=tuple(notes),
    )


def freeze_selection(
    discovery: FixedSample,
    *,
    confirmation_namespace: str,
    confirmation_repeats: int,
    confidence: float = 0.95,
) -> Selection:
    design = discovery.design
    if design.cohort != "discovery" or design.sampling == "deterministic":
        raise ValueError("selection requires a sampled discovery cohort")
    if confirmation_namespace == design.sample_namespace:
        raise ValueError("confirmation requires a separate randomization namespace")
    result = analyze(discovery, confidence=confidence)
    if result.tested_regret is None or result.selected_from_sample is None:
        raise ValueError("selection requires complete decision-arm discovery data")
    return Selection(
        discovery_design_id=result.design_id,
        discovery_sample_id=result.sample_id,
        chosen=result.selected_from_sample,
        confirmation_namespace=confirmation_namespace,
        confirmation_repeats=confirmation_repeats,
        confidence=confidence,
    )


def confirmation_design(discovery: FixedSample, selection: Selection) -> FixedDesign:
    expected = freeze_selection(
        discovery,
        confirmation_namespace=selection.confirmation_namespace,
        confirmation_repeats=selection.confirmation_repeats,
        confidence=selection.confidence,
    )
    if selection != expected:
        raise ValueError("selection differs from the frozen discovery decision")
    design = discovery.design
    chosen = next(arm for arm in design.arms if arm.name == selection.chosen)
    selection_id = identity(selection)
    return FixedDesign(
        root_id=design.root_id,
        state_id=design.state_id,
        protocol_id=design.protocol_id,
        source_plan_id=digest(json_bytes(("confirmation", selection_id, design.source_plan_id))),
        sample_namespace=selection.confirmation_namespace,
        cohort="confirmation",
        sampling=design.sampling,
        evidence_scope=design.evidence_scope,
        arms=(design.arms[0], chosen),
        repeats=selection.confirmation_repeats,
        historical_reward=design.historical_reward,
        selection_id=selection_id,
    )


def confirm(
    discovery: FixedSample, selection: Selection, holdout: FixedSample
) -> ConfirmationReport:
    if holdout.design != confirmation_design(discovery, selection):
        raise ValueError("holdout does not match the preregistered confirmation design")
    for left, right in (
        ({r.rollout_id for r in discovery.outcomes}, {r.rollout_id for r in holdout.outcomes}),
        ({r.attempt_id for r in discovery.outcomes}, {r.attempt_id for r in holdout.outcomes}),
        ({r.outcome_id for r in discovery.outcomes}, {r.outcome_id for r in holdout.outcomes}),
    ):
        if left & right:
            raise ValueError("confirmation must contain independent outcome and attempt identities")
    report = analyze(holdout, confidence=selection.confidence)
    effect = report.effects[0]
    complete = all(arm.n_valid == holdout.design.repeats for arm in report.arms)
    return ConfirmationReport(
        selection_id=identity(selection),
        confirmation_sample_id=report.sample_id,
        effect=effect,
        positive_effect=bool(
            complete and effect.interval is not None and effect.interval.lower > 0
        ),
    )


def cluster_effect(
    samples: tuple[FixedSample, ...],
    alternative: str,
    *,
    confidence: float = 0.95,
    seed: int = 0,
    draws: int = 2_000,
) -> ClusterReport:
    """Macro-average complete state effects within root, then across roots."""
    _require_confidence(confidence)
    if not samples or not 100 <= draws <= 20_000:
        raise ValueError("provide fixed samples and 100–20,000 bootstrap draws")
    first = samples[0].design
    target = next((arm for arm in first.arms if arm.name == alternative), None)
    if target is None or target.kind != "alternative":
        raise ValueError("root aggregation requires a common alternative")
    seen_states: set[tuple[str, str]] = set()
    namespaces: set[str] = set()
    rollout_ids: set[str] = set()
    attempt_ids: set[str] = set()
    outcome_ids: set[str] = set()
    by_root: defaultdict[str, list[float]] = defaultdict(list)
    for sample in samples:
        plan = sample.design
        rollouts = {row.rollout_id for row in sample.outcomes}
        attempts = {row.attempt_id for row in sample.outcomes}
        outcomes = {row.outcome_id for row in sample.outcomes}
        state = (plan.root_id, plan.state_id)
        if (
            plan.protocol_id != first.protocol_id
            or plan.cohort != first.cohort
            or plan.sampling != first.sampling
            or plan.evidence_scope != first.evidence_scope
            or plan.arms[0] != first.arms[0]
            or target not in plan.arms
        ):
            raise ValueError("root aggregation requires the same protocol, sampling and contrast")
        if (
            state in seen_states
            or plan.sample_namespace in namespaces
            or rollout_ids & rollouts
            or attempt_ids & attempts
            or outcome_ids & outcomes
        ):
            raise ValueError("duplicate state, namespace or raw lineage in root aggregation")
        seen_states.add(state)
        namespaces.add(plan.sample_namespace)
        rollout_ids.update(rollouts)
        attempt_ids.update(attempts)
        outcome_ids.update(outcomes)
        values = by_root[plan.root_id]
        report = analyze(sample, confidence=confidence)
        orig = report.arms[0]
        compared = next(arm for arm in report.arms if arm.treatment == target)
        value = next(
            effect.effect for effect in report.effects if effect.alternative == alternative
        )
        if orig.n_valid == plan.repeats and compared.n_valid == plan.repeats and value is not None:
            values.append(value)
    roots = tuple(
        RootValue(root_id=root, states_included=len(effects), effect=fsum(effects) / len(effects))
        for root, effects in sorted(by_root.items())
        if effects
    )
    values = tuple(root.effect for root in roots)
    n = len(values)
    interval = None
    if n >= 8 and len(set(values)) > 1:
        rng = Random(seed)
        replicates = sorted(fsum(rng.choices(values, k=n)) / n for _ in range(draws))
        alpha = (1 - confidence) / 2
        interval = ConfidenceInterval(
            lower=replicates[int(alpha * (draws - 1))],
            upper=replicates[int((1 - alpha) * (draws - 1))],
            confidence=confidence,
            method="root_cluster_percentile",
        )
    return ClusterReport(
        alternative=alternative,
        sampling=first.sampling,
        evidence_scope=first.evidence_scope,
        n_roots_total=len(by_root),
        n_roots_included=n,
        n_states_total=len(samples),
        n_states_included=sum(root.states_included for root in roots),
        effect=fsum(values) / n if n else None,
        standard_error=stdev(values) / sqrt(n) if n > 1 else None,
        interval=interval,
        roots=roots,
        bootstrap_seed=seed,
        bootstrap_draws=draws,
        interval_note=(
            "Conditional root-cluster bootstrap over complete states and included roots."
            if interval is not None
            else "Percentile interval requires eight included roots and varying root effects."
        ),
    )
