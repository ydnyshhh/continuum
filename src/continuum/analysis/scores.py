"""Estimate bounded contrasts over declared observations or audited local outcomes."""

from collections import Counter, defaultdict
from collections.abc import Iterable, Sequence
from math import fsum, hypot, sqrt
from random import Random
from statistics import mean, stdev
from typing import Literal

from ..core.canonical import json_bytes
from ..core.errors import ArtifactIntegrityError
from ..execution import ActionHorizon, BranchSpec, CheckpointManifest, LocalStore, Outcome
from ..execution.audit import audit
from ..v2 import Invalid, bytes_identity, record_identity
from ._binary import binomial_bounds, difference_interval, require_confidence
from .score_models import (
    ArmScore,
    ClusterScoreReport,
    RootScore,
    ScoreBounds,
    ScoreConfirmation,
    ScoreDesign,
    ScoreEffect,
    ScoreInterval,
    ScoreInvalidCount,
    ScoreObservation,
    ScorePairCoverage,
    ScorePendingAttempt,
    ScoreReport,
    ScoreSample,
    ScoreSelection,
    ScoreTreatment,
    selected_value,
)

_MIN_RESAMPLING_UNITS = 8
type _BootstrapMethod = Literal[
    "arm_percentile", "paired_percentile", "unpaired_percentile", "root_cluster_percentile"
]
type _Rows = dict[int, ScoreObservation]
type _Scores = dict[int, float]


def _options(confidence: float, seed: int, draws: int) -> None:
    require_confidence(confidence)
    if type(seed) is not int or type(draws) is not int or not 100 <= draws <= 20_000:
        raise ValueError("bootstrap requires an integer seed and 100–20,000 draws")


def _mean(values: Sequence[float]) -> float:
    try:
        estimate = fsum(values) / len(values)
    except OverflowError:
        # A finite average can have an unrepresentable intermediate sum.
        return mean(values)
    return min(max(estimate, min(values)), max(values))


def _se(values: Sequence[float]) -> float | None:
    if len(values) < 2:
        return None
    scale = sqrt(len(values))
    return stdev(value / scale for value in values)


def _percentile(sorted_values: list[float], fraction: float) -> float:
    index = fraction * (len(sorted_values) - 1)
    low = int(index)
    weight = index - low
    if not weight:
        return sorted_values[low]
    return sorted_values[low] * (1 - weight) + sorted_values[low + 1] * weight


def _bootstrap(
    values: tuple[float, ...],
    comparison: tuple[float, ...] | None,
    *,
    confidence: float,
    contrasts: int,
    rng: Random,
    draws: int,
    method: _BootstrapMethod,
) -> ScoreInterval | None:
    groups = (values,) if comparison is None else (values, comparison)
    tail = (1 - confidence) / (2 * contrasts)
    if (
        any(len(group) < _MIN_RESAMPLING_UNITS for group in groups)
        or not any(min(group) != max(group) for group in groups)
        or tail * draws < 1
    ):
        return None
    estimates = sorted(
        _mean(rng.choices(values, k=len(values)))
        - (0.0 if comparison is None else _mean(rng.choices(comparison, k=len(comparison))))
        for _ in range(draws)
    )
    return ScoreInterval(
        lower=_percentile(estimates, tail),
        upper=_percentile(estimates, 1 - tail),
        confidence=confidence,
        method=method,
    )


def _sample_identity(sample: ScoreSample) -> str:
    """Bind exact records without requiring a large sample in one wire frame."""
    outcomes = sorted(
        (row.arm, row.repeat, record_identity(row.outcome)) for row in sample.observations
    )
    pending = sorted(
        (
            row.arm,
            row.repeat,
            row.lineage.attempt_id,
            row.lineage.trajectory_id,
            record_identity(row.branch),
        )
        for row in sample.pending
    )
    historical = None if sample.historical is None else record_identity(sample.historical)
    return bytes_identity(
        json_bytes(
            ("score-sample-v2", record_identity(sample.design), outcomes, pending, historical)
        )
    )


def _by_arm(sample: ScoreSample) -> tuple[dict[str, _Rows], dict[str, _Scores]]:
    rows: dict[str, _Rows] = {arm.name: {} for arm in sample.design.arms}
    scores: dict[str, _Scores] = {arm.name: {} for arm in sample.design.arms}
    for row in sorted(sample.observations, key=lambda item: (item.arm, item.repeat)):
        rows[row.arm][row.repeat] = row
        value = selected_value(sample.design.estimand, row.outcome.evaluation)
        if value is not None:
            scores[row.arm][row.repeat] = value
    return rows, scores


def _arm(
    design: ScoreDesign,
    treatment: ScoreTreatment,
    rows: _Rows,
    scores: _Scores,
    *,
    pending_count: int,
    confidence: float,
    rng: Random | None,
    draws: int,
) -> ArmScore:
    values = tuple(scores.values())
    invalid = Counter(
        item.reason
        for row in rows.values()
        if isinstance(item := row.outcome.evaluation.result, Invalid)
    )
    invalid_count = sum(invalid.values())
    n = len(values)
    interval = None
    sampled = design.estimand.sampling != "deterministic"
    if sampled and rng is not None and n:
        if design.estimand.score_family == "binary":
            lower, upper = binomial_bounds(values.count(1.0), n, 1 - confidence)
            interval = ScoreInterval(
                lower=lower, upper=upper, confidence=confidence, method="exact_binomial"
            )
        else:
            interval = _bootstrap(
                values,
                None,
                confidence=confidence,
                contrasts=1,
                rng=rng,
                draws=draws,
                method="arm_percentile",
            )
    lower, upper = design.estimand.bounds
    no_value = design.repeats - n
    return ArmScore(
        treatment=treatment,
        n_planned=design.repeats,
        n_attempted=len(rows) + pending_count,
        n_scored=len(rows) - invalid_count,
        n_valid=n,
        n_invalid=invalid_count,
        n_missing_measure=len(rows) - invalid_count - n,
        n_pending=pending_count,
        n_missing=design.repeats - len(rows) - pending_count,
        invalid_reasons=tuple(
            ScoreInvalidCount(reason=reason, count=count)
            for reason, count in sorted(invalid.items())
        ),
        mean=_mean(values) if values else None,
        standard_error=_se(values) if sampled else None,
        interval=interval,
        attrition_bounds=ScoreBounds(
            lower=_mean(values + (lower,) * no_value),
            upper=_mean(values + (upper,) * no_value),
        ),
    )


def _paired_values(
    design: ScoreDesign, original: _Scores, alternative: _Scores
) -> tuple[tuple[float, ...], ScorePairCoverage, ScoreBounds]:
    complete = tuple(sorted(original.keys() & alternative.keys()))
    observed = tuple(alternative[index] - original[index] for index in complete)
    original_only = len(original) - len(complete)
    alternative_only = len(alternative) - len(complete)
    lower, upper = design.estimand.bounds
    bounds = ScoreBounds(
        lower=_mean(
            tuple(
                alternative.get(index, lower) - original.get(index, upper)
                for index in design.repeat_indices
            )
        ),
        upper=_mean(
            tuple(
                alternative.get(index, upper) - original.get(index, lower)
                for index in design.repeat_indices
            )
        ),
    )
    return (
        observed,
        ScorePairCoverage(
            planned=design.repeats,
            complete=len(complete),
            original_only=original_only,
            alternative_only=alternative_only,
            neither=design.repeats - len(complete) - original_only - alternative_only,
        ),
        bounds,
    )


def _effect(
    design: ScoreDesign,
    original: ArmScore,
    alternative: ArmScore,
    scores: dict[str, _Scores],
    *,
    confidence: float,
    rng: Random | None,
    draws: int,
) -> ScoreEffect:
    original_values = scores[original.treatment.name]
    alternative_values = scores[alternative.treatment.name]
    difference = (
        alternative.mean - original.mean
        if original.mean is not None and alternative.mean is not None
        else None
    )
    paired = design.estimand.sampling == "paired"
    interval = None
    error = None
    pairs = None
    separated = (tuple(alternative_values.values()), tuple(original_values.values()))
    if paired:
        paired_values, pairs, bounds = _paired_values(design, original_values, alternative_values)
        effect = _mean(paired_values) if paired_values else None
        error = _se(paired_values)
        if design.estimand.score_family == "binary":
            binary = (
                (paired_values.count(1.0), len(paired_values)),
                (paired_values.count(-1.0), len(paired_values)),
            )
        else:
            binary = None
        bootstrap = (paired_values, None)
    else:
        bounds = ScoreBounds(
            lower=alternative.attrition_bounds.lower - original.attrition_bounds.upper,
            upper=alternative.attrition_bounds.upper - original.attrition_bounds.lower,
        )
        effect = difference
        if original.standard_error is not None and alternative.standard_error is not None:
            error = hypot(original.standard_error, alternative.standard_error)
        if design.estimand.score_family == "binary":
            binary = (
                (separated[0].count(1.0), len(separated[0])),
                (separated[1].count(1.0), len(separated[1])),
            )
        else:
            binary = None
        bootstrap = separated
    if rng is not None and effect is not None and design.estimand.sampling != "deterministic":
        contrasts = len(design.arms) - 1
        if binary is not None:
            exact = difference_interval(*binary, confidence, contrasts, paired=paired)
            interval = ScoreInterval(
                lower=exact.lower,
                upper=exact.upper,
                confidence=exact.confidence,
                method=exact.method,
            )
        else:
            interval = _bootstrap(
                *bootstrap,
                confidence=confidence,
                contrasts=contrasts,
                rng=rng,
                draws=draws,
                method="paired_percentile" if paired else "unpaired_percentile",
            )
    return ScoreEffect(
        contrast=alternative.treatment.name,
        difference_of_arm_means=difference,
        effect=effect,
        standard_error=error,
        interval=interval,
        attrition_bounds=bounds,
        pairs=pairs,
    )


def _discovery_choice(
    arms: Sequence[ArmScore], effects: Sequence[ScoreEffect], *, minimize: bool
) -> tuple[str, float] | None:
    decision_arms = tuple(arm for arm in arms if arm.treatment.kind in ("original", "alternative"))
    if any(arm.n_valid != arm.n_planned for arm in decision_arms):
        return None
    alternatives = {
        arm.treatment.name for arm in decision_arms if arm.treatment.kind == "alternative"
    }
    direction = -1.0 if minimize else 1.0
    values = [
        (effect.contrast, direction * effect.effect)
        for effect in effects
        if effect.contrast in alternatives and effect.effect is not None
    ]
    if not values:
        return None
    chosen, improvement = min(values, key=lambda item: (-item[1], item[0]))
    return chosen, max(0.0, improvement)


def analyze_scores(
    sample: ScoreSample, *, confidence: float = 0.95, seed: int = 0, draws: int = 2_000
) -> ScoreReport:
    """Report valid-measure summaries and bounds over every prespecified slot.

    Percentile intervals are approximate and conditional on the observed valid
    sampling units. Paired intervals resample differences, and independent
    intervals resample the two arms separately. No bootstrap interval is
    reported below eight units per resampled group or for constant groups.
    """
    _options(confidence, seed, draws)
    sample = ScoreSample.model_validate(sample)
    design = sample.design
    rng = Random(seed)
    rows, scores = _by_arm(sample)
    pending = Counter(row.arm for row in sample.pending)
    arms = tuple(
        _arm(
            design,
            treatment,
            rows[treatment.name],
            scores[treatment.name],
            pending_count=pending[treatment.name],
            confidence=confidence,
            rng=rng,
            draws=draws,
        )
        for treatment in design.arms
    )
    effects = tuple(
        _effect(design, arms[0], arm, scores, confidence=confidence, rng=rng, draws=draws)
        for arm in arms[1:]
    )
    choice = (
        None
        if design.cohort == "confirmation"
        else _discovery_choice(
            arms, effects, minimize=design.estimand.measure.direction == "minimize"
        )
    )
    historical = (
        None if sample.historical is None else selected_value(design.estimand, sample.historical)
    )
    notes = [
        "Estimates condition on valid measured outcomes; attrition bounds cover all planned slots.",
        "Missing slots have no recorded attempt; pending attempts have no committed outcome.",
        "Contrast differences use alternative minus original in the declared units.",
        "The caller declares the sampling units, independence and pairing protocol.",
    ]
    if design.estimand.sampling == "paired":
        notes.append("The paired contrast conditions on complete pairs.")
    if design.estimand.sampling != "deterministic":
        notes.append(
            "Contrast intervals use Bonferroni adjustment across prespecified contrasts. "
            "Percentile intervals are approximate and require sufficient resampling units, "
            "variation and tail resolution."
        )
    return ScoreReport(
        design_id=record_identity(design),
        sample_id=_sample_identity(sample),
        estimand=design.estimand,
        historical_value=historical,
        arms=arms,
        effects=effects,
        selected_from_sample=None if choice is None else choice[0],
        tested_regret=None if choice is None else choice[1],
        bootstrap_seed=seed,
        bootstrap_draws=draws,
        limitations=tuple(notes),
    )


def _lineage_ids(sample: ScoreSample) -> set[tuple[str, str]]:
    ids: set[tuple[str, str]] = set()
    lineages = (
        *(observation.outcome.lineage for observation in sample.observations),
        *(pending.lineage for pending in sample.pending),
    )
    for lineage in lineages:
        if lineage.branch_id is not None:
            ids.add(("branch", lineage.branch_id))
        ids.add(("attempt", lineage.attempt_id))
        ids.add(("trajectory", lineage.trajectory_id))
    return ids


def freeze_score_selection(
    discovery: ScoreSample,
    *,
    confirmation_namespace: str,
    confirmation_repeats: int,
    confidence: float = 0.95,
    seed: int = 0,
    draws: int = 2_000,
) -> ScoreSelection:
    """Freeze the best observed alternative for a distinct, sampled holdout."""
    design = ScoreDesign.model_validate(discovery.design)
    if design.cohort != "discovery" or design.sample_namespace == confirmation_namespace:
        raise ValueError("confirmation requires a sampled discovery and a distinct namespace")
    report = analyze_scores(discovery, confidence=confidence, seed=seed, draws=draws)
    if report.selected_from_sample is None:
        raise ValueError("selection requires complete measured decision-arm discovery data")
    selection = ScoreSelection(
        discovery_design_id=report.design_id,
        discovery_sample_id=report.sample_id,
        chosen=report.selected_from_sample,
        confirmation_namespace=confirmation_namespace,
        confirmation_repeats=confirmation_repeats,
        confidence=confidence,
        bootstrap_seed=seed,
        bootstrap_draws=draws,
    )
    _holdout_design(design, selection)
    return selection


def _holdout_design(design: ScoreDesign, selection: ScoreSelection) -> ScoreDesign:
    chosen = next(arm for arm in design.arms if arm.name == selection.chosen)
    return ScoreDesign(
        estimand=design.estimand,
        root_id=design.root_id,
        state_id=design.state_id,
        cut=design.cut,
        sample_namespace=selection.confirmation_namespace,
        arms=(design.arms[0], chosen),
        repeats=selection.confirmation_repeats,
        first_repeat=design.repeat_indices.stop,
        cohort="confirmation",
        selection_id=record_identity(selection),
        action_horizon=design.action_horizon,
    )


def score_confirmation_design(discovery: ScoreSample, selection: ScoreSelection) -> ScoreDesign:
    selected = ScoreSelection.model_validate(selection)
    expected = freeze_score_selection(
        discovery,
        confirmation_namespace=selected.confirmation_namespace,
        confirmation_repeats=selected.confirmation_repeats,
        confidence=selected.confidence,
        seed=selected.bootstrap_seed,
        draws=selected.bootstrap_draws,
    )
    if selected != expected:
        raise ValueError("selection differs from the frozen discovery decision")
    return _holdout_design(discovery.design, selected)


def confirm_scores(
    discovery: ScoreSample, selection: ScoreSelection, holdout: ScoreSample
) -> ScoreConfirmation:
    """Evaluate the selected contrast with a disjoint, frozen confirmation cohort."""
    holdout = ScoreSample.model_validate(holdout)
    if holdout.design != score_confirmation_design(discovery, selection):
        raise ValueError("holdout does not match the preregistered score design")
    discovery_horizon, holdout_horizon = discovery.action_horizon, holdout.action_horizon
    if holdout_horizon != discovery_horizon:
        if discovery_horizon is not None and holdout_horizon is not None:
            raise ValueError("holdout action horizon differs from discovery")
        # The frozen design binds both cohorts to the same immutable cut. Recheck
        # a legacy sample against the inferred uncapped horizon of that cut.
        legacy = discovery if discovery_horizon is None else holdout
        ScoreSample.model_validate(
            legacy.model_copy(
                update={"uncapped_source_horizon": discovery_horizon or holdout_horizon}
            )
        )
    if _lineage_ids(discovery) & _lineage_ids(holdout):
        raise ValueError("confirmation must contain independently identified outcomes")
    report = analyze_scores(
        holdout,
        confidence=selection.confidence,
        seed=selection.bootstrap_seed,
        draws=selection.bootstrap_draws,
    )
    effect = report.effects[0]
    interval = effect.interval
    minimize = holdout.design.estimand.measure.direction == "minimize"
    supports = interval is not None and (interval.upper < 0 if minimize else interval.lower > 0)
    return ScoreConfirmation(
        selection_id=record_identity(selection),
        confirmation_sample_id=report.sample_id,
        effect=effect,
        confirms_improvement=supports and all(arm.n_valid == arm.n_planned for arm in report.arms),
    )


def _cluster_panel(
    samples: Iterable[ScoreSample], alternative: str
) -> tuple[ScoreDesign, tuple[RootScore, ...]]:
    source = tuple(ScoreSample.model_validate(sample) for sample in samples)
    if not source:
        raise ValueError("root aggregation requires score samples")
    first = source[0].design
    horizon = source[0].action_horizon
    target = next(
        (arm for arm in first.arms if arm.name == alternative and arm.kind == "alternative"), None
    )
    if target is None:
        raise ValueError("root aggregation requires a named alternative")
    states: set[tuple[str, str]] = set()
    checkpoints: set[str] = set()
    namespaces: set[str] = set()
    lineage: set[tuple[str, str]] = set()
    values: dict[str, list[float]] = defaultdict(list)
    bounds: dict[str, list[ScoreBounds]] = defaultdict(list)
    ordered = sorted(source, key=lambda sample: (sample.design.root_id, sample.design.state_id))
    for sample in ordered:
        design = sample.design
        state = (design.root_id, design.state_id)
        identities = _lineage_ids(sample)
        if (
            design.estimand != first.estimand
            or design.cohort != first.cohort
            or design.arms[0] != first.arms[0]
            or target not in design.arms
        ):
            raise ValueError(
                "root aggregation requires a common estimand and intervention contrast"
            )
        if sample.action_horizon != horizon:
            raise ValueError("root aggregation requires a common action horizon")
        if (
            state in states
            or design.cut.digest in checkpoints
            or design.sample_namespace in namespaces
            or lineage & identities
        ):
            raise ValueError("duplicate state, namespace or execution lineage in root aggregation")
        states.add(state)
        checkpoints.add(design.cut.digest)
        namespaces.add(design.sample_namespace)
        lineage.update(identities)
        rows, scores = _by_arm(sample)
        pending = Counter(row.arm for row in sample.pending)
        original = design.arms[0]
        a = _arm(
            design,
            original,
            rows[original.name],
            scores[original.name],
            pending_count=pending[original.name],
            confidence=0.95,
            rng=None,
            draws=0,
        )
        b = _arm(
            design,
            target,
            rows[target.name],
            scores[target.name],
            pending_count=pending[target.name],
            confidence=0.95,
            rng=None,
            draws=0,
        )
        contrast = _effect(design, a, b, scores, confidence=0.95, rng=None, draws=0)
        bounds[design.root_id].append(contrast.attrition_bounds)
        if a.n_valid == b.n_valid == design.repeats and contrast.effect is not None:
            values[design.root_id].append(contrast.effect)
    return first, tuple(
        RootScore(
            root_id=root,
            n_planned_states=len(boxes),
            n_complete_states=len(values[root]),
            effect=_mean(values[root]) if values[root] else None,
            attrition_bounds=ScoreBounds(
                lower=_mean(tuple(box.lower for box in boxes)),
                upper=_mean(tuple(box.upper for box in boxes)),
            ),
        )
        for root, boxes in sorted(bounds.items())
    )


def cluster_score_effect(
    samples: Iterable[ScoreSample],
    alternative: str,
    *,
    confidence: float = 0.95,
    seed: int = 0,
    draws: int = 2_000,
) -> ClusterScoreReport:
    """Macro-average state contrasts within roots, then resample complete roots.

    The point and interval use complete states within included roots. The
    separate planned-panel attrition bounds weight every supplied planned state
    within its root and every root equally. Root independence is a declared
    design assumption.
    """
    _options(confidence, seed, draws)
    first, roots = _cluster_panel(samples, alternative)
    values = tuple(root.effect for root in roots if root.effect is not None)
    sampled = first.estimand.sampling != "deterministic"
    interval = (
        _bootstrap(
            values,
            None,
            confidence=confidence,
            contrasts=1,
            rng=Random(seed),
            draws=draws,
            method="root_cluster_percentile",
        )
        if sampled
        else None
    )
    return ClusterScoreReport(
        estimand=first.estimand,
        contrast=alternative,
        roots=roots,
        n_roots_total=len(roots),
        n_roots_included=len(values),
        n_states_total=sum(root.n_planned_states for root in roots),
        n_states_included=sum(root.n_complete_states for root in roots),
        effect=_mean(values) if values else None,
        standard_error=_se(values) if sampled else None,
        interval=interval,
        attrition_bounds=ScoreBounds(
            lower=_mean(tuple(root.attrition_bounds.lower for root in roots)),
            upper=_mean(tuple(root.attrition_bounds.upper for root in roots)),
        ),
        bootstrap_seed=seed,
        bootstrap_draws=draws,
    )


def load_audited_scores(store: LocalStore, design: ScoreDesign) -> ScoreSample:
    """Read an audited v2 journal and match branch outcomes to exact trial slots.

    An attempt without a committed outcome is pending, and a slot with no
    recorded attempt is missing. Multiple recorded attempts for one slot are
    rejected rather than selecting among retries.
    """
    design = ScoreDesign.model_validate(design)
    cut = store.get(CheckpointManifest, design.cut)
    if cut.policy.identity != design.estimand.policy or cut.evaluator != design.estimand.evaluator:
        raise ArtifactIntegrityError("score estimand differs from the published checkpoint binding")
    if design.estimand.domain != cut.domain:
        raise ArtifactIntegrityError("score domain differs from the published checkpoint domain")
    if (
        design.action_horizon is not None
        and design.action_horizon.source_remaining_actions != cut.remaining_actions
    ):
        raise ArtifactIntegrityError("score action horizon differs from the published checkpoint")
    events = audit(store, cut.lineage.experiment_id)
    if not any(event.kind == "checkpoint" and event.subject == design.cut for event in events):
        raise ArtifactIntegrityError("score cut is absent from the authoritative execution journal")
    committed = {
        event.lineage.attempt_id: event.subject
        for event in events
        if event.kind == "outcome" and event.subject is not None
    }
    arms = {arm.intervention_id: arm for arm in design.arms}
    rows: list[ScoreObservation] = []
    pending: list[ScorePendingAttempt] = []
    historical_ref = committed.get(cut.lineage.attempt_id)
    historical = None if historical_ref is None else store.get(Outcome, historical_ref).evaluation
    key = record_identity(design)
    for event in events:
        if event.kind != "branch_created" or event.subject is None:
            continue
        branch = store.get(BranchSpec, event.subject)
        if branch.parent_cut != design.cut or branch.replicate not in design.repeat_indices:
            continue
        candidate = ScoreTreatment.from_intervention("matched", branch.intervention)
        if (arm := arms.get(candidate.intervention_id)) is None:
            continue
        if arm.kind != candidate.kind:
            raise ArtifactIntegrityError("declared score treatment kind differs from the branch")
        outcome_ref = committed.get(event.lineage.attempt_id)
        if outcome_ref is None:
            pending.append(
                ScorePendingAttempt(
                    design_id=key,
                    arm=arm.name,
                    repeat=branch.replicate,
                    branch=branch,
                    lineage=event.lineage,
                )
            )
        else:
            rows.append(
                ScoreObservation(
                    design_id=key,
                    arm=arm.name,
                    repeat=branch.replicate,
                    branch=branch,
                    outcome=store.get(Outcome, outcome_ref),
                )
            )
    return ScoreSample(
        design=design,
        observations=tuple(sorted(rows, key=lambda row: (row.arm, row.repeat))),
        pending=tuple(sorted(pending, key=lambda row: (row.arm, row.repeat))),
        historical=historical,
        uncapped_source_horizon=(
            ActionHorizon(
                declared_limit=None,
                source_remaining_actions=cut.remaining_actions,
                effective_actions=cut.remaining_actions,
            )
            if design.action_horizon is None
            else None
        ),
    )
