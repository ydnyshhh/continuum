"""Goldens and calibration for domain-independent bounded-score inference."""

from importlib import import_module
from math import nextafter
from pathlib import Path
from random import Random
from uuid import uuid4

import pytest

from continuum.analysis import (
    ScoreDesign,
    ScoreEstimand,
    ScoreObservation,
    ScoreSample,
    ScoreTreatment,
    analyze_scores,
    cluster_score_effect,
    confirm_scores,
    freeze_score_selection,
    load_audited_scores,
    score_confirmation_design,
)
from continuum.analysis.scores import _bootstrap
from continuum.execution import (
    ActionHorizon,
    ArtifactIntegrityError,
    BranchSpec,
    Deadline,
    Experiment,
    Intervention,
    Lineage,
    LocalStore,
    Outcome,
)
from continuum.exports import evaluate_execution, export_execution, import_execution
from continuum.v2 import (
    BlobRef,
    ComponentRef,
    Evaluation,
    EvaluatorDescriptor,
    ImplementationRef,
    Invalid,
    InvalidReason,
    MetricDescriptor,
    MetricValue,
    Payload,
    ScalarDescriptor,
    SchemaRef,
    Scored,
    bytes_identity,
    decode_record,
    encode_record,
    record_identity,
)
from continuum.viewer.execution import ExecutionArchive, build_execution_archive

_SCHEMA = SchemaRef(namespace="continuum.tests", name="route", version=1)
_ORIGINAL = Intervention(kind="original")
_ALTERNATIVE = Intervention(
    kind="alternative",
    payload=Payload(kind="action", schema_ref=_SCHEMA, json_text='{"route":"south"}'),
)
_ARMS = (
    ScoreTreatment.from_intervention("original", _ORIGINAL),
    ScoreTreatment.from_intervention("alternative", _ALTERNATIVE),
)
_ACTIONS = {"original": _ORIGINAL, "alternative": _ALTERNATIVE}


def digest(name):
    return bytes_identity(name.encode("utf-8"))


def _ref(name):
    return BlobRef(digest=digest(name), size=3)


def _implementation(name):
    return ImplementationRef(implementation=_SCHEMA, configuration_digest=digest(name))


def _design(
    *,
    repeats=6,
    sampling="paired",
    measure="cost",
    family="bounded_numeric",
    cohort="fixed",
    root="root",
    state="state",
):
    return ScoreDesign(
        estimand=ScoreEstimand(
            domain=_implementation("domain"),
            policy=_implementation("policy"),
            harness=_implementation("harness"),
            context_id=digest("visible-context"),
            resource_budget_id=digest("remaining-budget"),
            evaluator=EvaluatorDescriptor(
                identity=_implementation("scorer"),
                scalar=ScalarDescriptor(
                    name="reward",
                    unit="points",
                    direction="maximize",
                    lower=0.0,
                    upper=1.0,
                ),
                metrics=(
                    MetricDescriptor(
                        name="cost", unit="units", direction="minimize", lower=-4.0, upper=10.0
                    ),
                ),
            ),
            measure_name=measure,
            sampling=sampling,
            score_family=family,
            pairing_id=digest("paired-random-tape") if sampling == "paired" else None,
        ),
        root_id=digest(root),
        state_id=digest(state),
        cut=_ref(root + state),
        sample_namespace=digest(root + state + "-draws"),
        arms=_ARMS,
        repeats=repeats,
        cohort=cohort,
    )


def _row(design, arm, index, value, *, missing=False, reuse=None):
    repeat = index + design.first_repeat
    branch = BranchSpec(
        experiment_id="exp_" + "a" * 32,
        parent_cut=design.cut,
        intervention=_ACTIONS[arm],
        policy=design.estimand.policy,
        evaluator=design.estimand.evaluator.identity,
        replicate=repeat,
    )
    origin = record_identity(branch)
    suffix = origin.removeprefix("sha256:")[:32]
    lineage = Lineage(
        experiment_id=branch.experiment_id,
        trajectory_id="trj_" + suffix,
        branch_id=origin,
        attempt_id=reuse or ("att_" + suffix),
    )
    terminal = ComponentRef(
        component_id="terminal",
        schema_ref=_SCHEMA,
        artifact=_ref("terminal"),
        backend_fingerprint=digest("terminal-backend"),
    )
    invalid = isinstance(value, InvalidReason)
    if invalid:
        result = Invalid(reason=value)
    elif design.estimand.measure_name == "reward":
        result = Scored(scalar=value)
    else:
        result = Scored(
            scalar=0.5, metrics=() if missing else (MetricValue(name="cost", value=value),)
        )
    return ScoreObservation(
        design_id=record_identity(design),
        arm=arm,
        repeat=repeat,
        branch=branch,
        outcome=Outcome(
            lineage=lineage,
            parent_cut=design.cut,
            history_head=None,
            evaluation=Evaluation(
                evaluator=design.estimand.evaluator,
                terminal=None if invalid else terminal,
                result=result,
            ),
            remaining_actions=1 if invalid else 0,
            restore_receipt=None if invalid else _ref("validated-restore"),
        ),
    )


def _sample(design, originals, alternatives):
    rows = tuple(
        _row(design, arm, index, value)
        for arm, values in (("original", originals), ("alternative", alternatives))
        for index, value in enumerate(values)
    )
    return ScoreSample(design=design, observations=rows)


@pytest.mark.parametrize(
    ("value", "repeats", "lower", "upper"),
    [(5e-324, 2, 5e-324, nextafter(5e-324, 1.0)), (0.1, 3, 0.0, 0.1)],
)
def test_finite_means_and_bounds_stay_in_measured_range(value, repeats, lower, upper):
    design = _design(repeats=repeats, sampling="deterministic", measure="reward").model_dump()
    design["estimand"]["evaluator"]["scalar"].update(lower=lower, upper=upper)
    sample = _sample(ScoreDesign.model_validate(design), (value,) * repeats, (value,) * repeats)
    report = analyze_scores(sample)

    for arm in report.arms:
        assert arm.mean == arm.attrition_bounds.lower == arm.attrition_bounds.upper == value


def test_paired_bounded_metric_retains_all_missingness_and_matches_goldens():
    design = _design()
    original = (
        _row(design, "original", 0, 1.0),
        _row(design, "original", 1, 9.0, missing=True),
        _row(design, "original", 2, 5.0),
        _row(design, "original", 4, -2.0),
        _row(design, "original", 5, InvalidReason.INCOMPATIBLE_STATE),
    )
    alternate = (
        _row(design, "alternative", 0, 4.0),
        _row(design, "alternative", 1, 6.0),
        _row(design, "alternative", 2, InvalidReason.CANCELLED),
        _row(design, "alternative", 4, 0.0),
        _row(design, "alternative", 5, 8.0),
    )
    sample = ScoreSample(
        design=design,
        observations=original + alternate,
        historical=original[0].outcome.evaluation,
    )
    report = analyze_scores(sample)
    left, right = report.arms
    assert report.historical_value == 1.0
    assert (left.n_planned, left.n_attempted, left.n_scored, left.n_valid) == (6, 5, 4, 3)
    assert (left.n_invalid, left.n_missing_measure, left.n_missing) == (1, 1, 1)
    assert right.invalid_reasons[0].reason == "cancelled"
    assert left.mean == pytest.approx(4 / 3)
    assert right.mean == 4.5
    assert left.attrition_bounds.lower == pytest.approx(-4 / 3)
    assert right.attrition_bounds.upper == pytest.approx(19 / 3)
    (effect,) = report.effects
    assert effect.difference_of_arm_means == pytest.approx(19 / 6)
    assert effect.effect == 2.5
    assert effect.interval is None
    assert effect.pairs.model_dump() == {
        "planned": 6,
        "complete": 2,
        "original_only": 1,
        "alternative_only": 2,
        "neither": 1,
    }
    assert effect.attrition_bounds.lower == -4.0
    assert effect.attrition_bounds.upper == pytest.approx(23 / 3)
    assert effect.attrition_bounds.lower < 0 < effect.attrition_bounds.upper
    assert report.selected_from_sample is None
    assert decode_record(type(report), encode_record(report)) == report
    assert (
        analyze_scores(
            sample.model_copy(update={"observations": tuple(reversed(sample.observations))})
        )
        == report
    )


def test_binary_is_explicit_and_preserves_exact_small_sample_intervals():
    binary = _design(repeats=4, sampling="independent", measure="reward", family="binary")
    sample = _sample(binary, [0.0] * 4, [1.0] * 4)
    binary_report = analyze_scores(sample)
    assert binary_report.arms[1].interval.method == "exact_binomial"
    assert binary_report.arms[1].interval.lower == pytest.approx(0.025**0.25)
    assert binary_report.effects[0].interval.method == "bonferroni_binomial_difference"
    with pytest.raises(ValueError, match="nonbinary"):
        _sample(binary, [0.0] * 4, [0.4] * 4)
    numeric = _design(repeats=4, sampling="independent", measure="reward")
    numeric_report = analyze_scores(_sample(numeric, [0.0] * 4, [1.0] * 4))
    assert numeric_report.effects[0].interval is None
    assert numeric_report.effects[0].effect == binary_report.effects[0].effect == 1.0


def test_sampling_intervals_use_the_declared_unit_and_ignore_identical_values():
    originals = [float(i) / 4 for i in range(12)]
    alternatives = [value + (1 if i % 2 else -1) for i, value in enumerate(originals)]
    paired = analyze_scores(_sample(_design(repeats=12), originals, alternatives), draws=500)
    assert paired.effects[0].effect == 0.0
    assert paired.effects[0].interval.method == "paired_percentile"
    assert paired.effects[0].interval.lower < 0 < paired.effects[0].interval.upper
    independent = analyze_scores(
        _sample(_design(repeats=12, sampling="independent"), originals, alternatives),
        draws=500,
    )
    assert independent.effects[0].interval.method == "unpaired_percentile"
    assert independent.effects[0].pairs is None
    assert independent.effects[0].interval != paired.effects[0].interval
    constant = analyze_scores(_sample(_design(repeats=12), originals, originals), draws=500)
    assert constant.effects[0].interval is None
    deterministic = analyze_scores(
        _sample(_design(repeats=12, sampling="deterministic"), originals, alternatives),
        draws=500,
    )
    assert deterministic.effects[0].interval is None
    assert deterministic.effects[0].standard_error is None


def test_cluster_equal_root_weighting_and_planned_panel_bounds():
    design_a = _design(repeats=1, root="a", state="a1")
    design_b = _design(repeats=1, root="a", state="a2")
    design_c = _design(repeats=1, root="b", state="b1")
    incomplete = _design(repeats=1, root="c", state="c1")
    a = _sample(design_a, [0.0], [4.0])
    b = _sample(design_b, [0.0], [0.0])
    c = _sample(design_c, [0.0], [6.0])
    d = _sample(incomplete, [0.0], [])
    report = cluster_score_effect((a, b, c, d), "alternative")
    assert report.effect == 4.0
    assert (report.n_roots_total, report.n_roots_included) == (3, 2)
    assert (report.n_states_total, report.n_states_included) == (4, 3)
    assert report.attrition_bounds.lower == pytest.approx(4 / 3)
    assert report.attrition_bounds.upper == pytest.approx(6.0)
    assert report.interval is None
    assert cluster_score_effect((d, c, b, a), "alternative") == report
    with pytest.raises(ValueError, match="duplicate state"):
        cluster_score_effect((a, a), "alternative")
    population = tuple(
        _sample(_design(repeats=1, root=f"root-{i}"), [0.0], [float(i % 5)]) for i in range(10)
    )
    assert (
        cluster_score_effect(population, "alternative", draws=500).interval.method
        == "root_cluster_percentile"
    )


@pytest.mark.parametrize(
    "horizon",
    [None, ActionHorizon(declared_limit=None, source_remaining_actions=3, effective_actions=3)],
)
def test_confirmation_requires_frozen_measure_and_independently_identified_holdout(horizon):
    design = _design(repeats=12, cohort="discovery").model_copy(update={"action_horizon": horizon})
    original = [6.0 + float(i % 2) for i in range(12)]
    better = [value - (3 if i % 2 else 2) for i, value in enumerate(original)]
    discovery = _sample(design, original, better)
    selection = freeze_score_selection(
        discovery, confirmation_namespace=digest("holdout"), confirmation_repeats=12, draws=500
    )
    expected = score_confirmation_design(discovery, selection)
    assert expected.first_repeat == design.repeats
    assert expected.arms == _ARMS and expected.estimand == design.estimand
    assert expected.action_horizon == horizon
    holdout = _sample(expected, original, better)
    result = confirm_scores(discovery, selection, holdout)
    assert result.confirms_improvement
    assert result.effect.effect == -2.5
    assert not confirm_scores(
        discovery, selection, _sample(expected, original, better[:-1])
    ).confirms_improvement
    first = _row(
        expected,
        "original",
        0,
        original[0],
        reuse=discovery.observations[0].outcome.lineage.attempt_id,
    )
    recycled = ScoreSample(design=expected, observations=(first, *holdout.observations[1:]))
    with pytest.raises(ValueError, match="independently identified"):
        confirm_scores(discovery, selection, recycled)
    with pytest.raises(ValueError, match="preregistered"):
        confirm_scores(discovery, selection, discovery)
    with pytest.raises(ValueError, match="distinct namespace"):
        freeze_score_selection(
            discovery, confirmation_namespace=design.sample_namespace, confirmation_repeats=12
        )


@pytest.mark.parametrize(
    ("method", "cases", "target"),
    (
        ("paired_percentile", 40, 0.0),
        ("unpaired_percentile", 40, 0.35),
        ("root_cluster_percentile", 30, 0.0),
    ),
)
def test_seeded_approximate_sampling_coverage_and_zero_effect(method, cases, target):
    data = Random(18477)
    resampling = Random(18478)
    covered = 0
    repetitions = 500
    for _ in range(repetitions):
        measured = tuple(data.uniform(-1, 1) + target for _ in range(cases))
        comparison = (
            tuple(data.uniform(-1, 1) for _ in range(cases))
            if method == "unpaired_percentile"
            else None
        )
        interval = _bootstrap(
            measured,
            comparison,
            confidence=0.90,
            contrasts=1,
            rng=resampling,
            draws=300,
            method=method,
        )
        assert interval is not None
        covered += interval.lower <= target <= interval.upper
    assert 0.85 <= covered / repetitions <= 0.95


@pytest.fixture
def audited_score_case(tmp_path, monkeypatch):
    fixture = Path(__file__).parent / "fixtures" / "m19_consumer" / "src"
    monkeypatch.syspath_prepend(str(fixture))
    managed = import_module("m19_consumer.managed")
    binding = managed.bind_schedule(tmp_path / "workspaces")
    store = LocalStore(tmp_path / "run")
    experiment = Experiment(store, binding.domain, binding.policy, binding.evaluator)
    with experiment.record(2) as session:
        cut = session.capture(session.propose())
        session.rollout()
    alternative = Intervention(kind="alternative", payload=binding.alternatives["place_late"])
    design = ScoreDesign(
        estimand=ScoreEstimand(
            domain=binding.domain.identity,
            policy=binding.policy.spec.identity,
            harness=_implementation("controlled-harness"),
            context_id=digest("public-visible-context"),
            resource_budget_id=digest("two-actions"),
            evaluator=binding.evaluator.descriptor,
            measure_name=binding.evaluator.descriptor.scalar.name,
            sampling="deterministic",
        ),
        root_id=digest("root"),
        state_id=cut.digest,
        cut=cut,
        sample_namespace=digest("cohort"),
        arms=(_ARMS[0], ScoreTreatment.from_intervention("alternative", alternative)),
        repeats=2,
        first_repeat=3,
    )
    return store, experiment, design, alternative


def test_audited_local_sample_checks_cut_policy_treatment_and_repeat(audited_score_case):
    store, experiment, design, alternative = audited_score_case
    cut = design.cut
    for treatment in (_ORIGINAL, alternative):
        with experiment.fork(cut, treatment, replicate=3) as branch:
            branch.rollout()

    sample = load_audited_scores(store, design)
    assert sample.action_horizon == ActionHorizon(
        declared_limit=None, source_remaining_actions=2, effective_actions=2
    )
    assert len(sample.observations) == 2
    assert {row.repeat for row in sample.observations} == {3}
    assert sample.historical is not None
    assert all(arm.n_missing == 1 for arm in analyze_scores(sample).arms)
    with experiment.fork(cut, _ORIGINAL, replicate=4) as in_progress:
        partial = load_audited_scores(store, design)
        (attempt,) = partial.pending
        assert attempt.repeat == 4 and attempt.lineage == in_progress.lineage
        original, comparison = analyze_scores(partial).arms
        assert (original.n_attempted, original.n_valid, original.n_pending, original.n_missing) == (
            2,
            1,
            1,
            0,
        )
        assert (comparison.n_attempted, comparison.n_pending, comparison.n_missing) == (1, 0, 1)
        assert len(partial.observations) == 2
    first, second = sample.observations
    relabeled = first.model_copy(update={"arm": second.arm})
    with pytest.raises(ValueError, match="frozen design slot"):
        ScoreSample(design=design, observations=(relabeled,))
    with pytest.raises(ValueError, match="unique"):
        ScoreSample(design=design, observations=(first, first))


def test_confirmation_reads_legacy_uncapped_samples_with_fresh_audit(audited_score_case):
    store, experiment, design, alternative = audited_score_case
    for repeat in (3, 4):
        for treatment in (_ORIGINAL, alternative):
            with experiment.fork(design.cut, treatment, replicate=repeat) as branch:
                branch.rollout()
    design = design.model_copy(
        update={
            "estimand": design.estimand.model_copy(update={"sampling": "independent"}),
            "cohort": "discovery",
            "repeats": 1,
        }
    )
    discovery = load_audited_scores(store, design)

    def legacy_readback(sample):
        wire = encode_record(sample.model_copy(update={"uncapped_source_horizon": None}))
        assert b"uncapped_source_horizon" not in wire and b"action_horizon" not in wire
        restored = decode_record(ScoreSample, wire)
        assert restored.action_horizon is None and encode_record(restored) == wire
        return restored

    legacy_discovery = legacy_readback(discovery)
    selection = freeze_score_selection(
        legacy_discovery, confirmation_namespace=digest("holdout"), confirmation_repeats=1
    )
    holdout = load_audited_scores(store, score_confirmation_design(legacy_discovery, selection))
    assert discovery.action_horizon == holdout.action_horizon
    assert holdout.action_horizon.effective_actions == 2
    expected = confirm_scores(discovery, selection, holdout)
    assert expected.effect.effect == -0.5
    assert confirm_scores(legacy_discovery, selection, holdout) == expected
    legacy_holdout = legacy_readback(holdout)
    assert confirm_scores(discovery, selection, legacy_holdout) == expected
    first, *others = legacy_holdout.observations
    excessive = first.model_copy(
        update={"outcome": first.outcome.model_copy(update={"remaining_actions": 3})}
    )
    tampered_holdout = legacy_holdout.model_copy(update={"observations": (excessive, *others)})
    with pytest.raises(ValueError, match="exceeds its frozen score horizon"):
        confirm_scores(discovery, selection, tampered_holdout)
    wrong_horizon = discovery.model_copy(
        update={
            "uncapped_source_horizon": ActionHorizon(
                declared_limit=None, source_remaining_actions=3, effective_actions=3
            )
        }
    )
    with pytest.raises(ValueError, match="horizon differs"):
        confirm_scores(wrong_horizon, selection, holdout)


class _OfflineActionControl:
    def __init__(self):
        self.deadline = Deadline.after(30)

    def check(self):
        self.deadline.check()

    def phase(self, _name):
        self.check()

    def admit_action(self):
        self.check()


def test_score_horizon_rejects_mixed_caps_and_survives_detached_readback(tmp_path, monkeypatch):
    monkeypatch.syspath_prepend(str(Path(__file__).parent / "fixtures" / "m19_consumer" / "src"))
    binding = import_module("m19_consumer.managed").bind_schedule(tmp_path / "workspaces")
    source = tmp_path / "run"
    store = LocalStore(source)
    experiment = Experiment(store, binding.domain, binding.policy, binding.evaluator)
    with experiment.record(3) as session:
        cut = session.capture(session.propose())
        session.rollout()
    alternative = Intervention(kind="alternative", payload=binding.alternatives["place_late"])

    def fork(treatment, repeat, limit):
        plan = BranchSpec(
            experiment_id=experiment.experiment_id,
            parent_cut=cut,
            intervention=treatment,
            policy=binding.policy.spec.identity,
            evaluator=binding.evaluator.descriptor.identity,
            replicate=repeat,
            action_limit=limit,
        )
        return experiment.fork_plan(
            store.put(plan), attempt_id="att_" + uuid4().hex, control=_OfflineActionControl()
        )

    design = ScoreDesign(
        estimand=ScoreEstimand(
            domain=binding.domain.identity,
            policy=binding.policy.spec.identity,
            harness=_implementation("controlled-harness"),
            context_id=digest("public-visible-context"),
            resource_budget_id=digest("three-actions"),
            evaluator=binding.evaluator.descriptor,
            measure_name=binding.evaluator.descriptor.scalar.name,
            sampling="deterministic",
        ),
        root_id=digest("schedule-root"),
        state_id=cut.digest,
        cut=cut,
        sample_namespace=digest("horizon-study"),
        arms=(_ARMS[0], ScoreTreatment.from_intervention("alternative", alternative)),
        repeats=2,
    )
    for treatment in (_ORIGINAL, alternative):
        for repeat, cap in enumerate((1, 3)):
            with fork(treatment, repeat, cap) as branch:
                branch.rollout()
    for horizon in (
        None,
        ActionHorizon(declared_limit=3, source_remaining_actions=3, effective_actions=3),
    ):
        with pytest.raises(ValueError, match="action limit differs"):
            load_audited_scores(store, design.model_copy(update={"action_horizon": horizon}))

    wide = design.model_copy(
        update={
            "first_repeat": 1,
            "repeats": 1,
            "action_horizon": ActionHorizon(
                declared_limit=3, source_remaining_actions=3, effective_actions=3
            ),
        }
    )
    sample = load_audited_scores(store, wide)
    assert {row.arm: row.outcome.evaluation.result.scalar for row in sample.observations} == {
        "original": 1.0,
        "alternative": 0.5,
    }
    assert {row.outcome.remaining_actions for row in sample.observations} == {1}
    assert decode_record(ScoreSample, encode_record(sample)) == sample
    wrong_source = wide.model_copy(
        update={
            "action_horizon": ActionHorizon(
                declared_limit=3, source_remaining_actions=4, effective_actions=3
            )
        }
    )
    with pytest.raises(
        ArtifactIntegrityError, match="horizon differs from the published checkpoint"
    ):
        load_audited_scores(store, wrong_source)

    folder = tmp_path / "viewer"
    build_execution_archive(folder, source, experiment.experiment_id)
    archive = ExecutionArchive(folder)
    detail = archive.cut(cut.digest)
    assert len(detail.treatments) == 4
    assert {
        (row.treatment.kind, row.treatment.action_horizon.declared_limit): row.observed_mean
        for row in detail.treatments
    } == {
        ("original", 1): 0.5,
        ("original", 3): 1.0,
        ("alternative", 1): 0.0,
        ("alternative", 3): 0.5,
    }
    assert {
        (row.treatment.action_horizon.effective_actions, row.admitted_actions)
        for row in archive.page(detail, "valid", 0).rows
    } == {(1, 1), (3, 2)}

    destination = tmp_path / "portable"
    manifest = export_execution(source, experiment.experiment_id, destination, root=design.root_id)
    portable = import_execution(destination, expected_id=record_identity(manifest))
    assert {
        (row.action_horizon.effective_actions, row.admitted_actions)
        for row in portable.attempts
        if row.action_horizon is not None
    } == {(1, 1), (3, 2)}
    assert len([row for row in evaluate_execution(portable) if row.action_horizon is not None]) == 4

    extra = wide.model_copy(update={"first_repeat": 2})
    assert not load_audited_scores(store, extra).observations
    with fork(_ORIGINAL, 2, 3), fork(alternative, 2, None):
        with pytest.raises(ValueError, match="action limit differs"):
            load_audited_scores(store, extra)


def test_score_root_aggregation_rejects_even_equal_effective_but_differently_declared_limits():
    one = _design(root="one")
    two = _design(root="two")
    first = one.model_copy(
        update={
            "action_horizon": ActionHorizon(
                declared_limit=6, source_remaining_actions=3, effective_actions=3
            )
        }
    )
    second = two.model_copy(
        update={
            "action_horizon": ActionHorizon(
                declared_limit=3, source_remaining_actions=3, effective_actions=3
            )
        }
    )
    with pytest.raises(ValueError, match="common action horizon"):
        cluster_score_effect(
            (
                ScoreSample(design=first, observations=()),
                ScoreSample(design=second, observations=()),
            ),
            "alternative",
        )
    with pytest.raises(ValueError, match="effective action horizon"):
        ActionHorizon(declared_limit=6, source_remaining_actions=3, effective_actions=6)


def test_legacy_uncapped_score_design_and_branch_wire_digests():
    design = _design()
    branch = _row(design, "original", 0, 0.5).branch
    assert record_identity(design) == (
        "sha256:7f49043e7ce67e0e3dacee17f39c48a901ecc2197e88c0903a594a4791ea0d72"
    )
    assert record_identity(branch) == (
        "sha256:f57e11dbb680030c595164995b251c1990ea135fb0fce385165a75aa0744d065"
    )
