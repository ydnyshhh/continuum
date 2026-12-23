from collections import Counter
from fractions import Fraction
from pathlib import Path

import pytest

from continuum import orchestration
from continuum import run as fixture_run
from continuum.analysis import (
    FixedDesign,
    FixedSample,
    RawOutcome,
    Treatment,
    analyze,
    cluster_effect,
    confirm,
    confirmation_design,
    freeze_selection,
    load_audited_sample,
    loaders,
)
from continuum.analysis.__main__ import main
from continuum.analysis.models import Cohort, Sampling
from continuum.analysis.r0 import (
    ARMS,
    R0Protocol,
    cuts,
    discovery_design,
    exact_q,
    run_r0,
    simulate,
)
from continuum.checkpoints import CheckpointStore
from continuum.config import RunConfig
from continuum.core.canonical import digest, encode, identity, json_bytes
from continuum.core.errors import ArtifactIntegrityError
from continuum.core.models import Reward
from continuum.jobs import JobRegistry
from continuum.orchestration import QueueOptions, resume, schedule
from continuum.run import run_demo

ORIGINAL = Treatment(name="original", kind="original", intervention_id=digest(b"original"))
ALTERNATE = Treatment(name="alternate", kind="alternative", intervention_id=digest(b"alternate"))
OTHER = Treatment(name="other", kind="alternative", intervention_id=digest(b"other"))


def key(*values: object) -> str:
    return digest(json_bytes(values))


def design(
    *,
    root: str = "r",
    state: str = "s",
    repeats: int = 2,
    sampling: Sampling = "independent",
    cohort: Cohort = "fixed",
    arms: tuple[Treatment, ...] = (ORIGINAL, ALTERNATE),
) -> FixedDesign:
    return FixedDesign(
        root_id=key("root", root),
        state_id=key("state", root, state),
        protocol_id=key("protocol"),
        source_plan_id=key("plan", root, state),
        sample_namespace=key("sample", root, state),
        sampling=sampling,
        cohort=cohort,
        arms=arms,
        repeats=repeats,
        historical_reward=1,
    )


def row(
    plan: FixedDesign,
    arm: str,
    repeat: int,
    reward: Reward | None,
    *,
    invalid: str | None = None,
    completed: bool = False,
) -> RawOutcome:
    plan_id = identity(plan)
    rollout_id = key("rollout", plan_id, arm, repeat)
    return RawOutcome(
        design_id=plan_id,
        arm=arm,
        repeat=repeat,
        rollout_id=rollout_id,
        attempt_id="att_" + key("attempt", rollout_id).split(":")[1][:32],
        outcome_id=key("outcome", rollout_id),
        reward=reward,
        invalid_reason=invalid,
        terminal_id=key("terminal", rollout_id) if reward is not None or completed else None,
        charged_actions=2 if reward is not None or completed else 0,
    )


def sample(plan: FixedDesign, *values: Reward) -> FixedSample:
    assert len(values) == plan.repeats * len(plan.arms)
    slots = [(arm.name, repeat) for arm in plan.arms for repeat in range(plan.repeats)]
    return FixedSample(
        design=plan,
        outcomes=tuple(
            row(plan, arm, repeat, reward)
            for (arm, repeat), reward in zip(slots, values, strict=True)
        ),
    )


def test_exact_small_n_and_slot_attrition_are_distinct():
    plan = design(repeats=3)
    data = FixedSample(
        design=plan,
        outcomes=(
            row(plan, "original", 0, 1),
            row(plan, "original", 1, None, invalid="evaluation_failed", completed=True),
            row(plan, "alternate", 0, 0),
        ),
    )
    report = analyze(data)
    original, alternate = report.arms
    assert original.interval is not None and alternate.interval is not None
    assert original.interval.lower == pytest.approx(0.025)
    assert original.interval.upper == 1.0
    assert alternate.interval.lower == 0.0
    assert alternate.interval.upper == pytest.approx(0.975)
    assert (original.n_attempted, original.n_completed, original.n_valid) == (2, 2, 1)
    assert (original.n_invalid, original.n_missing, original.rewards) == (1, 1, (1,))
    assert original.invalid_reasons[0].reason == "evaluation_failed"
    assert report.effects[0].interval is not None
    assert report.effects[0].interval.lower == -1
    assert report.effects[0].effect == -1
    assert report.effects[0].attrition_bounds.upper == pytest.approx(1 / 3)
    assert report.tested_regret is None


def test_retained_binary_q_and_historical_reward_are_distinct():
    plan = design(sampling="deterministic")
    report = analyze(sample(plan, 0, 0, 1, 1))
    assert report.historical_reward == report.tested_regret == 1
    assert report.original_q == 0
    assert report.effects[0].effect == 1
    assert report.effects[0].interval is None
    assert report.arms[0].interval is None


def test_pairing_keeps_matched_and_partially_observed_slots():
    plan = design(repeats=6, sampling="paired")
    data = FixedSample(
        design=plan,
        outcomes=(
            row(plan, "original", 0, 0),
            row(plan, "original", 1, 0),
            row(plan, "original", 2, 1),
            row(plan, "original", 5, 1),
            row(plan, "alternate", 0, 1),
            row(plan, "alternate", 1, None, invalid="restore_failed"),
            row(plan, "alternate", 4, 0),
            row(plan, "alternate", 5, 1),
        ),
    )
    effect = analyze(data).effects[0]
    pairs = effect.pairs
    assert pairs is not None
    assert (pairs.complete, pairs.original_only, pairs.alternative_only, pairs.neither) == (
        2,
        2,
        1,
        1,
    )
    assert pairs.complete_repeats == (0, 5)
    assert effect.difference_of_arm_means == pytest.approx(1 / 6)
    assert effect.effect == 0.5
    assert effect.standard_error == pytest.approx(0.5)
    assert effect.interval is not None
    assert effect.interval.method == "bonferroni_paired_win_loss"
    assert effect.attrition_bounds.lower == pytest.approx(-2 / 6)
    assert effect.attrition_bounds.upper == pytest.approx(3 / 6)


def test_empty_and_invalid_data_do_not_receive_synthetic_scores():
    plan = design()
    failing = row(plan, "alternate", 0, None, invalid="restore_failed")
    report = analyze(FixedSample(design=plan, outcomes=(failing,)))
    assert report.original_q is None and report.effects[0].effect is None
    assert report.arms[1].rewards == ()
    assert report.arms[1].n_invalid == report.arms[1].n_missing == 1
    assert report.effects[0].attrition_bounds.lower == -1
    assert report.effects[0].attrition_bounds.upper == 1
    with pytest.raises(ValueError, match="provide a reward or an invalidity reason"):
        row(plan, "alternate", 0, 0, invalid="restore_failed")
    with pytest.raises(ValueError, match="must be unique"):
        FixedSample(design=plan, outcomes=(failing, failing))
    with pytest.raises(ValueError, match="frozen design slot"):
        FixedSample(design=design(state="different"), outcomes=(failing,))


def test_confirmation_is_frozen_from_discovery_and_rejects_shared_attempts():
    plan = design(cohort="discovery", arms=(ORIGINAL, ALTERNATE, OTHER))
    discovery = sample(plan, 0, 0, 1, 1, 0, 1)
    selection = freeze_selection(
        discovery, confirmation_namespace=key("holdout"), confirmation_repeats=64
    )
    confirm_plan = confirmation_design(discovery, selection)
    assert selection.chosen == "alternate"
    assert confirm_plan.arms == (ORIGINAL, ALTERNATE)
    holdout = sample(confirm_plan, *((0,) * 64 + (1,) * 64))
    result = confirm(discovery, selection, holdout)
    assert result.positive_effect and result.effect.effect == 1
    assert analyze(holdout).tested_regret is None
    partial = FixedSample(design=holdout.design, outcomes=holdout.outcomes[:-1])
    assert not confirm(discovery, selection, partial).positive_effect
    reused = holdout.outcomes[0].model_copy(update={"attempt_id": discovery.outcomes[0].attempt_id})
    with pytest.raises(ValueError, match="independent outcome and attempt"):
        confirm(
            discovery,
            selection,
            FixedSample(design=holdout.design, outcomes=(reused, *holdout.outcomes[1:])),
        )
    with pytest.raises(ValueError, match="separate randomization"):
        freeze_selection(
            discovery, confirmation_namespace=plan.sample_namespace, confirmation_repeats=2
        )
    with pytest.raises(ValueError, match="frozen discovery decision"):
        confirmation_design(discovery, selection.model_copy(update={"chosen": "other"}))


def test_root_clustering_uses_equal_weights_for_roots_and_rejects_duplicates():
    a = sample(design(root="a", state="one"), 0, 0, 1, 1)
    b = sample(design(root="a", state="two"), 0, 0, 1, 1)
    c = sample(design(root="b"), 1, 1, 0, 0)
    missing = FixedSample(design=design(root="c"), outcomes=())
    report = cluster_effect((a, b, c, missing), "alternate")
    assert report.effect == 0
    assert (report.n_roots_total, report.n_roots_included, report.n_states_included) == (3, 2, 3)
    assert sorted(root.states_included for root in report.roots) == [1, 2]
    assert report.interval is None
    with pytest.raises(ValueError, match="duplicate state"):
        cluster_effect((a, a), "alternate")
    synthetic = b.design.model_copy(update={"evidence_scope": "synthetic_fixture"})
    explicit = sample(synthetic, 0, 0, 1, 1)
    with pytest.raises(ValueError, match="same protocol"):
        cluster_effect((a, explicit), "alternate")


def test_root_bootstrap_preserves_root_as_the_resampling_unit():
    roots = tuple(
        sample(design(root=f"root-{index}"), 0, 0, 1, 1)
        if index % 2
        else sample(design(root=f"root-{index}"), 1, 1, 0, 0)
        for index in range(8)
    )
    report = cluster_effect(roots, "alternate", seed=41, draws=500)
    assert report == cluster_effect(tuple(reversed(roots)), "alternate", seed=41, draws=500)
    assert report.interval is not None
    assert report.interval.method == "root_cluster_percentile"
    assert report.interval.lower < 0 < report.interval.upper
    assert report.effect == 0


@pytest.mark.parametrize("source", ["serial", "scheduled"])
def test_raw_fixture_projection_reuses_actual_artifact_audit(tmp_path: Path, source):
    run = tmp_path / "run"
    settings = RunConfig(backend="logical")
    if source == "serial":
        run_demo(run, settings)
    else:
        schedule(run, settings, QueueOptions(workers=2))
        resume(run)
    data = load_audited_sample(run, source=source)
    report = analyze(data)
    assert len(data.outcomes) == 8
    assert report.tested_regret == 1
    assert report.original_q == report.historical_reward == 0
    assert {row.charged_actions for row in data.outcomes} == {2}
    ledger = run / ("outcomes.jsonl" if source == "serial" else "source-events.jsonl")
    with ledger.open("ab") as target:
        target.write(b"corrupt\n")
    with pytest.raises(ArtifactIntegrityError):
        load_audited_sample(run, source=source)


def test_serial_analysis_reuses_verified_run_inputs(tmp_path: Path, monkeypatch):
    run = tmp_path / "run"
    expected = run_demo(run, RunConfig(backend="logical"))
    read_named = CheckpointStore.read_named
    summarize = fixture_run.summarize
    reads = Counter()
    summaries = 0

    def count_read(store, *path, **kwargs):
        reads[path] += 1
        return read_named(store, *path, **kwargs)

    def count_summary(*args, **kwargs):
        nonlocal summaries
        summaries += 1
        return summarize(*args, **kwargs)

    monkeypatch.setattr(CheckpointStore, "read_named", count_read)
    monkeypatch.setattr(fixture_run, "summarize", count_summary)

    execution = loaders.load_audited_execution(run, experiment_id=expected.experiment_id)

    assert execution.report == expected
    assert execution.source_id == digest((run / "experiment.json").read_bytes())
    assert len(execution.outcomes) == 8
    assert reads[("experiment.json",)] == 2  # Initial header and inventory stability check.
    assert reads[("plans", "comparison.json")] == 1
    assert reads[("resolved_config.json",)] == 1
    assert reads[("outcomes.jsonl",)] == 1
    assert reads[("checkpoints", execution.plan.checkpoint_id.split(":")[1], "manifest.json")] == 1
    assert summaries == 1


def test_serial_analysis_rejects_an_inventory_change_during_audit(tmp_path: Path, monkeypatch):
    run = tmp_path / "run"
    run_demo(run, RunConfig(backend="logical"))
    header = run / "experiment.json"
    summarize = fixture_run.summarize

    def change_header(*args, **kwargs):
        report = summarize(*args, **kwargs)
        header.write_bytes(header.read_bytes() + b"\n")
        return report

    monkeypatch.setattr(fixture_run, "summarize", change_header)

    with pytest.raises(ArtifactIntegrityError, match="experiment inventory changed"):
        loaders.load_audited_execution(run)


def test_scheduled_analysis_reuses_verified_run_inputs(tmp_path: Path, monkeypatch):
    run = tmp_path / "run"
    schedule(run, RunConfig(backend="logical"), QueueOptions(workers=1))
    assert resume(run).completed == 8
    expected = orchestration.audit(run)
    prepared_bytes = (run / "prepared.json").read_bytes()
    result_digests = tuple(entry.result.digest for entry in JobRegistry(run).committed())
    read_named = CheckpointStore.read_named
    get = CheckpointStore.get
    committed = JobRegistry.committed
    summarize = orchestration.summarize
    reads = Counter()

    def count_read(store, *path, **kwargs):
        reads[path[0]] += 1
        return read_named(store, *path, **kwargs)

    def count_get(store, schema, ref):
        reads[schema.__name__] += 1
        return get(store, schema, ref)

    def count_committed(registry):
        reads["committed"] += 1
        return committed(registry)

    def count_summary(*args, **kwargs):
        reads["summary"] += 1
        return summarize(*args, **kwargs)

    monkeypatch.setattr(CheckpointStore, "read_named", count_read)
    monkeypatch.setattr(CheckpointStore, "get", count_get)
    monkeypatch.setattr(JobRegistry, "committed", count_committed)
    monkeypatch.setattr(orchestration, "summarize", count_summary)

    execution = loaders.load_audited_execution(
        run, source="scheduled", experiment_id=expected.experiment_id
    )

    assert execution.report == expected
    assert tuple(map(identity, execution.outcomes)) == result_digests
    assert execution.source_id == digest(json_bytes((digest(prepared_bytes), result_digests)))
    expected_reads = {
        "prepared.json": 2,
        "ComparisonPlan": 1,
        "ResolvedConfig": 1,
        "Outcome": 8,
        "checkpoints": 1,
        "committed": 2,
        "summary": 1,
    }
    assert {name: reads[name] for name in expected_reads} == expected_reads


@pytest.mark.parametrize("changed", ["prepared", "committed"])
def test_scheduled_analysis_rejects_an_inventory_change_during_audit(
    tmp_path: Path, monkeypatch, changed
):
    run = tmp_path / "run"
    schedule(run, RunConfig(backend="logical"), QueueOptions(workers=1))
    assert resume(run).completed == 8
    header = run / "prepared.json"
    committed = JobRegistry.committed
    summarize = orchestration.summarize
    audited = False

    def change_inventory(*args, **kwargs):
        nonlocal audited
        report = summarize(*args, **kwargs)
        audited = True
        if changed == "prepared":
            header.write_bytes(header.read_bytes() + b"\n")
        return report

    def read_committed(registry):
        entries = committed(registry)
        if audited and changed == "committed":
            return entries[:-1]
        return entries

    monkeypatch.setattr(orchestration, "summarize", change_inventory)
    monkeypatch.setattr(JobRegistry, "committed", read_committed)

    with pytest.raises(ArtifactIntegrityError, match="scheduled result inventory changed"):
        loaders.load_audited_execution(run, source="scheduled")


def test_r0_path_enumeration_and_restoration_have_independent_expected_values():
    fixture = cuts(key("root"))
    original = tuple(exact_q(cut, ARMS[0]) for cut in fixture)
    alternate = tuple(exact_q(cut, ARMS[1]) for cut in fixture)
    assert original == (Fraction(5, 8), Fraction(1, 4), Fraction(1, 2), Fraction(1))
    assert alternate == (Fraction(5, 8), Fraction(3, 4), Fraction(33, 64), Fraction(1))
    protocol = R0Protocol(roots=1, repeats=16)
    plan = discovery_design(protocol, fixture[1])
    with pytest.raises(ArtifactIntegrityError, match="frozen plan"):
        simulate(encode(fixture[2]), plan)
    result = analyze(simulate(encode(fixture[1]), plan))
    assert all(
        effect.effect == 0 for effect in result.effects if effect.alternative != "alternative"
    )


def test_r0_artifacts_reproduce_with_all_raw_discovery_and_confirmation_rows(tmp_path: Path):
    left = tmp_path / "first"
    right = tmp_path / "second"
    protocol = R0Protocol(roots=2, repeats=16, seed=23)
    actual = run_r0(left, protocol)
    assert actual == run_r0(right, protocol)
    files = {path.name for path in left.iterdir()}
    assert files == {
        "protocol.json",
        "plans.jsonl",
        "cuts.jsonl",
        "outcomes.jsonl",
        "exact.jsonl",
        "confirmations.jsonl",
        "report.json",
    }
    assert all((left / file).read_bytes() == (right / file).read_bytes() for file in files)
    assert len((left / "outcomes.jsonl").read_bytes().splitlines()) == 768
    assert len((left / "confirmations.jsonl").read_bytes().splitlines()) == 8
    assert actual.observed_outcomes == 768
    assert (
        actual.provider_calls
        == actual.invalid_outcomes
        == actual.maximum_negative_control_effect
        == 0
    )


def test_analysis_cli_keeps_export_outside_the_source_run(tmp_path: Path, capsys):
    source = tmp_path / "source"
    result = run_demo(source, RunConfig(backend="logical"))
    nested = source / "analysis"
    assert main(["run", "--run", str(source), "--output", str(nested)]) == 2
    assert "separate from the audited run" in capsys.readouterr().err
    assert not nested.exists()
    output = tmp_path / "analysis"
    assert (
        main(
            [
                "run",
                "--run",
                str(source),
                "--experiment",
                result.experiment_id,
                "--output",
                str(output),
            ]
        )
        == 0
    )
    assert sorted(path.name for path in output.iterdir()) == [
        "design.json",
        "outcomes.jsonl",
        "report.json",
    ]
    assert len((output / "outcomes.jsonl").read_bytes().splitlines()) == 8
