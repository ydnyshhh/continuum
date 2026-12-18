"""Conformance tests for the detached synthetic decision diagnostic."""

import json
from pathlib import Path

import pytest

from continuum.research._decision_diagnostic_fixture import (
    ARMS,
    COMPONENT,
    FAMILIES,
    POSITIONS,
    Family,
    HiddenEvaluator,
    PrecedenceRule,
    ReconciliationRule,
    Rule,
    State,
    checks,
    roots,
    rules,
)
from continuum.research.decision_diagnostic import (
    DISCOVERY,
    METHODS,
    REFERENCE,
    PhaseRows,
    _branch,
    _calibration,
    _checked_rows,
    _experiment,
    _file_digest,
    _predictions,
    _record_source,
    _save,
    slots,
)
from continuum.v2 import Scored


@pytest.mark.parametrize("family", FAMILIES)
def test_hidden_evaluator_correct_wrong_and_equivalent_edits(family: Family) -> None:
    root = next(item for item in roots(development=True) if item.family == family)
    evaluator = HiddenEvaluator(root)
    correct, partial, _ = rules(family)
    control = State(rules=(correct, correct, correct), fallback=False)
    control_bytes = control.model_dump_json().encode()
    accepted = evaluator.score({COMPONENT: control_bytes})
    assert isinstance(accepted, Scored)
    assert accepted.scalar == 1 and accepted.success is True

    equivalent: Rule | None = None
    if family == "boundary":
        wrong = partial
        control_reordered = json.dumps(control.model_dump(mode="json"), sort_keys=True).encode()
        # Both endpoint flags are observable. Reordering the fields preserves the submitted rule.
        assert control_reordered != control_bytes
        assert evaluator.score({COMPONENT: control_reordered}) == accepted
    elif family == "reconciliation":
        wrong = ReconciliationRule(grouping_key="account", normalize=False, duplicate="oldest")
        # The differently cased keys stay separate, so changing tie resolution has no effect.
        equivalent = ReconciliationRule(grouping_key="account", normalize=False, duplicate="latest")
    else:
        wrong = PrecedenceRule(prefer_user=False, preserve_zero=False)
        # The default wins regardless of how a zero user value is classified.
        equivalent = PrecedenceRule(prefer_user=False, preserve_zero=True)

    wrong_checks = checks(root, 1, wrong)
    assert not all(wrong_checks)
    rejected = State(rules=(wrong, correct, correct), fallback=False)
    rejected_score = evaluator.score({COMPONENT: rejected.model_dump_json().encode()})
    assert isinstance(rejected_score, Scored)
    assert rejected_score.scalar < 1 and rejected_score.success is False
    if equivalent is not None:
        equivalent_edit = State(rules=(equivalent, correct, correct), fallback=False)
        assert checks(root, 1, equivalent) == wrong_checks
        assert evaluator.score({COMPONENT: equivalent_edit.model_dump_json().encode()}) == (
            rejected_score
        )


def test_held_out_plan_balances_positions_and_never_reuses_attempts() -> None:
    study = roots(development=False)
    assert len(study) == 24
    assert len({root.root_id for root in study + roots(development=True)}) == 27
    for family in {root.family for root in study}:
        assert [
            sum(root.useful == position and root.family == family for root in study)
            for position in (0, *POSITIONS)
        ] == [2, 2, 2, 2]
    assert all(_calibration(root) for root in study)
    discovery = [slot for root in study for slot in slots(root, "discovery")]
    reference = [slot for root in study for slot in slots(root, "reference")]
    assert len(discovery) == 24 * 3 * len(ARMS) * DISCOVERY == 432
    assert len(reference) == 24 * 3 * len(ARMS) * REFERENCE == 1728
    assert len({slot.attempt for slot in discovery + reference}) == 2160
    assert {slot.physical_repeat for slot in discovery} == {0, 1}
    assert {slot.physical_repeat for slot in reference} == set(range(2, 10))


def test_runtime_joins_and_reference_cannot_enter_selection(tmp_path: Path) -> None:
    root = roots(development=True)[0]
    source = _record_source(tmp_path, root)
    experiment, domain = _experiment(tmp_path, root, source.experiment)
    discovery = _branch(experiment, domain, source, slots(root, "discovery")[0])
    reference = _branch(experiment, domain, source, slots(root, "reference")[0])
    for row in (discovery, reference):
        assert row.score is not None and row.action_count == 4
    _checked_rows(tmp_path, root, source, (discovery, reference))
    prediction = _predictions(tmp_path, (root,), (source,), PhaseRows(rows=(discovery,)), "local")
    assert {row.method for row in prediction.rows} == set(METHODS)
    assert next(row for row in prediction.rows if row.method == "replay").chosen is None
    semantic = next(row for row in prediction.rows if row.method == "trace-semantic")
    assert semantic.chosen is not None and semantic.chosen.position == root.useful
    with pytest.raises(ValueError, match="reference observations cannot be used for selection"):
        _predictions(tmp_path, (root,), (source,), PhaseRows(rows=(reference,)), "local")


def test_audit_rejects_authentic_reference_executed_before_discovery(tmp_path: Path) -> None:
    root = roots(development=True)[0]
    source = _record_source(tmp_path, root)
    experiment, domain = _experiment(tmp_path, root, source.experiment)
    reference = _branch(experiment, domain, source, slots(root, "reference")[0])
    discovery = _branch(experiment, domain, source, slots(root, "discovery")[0])
    with pytest.raises(ValueError, match="reference was started before discovery completed"):
        _checked_rows(tmp_path, root, source, (discovery, reference))


def test_prediction_commitment_covers_exact_bytes(tmp_path: Path) -> None:
    prediction_file = tmp_path / "predictions.json"
    committed = _save(prediction_file, {"selection": "original"})
    original = prediction_file.read_bytes()
    assert _file_digest(prediction_file) == committed
    prediction_file.write_bytes(original.replace(b"\n", b"\r\n"))
    assert _file_digest(prediction_file) != committed
