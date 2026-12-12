import ast
from pathlib import Path

import pytest
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st
from pydantic import ValidationError

from continuum.backends.logical import LogicalBackend
from continuum.config import load_config
from continuum.core.canonical import decode, digest, encode, identity
from continuum.core.errors import (
    ArtifactIntegrityError,
    BudgetExceeded,
    ConfigError,
    EvaluationError,
    InvalidBoundaryError,
    SchemaVersionError,
)
from continuum.core.models import Action, Budget, Identity, PolicyView, Transcript
from continuum.evaluation import score
from continuum.events import Ledger, read_ledger
from continuum.fixture import TASK, ReportEvaluator, ScriptedPolicy
from continuum.runtime import Session

RUN = "exp_" + "1" * 32


def test_golden_logical_record_decision_terminal_and_origins():
    backend = LogicalBackend()
    policy = ScriptedPolicy()
    start = PolicyView(transcript=Transcript(instruction=TASK), budget=Budget(remaining_actions=3))
    ledger = Ledger(RUN)
    with Session(backend.prepare(), policy, start) as observed:
        observed.step(observed.propose())
        decision = observed.propose()
        ledger.append("decision.proposed", identity(decision))
        assert decision.action == Action(kind="write_report", method="count")
        assert observed.view.transcript.receipts[0].observation == "Order quantities: 2, 3, 7"
        assert len(observed.view.transcript.receipts) == 1
        cut = observed.view
        observed.step(decision)
        terminal = observed.continue_to_terminal()
    assert terminal.environment.report == "total_units,3\n"
    assert terminal.budget.remaining_actions == 0
    assert score(ReportEvaluator(), terminal) == 0
    assert terminal.transcript.receipts[1].origin == "policy_selected"
    assert read_ledger(ledger.encode(), RUN)[0].subject == identity(decision)

    with Session(backend.prepare(), policy, cut) as alternative:
        alternative.force(Action(kind="write_report", method="sum"), "forced_alternative")
        repaired = alternative.continue_to_terminal()
    assert repaired.environment.report == "total_units,12\n"
    assert score(ReportEvaluator(), repaired) == 1
    assert repaired.transcript.receipts[1].origin == "forced_alternative"
    assert terminal.environment.report == "total_units,3\n"


def test_budget_and_stale_proposal():
    with Session(
        LogicalBackend().prepare(),
        ScriptedPolicy(),
        PolicyView(transcript=Transcript(instruction=TASK), budget=Budget(remaining_actions=1)),
    ) as session:
        decision = session.propose()
        with pytest.raises(InvalidBoundaryError):
            session.step(decision.model_copy())
        session.step(decision)
        with pytest.raises(BudgetExceeded):
            session.force(Action(kind="noop"), "forced_noop")
        assert session.freeze().reason == "budget_exhausted"


def test_intervention_can_only_be_the_first_admission():
    with Session(
        LogicalBackend().prepare(),
        ScriptedPolicy(),
        PolicyView(transcript=Transcript(instruction=TASK), budget=Budget(remaining_actions=3)),
    ) as session:
        session.force(Action(kind="noop"), "forced_noop")
        with pytest.raises(InvalidBoundaryError, match="first admission"):
            session.force(Action(kind="noop"), "forced_noop")
        assert session.view.budget.remaining_actions == 2


@settings(
    max_examples=60,
    database=None,
    derandomize=True,
    # Concurrent verification can stall this bounded data draw.
    suppress_health_check=(HealthCheck.too_slow,),
)
@given(st.lists(st.sampled_from(("inspect", "count", "sum", "noop")), min_size=1, max_size=16))
def test_logical_state_machine_roundtrip_and_bounded_budget(script):
    actions = tuple(
        Action(kind="write_report", method=item) if item in ("count", "sum") else Action(kind=item)
        for item in script
    )

    class FinitePolicy:
        identity = Identity(name="finite", version=1)

        def propose(self, view):
            return actions[len(view.transcript.receipts)]

    backend = LogicalBackend()
    start = PolicyView(
        transcript=Transcript(instruction=TASK),
        budget=Budget(remaining_actions=len(actions)),
    )
    with Session(backend.prepare(), FinitePolicy(), start) as session:
        terminal = session.continue_to_terminal()
    assert terminal.budget.remaining_actions == 0
    assert tuple(receipt.action for receipt in terminal.transcript.receipts) == actions
    assert decode(type(terminal), encode(terminal)) == terminal
    with Session(backend.restore(terminal.environment), FinitePolicy(), start) as fresh:
        assert fresh.continue_to_terminal().environment == terminal.environment


def test_failed_evaluation_never_becomes_low_score():
    class BrokenEvaluator:
        identity = Identity(name="broken", version=1)

        def evaluate(self, terminal):
            raise RuntimeError("private evaluator details")

    with Session(
        LogicalBackend().prepare(),
        ScriptedPolicy(),
        PolicyView(transcript=Transcript(instruction=TASK), budget=Budget(remaining_actions=0)),
    ) as session:
        with pytest.raises(EvaluationError, match="trusted evaluator failed"):
            score(BrokenEvaluator(), session.freeze())


def test_canonical_bytes_and_strict_readers():
    transcript = Transcript(instruction="café")
    golden = b'{"instruction":"caf\xc3\xa9","receipts":[],"schema_version":1}'
    assert encode(transcript) == golden
    assert identity(transcript) == digest(golden)
    assert decode(Transcript, golden) == transcript
    with pytest.raises(ArtifactIntegrityError, match="invalid"):
        decode(Transcript, golden + b"\n")
    with pytest.raises(ArtifactIntegrityError, match="invalid"):
        decode(
            Transcript, golden.replace(b'"schema_version":1', b'"schema_version":1,"receipts":[]')
        )
    with pytest.raises(SchemaVersionError):
        decode(Transcript, golden.replace(b"1}", b"2}"))
    with pytest.raises(ValidationError):
        Action(kind="write_report")


def test_ledger_detects_reorder_missing_parent_and_truncation():
    ledger = Ledger(RUN)
    ledger.append("experiment.started", digest(b"config"))
    ledger.append("decision.proposed", digest(b"decision"))
    data = ledger.encode()
    first, second = data.splitlines(keepends=True)
    assert len(read_ledger(data, RUN)) == 2
    for corrupt in (second + first, second, data[:-1], data.replace(b"started", b"missing")):
        with pytest.raises(ArtifactIntegrityError):
            read_ledger(corrupt, RUN)


@pytest.mark.parametrize(
    "invalid",
    [
        'repeats = "2"',
        "repeats = 65",
        "future = 1",
        "schema_version = 2",
        "max_model_calls = false",
        'external_effects = "live"',
    ],
)
def test_offline_config_fails_closed(tmp_path, invalid):
    source = tmp_path / "run.toml"
    source.write_text(invalid, encoding="utf-8")
    with pytest.raises(ConfigError):
        load_config(source, repeats=2)


def test_config_precedence_and_import_boundaries(tmp_path):
    source = tmp_path / "run.toml"
    source.write_text('backend = "logical"\nrepeats = 3\n', encoding="utf-8")
    assert load_config(source, repeats=4).repeats == 4
    assert load_config(source).backend == "logical"
    core = Path(__file__).resolve().parents[1] / "src" / "continuum" / "core"
    for path in core.glob("*.py"):
        for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
            if isinstance(node, ast.Import):
                assert all(item.name.split(".")[0] in {"hashlib", "json"} for item in node.names)
            if isinstance(node, ast.ImportFrom):
                assert node.level == 1 or node.module in {"typing", "pydantic", "typing_extensions"}
