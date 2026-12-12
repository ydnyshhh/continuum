"""Verify durable outcome retry, budget and failure lineage."""

from dataclasses import replace
from importlib import import_module
from pathlib import Path

import pytest

from continuum.core.errors import ArtifactWriteError
from continuum.execution import (
    ArtifactIntegrityError,
    Experiment,
    Failure,
    Intervention,
    LocalStore,
    Outcome,
)
from continuum.v2 import Evaluation, Invalid, InvalidReason, Scored

_PACKAGE = Path(__file__).parent / "fixtures" / "m19_consumer" / "src"


class _FaultStore(LocalStore):
    def __init__(self, root, *, after_commit, target="outcome"):
        super().__init__(root)
        self.after_commit = after_commit
        self.target = target
        self.injected = False

    def append(self, kind, lineage, *, subject=None, invocation_id=None):
        if kind == self.target and not self.injected:
            self.injected = True
            if self.after_commit:
                super().append(kind, lineage, subject=subject, invocation_id=invocation_id)
            raise ArtifactWriteError(f"injected {kind} publication error")
        return super().append(kind, lineage, subject=subject, invocation_id=invocation_id)


@pytest.mark.parametrize("after_commit", [False, True], ids=("before-commit", "lost-ack"))
def test_rollout_recovers_exact_outcome_publication_without_freezing_again(
    monkeypatch, tmp_path, after_commit
):
    monkeypatch.syspath_prepend(str(_PACKAGE))
    domains = import_module("m19_consumer.runtime_domains")
    store = _FaultStore(tmp_path, after_commit=after_commit)
    domain = domains.schedule_domain()
    original_evaluator = domains.SCHEDULE_EVALUATOR
    evaluations = 0

    def evaluate(components):
        nonlocal evaluations
        evaluations += 1
        return original_evaluator.score(components)

    evaluator = replace(original_evaluator, evaluate=evaluate)
    experiment = Experiment(store, domain, domains.schedule_policy(domain), evaluator)
    with experiment.record(3) as session:
        if after_commit:
            outcome = session.rollout()
        else:
            with pytest.raises(ArtifactWriteError, match="injected outcome publication error"):
                session.rollout()
            outcome = session.rollout()
        assert session.rollout() == outcome

    assert isinstance(outcome.evaluation.result, Scored)
    assert outcome.evaluation.result.scalar == 1.0
    assert store.injected and evaluations == 1
    events = experiment.audit()
    assert sum(event.kind == "frozen" for event in events) == 1
    (publication,) = (event for event in events if event.kind == "outcome")
    assert publication.subject is not None
    assert store.get(Outcome, publication.subject) == outcome


@pytest.mark.parametrize("kind", ["restore_succeeded", "action_admitted", "observation"])
def test_lost_branch_publication_acknowledgement_preserves_attempt_budget_and_history(
    monkeypatch, tmp_path, kind
):
    monkeypatch.syspath_prepend(str(_PACKAGE))
    domains = import_module("m19_consumer.runtime_domains")
    store = _FaultStore(tmp_path, after_commit=True, target=None)
    domain = domains.schedule_domain()
    experiment = Experiment(
        store, domain, domains.schedule_policy(domain), domains.SCHEDULE_EVALUATOR
    )
    with experiment.record(3) as session:
        cut = session.capture(session.propose())

    treatment = Intervention(kind="original")
    with experiment.fork(cut, treatment) as earlier:
        earlier_outcome = earlier.rollout()

    store.target = kind
    with experiment.fork(cut, treatment) as branch:
        outcome = branch.rollout()
    assert store.injected
    assert isinstance(outcome.evaluation.result, Scored)
    assert outcome.evaluation.result.scalar == 1.0
    assert outcome.remaining_actions == 1
    assert outcome.restore_receipt == earlier_outcome.restore_receipt
    assert outcome.history_head != earlier_outcome.history_head

    own_events = [event for event in experiment.audit() if event.lineage == outcome.lineage]
    assert [event.kind for event in own_events] == [
        "branch_created",
        "restore_succeeded",
        "proposed",
        "action_admitted",
        "observation",
        "proposed",
        "action_admitted",
        "observation",
        "frozen",
        "outcome",
        "closed",
    ]


def test_scoreless_outcome_must_preserve_the_failure_reason(monkeypatch, tmp_path):
    monkeypatch.syspath_prepend(str(_PACKAGE))
    domains = import_module("m19_consumer.runtime_domains")
    store = LocalStore(tmp_path)
    domain = domains.schedule_domain()
    experiment = Experiment(
        store, domain, domains.schedule_policy(domain), domains.SCHEDULE_EVALUATOR
    )

    with experiment.record(3) as session:
        failure = store.put(Failure(reason=InvalidReason.CANCELLED))
        store.append("failed", session.lineage, subject=failure)
        mismatched = store.put(
            Outcome(
                lineage=session.lineage,
                parent_cut=None,
                history_head=None,
                evaluation=Evaluation(
                    evaluator=experiment.evaluator_descriptor,
                    terminal=None,
                    result=Invalid(reason=InvalidReason.UNSUPPORTED_CAPABILITY),
                ),
                remaining_actions=3,
            )
        )
        with pytest.raises(ArtifactIntegrityError, match="causal failure reason"):
            store.append("outcome", session.lineage, subject=mismatched)
            experiment.audit()
