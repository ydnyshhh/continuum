"""Exercise the same public runtime conformance as the detached wheel consumer."""

from dataclasses import replace
from importlib import import_module
from pathlib import Path
from time import monotonic, sleep

import pytest

from continuum.core.errors import LeaseLost
from continuum.execution import (
    ArtifactIntegrityError,
    BranchSpec,
    CapabilityError,
    CheckpointManifest,
    Deadline,
    Experiment,
    FrozenState,
    Intervention,
    InvalidBoundaryError,
    IsolationError,
    JobCancelled,
    LocalStore,
    Outcome,
    RestoreMismatchError,
    Turn,
)
from continuum.v2 import (
    ActionEnvelope,
    BlobRef,
    Invalid,
    InvalidReason,
    ObservationEnvelope,
    PolicyCapability,
    bytes_identity,
    record_identity,
)

_PACKAGE = Path(__file__).parent / "fixtures" / "m19_consumer" / "src"


class _CaptureControl:
    def __init__(self) -> None:
        self.deadline = Deadline.after(60)
        self.failure: Exception | None = None

    def check(self) -> None:
        self.deadline.check()
        if self.failure is not None:
            raise self.failure

    def phase(self, name: str) -> None:
        self.check()

    def admit_action(self) -> None:
        self.check()


@pytest.fixture
def runtime_consumer(monkeypatch):
    monkeypatch.syspath_prepend(str(_PACKAGE))
    return import_module("m19_consumer.runtime_conformance")


@pytest.fixture
def domains(runtime_consumer):
    return import_module("m19_consumer.runtime_domains")


@pytest.mark.parametrize("profile", ["workspace", "logical"])
def test_sixty_deterministic_restores_and_forks_per_profile(runtime_consumer, tmp_path, profile):
    verifier = (
        runtime_consumer.verify_workspace
        if profile == "workspace"
        else (runtime_consumer.verify_logical)
    )
    verifier(tmp_path, repetitions=60)


def test_nested_branch_lineage_and_retry_identifiers(domains, runtime_consumer, tmp_path):
    storage = LocalStore(tmp_path / "store")
    domain = domains.schedule_domain()
    base_policy = domains.schedule_policy(domain)
    visible_turns = []

    def observing_policy(context):
        delegate = base_policy.build(context)

        class ObservingPolicy:
            propose = staticmethod(delegate.propose)
            capture_context = staticmethod(delegate.capture_context)
            close = staticmethod(delegate.close)

            def observe(self, turn):
                visible_turns.append(turn)
                delegate.observe(turn)

        return ObservingPolicy()

    policy = replace(base_policy, build=observing_policy)
    exp = Experiment(storage, domain, policy, domains.SCHEDULE_EVALUATOR)
    with exp.record(3) as root:
        parent_cut = root.capture(root.propose())
        root_lineage = root.lineage

    policy_visible = Intervention(
        kind="alternative",
        visibility="audit_only",
        payload=domain.registry.pack(
            domain.actions, domains.scheduling.ScheduleAction(job=0, start_slot=5)
        ),
    )
    with exp.fork(parent_cut, policy_visible) as first_branch:
        proposal = first_branch.propose()
        first_branch.step(proposal)
        nested_cut = first_branch.capture(first_branch.propose())
        first_lineage = first_branch.lineage
    checkpoint = storage.get(CheckpointManifest, nested_cut)
    assert checkpoint.parent_cut == parent_cut
    assert checkpoint.lineage == first_lineage
    assert checkpoint.history_head is not None
    parent_turn = storage.get(Turn, checkpoint.history_head)
    assert parent_turn.visibility == "audit_only"
    assert storage.get(ActionEnvelope, parent_turn.action).origin == "forced_alternative"
    assert visible_turns[0].action is None
    assert visible_turns[0].observation.invocation_id == proposal.invocation_id

    attempts = []
    invocations = []
    for _ in range(2):
        with exp.fork(nested_cut, Intervention(kind="original"), replicate=4) as child:
            action = child.propose()
            invocations.append(action.invocation_id)
            assert domain.registry.unpack(domain.actions, action.payload).job == 1
            result = child.rollout()
        runtime_consumer.assert_scored(
            storage, result, value=0.5, remaining=1, origin="forced_original"
        )
        runtime_consumer.assert_restored(storage, result, nested_cut)
        assert result.history_head is not None
        assert storage.get(Turn, result.history_head).previous == checkpoint.history_head
        attempts.append(result.lineage)

    assert len(set(invocations)) == 2
    assert attempts[0].branch_id == attempts[1].branch_id
    assert attempts[0].attempt_id != attempts[1].attempt_id
    assert (
        len(
            {
                root_lineage.trajectory_id,
                first_lineage.trajectory_id,
                *(attempt.trajectory_id for attempt in attempts),
            }
        )
        == 4
    )
    events = exp.audit()
    assert len({event.lineage.experiment_id for event in events}) == 1
    for index, event in enumerate(events):
        assert event.sequence == index + 1
        assert event.previous == (record_identity(events[index - 1]) if index else None)
    spec_ref = next(
        event.subject
        for event in events
        if event.kind == "branch_created" and (event.lineage == attempts[0])
    )
    assert spec_ref is not None
    assert storage.get(BranchSpec, spec_ref).parent_cut == nested_cut
    assert storage.get(CheckpointManifest, nested_cut) == checkpoint
    reopened = Experiment(
        LocalStore(tmp_path / "store"),
        domain,
        policy,
        domains.SCHEDULE_EVALUATOR,
        experiment_id=exp.experiment_id,
    )
    assert reopened.audit() == events


def test_noop_spends_budget_and_stale_proposals_do_not(domains, runtime_consumer, tmp_path):
    store = LocalStore(tmp_path / "store")
    domain = domains.report_domain(tmp_path / "workspaces")
    experiment = Experiment(store, domain, domains.report_policy(domain), domains.REPORT_EVALUATOR)
    with experiment.record(2) as session:
        root_proposal = session.propose()
        cut = session.capture(root_proposal)
        assert session.capture(root_proposal) == cut
    with experiment.fork(cut, Intervention(kind="no_op", visibility="audit_only")) as branch:
        no_op = branch.propose()
        assert no_op.origin == "forced_noop"
        with pytest.raises(InvalidBoundaryError, match="stale"):
            branch.step(root_proposal)
        assert branch.remaining_actions == 2
        receipt = branch.step(no_op)
        assert receipt.invocation_id == no_op.invocation_id
        assert branch.remaining_actions == 1
        with pytest.raises(InvalidBoundaryError, match="stale"):
            branch.capture(no_op)
        result = branch.rollout()
    runtime_consumer.assert_scored(store, result, value=1, remaining=0, origin="policy_selected")
    assert result.history_head is not None
    previous = store.get(Turn, result.history_head).previous
    assert previous is not None
    no_op_turn = store.get(Turn, previous)
    assert no_op_turn.visibility == "audit_only"
    assert store.get(ActionEnvelope, no_op_turn.action) == no_op


def test_runtime_failure_after_admission_preserves_charged_budget_and_invalidity(domains, tmp_path):
    store = LocalStore(tmp_path / "store")
    domain = domains.schedule_domain()
    applied = []

    def fail(parts, action):
        applied.append(domain.transition(parts, action))
        raise InvalidBoundaryError("fixture rejected its admitted transition")

    fault = replace(domain, transition=fail)
    experiment = Experiment(
        store, fault, domains.schedule_policy(domain), domains.SCHEDULE_EVALUATOR
    )
    with experiment.record(3) as session:
        proposal = session.propose()
        with pytest.raises(InvalidBoundaryError, match="admitted transition"):
            session.step(proposal)
        result = session.rollout()
    assert len(applied) == 1
    assert result.remaining_actions == 2
    assert isinstance(result.evaluation.result, Invalid)
    assert result.evaluation.result.reason == InvalidReason.EXECUTION_ERROR
    assert result.evaluation.terminal is None
    relevant = [
        event for event in experiment.audit() if event.invocation_id == proposal.invocation_id
    ]
    assert [event.kind for event in relevant] == ["proposed", "action_admitted"]


def test_factory_cannot_hand_a_live_participant_to_a_sibling(domains, runtime_consumer, tmp_path):
    store = LocalStore(tmp_path / "store")
    domain = domains.schedule_domain()
    state = domain.participants[0]
    shared = domains.memory(state.initial)
    reused = replace(domain, participants=(replace(state, allocate=lambda data: shared),))
    experiment = Experiment(
        store, reused, domains.schedule_policy(domain), domains.SCHEDULE_EVALUATOR
    )
    with experiment.record(3) as owner:
        cut = owner.capture(owner.propose())
        with pytest.raises(IsolationError, match="previously used live instance"):
            experiment.fork(cut, Intervention(kind="open"))
        root_result = owner.rollout()
    runtime_consumer.assert_scored(
        store, root_result, value=1, remaining=1, origin="policy_selected"
    )


def test_close_failure_retains_scored_outcome_and_releases_other_components(
    domains, runtime_consumer, tmp_path
):
    store = LocalStore(tmp_path / "store")
    workspace = tmp_path / "workspaces"
    domain = domains.report_domain(workspace)
    workspace_factory, ledger_factory = domain.participants

    def ledger_with_failing_close(data):
        cell = ledger_factory.allocate(data)

        def close():
            cell.close()
            raise OSError("fixture close failure")

        return domains.FixtureParticipant(cell.read, cell.write, close)

    fault = replace(
        domain,
        participants=(
            workspace_factory,
            replace(ledger_factory, allocate=ledger_with_failing_close),
        ),
    )
    experiment = Experiment(store, fault, domains.report_policy(domain), domains.REPORT_EVALUATOR)
    session = experiment.record(2)
    result = session.rollout()
    with pytest.raises(IsolationError, match="could not be cleaned up"):
        session.close()
    assert not list(workspace.iterdir())
    runtime_consumer.assert_scored(store, result, value=1, remaining=1, origin="policy_selected")
    events = experiment.audit()
    assert [event.kind for event in events[-3:]] == ["outcome", "failed", "closed"]
    assert events[-3].subject is not None
    assert store.get(Outcome, events[-3].subject) == result


def test_authoritative_audit_rejects_a_sibling_history_splice(domains, tmp_path):
    store = LocalStore(tmp_path / "store")
    domain = domains.report_domain(tmp_path / "workspaces")
    experiment = Experiment(store, domain, domains.report_policy(domain), domains.REPORT_EVALUATOR)
    with experiment.record(2) as sibling:
        unconnected = sibling.rollout().history_head
    assert unconnected is not None
    with experiment.record(2) as session:
        proposal = session.propose()
        proposed = next(
            event
            for event in reversed(experiment.audit())
            if event.invocation_id == proposal.invocation_id
        )
        assert proposed.subject is not None
        store.append(
            "action_admitted",
            session.lineage,
            subject=proposed.subject,
            invocation_id=proposal.invocation_id,
        )
        observation = ObservationEnvelope(
            invocation_id=proposal.invocation_id,
            status="ok",
            payload=domain.registry.pack(
                domain.observations,
                domains.report.ReportWritten(row=domains.report.ReportLine(value=12)),
            ),
        )
        forged = store.put(
            Turn(
                lineage=session.lineage,
                previous=unconnected,
                action=proposed.subject,
                observation=store.put(observation),
                visibility="policy_selected",
            )
        )
        store.append(
            "observation", session.lineage, subject=forged, invocation_id=proposal.invocation_id
        )
        with pytest.raises(ArtifactIntegrityError, match="prefix lineage"):
            experiment.audit()


def test_unpublished_cross_experiment_and_incompatible_scope_refused(domains, tmp_path):
    store = LocalStore(tmp_path / "store")
    domain = domains.report_domain(tmp_path / "workspaces")
    policy = domains.report_policy(domain)
    source = Experiment(store, domain, policy, domains.REPORT_EVALUATOR)
    sibling = Experiment(store, domain, policy, domains.REPORT_EVALUATOR)
    with source.record(2) as session:
        cut = session.capture(session.propose())
    with pytest.raises(ArtifactIntegrityError, match="not published"):
        sibling.fork(cut, Intervention(kind="open"))

    checkpoint = store.get(CheckpointManifest, cut)
    forged = store.put(checkpoint.model_copy(update={"remaining_actions": 1}))
    with pytest.raises(ArtifactIntegrityError, match="not published"):
        source.fork(forged, Intervention(kind="open"))

    reduced = replace(domain, participants=domain.participants[:-1])
    reopened = Experiment(
        store, reduced, policy, domains.REPORT_EVALUATOR, experiment_id=source.experiment_id
    )
    with pytest.raises(CapabilityError, match="different component slots"):
        reopened.fork(cut, Intervention(kind="open"))
    assert not list((tmp_path / "workspaces").iterdir())


def test_policy_checkpoint_refused_without_affirmative_capability(domains, tmp_path):
    store = LocalStore(tmp_path / "store")
    domain = domains.report_domain(tmp_path / "workspaces")
    forecast = domains.report_policy(domain)
    spec = forecast.spec.model_copy(
        update={"capabilities": PolicyCapability(checkpoint="unsupported")}
    )
    policy = replace(forecast, spec=spec)
    experiment = Experiment(store, domain, policy, domains.REPORT_EVALUATOR)
    with experiment.record(2) as session:
        proposal = session.propose()
        with pytest.raises(CapabilityError, match="checkpointing unsupported"):
            session.capture(proposal)
        assert session.remaining_actions == 2
    assert all(event.kind != "checkpoint" for event in experiment.audit())


def test_policy_that_mutates_during_proposal_is_rejected(domains, tmp_path):
    store = LocalStore(tmp_path / "store")
    domain = domains.schedule_domain()
    base_policy = domains.schedule_policy(domain)

    def mutating_policy(context):
        delegate = base_policy.build(context)

        class MutatingPolicy:
            observe = staticmethod(delegate.observe)
            close = staticmethod(delegate.close)
            proposals = 0

            def propose(self, view):
                self.proposals += 1
                return delegate.propose(view)

            def capture_context(self, deadline):
                return delegate.capture_context(deadline) + str(self.proposals).encode()

        return MutatingPolicy()

    policy = replace(base_policy, build=mutating_policy)
    experiment = Experiment(store, domain, policy, domains.SCHEDULE_EVALUATOR)
    with experiment.record(3) as session:
        with pytest.raises(CapabilityError, match="proposal changed checkpoint context"):
            session.propose()
        outcome = session.rollout()
    assert isinstance(outcome.evaluation.result, Invalid)
    assert outcome.evaluation.result.reason == InvalidReason.UNSUPPORTED_CAPABILITY
    assert outcome.remaining_actions == 3


def test_probe_divergence_is_recorded_as_invalid_and_cleans_workspace(domains, tmp_path):
    store = LocalStore(tmp_path / "store")
    workspace = tmp_path / "workspaces"
    domain = domains.report_domain(workspace)
    policy = domains.report_policy(domain)
    source = Experiment(store, domain, policy, domains.REPORT_EVALUATOR)
    with source.record(2) as session:
        cut = session.capture(session.propose())

    def changed_projection(parts):
        return {**domain.projection(parts), "writes": b"diverged despite identical snapshot bytes"}

    changed = replace(domain, projection=changed_projection)
    reopened = Experiment(
        store, changed, policy, domains.REPORT_EVALUATOR, experiment_id=source.experiment_id
    )
    with pytest.raises(RestoreMismatchError, match="independent probes diverged"):
        reopened.fork(cut, Intervention(kind="open"))
    assert not list(workspace.iterdir())
    invalid_ref = next(event.subject for event in reopened.audit() if event.kind == "outcome")
    assert invalid_ref is not None
    outcome = store.get(Outcome, invalid_ref)
    assert isinstance(outcome.evaluation.result, Invalid)
    assert outcome.evaluation.result.reason == InvalidReason.INCOMPATIBLE_STATE
    assert outcome.evaluation.terminal is None
    assert outcome.remaining_actions == 2


def test_probe_that_writes_to_the_workspace_cannot_publish_a_cut(domains, tmp_path):
    store = LocalStore(tmp_path / "store")
    workspace = tmp_path / "workspaces"
    domain = domains.report_domain(workspace)
    changed = []

    def mutating_projection(parts):
        readings = domain.projection(parts)
        (state,) = workspace.glob("branch-*/report-state.dat")
        mutated = state.read_bytes() + b"write outside the fixture barrier"
        state.write_bytes(mutated)
        changed.append(BlobRef(digest=bytes_identity(mutated), size=len(mutated)))
        return readings

    fault = replace(domain, projection=mutating_projection)
    experiment = Experiment(store, fault, domains.report_policy(domain), domains.REPORT_EVALUATOR)
    with experiment.record(2) as session:
        with pytest.raises(RestoreMismatchError, match="probe changed declared checkpoint state"):
            session.capture(session.propose())
    assert not list(workspace.iterdir())
    assert all(event.kind != "checkpoint" for event in experiment.audit())
    (mutated_ref,) = changed
    with pytest.raises(ArtifactIntegrityError, match="could not read local artifact"):
        store.get_blob(mutated_ref)


def test_failed_frozen_evaluation_is_invalid_without_losing_terminal_evidence(domains, tmp_path):
    store = LocalStore(tmp_path / "store")
    domain = domains.report_domain(tmp_path / "workspaces")

    def invalid_evaluation(components):
        components[domains.REPORT_LEDGER] = b"999"

    evaluator = replace(domains.REPORT_EVALUATOR, evaluate=invalid_evaluation)
    experiment = Experiment(store, domain, domains.report_policy(domain), evaluator)
    with experiment.record(2) as session:
        outcome = session.rollout()
    assert isinstance(outcome.evaluation.result, Invalid)
    assert outcome.evaluation.result.reason == InvalidReason.EVALUATOR_ERROR
    assert outcome.evaluation.terminal is not None
    assert any(event.kind == "frozen" for event in experiment.audit())


def test_composite_freeze_cannot_omit_a_declared_evaluator_input(domains, tmp_path):
    store = LocalStore(tmp_path / "store")
    domain = domains.report_domain(tmp_path / "workspaces")
    experiment = Experiment(store, domain, domains.report_policy(domain), domains.REPORT_EVALUATOR)
    with experiment.record(2) as source:
        checkpoint = store.get(CheckpointManifest, source.capture(source.propose()))
    assert len(checkpoint.components) == 2

    with experiment.record(2) as target:
        incomplete = store.put(FrozenState(components=checkpoint.components[:1], history_head=None))
        with pytest.raises(ArtifactIntegrityError, match="components differ from.*slots"):
            store.append("frozen", target.lineage, subject=incomplete)
            experiment.audit()


def test_second_component_capture_failure_aborts_publication_and_resumes_in_reverse(
    domains, tmp_path
):
    events = []
    store = LocalStore(tmp_path / "store")
    workspace = tmp_path / "workspaces"
    domain = domains.report_domain(workspace)

    def instrument(factory):
        component = factory.slot.component_id

        class Monitored(domains.FixtureParticipant):
            def capture(self, deadline: Deadline) -> bytes:
                events.append((component, "capture"))
                if component == domains.REPORT_LEDGER:
                    raise OSError("fixture capture fault")
                return super().capture(deadline)

            def resume(self) -> None:
                events.append((component, "resume"))
                super().resume()

        def allocate(data):
            participant = factory.allocate(data)
            return Monitored(participant.read, participant.write, participant.close)

        return replace(factory, allocate=allocate)

    fault = replace(domain, participants=tuple(map(instrument, domain.participants)))
    experiment = Experiment(store, fault, domains.report_policy(domain), domains.REPORT_EVALUATOR)
    with experiment.record(2) as session:
        with pytest.raises(OSError, match="fixture capture fault"):
            session.capture(session.propose())
        assert session.remaining_actions == 2
    assert events == [
        (domains.WORKSPACE, "capture"),
        (domains.REPORT_LEDGER, "capture"),
        (domains.REPORT_LEDGER, "resume"),
        (domains.WORKSPACE, "resume"),
    ]
    assert not list(workspace.iterdir())
    assert all(event.kind != "checkpoint" for event in experiment.audit())


@pytest.mark.parametrize("error", [JobCancelled, LeaseLost])
@pytest.mark.parametrize("when", ["before", "during"])
def test_capture_respects_attempt_fence_and_deadline(domains, tmp_path, error, when):
    control = _CaptureControl()
    domain = domains.schedule_domain()
    (factory,) = domain.participants
    captures: list[Deadline] = []

    class Monitored(domains.FixtureParticipant):
        def capture(self, deadline: Deadline) -> bytes:
            captures.append(deadline)
            if when == "during":
                control.failure = error("attempt fence closed")
            return super().capture(deadline)

    def allocate(data):
        participant = factory.allocate(data)
        return Monitored(participant.read, participant.write, participant.close)

    domain = replace(domain, participants=(replace(factory, allocate=allocate),))
    experiment = Experiment(
        LocalStore(tmp_path), domain, domains.schedule_policy(domain), domains.SCHEDULE_EVALUATOR
    )
    with experiment.record(2, attempt_id="att_" + "a" * 32, control=control) as session:
        proposal = session.propose()
        if when == "before":
            control.failure = error("attempt fence closed")
        with pytest.raises(error, match="attempt fence closed"):
            session.capture(proposal, timeout=120)
        assert session.remaining_actions == 2

    assert bool(captures) == (when == "during")
    assert all(deadline == control.deadline for deadline in captures)
    assert all(event.kind != "checkpoint" for event in experiment.audit())


def test_capture_repeats_published_cut_after_attempt_fence_closes(domains, tmp_path):
    control = _CaptureControl()
    domain = domains.schedule_domain()
    experiment = Experiment(
        LocalStore(tmp_path), domain, domains.schedule_policy(domain), domains.SCHEDULE_EVALUATOR
    )
    with experiment.record(2, attempt_id="att_" + "a" * 32, control=control) as session:
        proposal = session.propose()
        cut = session.capture(proposal)
        control.failure = JobCancelled("attempt fence closed")
        assert session.capture(proposal) == cut

    assert [event.subject for event in experiment.audit() if event.kind == "checkpoint"] == [cut]


def test_cooperative_deadline_during_second_quiesce_releases_both_participants(domains, tmp_path):
    trace = []
    store = LocalStore(tmp_path / "store")
    workspace = tmp_path / "workspaces"
    domain = domains.report_domain(workspace)

    def instrument(factory):
        component = factory.slot.component_id

        class Timed(domains.FixtureParticipant):
            def quiesce(self, deadline: Deadline) -> None:
                super().quiesce(deadline)
                trace.append((component, "quiesce"))
                if component == domains.REPORT_LEDGER:
                    while (remaining := deadline.expires_at - monotonic()) > 0:
                        sleep(remaining)
                    deadline.check()

            def resume(self) -> None:
                trace.append((component, "resume"))
                super().resume()

        def allocate(data):
            participant = factory.allocate(data)
            return Timed(participant.read, participant.write, participant.close)

        return replace(factory, allocate=allocate)

    monitored = replace(domain, participants=tuple(map(instrument, domain.participants)))
    experiment = Experiment(
        store, monitored, domains.report_policy(domain), domains.REPORT_EVALUATOR
    )
    with experiment.record(2) as session:
        proposal = session.propose()
        with pytest.raises(JobCancelled, match="deadline expired"):
            session.capture(proposal, timeout=0.75)
        result = session.rollout()
    assert trace == [
        (domains.WORKSPACE, "quiesce"),
        (domains.REPORT_LEDGER, "quiesce"),
        (domains.REPORT_LEDGER, "resume"),
        (domains.WORKSPACE, "resume"),
    ]
    assert isinstance(result.evaluation.result, Invalid)
    assert result.evaluation.result.reason == InvalidReason.CANCELLED
    assert result.remaining_actions == 2
    assert not list(workspace.iterdir())
    assert all(event.kind not in ("checkpoint", "action_admitted") for event in experiment.audit())


def test_failed_restore_of_second_participant_closes_first_and_preserves_cut(domains, tmp_path):
    store = LocalStore(tmp_path / "store")
    workspace = tmp_path / "workspaces"
    domain = domains.report_domain(workspace)
    policy = domains.report_policy(domain)
    source = Experiment(store, domain, policy, domains.REPORT_EVALUATOR)
    with source.record(2) as session:
        cut = session.capture(session.propose())
    original = store.get(CheckpointManifest, cut)

    def fail(data):
        raise OSError("second component did not restore")

    fault = replace(
        domain,
        participants=(domain.participants[0], replace(domain.participants[1], allocate=fail)),
    )
    reopened = Experiment(
        store, fault, policy, domains.REPORT_EVALUATOR, experiment_id=source.experiment_id
    )
    with pytest.raises(OSError, match="second component did not restore"):
        reopened.fork(cut, Intervention(kind="open"))
    assert not list(workspace.iterdir())
    assert store.get(CheckpointManifest, cut) == original
