"""Run the public capture, fork, score and audit flow from an installed consumer."""

from pathlib import Path
from tempfile import TemporaryDirectory

from continuum.execution import (
    BranchSpec,
    CheckpointManifest,
    Experiment,
    FrozenState,
    Intervention,
    LocalStore,
    Outcome,
    RestoreReceipt,
    Turn,
)
from continuum.v2 import (
    MAX_PAYLOAD_BYTES,
    ActionEnvelope,
    ActionOrigin,
    BlobRef,
    ObservationEnvelope,
    Scored,
    record_identity,
    require_observation_for,
)

from . import report, scheduling
from .runtime_domains import (
    REPORT_EVALUATOR,
    REPORT_LEDGER,
    SCHEDULE,
    SCHEDULE_EVALUATOR,
    WORKSPACE,
    report_bytes,
    report_domain,
    report_policy,
    schedule_domain,
    schedule_policy,
)


def assert_scored(
    store: LocalStore, outcome: Outcome, *, value: float, remaining: int, origin: ActionOrigin
) -> None:
    assert isinstance(outcome.evaluation.result, Scored)
    assert outcome.evaluation.result.scalar == value
    assert outcome.remaining_actions == remaining
    assert outcome.history_head is not None
    assert outcome.evaluation.terminal is not None
    frozen = store.get(FrozenState, outcome.evaluation.terminal.artifact)
    assert frozen.history_head == outcome.history_head
    turn = store.get(Turn, outcome.history_head)
    assert turn.lineage == outcome.lineage
    action = store.get(ActionEnvelope, turn.action)
    observation = store.get(ObservationEnvelope, turn.observation)
    assert action.origin == origin
    require_observation_for(action, observation)


def assert_restored(store: LocalStore, outcome: Outcome, cut: BlobRef) -> None:
    assert outcome.parent_cut == cut
    assert outcome.restore_receipt is not None
    receipt = store.get(RestoreReceipt, outcome.restore_receipt)
    checkpoint = store.get(CheckpointManifest, cut)
    assert receipt.cut == cut
    assert receipt.components == checkpoint.components
    assert receipt.probes == checkpoint.probes


def verify_workspace(root: Path, *, repetitions: int = 1) -> None:
    storage = LocalStore(root / "objects")
    workspace = root / "workspaces"
    domain = report_domain(workspace)
    experiment = Experiment(storage, domain, report_policy(domain), REPORT_EVALUATOR)
    alternative = Intervention(
        kind="alternative",
        payload=domain.registry.pack(
            domain.actions, report.WriteReport(aggregation=report.Aggregation(operation="count"))
        ),
        visibility="audit_only",
    )
    with experiment.record(2) as original:
        original_action = original.propose()
        cut = original.capture(original_action)
        checkpoint = storage.get(CheckpointManifest, cut)
        refs = {component.component_id: component for component in checkpoint.components}
        assert set(refs) == {REPORT_LEDGER, WORKSPACE}
        assert refs[WORKSPACE].artifact.size > MAX_PAYLOAD_BYTES
        assert storage.get_blob(refs[WORKSPACE].artifact) == report_bytes(report.INITIAL_STATE)
        assert storage.get_blob(refs[REPORT_LEDGER].artifact) == b"0"
        assert storage.get(ActionEnvelope, checkpoint.proposal) == original_action
        root_outcome = original.rollout()

    assert_scored(storage, root_outcome, value=1, remaining=1, origin="policy_selected")
    for replicate in range(repetitions):
        with experiment.fork(cut, alternative, replicate=replicate) as branch:
            assert branch.remaining_actions == 2
            outcome = branch.rollout()
        assert_scored(storage, outcome, value=0, remaining=1, origin="forced_alternative")
        assert_restored(storage, outcome, cut)
        assert storage.get(CheckpointManifest, cut) == checkpoint
    assert not list(workspace.iterdir())
    plans = tuple(
        storage.get(BranchSpec, event.subject)
        for event in experiment.audit()
        if event.kind == "branch_created" and event.subject is not None
    )
    assert len({record_identity(plan) for plan in plans}) == repetitions
    assert {plan.replicate for plan in plans} == set(range(repetitions))


def verify_logical(root: Path, *, repetitions: int = 1) -> None:
    storage = LocalStore(root / "objects")
    domain = schedule_domain()
    experiment = Experiment(storage, domain, schedule_policy(domain), SCHEDULE_EVALUATOR)
    with experiment.record(3) as original:
        first = original.propose()
        cut = original.capture(first)
        original.step(first)
        continuation = original.propose()
        nested_cut = original.capture(continuation)
        root_outcome = original.rollout()

    assert_scored(storage, root_outcome, value=1, remaining=1, origin="policy_selected")
    checkpoint = storage.get(CheckpointManifest, nested_cut)
    assert checkpoint.remaining_actions == 2
    assert {component.component_id for component in checkpoint.components} == {
        SCHEDULE,
        scheduling.POLICY_COMPONENT_ID,
    }
    assert checkpoint.history_head is not None
    for replicate in range(repetitions):
        with experiment.fork(nested_cut, Intervention(kind="open"), replicate=replicate) as branch:
            action = branch.propose()
            job = domain.registry.unpack(domain.actions, action.payload)
            assert job.job == 1
            assert job.start_slot == 1
            outcome = branch.rollout()
        assert_scored(storage, outcome, value=1, remaining=1, origin="policy_selected")
        assert_restored(storage, outcome, nested_cut)
        assert outcome.history_head is not None
        assert storage.get(Turn, outcome.history_head).previous == checkpoint.history_head
    assert storage.get(CheckpointManifest, cut).remaining_actions == 3
    assert storage.get(CheckpointManifest, nested_cut) == checkpoint
    assert experiment.audit()[-1].kind == "closed"


def verify_runtime(root: Path) -> None:
    workspace = root / "workspace"
    logical = root / "logical"
    workspace.mkdir()
    logical.mkdir()
    verify_workspace(workspace)
    verify_logical(logical)


def verify_installed_runtime() -> None:
    with TemporaryDirectory(prefix="continuum-runtime-") as temporary:
        verify_runtime(Path(temporary))


if __name__ == "__main__":
    verify_installed_runtime()
    print("Both detached domains passed checkpoint, restore, rollout, and audit conformance.")
