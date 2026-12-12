from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import Event

import pytest

from continuum.artifacts import ArtifactStore, digest_leaf, read_local_file, write_immutable_file
from continuum.backends.logical import LOGICAL_ID, LogicalBackend, LogicalEnvironment
from continuum.backends.workspace import WorkspaceBackend
from continuum.checkpoints import CheckpointStore, EnvironmentSnapshot, capture, restore
from continuum.core.canonical import digest, encode, identity
from continuum.core.errors import (
    ArtifactIntegrityError,
    ArtifactWriteError,
    CapabilityError,
    ConsistencyError,
    InvalidBoundaryError,
    RestoreMismatchError,
)
from continuum.core.models import (
    Action,
    Budget,
    CaptureRequest,
    Decision,
    LogicalFragment,
    PolicyView,
    Transcript,
    TreeEntry,
)
from continuum.fixture import TASK, ReportEvaluator, ScriptedPolicy
from continuum.runtime import Session

RUN = "exp_" + "2" * 32
REQUEST = CaptureRequest(required=("logical", "agent_context", "budget"))


def _session(environment=None, policy=None):
    return Session(
        environment or LogicalBackend().prepare(),
        policy or ScriptedPolicy(),
        PolicyView(transcript=Transcript(instruction=TASK), budget=Budget(remaining_actions=3)),
    )


def _capture(store, session, decision, request=REQUEST):
    return capture(
        store,
        session,
        decision,
        LogicalBackend(),
        request,
        experiment_id=RUN,
        proposal_event=digest(b"proposal-event"),
        config_digest=digest(b"config"),
        evaluator=ReportEvaluator.identity,
    )


def _artifact_path(store, ref):
    leaf = digest_leaf(ref.digest)
    return store.root / "artifacts" / "sha256" / leaf[:2] / leaf


def test_exact_prefix_remaining_budget_and_isolated_branches(tmp_path):
    class CountingPolicy(ScriptedPolicy):
        proposals = 0

        def propose(self, view):
            self.proposals += 1
            return super().propose(view)

    policy = CountingPolicy()
    store = CheckpointStore(tmp_path)
    with _session(policy=policy) as original:
        original.step(original.propose())
        proposal = original.propose()
        cut = original.view
        manifest = _capture(store, original, proposal)
        key = identity(manifest)
        parent = store.path_for_checkpoint(key)
        parent_before = parent.read_bytes()
        assert parent_before == encode(manifest)
        assert store.get(Decision, manifest.decision) == proposal
        assert store.get(Transcript, manifest.transcript) == cut.transcript
        assert store.get(Budget, manifest.budget) == cut.budget
        with (
            restore(store, key, LogicalBackend(), policy) as sibling,
            restore(store, key, LogicalBackend(), policy) as alternative,
        ):
            assert policy.proposals == 2
            assert sibling.session.view == alternative.session.view == cut
            assert alternative.evidence.environment_digest == manifest.environment.digest
            assert alternative.evidence.transcript_digest == manifest.transcript.digest
            assert alternative.evidence.budget_digest == manifest.budget.digest
            alternative.session.force(
                Action(kind="write_report", method="sum"), "forced_alternative"
            )
            assert alternative.session.view.budget.remaining_actions == 1
            assert sibling.session.view == original.view == cut
            alternative_terminal = alternative.session.continue_to_terminal()
            sibling_terminal = sibling.session.continue_to_terminal()
        assert alternative_terminal != sibling_terminal
        assert parent.read_bytes() == parent_before
        assert store.get(EnvironmentSnapshot, manifest.environment).fragment.report is None
        assert original.step(proposal).origin == "policy_selected"


@pytest.mark.parametrize("damage", ["missing", "corrupt"])
def test_invalid_checkpoint_artifact_prevents_restore(tmp_path, damage):
    store = CheckpointStore(tmp_path)
    with _session() as session:
        manifest = _capture(store, session, session.propose())
    budget = _artifact_path(store, manifest.budget)
    if damage == "missing":
        budget.unlink()
    else:
        before = budget.read_bytes()
        after = before.replace(b'"remaining_actions":3', b'"remaining_actions":2')
        assert after != before
        budget.write_bytes(after)

    class NeverRestored(LogicalBackend):
        def restore(self, fragment):
            pytest.fail("materialization preceded object verification")

    with pytest.raises(ArtifactIntegrityError):
        restore(store, identity(manifest), NeverRestored(), ScriptedPolicy())


def test_mismatched_restore_closes_acquired_environment(tmp_path):
    store = CheckpointStore(tmp_path)
    with _session() as session:
        manifest = _capture(store, session, session.propose())

    class DivergentEnvironment(LogicalEnvironment):
        closed = False

        def close(self):
            self.closed = True
            super().close()

    environment = DivergentEnvironment(LogicalFragment(backend=LOGICAL_ID, quantities=(4,)))

    class DivergentBackend(LogicalBackend):
        def restore(self, fragment):
            return environment

    with pytest.raises(RestoreMismatchError, match="does not match"):
        restore(store, identity(manifest), DivergentBackend(), ScriptedPolicy())
    assert environment.closed


def test_inflight_mutation_and_unavailable_boundary_fail_before_commit(tmp_path):
    entered = Event()
    release = Event()

    class BlockingEnvironment(LogicalEnvironment):
        def apply(self, action):
            entered.set()
            if not release.wait(timeout=5):
                pytest.fail("action was not released")
            return super().apply(action)

    store = CheckpointStore(tmp_path)
    environment = BlockingEnvironment(LogicalFragment(backend=LOGICAL_ID, quantities=(2,)))
    with _session(environment=environment) as session, ThreadPoolExecutor(max_workers=1) as pool:
        decision = session.propose()
        with pytest.raises(CapabilityError, match="process_memory"):
            _capture(store, session, decision, CaptureRequest(required=("process_memory",)))
        with pytest.raises(InvalidBoundaryError):
            _capture(
                store,
                session,
                Decision(action=decision.action, generation=0, boundary="after_action"),
            )
        action = pool.submit(session.step, decision)
        try:
            assert entered.wait(timeout=5)
            with pytest.raises(ConsistencyError, match="in-flight"):
                _capture(store, session, decision)
        finally:
            release.set()
        action.result(timeout=5)
        with pytest.raises(InvalidBoundaryError):
            _capture(store, session, decision)
    assert not (tmp_path / "checkpoints").exists()


def test_references_are_verified_before_manifest_publication(tmp_path):
    store = CheckpointStore(tmp_path)
    with _session() as session:
        manifest = _capture(store, session, session.propose())
    dangling = manifest.model_copy(
        update={"budget": manifest.budget.model_copy(update={"digest": digest(b"missing")})}
    )
    with pytest.raises(ArtifactIntegrityError):
        store.publish_checkpoint(dangling)
    assert not store.path_for_checkpoint(identity(dangling)).exists()

    decision = store.get(Decision, manifest.decision).model_copy(
        update={"boundary": "after_action"}
    )
    after_action = manifest.model_copy(update={"decision": store.put(decision)})
    with pytest.raises(InvalidBoundaryError):
        store.publish_checkpoint(after_action)
    assert not store.path_for_checkpoint(identity(after_action)).exists()


def test_malformed_workspace_tree_is_rejected_at_manifest_boundary(tmp_path):
    store = CheckpointStore(tmp_path / "run")
    backend = WorkspaceBackend(tmp_path)
    with _session(environment=backend.prepare()) as session:
        manifest = capture(
            store,
            session,
            session.propose(),
            backend,
            CaptureRequest(required=("workspace", "agent_context", "budget")),
            experiment_id=RUN,
            proposal_event=digest(b"proposal-event"),
            config_digest=digest(b"config"),
            evaluator=ReportEvaluator.identity,
        )
    snapshot = store.get(EnvironmentSnapshot, manifest.environment)
    fragment = snapshot.fragment.model_copy(
        update={"entries": (TreeEntry(path="../escape", kind="file", content_b64="YQ=="),)}
    )
    malformed = EnvironmentSnapshot(fragment=fragment)
    with pytest.raises(ArtifactIntegrityError, match="workspace tree"):
        store.put(malformed)
    # Imported inline M2 artifacts can still reach the older read boundary.
    altered = manifest.model_copy(update={"environment": ArtifactStore(store.root).put(malformed)})
    with pytest.raises(ArtifactIntegrityError, match="workspace tree"):
        store.publish_checkpoint(altered)
    destination = store.path_for_checkpoint(identity(altered))
    assert not destination.exists()
    write_immutable_file(store.root, destination.relative_to(store.root), encode(altered))
    with pytest.raises(ArtifactIntegrityError, match="workspace tree"):
        store.read_checkpoint(identity(altered))


def test_atomic_exclusive_publication_is_idempotent_under_racing_writers(tmp_path):
    relative = Path("plans") / "comparison.json"
    original = b"trusted record"
    with ThreadPoolExecutor(max_workers=8) as pool:
        futures = [
            pool.submit(write_immutable_file, tmp_path, relative, original) for _ in range(16)
        ]
        for future in futures:
            future.result(timeout=10)
    assert read_local_file(tmp_path, relative) == original
    with pytest.raises(ArtifactIntegrityError):
        write_immutable_file(tmp_path, relative, b"changed record")
    assert read_local_file(tmp_path, relative) == original
    assert list((tmp_path / "plans").iterdir()) == [tmp_path / relative]


def test_atomic_fault_discards_stage_and_does_not_publish(tmp_path, monkeypatch):
    from continuum import artifacts

    def fail_sync(_):
        raise OSError("simulated sync failure")

    monkeypatch.setattr(artifacts.os, "fsync", fail_sync)
    relative = Path("report.json")
    with pytest.raises(ArtifactWriteError):
        write_immutable_file(tmp_path, relative, b"trusted record")
    assert not list(tmp_path.iterdir())


def test_traversal_and_noncanonical_digest_are_rejected(tmp_path):
    with pytest.raises(ArtifactIntegrityError, match="relative artifact path"):
        write_immutable_file(tmp_path, Path("../escape.json"), b"forbidden")
    with pytest.raises(ArtifactIntegrityError, match="SHA-256"):
        CheckpointStore(tmp_path).read_checkpoint("sha256:../escape.json")
