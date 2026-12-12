"""Local journal publication, corruption controls, and restart behavior."""

import sqlite3
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from pathlib import Path

import pytest

from continuum.artifacts import MAX_ARTIFACT_BYTES
from continuum.core.errors import ArtifactIntegrityError
from continuum.execution.protocols import ComponentSlot
from continuum.execution.records import (
    MAX_PROBES,
    MAX_SESSION_ACTIONS,
    AttemptStart,
    BranchSpec,
    CheckpointManifest,
    FrozenState,
    Intervention,
    Lineage,
    Outcome,
    ProbeReading,
)
from continuum.execution.store import LocalStore
from continuum.v2 import (
    ActionEnvelope,
    BlobRef,
    ComponentRef,
    Evaluation,
    EvaluatorDescriptor,
    ImplementationRef,
    Payload,
    PolicyCapability,
    PolicySpec,
    ScalarDescriptor,
    SchemaRef,
    Scored,
    WireError,
    bytes_identity,
    encode_record,
    record_identity,
)

_LINEAGE = Lineage(
    experiment_id="exp_" + "1" * 32,
    trajectory_id="trj_" + "2" * 32,
    branch_id=None,
    attempt_id="att_" + "3" * 32,
)
_OTHER_EXPERIMENT = "exp_" + "4" * 32
_INVOCATION = "inv_" + "5" * 32
_FINGERPRINT = bytes_identity(b"offline test component profile")
_COMPONENT_SCHEMA = SchemaRef(namespace="testing.execution", name="buffer", version=1)
_IMPLEMENTATION = ImplementationRef(
    implementation=SchemaRef(namespace="testing.execution", name="fixture", version=1),
    configuration_digest=_FINGERPRINT,
)
_POLICY = PolicySpec(
    identity=_IMPLEMENTATION, capabilities=PolicyCapability(checkpoint="stateless")
)
_EVALUATOR = EvaluatorDescriptor(
    identity=_IMPLEMENTATION,
    scalar=ScalarDescriptor(
        name="value", unit="points", direction="maximize", lower=0.0, upper=1.0
    ),
)
_PROPOSED = ActionEnvelope(
    invocation_id=_INVOCATION,
    origin="policy_selected",
    payload=Payload(
        kind="action",
        schema_ref=SchemaRef(namespace="testing.execution", name="advance", version=1),
        json_text="{}",
    ),
)


def _blob_path(root: Path, ref: BlobRef) -> Path:
    leaf = ref.digest.removeprefix("sha256:")
    return root / "execution" / "objects" / "sha256" / leaf[:2] / leaf


def _checkpoint(store: LocalStore, component: BlobRef) -> CheckpointManifest:
    initial = store.put(
        AttemptStart(
            domain=_IMPLEMENTATION,
            policy=_POLICY,
            evaluator=_EVALUATOR,
            remaining_actions=3,
            slots=(
                ComponentSlot(
                    component_id="state",
                    schema_ref=_COMPONENT_SCHEMA,
                    backend_fingerprint=_FINGERPRINT,
                ),
            ),
        )
    )
    store.append("record_started", _LINEAGE, subject=initial)
    action = store.put(_PROPOSED)
    event = store.append("proposed", _LINEAGE, subject=action, invocation_id=_INVOCATION)
    return CheckpointManifest(
        lineage=_LINEAGE,
        parent_cut=None,
        proposal_event=record_identity(event),
        proposal_sequence=event.sequence,
        proposal=action,
        history_head=None,
        components=(
            ComponentRef(
                component_id="state",
                schema_ref=_COMPONENT_SCHEMA,
                artifact=component,
                backend_fingerprint=_FINGERPRINT,
            ),
        ),
        policy=_POLICY,
        evaluator=_EVALUATOR,
        domain=_IMPLEMENTATION,
        remaining_actions=3,
        probes=(ProbeReading(name="value", digest=bytes_identity(b"reference observation")),),
    )


def _next_cut(
    store: LocalStore, manifest: CheckpointManifest, lineage: Lineage, parent: BlobRef
) -> CheckpointManifest:
    proposal = _PROPOSED.model_copy(
        update={"invocation_id": "inv_" + "6" * 32, "origin": "forced_alternative"}
    )
    subject = store.put(proposal)
    event = store.append("proposed", lineage, subject=subject, invocation_id=proposal.invocation_id)
    return manifest.model_copy(
        update={
            "lineage": lineage,
            "parent_cut": parent,
            "proposal_event": record_identity(event),
            "proposal_sequence": event.sequence,
            "proposal": subject,
        }
    )


def test_persisted_records_enforce_runtime_budget_and_probe_limits(tmp_path: Path) -> None:
    store = LocalStore(tmp_path)
    manifest = _checkpoint(store, store.put_blob(b"synthetic state"))
    start_event = store.event_at(_LINEAGE.experiment_id, 1)
    assert start_event.subject is not None
    start = store.get(AttemptStart, start_event.subject)
    max_start = store.put(start.model_copy(update={"remaining_actions": MAX_SESSION_ACTIONS}))
    assert store.get(AttemptStart, max_start).remaining_actions == MAX_SESSION_ACTIONS
    for budget in (0, MAX_SESSION_ACTIONS + 1):
        with pytest.raises(WireError, match="invalid v2 record model"):
            store.put(start.model_copy(update={"remaining_actions": budget}))

    probes = tuple(
        ProbeReading(name=f"probe-{index}", digest=_FINGERPRINT) for index in range(MAX_PROBES + 1)
    )
    max_cut = store.put(manifest.model_copy(update={"probes": probes[:MAX_PROBES]}))
    assert len(store.get(CheckpointManifest, max_cut).probes) == MAX_PROBES
    with pytest.raises(WireError, match="invalid v2 record model"):
        store.put(manifest.model_copy(update={"probes": probes}))


def test_large_state_uses_verified_blob_references(tmp_path: Path) -> None:
    store = LocalStore(tmp_path)
    state = bytes(range(256)) * 300
    ref = store.put_blob(state)
    assert store.put_blob(state) == ref
    assert LocalStore(tmp_path).get_blob(ref) == state
    assert store.get_blob(store.put_blob(b"")) == b""
    with pytest.raises(ArtifactIntegrityError, match="within the limit"):
        store.put_blob(bytes(MAX_ARTIFACT_BYTES + 1))
    for invalid_ref in (
        BlobRef(digest=ref.digest, size=3),
        BlobRef(digest=ref.digest, size=ref.size + 1),
    ):
        with pytest.raises(ArtifactIntegrityError, match="byte limit|size mismatch"):
            store.get_blob(invalid_ref)
    _blob_path(tmp_path, ref).write_bytes(bytes(len(state)))
    with pytest.raises(ArtifactIntegrityError, match="digest or size mismatch"):
        store.get_blob(ref)


def test_checkpoint_visibility_requires_every_staged_component(tmp_path: Path) -> None:
    store = LocalStore(tmp_path)
    state = b"state bytes" * 7000
    expected = BlobRef(digest=bytes_identity(state), size=len(state))
    manifest = _checkpoint(store, expected)
    subject = store.put(manifest)
    assert store.get(CheckpointManifest, subject) == manifest
    assert store.find_event(_LINEAGE.experiment_id, "checkpoint", subject) is None
    with pytest.raises(ArtifactIntegrityError, match="could not read local artifact"):
        store.append("checkpoint", _LINEAGE, subject=subject)
    assert len(LocalStore(tmp_path).events(_LINEAGE.experiment_id)) == 2

    store.put_blob(state)
    event = store.append("checkpoint", _LINEAGE, subject=subject)
    assert event.sequence == 3
    verify = LocalStore(tmp_path)
    assert verify.find_event(_LINEAGE.experiment_id, "checkpoint", subject) == event
    assert verify.event_at(_LINEAGE.experiment_id, event.sequence) == event
    assert verify.find_event(_OTHER_EXPERIMENT, "checkpoint", subject) is None
    assert verify.events(_OTHER_EXPERIMENT) == ()


def test_checkpoint_refuses_cross_experiment_and_unlinked_proposal(tmp_path: Path) -> None:
    store = LocalStore(tmp_path)
    manifest = _checkpoint(store, store.put_blob(b"component"))
    cut = store.put(manifest)
    unrelated = _LINEAGE.model_copy(update={"experiment_id": _OTHER_EXPERIMENT})
    with pytest.raises(ArtifactIntegrityError, match="lineage differs"):
        store.append("checkpoint", unrelated, subject=cut)
    forged = store.put(manifest.model_copy(update={"proposal_event": bytes_identity(b"forgery")}))
    with pytest.raises(ArtifactIntegrityError, match="proposal event is absent or differs"):
        store.append("checkpoint", _LINEAGE, subject=forged)
    assert [event.kind for event in store.events(_LINEAGE.experiment_id)] == [
        "record_started",
        "proposed",
    ]


def test_later_and_branched_cuts_bind_their_exact_predecessor(tmp_path: Path) -> None:
    store = LocalStore(tmp_path)
    manifest = _checkpoint(store, store.put_blob(b"component"))
    first_cut = store.put(manifest)
    store.append("checkpoint", _LINEAGE, subject=first_cut)
    later = _next_cut(store, manifest, _LINEAGE, first_cut)
    latest = store.put(later)
    store.append("checkpoint", _LINEAGE, subject=latest)
    stale = store.put(manifest.model_copy(update={"parent_cut": latest}))
    with pytest.raises(ArtifactIntegrityError, match="latest prior cut"):
        store.append("checkpoint", _LINEAGE, subject=stale)

    spec = store.put(
        BranchSpec(
            experiment_id=_LINEAGE.experiment_id,
            parent_cut=latest,
            intervention=Intervention(kind="original"),
            policy=_IMPLEMENTATION,
            evaluator=_IMPLEMENTATION,
        )
    )
    copied_scope = _LINEAGE.model_copy(
        update={"branch_id": spec.digest, "attempt_id": "att_" + "7" * 32}
    )
    with pytest.raises(ArtifactIntegrityError, match="published cut in its trajectory"):
        store.append("branch_created", copied_scope, subject=spec)
    child = copied_scope.model_copy(update={"trajectory_id": "trj_" + "8" * 32})
    store.append("branch_created", child, subject=spec)
    wrong = _next_cut(store, manifest, child, first_cut)
    with pytest.raises(ArtifactIntegrityError, match="branch source cut"):
        store.append("checkpoint", child, subject=store.put(wrong))
    nested = wrong.model_copy(update={"parent_cut": latest})
    nested_event = store.append("checkpoint", child, subject=store.put(nested))
    assert nested_event.lineage == child


def test_outcome_cannot_reuse_another_attempts_freeze_marker(tmp_path: Path) -> None:
    store = LocalStore(tmp_path)
    manifest = _checkpoint(store, store.put_blob(b"component"))
    frozen = store.put(FrozenState(components=manifest.components, history_head=None))
    store.append("frozen", _LINEAGE, subject=frozen)
    other = _LINEAGE.model_copy(
        update={"trajectory_id": "trj_" + "8" * 32, "attempt_id": "att_" + "7" * 32}
    )
    terminal = ComponentRef(
        component_id="terminal",
        schema_ref=SchemaRef(namespace="continuum.execution", name="frozen-state", version=1),
        artifact=frozen,
        backend_fingerprint=_FINGERPRINT,
    )
    outcome = store.put(
        Outcome(
            lineage=other,
            parent_cut=None,
            history_head=None,
            evaluation=Evaluation(
                evaluator=_EVALUATOR, terminal=terminal, result=Scored(scalar=1.0)
            ),
            remaining_actions=0,
        )
    )
    with pytest.raises(ArtifactIntegrityError, match="own committed freeze"):
        store.append("outcome", other, subject=outcome)
    store.append("frozen", other, subject=frozen)
    assert store.append("outcome", other, subject=outcome).subject == outcome


def test_journal_audit_rejects_rehashed_chain_divergence(tmp_path: Path) -> None:
    store = LocalStore(tmp_path)
    first = store.append("record_started", _LINEAGE)
    second = store.append("closed", _LINEAGE)
    assert second.previous == record_identity(first)
    assert store.events(_LINEAGE.experiment_id) == (first, second)
    assert store.events(_LINEAGE.experiment_id, after=1) == (second,)
    assert store.events(_LINEAGE.experiment_id, after=2) == ()
    with pytest.raises(ArtifactIntegrityError, match="cursor is missing"):
        store.events(_LINEAGE.experiment_id, after=3)
    altered = second.model_copy(update={"previous": bytes_identity(b"wrong predecessor")})
    with closing(sqlite3.connect(tmp_path / "execution" / "journal.sqlite3")) as connection:
        connection.execute(
            "UPDATE events SET digest = ?, body = ? WHERE sequence = ?",
            (record_identity(altered), encode_record(altered), second.sequence),
        )
        connection.commit()
    with pytest.raises(ArtifactIntegrityError, match="chain diverged"):
        LocalStore(tmp_path).events(_LINEAGE.experiment_id)
    with pytest.raises(ArtifactIntegrityError, match="chain diverged"):
        LocalStore(tmp_path).events(_LINEAGE.experiment_id, after=1)


def test_concurrent_publications_preserve_one_ordered_journal(tmp_path: Path) -> None:
    def write_event(index: int) -> int:
        store = LocalStore(tmp_path)
        lineage = _LINEAGE.model_copy(update={"attempt_id": f"att_{index:032x}"})
        return store.append("record_started", lineage).sequence

    with ThreadPoolExecutor(max_workers=4) as workers:
        sequences = tuple(workers.map(write_event, range(12)))
    assert sorted(sequences) == list(range(1, 13))
    assert len(LocalStore(tmp_path).events(_LINEAGE.experiment_id)) == 12


def test_process_crash_before_checkpoint_commit_exposes_no_root(tmp_path: Path) -> None:
    store = LocalStore(tmp_path)
    manifest = _checkpoint(store, store.put_blob(b"verified state"))
    subject = store.put(manifest)
    interruption = r"""
import os
import sys
from contextlib import contextmanager
from pathlib import Path

from continuum.execution.records import Lineage
from continuum.execution.store import LocalStore
from continuum.v2 import BlobRef


class InterruptedStore(LocalStore):
    @contextmanager
    def _journal(self, *, write):
        with super()._journal(write=write) as connection:
            yield connection
            if write:
                os._exit(37)


store = InterruptedStore(Path(sys.argv[1]))
lineage = Lineage.model_validate_json(sys.argv[2])
subject = BlobRef.model_validate_json(sys.argv[3])
store.append("checkpoint", lineage, subject=subject)
"""
    run = subprocess.run(
        [
            sys.executable,
            "-c",
            interruption,
            str(tmp_path),
            _LINEAGE.model_dump_json(),
            subject.model_dump_json(),
        ],
        capture_output=True,
        check=False,
        timeout=20,
    )
    assert run.returncode == 37, run.stderr.decode()
    reopened = LocalStore(tmp_path)
    assert reopened.find_event(_LINEAGE.experiment_id, "checkpoint", subject) is None
    assert reopened.get(CheckpointManifest, subject) == manifest
    committed = reopened.append("checkpoint", _LINEAGE, subject=subject)
    assert len(reopened.events(_LINEAGE.experiment_id)) == 3
    assert reopened.find_event(_LINEAGE.experiment_id, "checkpoint", subject) == committed
