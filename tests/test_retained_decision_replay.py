"""Verify exact opaque wire and identity replay without provider transport."""

from pathlib import Path
from shutil import copytree

import pytest
from pydantic import ValidationError

from continuum.campaign.offline_reconciliation import (
    OfflineAdmissionCopy,
    RetainedAdmission,
    VerifiedDisposition,
    bind_offline_copy,
    reconcile_offline_admission,
)
from continuum.core.canonical import encode
from continuum.core.errors import ArtifactIntegrityError, ConfigError
from continuum.research.judge_resume import (
    ArchivedBallot,
    FixtureJudgeTransport,
    JudgePlan,
    JudgeSlot,
    RetainedPrefix,
    judge_packet,
    judge_wire,
    resume_judge_panel,
)
from continuum.research.judge_resume_fixture import prepare_fixture
from continuum.research.retained_replay import RetainedDecision, RetainedDecisionReplay
from continuum.v2 import bytes_identity, encode_record

_PRIOR_WIRE = b'{ "operation": "proposal", "raw": "first" }\n'
_HELD_WIRE = b'{ "operation": "peer-judge", "raw": "second" }\n'
_PRIOR = RetainedDecision(
    "research/a/proposal/fixture-provider/a",
    bytes_identity(_PRIOR_WIRE),
    b"first opaque fixture reply\x00\xff",
    "client-original-1",
)
_HELD = RetainedAdmission(
    ledger_digest=bytes_identity(b"fixture ledger"),
    admission_digest=bytes_identity(b"fixture admission"),
    slot="research/a/peer-judge/fixture-provider/b",
    client_request_id="client-original-2",
    model="fixture-provider/b",
    wire_digest=bytes_identity(_HELD_WIRE),
    reserved_microusd=400,
)


def _verify(admission: RetainedAdmission, proof: bytes) -> VerifiedDisposition:
    assert admission == _HELD and proof in (b"fixture bill", b"fixture reply")
    return VerifiedDisposition(
        admission=admission,
        status="final-charge",
        charged_microusd=17,
        completion=b"unparsed original bytes\x00\xff" if proof == b"fixture reply" else None,
    )


def _copy(root: Path) -> OfflineAdmissionCopy:
    source = root / "original.json"
    source.write_bytes(encode_record(_HELD))
    return bind_offline_copy(source, root / "copy", expected=_HELD)


def _ready(root: Path, proof: bytes = b"fixture bill") -> RetainedDecisionReplay:
    copy = _copy(root)
    reconcile_offline_admission(copy, proof, verify=_verify)
    return RetainedDecisionReplay(copy, verify=_verify, prior=(_PRIOR,))


def test_pending_hold_denies_replay_before_the_verifier_runs(tmp_path):
    def forbidden(*_args):
        pytest.fail("no proof was published")

    with pytest.raises(ArtifactIntegrityError, match="verified-disposition"):
        RetainedDecisionReplay(_copy(tmp_path), verify=forbidden, prior=(_PRIOR,))


@pytest.mark.parametrize(
    ("proof", "completion"),
    [
        (b"fixture bill", None),
        (b"fixture reply", b"unparsed original bytes\x00\xff"),
    ],
)
def test_exact_prefix_preserves_ids_replies_and_injected_successor_fences(
    tmp_path, proof, completion
):
    replay = _ready(tmp_path, proof)
    with pytest.raises(ConfigError, match="prefix must be replayed"):
        replay.admit_successor(slot="new-scope", client_request_id="new-id")
    with pytest.raises(ArtifactIntegrityError, match="ordered retained prefix"):
        replay.consume(slot=_HELD.slot, wire=_HELD_WIRE)
    with pytest.raises(ArtifactIntegrityError, match="rebuilt wire"):
        replay.consume(slot=_PRIOR.slot, wire=_PRIOR_WIRE.rstrip())
    prior = replay.consume(slot=_PRIOR.slot, wire=_PRIOR_WIRE)
    assert prior is not None
    assert (prior.origin, prior.response, prior.client_request_id, prior.wire_digest) == (
        "archive",
        _PRIOR.response,
        _PRIOR.client_request_id,
        _PRIOR.wire_digest,
    )
    with pytest.raises(ArtifactIntegrityError, match="rebuilt wire"):
        replay.consume(slot=_HELD.slot, wire=_HELD_WIRE.rstrip())
    held = replay.consume(slot=_HELD.slot, wire=_HELD_WIRE)
    assert held is not None
    assert (held.origin, held.response, held.client_request_id, held.wire_digest) == (
        "reconciliation",
        completion,
        _HELD.client_request_id,
        _HELD.wire_digest,
    )
    assert replay.reconciliation.admission == _HELD
    replay.require_complete()
    for entry in (prior, held):
        assert entry.client_request_id is not None
        with pytest.raises(ConfigError, match="already consumed"):
            replay.consume(slot=entry.slot, wire=b"")
        with pytest.raises(ConfigError, match="already consumed"):
            replay.admit_successor(slot=entry.slot, client_request_id="novel-id")
        with pytest.raises(ConfigError, match="already consumed"):
            replay.admit_successor(slot="novel-slot", client_request_id=entry.client_request_id)
    assert replay.consume(slot="fixture/new", wire=b"novel synthetic wire") is None
    replay.admit_successor(slot="fixture/new", client_request_id="fixture:new-id")
    with pytest.raises(ConfigError, match="already consumed"):
        replay.admit_successor(slot="fixture/other", client_request_id="fixture:new-id")
    with pytest.raises(ConfigError, match="already consumed"):
        replay.admit_successor(slot="fixture/new", client_request_id="fixture:other-id")


def test_duplicate_historical_identity_cannot_enter_prefix(tmp_path):
    copy = _copy(tmp_path)
    reconcile_offline_admission(copy, b"fixture bill", verify=_verify)
    conflict = RetainedDecision("another-slot", _PRIOR.wire_digest, None, _HELD.client_request_id)
    with pytest.raises(ArtifactIntegrityError, match="duplicate entries"):
        RetainedDecisionReplay(copy, verify=_verify, prior=(_PRIOR, conflict))


def test_proof_deletion_blocks_a_prepared_offline_successor(tmp_path):
    replay = _ready(tmp_path)
    replay.consume(slot=_PRIOR.slot, wire=_PRIOR_WIRE)
    replay.consume(slot=_HELD.slot, wire=_HELD_WIRE)
    (tmp_path / "copy" / "verified-disposition.json").unlink()
    with pytest.raises(ArtifactIntegrityError, match="verified-disposition"):
        replay.admit_successor(slot="novel-slot", client_request_id="novel-id")


@pytest.fixture(scope="module")
def judge_archive(tmp_path_factory):
    source = tmp_path_factory.mktemp("judge-slots") / "original"
    prepare_fixture(source)
    return source, RetainedPrefix.model_validate_json((source / "prefix.json").read_bytes()).plan


def test_judge_plan_rejects_colliding_slot_keys(judge_archive):
    _, plan = judge_archive
    actor = "a"
    peer = "a-pass-1-a"
    assert (
        JudgeSlot(actor=actor, number=1, judge=peer).key
        == JudgeSlot(actor=peer, number=1, judge=actor).key
    )
    with pytest.raises(ValidationError, match="slot keys must be unambiguous"):
        JudgePlan(
            seed=plan.seed,
            sources=(
                plan.sources[0].model_copy(update={"actor": actor}),
                plan.sources[1].model_copy(update={"actor": peer}),
            ),
            horizon=plan.horizon,
        )


def test_archived_judge_cannot_impersonate_frozen_slot_with_same_key(tmp_path, judge_archive):
    original, base = judge_archive
    plan = JudgePlan(
        seed=base.seed,
        sources=(
            base.sources[0].model_copy(update={"actor": "a"}),
            base.sources[1].model_copy(update={"actor": "b-pass-1-c"}),
        ),
        horizon=base.horizon,
    )
    first, second, held = plan.slots()[:3]
    forged = JudgeSlot(actor="b", number=1, judge="c-pass-1-a")
    assert forged != second and forged.key == second.key

    def wire_digest(slot: JudgeSlot) -> str:
        packet, missing = judge_packet(plan, plan.sources[1], slot, {})
        assert packet is not None and not missing
        return bytes_identity(judge_wire(slot, packet))

    admission = _HELD.model_copy(
        update={"slot": held.key, "model": held.judge, "wire_digest": wire_digest(held)}
    )
    prefix = RetainedPrefix(
        plan=plan,
        prior=(
            ArchivedBallot(slot=first, wire_digest=wire_digest(first), response=None),
            ArchivedBallot(slot=forged, wire_digest=wire_digest(second), response=None),
        ),
        held=admission,
    )
    retained = tmp_path / "retained"
    copytree(original / "runtime", retained / "runtime")
    prefix_bytes = encode(prefix)
    (retained / "prefix.json").write_bytes(prefix_bytes)
    source = retained / "admission.json"
    source.write_bytes(encode_record(admission))
    copy = bind_offline_copy(source, tmp_path / "working", expected=admission)

    def verify(expected: RetainedAdmission, proof: bytes) -> VerifiedDisposition:
        assert expected == admission and proof == b"synthetic no-charge"
        return VerifiedDisposition(
            admission=expected, status="terminal-no-charge", charged_microusd=0
        )

    def forbidden(*_args):
        pytest.fail("a forged archive must not reach an execution phase")

    reconcile_offline_admission(copy, b"synthetic no-charge", verify=verify)
    transport = FixtureJudgeTransport({})
    output = tmp_path / "result"
    with pytest.raises(
        ArtifactIntegrityError, match="archived judge slot differs from the frozen schedule"
    ):
        resume_judge_panel(
            retained,
            output,
            expected_prefix=bytes_identity(prefix_bytes),
            admission_copy=copy,
            verify=verify,
            transport=transport,
            run_phase=forbidden,
        )
    assert not output.exists() and not transport.requests
