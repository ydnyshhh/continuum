"""Synthetic, provider-independent conformance for retained admission recovery."""

import os
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pytest

from continuum.campaign.offline_reconciliation import (
    OfflineAdmissionCopy,
    RetainedAdmission,
    VerifiedDisposition,
    bind_offline_copy,
    read_offline_reconciliation,
    reconcile_offline_admission,
)
from continuum.core.errors import ArtifactIntegrityError, ConfigError
from continuum.v2 import bytes_identity, encode_record
from continuum.v2._json import read_canonical_object, write_canonical_object

_WIRE = b"synthetic exact request"
_NO_CHARGE = b"synthetic terminal no-charge proof"
_CHARGE = b"synthetic final charge proof"
_COMPLETION = b"synthetic proof with completion\x00\xff"
_REPLY = b"synthetic completion\xff"


@pytest.fixture
def copy(tmp_path: Path) -> OfflineAdmissionCopy:
    expected = RetainedAdmission(
        ledger_digest=bytes_identity(b"fixture ledger"),
        admission_digest=bytes_identity(b"fixture admission"),
        slot="synthetic/review/1",
        client_request_id="fixture-review-request",
        model="fixture/reviewer",
        wire_digest=bytes_identity(_WIRE),
        reserved_microusd=70,
    )
    source = tmp_path / "retained" / "admission.json"
    source.parent.mkdir()
    source.write_bytes(encode_record(expected))
    return bind_offline_copy(source, tmp_path / "scratch", expected=expected)


def _verify(admission: RetainedAdmission, proof: bytes) -> VerifiedDisposition:
    if proof == _NO_CHARGE:
        return VerifiedDisposition(
            admission=admission, status="terminal-no-charge", charged_microusd=0
        )
    if proof in (_CHARGE, _COMPLETION):
        return VerifiedDisposition(
            admission=admission,
            status="final-charge",
            charged_microusd=41,
            completion=_REPLY if proof == _COMPLETION else None,
        )
    raise ConfigError("synthetic provenance verifier rejected the proof")


def test_no_charge_is_not_a_completion_and_never_reopens_dispatch(
    copy: OfflineAdmissionCopy,
) -> None:
    source = copy.source.read_bytes()
    copy.require_wire(_WIRE)
    with pytest.raises(ArtifactIntegrityError, match="wire differs"):
        copy.require_wire(_WIRE + b" ")
    for proof in (None, _NO_CHARGE):
        if proof is not None:
            settled = reconcile_offline_admission(copy, proof, verify=_verify)
            assert settled.status == "terminal-no-charge"
            assert settled.charged_microusd == 0 and settled.completion is None
        with pytest.raises(ConfigError, match="already consumed"):
            copy.require_unused(slot=copy.admission.slot, client_request_id="unused")
        with pytest.raises(ConfigError, match="already consumed"):
            copy.require_unused(slot="unused", client_request_id=copy.admission.client_request_id)
        copy.require_unused(slot="unused", client_request_id="unused")
    assert copy.source.read_bytes() == source


@pytest.mark.parametrize("proof,expected_reply", [(_CHARGE, None), (_COMPLETION, _REPLY)])
def test_charge_and_completion_are_separate_and_reverified_on_restart(
    copy: OfflineAdmissionCopy, proof: bytes, expected_reply: bytes | None
) -> None:
    outcome = reconcile_offline_admission(copy, proof, verify=_verify)
    assert outcome.status == "final-charge" and outcome.charged_microusd == 41
    assert outcome.completion == expected_reply
    restarted = bind_offline_copy(copy.source, copy.scratch, expected=copy.admission)
    checked: list[bytes] = []

    def verifier(admission: RetainedAdmission, archived: bytes) -> VerifiedDisposition:
        checked.append(archived)
        return _verify(admission, archived)

    assert read_offline_reconciliation(restarted, verify=verifier) == outcome
    assert checked == [proof]


def test_unproven_or_mismatched_dispositions_do_not_publish(copy: OfflineAdmissionCopy) -> None:
    with pytest.raises(ConfigError, match="provenance verifier rejected"):
        reconcile_offline_admission(copy, b"wallet had no matching row", verify=_verify)

    def wrong_admission(admission: RetainedAdmission, proof: bytes) -> VerifiedDisposition:
        wrong = admission.model_copy(update={"wire_digest": bytes_identity(b"other wire")})
        return _verify(wrong, proof)

    with pytest.raises(ConfigError, match="different admission"):
        reconcile_offline_admission(copy, _CHARGE, verify=wrong_admission)

    def over_cap(admission: RetainedAdmission, proof: bytes) -> VerifiedDisposition:
        return _verify(admission, proof).model_copy(update={"charged_microusd": 71})

    with pytest.raises(ConfigError, match="exceeds the retained reservation"):
        reconcile_offline_admission(copy, _CHARGE, verify=over_cap)

    def no_charge_with_reply(admission: RetainedAdmission, proof: bytes) -> VerifiedDisposition:
        return _verify(admission, proof).model_copy(update={"completion": _REPLY})

    with pytest.raises(ValueError, match="zero cost and no completion"):
        reconcile_offline_admission(copy, _NO_CHARGE, verify=no_charge_with_reply)
    assert sorted(item.name for item in copy.scratch.iterdir()) == ["retained-admission.json"]


def test_snapshot_drift_cannot_be_covered_by_matching_mutations(copy: OfflineAdmissionCopy) -> None:
    reconcile_offline_admission(copy, _CHARGE, verify=_verify)
    changed = encode_record(copy.admission.model_copy(update={"reserved_microusd": 71}))
    (copy.scratch / "retained-admission.json").write_bytes(changed)
    with pytest.raises(ArtifactIntegrityError, match="copy differs"):
        read_offline_reconciliation(copy, verify=_verify)
    copy.source.write_bytes(changed)
    with pytest.raises(ArtifactIntegrityError, match="source differs"):
        read_offline_reconciliation(copy, verify=_verify)


def test_competing_identical_settlements_converge_and_conflicts_fail(
    copy: OfflineAdmissionCopy,
) -> None:
    with ThreadPoolExecutor(max_workers=2) as pool:
        jobs = [
            pool.submit(reconcile_offline_admission, copy, _CHARGE, verify=_verify)
            for _ in range(2)
        ]
    assert jobs[0].result() == jobs[1].result()
    with pytest.raises(ArtifactIntegrityError, match="immutable artifact|exceeds its byte limit"):
        reconcile_offline_admission(copy, _NO_CHARGE, verify=_verify)
    assert read_offline_reconciliation(copy, verify=_verify) == jobs[0].result()


def test_restart_rejects_mutated_settlement_even_when_proof_is_unchanged(
    copy: OfflineAdmissionCopy,
) -> None:
    reconcile_offline_admission(copy, _CHARGE, verify=_verify)
    path = copy.scratch / "verified-disposition.json"
    report = read_canonical_object(path.read_bytes(), max_bytes=4096)
    report["charged_microusd"] = 1
    path.write_bytes(write_canonical_object(report, max_bytes=4096))
    with pytest.raises(ArtifactIntegrityError, match="differs from reverified proof"):
        read_offline_reconciliation(copy, verify=_verify)


def test_source_directory_and_source_file_alias_are_refused(copy: OfflineAdmissionCopy) -> None:
    with pytest.raises(ConfigError, match="exclude the retained source"):
        bind_offline_copy(copy.source, copy.source.parent, expected=copy.admission)

    destination = copy.scratch / "verified-disposition.json"
    try:
        os.link(copy.source, destination)
    except PermissionError:
        pytest.skip("the sandbox does not allow hard-link fixtures")

    def unexpected(_: RetainedAdmission, __: bytes) -> VerifiedDisposition:
        pytest.fail("the source alias reached the verifier")

    with pytest.raises(ConfigError, match="aliases the retained source"):
        reconcile_offline_admission(copy, _CHARGE, verify=unexpected)
    assert copy.source.read_bytes() == encode_record(copy.admission)
