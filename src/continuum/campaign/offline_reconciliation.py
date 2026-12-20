"""Retain consumed admissions and verify settlement evidence in an offline copy."""

from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Annotated, Literal, Self

from pydantic import ConfigDict, Field, StringConstraints, model_validator

from ..artifacts import read_bounded_file, write_immutable_bytes
from ..core.errors import ArtifactIntegrityError, ConfigError
from ..v2 import DomainPayload, bytes_identity, decode_record, encode_record
from ..v2.records import Digest, V2Record
from .monetary import Microusd
from .records import ProviderModel, RequestId

_ADMISSION_BYTES = 4 * 1024
_PROOF_BYTES = 64 * 1024
_COMPLETION_BYTES = 256 * 1024
_RECORD_BYTES = 2 * _PROOF_BYTES
_SNAPSHOT = "retained-admission.json"
_PROOF = "verified-disposition.json"

type Disposition = Literal["final-charge", "terminal-no-charge"]


class RetainedAdmission(V2Record):
    """A consumed admission and its external ledger and admission identities.

    The owning runtime supplies those identities as part of an independently pinned
    expectation. This offline record never queries or changes that runtime.
    """

    record_kind: Literal["offline-retained-admission"] = "offline-retained-admission"
    ledger_digest: Digest
    admission_digest: Digest
    slot: Annotated[str, StringConstraints(pattern=r"^[a-zA-Z0-9_./:-]{1,200}$")]
    client_request_id: RequestId
    model: ProviderModel
    wire_digest: Digest
    reserved_microusd: Microusd


class VerifiedDisposition(DomainPayload):
    """The injected verifier's authenticated interpretation of one terminal proof.

    The verifier authenticates the final financial disposition and binds any returned
    completion to the original request. The completion still needs domain validation.
    """

    admission: RetainedAdmission
    status: Disposition
    charged_microusd: Microusd
    completion: Annotated[bytes, Field(min_length=1, max_length=_COMPLETION_BYTES)] | None = Field(
        default=None, repr=False
    )

    @model_validator(mode="after")
    def check_charge(self) -> Self:
        if self.status == "terminal-no-charge":
            if self.charged_microusd != 0 or self.completion is not None:
                raise ValueError("terminal no-charge requires zero cost and no completion")
        elif self.charged_microusd == 0:
            raise ValueError("a final charge must be positive")
        return self


type VerifyOfflineProof = Callable[[RetainedAdmission, bytes], VerifiedDisposition]


class _DispositionRecord(V2Record):
    model_config = ConfigDict(ser_json_bytes="base64", val_json_bytes="base64")

    record_kind: Literal["offline-verified-disposition"] = "offline-verified-disposition"
    admission: RetainedAdmission
    status: Disposition
    charged_microusd: Microusd
    proof: Annotated[bytes, Field(min_length=1, max_length=_PROOF_BYTES, repr=False)]
    completion_digest: Digest | None


@dataclass(frozen=True, slots=True)
class OfflineReconciliation:
    admission: RetainedAdmission
    status: Disposition
    charged_microusd: int
    completion: bytes | None = field(repr=False)
    identity: str


@dataclass(frozen=True, slots=True)
class OfflineAdmissionCopy:
    """The trusted original archive path and a separate offline working directory."""

    source: Path
    scratch: Path
    admission: RetainedAdmission

    def require_unused(self, *, slot: str, client_request_id: str) -> None:
        """Fence a prospective slot or request even if its billing is now settled."""
        _check_copy(self)
        if slot == self.admission.slot or client_request_id == self.admission.client_request_id:
            raise ConfigError("the retained admission was already consumed")

    def require_wire(self, wire: bytes) -> None:
        """Match exact reconstructed request bytes before consuming archived evidence."""
        _check_copy(self)
        if bytes_identity(wire) != self.admission.wire_digest:
            raise ArtifactIntegrityError(
                "the reconstructed wire differs from the retained admission"
            )


def _check_paths(copy: OfflineAdmissionCopy) -> None:
    original = copy.source.resolve()
    scratch = copy.scratch.resolve()
    if original.is_relative_to(scratch):
        raise ConfigError("the offline working directory must exclude the retained source")
    # Check both fixed destinations, even if their bytes would match the intended record.
    for leaf in (_SNAPSHOT, _PROOF):
        destination = copy.scratch / leaf
        if destination.exists() and destination.samefile(copy.source):
            raise ConfigError("the offline working directory aliases the retained source")


def _check_source(copy: OfflineAdmissionCopy) -> bytes:
    _check_paths(copy)
    original = read_bounded_file(copy.source, limit=_ADMISSION_BYTES)
    if original != encode_record(copy.admission):
        raise ArtifactIntegrityError("the retained source differs from the expected admission")
    return original


def _check_copy(copy: OfflineAdmissionCopy) -> None:
    original = _check_source(copy)
    if read_bounded_file(copy.scratch / _SNAPSHOT, limit=_ADMISSION_BYTES) != original:
        raise ArtifactIntegrityError("the offline copy differs from the retained source")


def bind_offline_copy(
    source: Path, scratch: Path, *, expected: RetainedAdmission
) -> OfflineAdmissionCopy:
    """Copy a canonical admission, checked against a separately pinned expectation."""
    copy = OfflineAdmissionCopy(source.absolute(), scratch.absolute(), expected)
    original = _check_source(copy)
    write_immutable_bytes(copy.scratch / _SNAPSHOT, original)
    _check_copy(copy)
    return copy


def _verified_record(
    admission: RetainedAdmission, proof: bytes, verify: VerifyOfflineProof
) -> tuple[_DispositionRecord, bytes | None]:
    if not 1 <= len(proof) <= _PROOF_BYTES:
        raise ConfigError("offline reconciliation requires bounded nonempty proof")
    verified = VerifiedDisposition.model_validate(verify(admission, proof))
    if verified.admission != admission:
        raise ConfigError("verified proof belongs to a different admission")
    if verified.charged_microusd > admission.reserved_microusd:
        raise ConfigError("verified charge exceeds the retained reservation")
    reply = verified.completion
    return (
        _DispositionRecord(
            admission=admission,
            status=verified.status,
            charged_microusd=verified.charged_microusd,
            proof=proof,
            completion_digest=bytes_identity(reply) if reply is not None else None,
        ),
        reply,
    )


def _readback(
    copy: OfflineAdmissionCopy, record: _DispositionRecord, reply: bytes | None
) -> OfflineReconciliation:
    _check_copy(copy)
    raw = read_bounded_file(copy.scratch / _PROOF, limit=_RECORD_BYTES)
    if raw != encode_record(record):
        raise ArtifactIntegrityError("the stored disposition differs from reverified proof")
    return OfflineReconciliation(
        copy.admission, record.status, record.charged_microusd, reply, bytes_identity(raw)
    )


def reconcile_offline_admission(
    copy: OfflineAdmissionCopy, proof: bytes, *, verify: VerifyOfflineProof
) -> OfflineReconciliation:
    """Publish verified settlement and its proof together as one immutable record."""
    _check_copy(copy)
    record, reply = _verified_record(copy.admission, proof, verify)
    _check_copy(copy)
    write_immutable_bytes(copy.scratch / _PROOF, encode_record(record))
    return _readback(copy, record, reply)


def read_offline_reconciliation(
    copy: OfflineAdmissionCopy, *, verify: VerifyOfflineProof
) -> OfflineReconciliation:
    """Check the original snapshot and reverify the proof on each recovery."""
    _check_copy(copy)
    stored = decode_record(
        _DispositionRecord, read_bounded_file(copy.scratch / _PROOF, limit=_RECORD_BYTES)
    )
    if stored.admission != copy.admission:
        raise ArtifactIntegrityError("the stored disposition belongs to a different admission")
    record, reply = _verified_record(copy.admission, stored.proof, verify)
    return _readback(copy, record, reply)
