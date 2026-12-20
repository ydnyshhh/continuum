"""Exact retained-decision replay shared by offline study controllers."""

from collections.abc import Sequence
from dataclasses import dataclass, field
from typing import Literal

from continuum.campaign.offline_reconciliation import (
    OfflineAdmissionCopy,
    OfflineReconciliation,
    VerifyOfflineProof,
    read_offline_reconciliation,
)
from continuum.core.errors import ArtifactIntegrityError, ConfigError
from continuum.v2 import bytes_identity


@dataclass(frozen=True, slots=True)
class RetainedDecision:
    """One independently verified archive entry in its original admission order."""

    slot: str
    wire_digest: str
    response: bytes | None = field(repr=False)
    client_request_id: str | None = None


@dataclass(frozen=True, slots=True)
class ReplayedDecision(RetainedDecision):
    origin: Literal["archive", "reconciliation"] = "archive"


class RetainedDecisionReplay:
    """Traverse a consumed prefix and fence each successor's offline fixture use.

    The caller authenticates the earlier entries against its retained evidence and
    supplies the original wire. This guard does not render packets, validate domain
    replies, run phases, or create provider authority.
    """

    def __init__(
        self,
        admission_copy: OfflineAdmissionCopy,
        *,
        verify: VerifyOfflineProof,
        prior: Sequence[RetainedDecision],
    ) -> None:
        self._copy = admission_copy
        self._verify = verify
        self._reconciliation = read_offline_reconciliation(admission_copy, verify=verify)
        held = self._reconciliation.admission
        self._entries = (
            *(
                ReplayedDecision(
                    entry.slot, entry.wire_digest, entry.response, entry.client_request_id
                )
                for entry in prior
            ),
            ReplayedDecision(
                held.slot,
                held.wire_digest,
                self._reconciliation.completion,
                held.client_request_id,
                origin="reconciliation",
            ),
        )
        slots = [entry.slot for entry in self._entries]
        ids = [
            entry.client_request_id
            for entry in self._entries
            if entry.client_request_id is not None
        ]
        if (
            len(set(slots)) != len(slots)
            or len(set(ids)) != len(ids)
            or any(not slot for slot in slots)
            or any(not request_id for request_id in ids)
            or any(
                entry.response is not None and type(entry.response) is not bytes
                for entry in self._entries
            )
        ):
            raise ArtifactIntegrityError(
                "retained decision prefix contains invalid or duplicate entries"
            )
        self._used_slots = set(slots)
        self._used_ids = set(ids)
        self._next = 0

    @property
    def reconciliation(self) -> OfflineReconciliation:
        return self._reconciliation

    def consume(self, *, slot: str, wire: bytes) -> ReplayedDecision | None:
        """Match a historical entry, or return None for a novel slot after the prefix."""
        if self._next == len(self._entries):
            if slot in self._used_slots:
                raise ConfigError("the decision slot was already consumed")
            return None
        entry = self._entries[self._next]
        if slot != entry.slot:
            raise ArtifactIntegrityError(
                "the decision slot differs from the ordered retained prefix"
            )
        if bytes_identity(wire) != entry.wire_digest:
            raise ArtifactIntegrityError("the retained decision differs from the rebuilt wire")
        if entry.origin == "reconciliation":
            self._copy.require_wire(wire)
        self._next += 1
        return entry

    def require_complete(self) -> None:
        """Deny successors until every historical decision and the hold were replayed."""
        if self._next != len(self._entries):
            raise ConfigError("the complete retained decision prefix must be replayed first")
        if read_offline_reconciliation(self._copy, verify=self._verify) != self._reconciliation:
            raise ArtifactIntegrityError("retained reconciliation changed during replay")

    def admit_successor(self, *, slot: str, client_request_id: str) -> None:
        """Consume a novel fixture slot and request ID for this offline rehearsal."""
        self.require_complete()
        if not slot or not client_request_id:
            raise ConfigError("an offline successor requires a slot and client request identity")
        if slot in self._used_slots or client_request_id in self._used_ids:
            raise ConfigError("the decision slot or client request was already consumed")
        self._copy.require_unused(slot=slot, client_request_id=client_request_id)
        self._used_slots.add(slot)
        self._used_ids.add(client_request_id)
