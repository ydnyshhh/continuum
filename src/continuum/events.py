"""An ordered, hash-linked ledger for one local experiment."""

from typing import Annotated, Literal

from pydantic import Field, model_validator

from .core.canonical import decode, encode, identity
from .core.errors import ArtifactIntegrityError
from .core.models import AttemptId, Digest, RunId, VersionedRecord

EventKind = Literal[
    "experiment.started",
    "decision.proposed",
    "checkpoint.committed",
    "comparison.planned",
    "rollout.started",
    "restore.verified",
    "action.committed",
    "terminal.frozen",
    "outcome.committed",
]


class Event(VersionedRecord):
    experiment_id: RunId
    sequence: Annotated[int, Field(ge=0)]
    previous: Digest | None
    kind: EventKind
    subject: Digest
    rollout_id: Digest | None = None
    attempt_id: AttemptId | None = None

    @model_validator(mode="after")
    def paired_identity(self) -> "Event":
        if (self.rollout_id is None) != (self.attempt_id is None):
            raise ValueError("branch events require both rollout and attempt identity")
        return self


class Ledger:
    def __init__(self, experiment_id: str) -> None:
        self.experiment_id = experiment_id
        self._events: list[Event] = []

    def append(
        self,
        kind: EventKind,
        subject: str,
        *,
        rollout_id: str | None = None,
        attempt_id: str | None = None,
    ) -> str:
        event = Event(
            experiment_id=self.experiment_id,
            sequence=len(self._events),
            previous=identity(self._events[-1]) if self._events else None,
            kind=kind,
            subject=subject,
            rollout_id=rollout_id,
            attempt_id=attempt_id,
        )
        self._events.append(event)
        return identity(event)

    def encode(self) -> bytes:
        return b"".join(encode(event) + b"\n" for event in self._events)


def read_ledger(data: bytes, experiment_id: str) -> tuple[Event, ...]:
    if not data or not data.endswith(b"\n"):
        raise ArtifactIntegrityError("event ledger is empty or truncated")
    events: list[Event] = []
    previous = None
    for seq, line in enumerate(data[:-1].split(b"\n")):
        event = decode(Event, line)
        if (
            event.experiment_id != experiment_id
            or event.sequence != seq
            or event.previous != previous
        ):
            raise ArtifactIntegrityError("event ledger identity, ordering or causal link mismatch")
        events.append(event)
        previous = identity(event)
    return tuple(events)
