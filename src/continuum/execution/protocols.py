"""Interfaces for an explicitly trusted, synchronous offline execution profile."""

from collections.abc import Mapping
from dataclasses import dataclass, field
from math import isfinite
from time import monotonic
from typing import TYPE_CHECKING, Literal, Protocol

from ..core.errors import JobCancelled
from ..v2 import (
    ActionEnvelope,
    DomainPayload,
    EvaluationResult,
    EvaluatorDescriptor,
    ImplementationRef,
    ObservationEnvelope,
    ObservationStatus,
    Payload,
    PolicySpec,
    SchemaRef,
)
from ..v2.records import Digest, Name

if TYPE_CHECKING:
    from .records import Lineage


@dataclass(frozen=True, slots=True)
class Deadline:
    """A cooperative monotonic deadline for trusted callbacks."""

    expires_at: float

    @classmethod
    def after(cls, seconds: float) -> "Deadline":
        if isinstance(seconds, bool) or not isfinite(seconds) or seconds <= 0:
            raise ValueError("a deadline must have a positive finite duration")
        return cls(monotonic() + seconds)

    def check(self) -> None:
        if monotonic() >= self.expires_at:
            raise JobCancelled("local execution deadline expired")

    def remaining(self) -> float:
        """Return the remaining seconds for a cooperative operation budget."""
        return max(0.0, self.expires_at - monotonic())


type ExecutionPhase = Literal["validating", "running", "freezing", "evaluating"]


class AttemptControl(Protocol):
    """Cooperative fencing and durable action admission for a named attempt."""

    @property
    def deadline(self) -> Deadline: ...

    def check(self) -> None: ...

    def phase(self, name: ExecutionPhase, /) -> None: ...

    def admit_action(self) -> None: ...


class ComponentSlot(DomainPayload):
    """The identity a participant factory must preserve across fresh restores."""

    component_id: Name
    schema_ref: SchemaRef
    backend_fingerprint: Digest


class Participant(Protocol):
    """A fresh resource owned by exactly one controlled local session."""

    def quiesce(self, deadline: Deadline, /) -> None: ...

    def capture(self, deadline: Deadline, /) -> bytes: ...

    def resume(self) -> None:
        """Release this participant, including after a partial quiesce failure."""
        ...

    def close(self) -> None: ...


class ParticipantFactory(Protocol):
    @property
    def slot(self) -> ComponentSlot: ...

    def prepare(self, data: bytes | None, deadline: Deadline, /) -> Participant:
        """Open new resources. None selects the initial state."""
        ...


class Domain(Protocol):
    """Offline transition and read-only probe operations over named participants."""

    @property
    def identity(self) -> ImplementationRef: ...

    @property
    def participants(self) -> tuple[ParticipantFactory, ...]: ...

    def validate_action(self, action: Payload, /) -> None: ...

    def validate_observation(self, observation: Payload, /) -> None: ...

    def apply(
        self, parts: Mapping[str, Participant], action: Payload, deadline: Deadline, /
    ) -> tuple[ObservationStatus, Payload]: ...

    def terminal(self, parts: Mapping[str, Participant], /) -> bool: ...

    def probe(
        self, parts: Mapping[str, Participant], deadline: Deadline, /
    ) -> Mapping[str, bytes]: ...


@dataclass(frozen=True, slots=True)
class VisibleTurn:
    observation: ObservationEnvelope
    action: ActionEnvelope | None


@dataclass(frozen=True, slots=True)
class PolicyView:
    history: tuple[VisibleTurn, ...]
    remaining_actions: int
    # Adapter control metadata is separate from the proposed model-visible view.
    lineage: "Lineage | None" = field(default=None, repr=False, compare=False)
    deadline: Deadline | None = field(default=None, repr=False, compare=False)


class Policy(Protocol):
    def propose(self, view: PolicyView, /) -> Payload:
        """Return a proposal without changing declared checkpoint context."""
        ...

    def observe(self, turn: VisibleTurn, /) -> None: ...

    def capture_context(self, deadline: Deadline, /) -> bytes: ...

    def close(self) -> None: ...


class PolicyFactory(Protocol):
    @property
    def spec(self) -> PolicySpec: ...

    def create(self, context: bytes | None, deadline: Deadline, /) -> Policy: ...


class Evaluator(Protocol):
    @property
    def descriptor(self) -> EvaluatorDescriptor: ...

    def score(self, components: Mapping[str, bytes], /) -> EvaluationResult:
        """Evaluate verified frozen bytes without receiving live execution resources."""
        ...
