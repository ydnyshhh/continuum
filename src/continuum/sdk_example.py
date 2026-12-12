"""Allowlisted local allocation profile for the installed CLI quickstart."""

from collections.abc import Mapping
from pathlib import Path
from typing import Annotated

from pydantic import Field

from .execution import (
    CapabilityError,
    ComponentSlot,
    Deadline,
    Participant,
    PolicyView,
    ProfileBinding,
    ProfileRegistry,
    ProfileSpec,
    VisibleTurn,
)
from .v2 import (
    CodecRegistry,
    DomainPayload,
    EvaluatorDescriptor,
    ImplementationRef,
    MetricDescriptor,
    MetricValue,
    ObservationStatus,
    Payload,
    PolicyCapability,
    PolicySpec,
    ScalarDescriptor,
    SchemaRef,
    Scored,
    bytes_identity,
)

DEFAULT_PROFILE = "allocation"
_REQUEST = 3
_NAMESPACE = "continuum.examples.allocation"
_ACTION = SchemaRef(namespace=_NAMESPACE, name="allocate", version=1)
_OBSERVATION = SchemaRef(namespace=_NAMESPACE, name="allocation_observation", version=1)
_STATE = SchemaRef(namespace=_NAMESPACE, name="allocation_state", version=1)
_COMPONENT = ComponentSlot(
    component_id="allocation",
    schema_ref=_STATE,
    backend_fingerprint=bytes_identity(b"synthetic allocation memory format v1"),
)
_QUANTITY = Annotated[int, Field(ge=1, le=5)]


class _AllocationAction(DomainPayload):
    units: _QUANTITY


class _AllocationObservation(DomainPayload):
    reserved: _QUANTITY


class _AllocationState(DomainPayload):
    reserved: _QUANTITY | None = None


class _AllocationParticipant:
    def __init__(self, state: _AllocationState) -> None:
        self.state = state
        self._paused = False

    def allocate(self, units: int) -> None:
        if self._paused or self.state.reserved is not None:
            raise CapabilityError("allocation is not available at this boundary")
        self.state = _AllocationState(reserved=units)

    def quiesce(self, deadline: Deadline) -> None:
        deadline.check()
        self._paused = True

    def capture(self, deadline: Deadline) -> bytes:
        deadline.check()
        if not self._paused:
            raise CapabilityError("allocation participant was not quiesced")
        return self.state.model_dump_json().encode("utf-8")

    def resume(self) -> None:
        self._paused = False

    def close(self) -> None:
        pass


class _AllocationFactory:
    slot = _COMPONENT

    def prepare(self, data: bytes | None, deadline: Deadline) -> _AllocationParticipant:
        deadline.check()
        state = _AllocationState() if data is None else _AllocationState.model_validate_json(data)
        return _AllocationParticipant(state)


def _participant(parts: Mapping[str, Participant]) -> _AllocationParticipant:
    allocation = parts[_COMPONENT.component_id]
    if not isinstance(allocation, _AllocationParticipant):
        raise CapabilityError("allocation participant uses an incompatible profile")
    return allocation


def _identity(name: str, description: bytes) -> ImplementationRef:
    return ImplementationRef(
        implementation=SchemaRef(namespace=_NAMESPACE, name=name, version=1),
        configuration_digest=bytes_identity(description),
    )


class _AllocationDomain:
    identity = _identity("synthetic_allocation", b"one allocation for a three-unit request")
    participants = (_AllocationFactory(),)

    def __init__(self) -> None:
        self._registry = CodecRegistry()
        self._actions = self._registry.register("action", _ACTION, _AllocationAction)
        self._observations = self._registry.register(
            "observation", _OBSERVATION, _AllocationObservation
        )

    def action(self, units: int) -> Payload:
        return self._registry.pack(self._actions, _AllocationAction(units=units))

    def validate_action(self, action: Payload) -> None:
        self._registry.unpack(self._actions, action)

    def validate_observation(self, observation: Payload) -> None:
        self._registry.unpack(self._observations, observation)

    def apply(
        self, parts: Mapping[str, Participant], action: Payload, deadline: Deadline
    ) -> tuple[ObservationStatus, Payload]:
        deadline.check()
        units = self._registry.unpack(self._actions, action).units
        _participant(parts).allocate(units)
        observation = _AllocationObservation(reserved=units)
        return "ok", self._registry.pack(self._observations, observation)

    def terminal(self, parts: Mapping[str, Participant]) -> bool:
        return _participant(parts).state.reserved is not None

    def probe(self, parts: Mapping[str, Participant], deadline: Deadline) -> Mapping[str, bytes]:
        deadline.check()
        reserved = _participant(parts).state.reserved
        return {
            "available": b"yes" if reserved is None else b"no",
            "reserved": str(reserved).encode(),
        }


class _AllocationPolicy:
    def __init__(self, action: Payload) -> None:
        self._action = action

    def propose(self, view: PolicyView) -> Payload:
        return self._action

    def observe(self, turn: VisibleTurn) -> None:
        pass

    def capture_context(self, deadline: Deadline) -> bytes:
        raise CapabilityError("stateless allocation policy has no checkpoint context")

    def close(self) -> None:
        pass


class _AllocationPolicyFactory:
    spec = PolicySpec(
        identity=_identity("reserve_one", b"always propose a single reserved unit"),
        capabilities=PolicyCapability(checkpoint="stateless"),
    )

    def __init__(self, action: Payload) -> None:
        self._action = action

    def create(self, context: bytes | None, deadline: Deadline) -> _AllocationPolicy:
        deadline.check()
        if context is not None:
            raise CapabilityError("stateless allocation policy does not accept context")
        return _AllocationPolicy(self._action)


class _AllocationEvaluator:
    descriptor = EvaluatorDescriptor(
        identity=_identity("exact_allocation", b"exact three-unit match with absolute error"),
        scalar=ScalarDescriptor(
            name="exact_match", unit="fraction", direction="maximize", lower=0, upper=1
        ),
        metrics=(
            MetricDescriptor(
                name="absolute_error",
                unit="units",
                direction="minimize",
                lower=0,
                upper=5,
                required=True,
            ),
        ),
    )

    def score(self, components: Mapping[str, bytes]) -> Scored:
        state = _AllocationState.model_validate_json(components[_COMPONENT.component_id])
        error = abs(_REQUEST - (state.reserved or 0))
        return Scored(
            scalar=float(error == 0),
            metrics=(MetricValue(name="absolute_error", value=float(error)),),
            success=error == 0,
        )


_FULFILL = "fulfill_request"
_SPEC = ProfileSpec(
    name=DEFAULT_PROFILE,
    domain=_AllocationDomain.identity,
    policy=_AllocationPolicyFactory.spec,
    evaluator=_AllocationEvaluator.descriptor,
    components=(_COMPONENT,),
    alternatives=(_FULFILL,),
)


def _build(_workspace: Path) -> ProfileBinding:
    domain = _AllocationDomain()
    return ProfileBinding(
        domain=domain,
        policy=_AllocationPolicyFactory(domain.action(1)),
        evaluator=_AllocationEvaluator(),
        alternatives={_FULFILL: domain.action(_REQUEST)},
    )


def builtin_registry() -> ProfileRegistry:
    """Select commands from declared synthetic profiles without importing config-defined code."""
    registry = ProfileRegistry()
    registry.register(_SPEC, _build)
    return registry
