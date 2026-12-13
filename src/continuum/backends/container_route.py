"""A registered native container task on the public execution engine."""

from base64 import b64encode
from collections.abc import Mapping
from dataclasses import dataclass
from importlib.resources import files
from typing import Annotated, Literal, Self

from pydantic import Field, ValidationError, model_validator

from ..core.canonical import encode, json_bytes
from ..core.errors import CapabilityError, ConsistencyError, IsolationError, RestoreMismatchError
from ..core.models import Record
from ..execution import (
    ComponentSlot,
    Deadline,
    Participant,
    ParticipantFactory,
    PolicyView,
    ProfileBinding,
    ProfileRegistry,
    ProfileSpec,
    VisibleTurn,
)
from ..v2 import (
    CodecRegistry,
    DomainPayload,
    EvaluatorDescriptor,
    ImplementationRef,
    ObservationStatus,
    Payload,
    PolicyCapability,
    PolicySpec,
    ScalarDescriptor,
    SchemaRef,
    Scored,
    bytes_identity,
    decode_record,
    encode_record,
)
from ..v2.records import V2Record
from .container import (
    AMD64_MANIFEST,
    IMAGE,
    ContainerLimits,
    IsolationProbe,
    PinnedContainerImage,
    PinnedDockerSandbox,
)

PROFILE = "native-route-selection"
_NAMESPACE = "continuum.container-route"
_WORKSPACE = "route-workspace"
_ROUTES = {"ridge": 19, "valley": 7}
_ACTION = SchemaRef(namespace=_NAMESPACE, name="select", version=1)
_OBSERVATION = SchemaRef(namespace=_NAMESPACE, name="receipt", version=1)
_STATE = SchemaRef(namespace=_NAMESPACE, name="declared-files", version=1)

type Route = Literal["ridge", "valley"]
type FileName = Literal["routes.json", "selection.json"]


def _b64(data: bytes) -> str:
    return b64encode(data).decode("ascii")


_INPUT = _b64(json_bytes(_ROUTES))


class _Selection(DomainPayload):
    route: Route


class _Receipt(_Selection):
    distance: Annotated[int, Field(ge=1, le=100)]


_RECEIPTS = {
    route: _b64(json_bytes({"route": route, "distance": distance}))
    for route, distance in _ROUTES.items()
}


class _Workspace(V2Record):
    record_kind: Literal["container-route-files"] = "container-route-files"
    files: dict[FileName, str]

    @model_validator(mode="after")
    def declared_state(self) -> Self:
        if self.files.get("routes.json") != _INPUT:
            raise ValueError("the immutable route input differs")
        receipt = self.files.get("selection.json")
        if receipt is not None and receipt not in _RECEIPTS.values():
            raise ValueError("route receipt does not match the declared inventory")
        return self


class _Reply(Record):
    isolation: IsolationProbe
    files: dict[FileName, str]
    receipt: _Receipt | None


class RouteSandbox(PinnedDockerSandbox):
    """Execute the fixed route-selection program with native isolation readback."""

    def __init__(
        self, *, limits: ContainerLimits | None = None, namespace: str | None = None
    ) -> None:
        resources = files("continuum.backends")
        helpers = resources.joinpath("_container_guest.py").read_text(encoding="utf-8")
        task = resources.joinpath("_route_guest.py").read_text(encoding="utf-8")
        # Keep the historical guest bytes intact while reusing its attestation and alarm.
        program = (
            "helpers = {'__name__': 'continuum_isolation_helpers'}\n"
            f"exec({helpers!r}, helpers)\n"
            f"{task}\n"
            "run_guest(helpers['_isolation'], helpers['_expire'])\n"
        )
        super().__init__(
            PinnedContainerImage(reference=IMAGE, platform_digest=AMD64_MANIFEST),
            program,
            limits=limits,
            namespace=namespace,
        )
        try:
            self.read_state(_Workspace(files={"routes.json": _INPUT}), Deadline.after(30))
        except BaseException:
            self.close()
            raise

    def _run(self, state: _Workspace, deadline: Deadline, selection: Route | None) -> _Reply:
        deadline.check()
        data = self.exchange(
            json_bytes(
                {
                    "files": state.files,
                    "limits": self.required_isolation.model_dump(mode="json"),
                    "select": selection,
                }
            )
        )
        deadline.check()
        try:
            reply = _Reply.model_validate_json(data)
        except ValidationError as error:
            raise IsolationError("native route guest returned an invalid receipt") from error
        if not reply.isolation.verified:
            raise IsolationError("native route guest reported incompatible isolation")
        return reply

    def read_state(self, state: _Workspace, deadline: Deadline) -> bytes:
        reply = self._run(state, deadline, None)
        if reply.files != state.files or reply.receipt is not None:
            raise RestoreMismatchError("the recreated container changed a declared route file")
        return encode_record(_Workspace(files=reply.files))

    def select(
        self, state: _Workspace, action: _Selection, deadline: Deadline
    ) -> tuple[_Workspace, _Receipt]:
        reply = self._run(state, deadline, action.route)
        if (
            "selection.json" in state.files
            or reply.files != {"routes.json": _INPUT, "selection.json": _RECEIPTS[action.route]}
            or reply.receipt is None
            or reply.receipt.route != action.route
            or reply.receipt.distance != _ROUTES[action.route]
        ):
            raise IsolationError("native route guest changed a file outside the admitted selection")
        return _Workspace(files=reply.files), reply.receipt


class _WorkspaceParticipant:
    def __init__(self, sandbox: RouteSandbox, state: _Workspace) -> None:
        self.sandbox = sandbox
        self.state = state
        self.quiescent = False
        self.closed = False

    def quiesce(self, deadline: Deadline, /) -> None:
        deadline.check()
        if self.closed or self.quiescent:
            raise ConsistencyError("route workspace cannot enter this cut")
        self.quiescent = True

    def capture(self, deadline: Deadline, /) -> bytes:
        deadline.check()
        if not self.quiescent or self.closed:
            raise ConsistencyError("route workspace must be quiescent to capture its files")
        return encode_record(self.state)

    def resume(self) -> None:
        self.quiescent = False

    def close(self) -> None:
        self.closed = True

    def apply(self, action: _Selection, deadline: Deadline) -> _Receipt:
        if self.closed or self.quiescent or "selection.json" in self.state.files:
            raise ConsistencyError("route workspace cannot admit another selection")
        self.state, receipt = self.sandbox.select(self.state, action, deadline)
        return receipt


@dataclass(frozen=True, slots=True)
class _WorkspaceFactory:
    sandbox: RouteSandbox
    slot: ComponentSlot

    def prepare(self, data: bytes | None, deadline: Deadline, /) -> Participant:
        deadline.check()
        state = (
            _Workspace(files={"routes.json": _INPUT})
            if data is None
            else decode_record(_Workspace, data)
        )
        # The engine's independent probe recreates these files in a fresh guest
        # before admission. There is no live container to retain in this participant.
        return _WorkspaceParticipant(self.sandbox, state)


def _part(parts: Mapping[str, Participant]) -> _WorkspaceParticipant:
    workspace = parts[_WORKSPACE]
    if not isinstance(workspace, _WorkspaceParticipant) or workspace.closed:
        raise ConsistencyError("route workspace component is unavailable")
    return workspace


def _identity(name: str, inputs: bytes) -> ImplementationRef:
    return ImplementationRef(
        implementation=SchemaRef(namespace=_NAMESPACE, name=name, version=1),
        configuration_digest=bytes_identity(inputs),
    )


class _RouteDomain:
    def __init__(self, sandbox: RouteSandbox) -> None:
        runtime = encode(sandbox.runtime)
        self.identity = _identity("native-route-domain", runtime)
        self.participants: tuple[ParticipantFactory, ...] = (
            _WorkspaceFactory(
                sandbox,
                ComponentSlot(
                    component_id=_WORKSPACE,
                    schema_ref=_STATE,
                    backend_fingerprint=bytes_identity(runtime),
                ),
            ),
        )
        self._codec = CodecRegistry()
        self._action = self._codec.register("action", _ACTION, _Selection)
        self._observation = self._codec.register("observation", _OBSERVATION, _Receipt)

    def payload(self, route: Route) -> Payload:
        return self._codec.pack(self._action, _Selection(route=route))

    def validate_action(self, action: Payload, /) -> None:
        self._codec.unpack(self._action, action)

    def validate_observation(self, observation: Payload, /) -> None:
        self._codec.unpack(self._observation, observation)

    def apply(
        self, parts: Mapping[str, Participant], action: Payload, deadline: Deadline, /
    ) -> tuple[ObservationStatus, Payload]:
        receipt = _part(parts).apply(self._codec.unpack(self._action, action), deadline)
        return "ok", self._codec.pack(self._observation, receipt)

    def terminal(self, parts: Mapping[str, Participant], /) -> bool:
        return "selection.json" in _part(parts).state.files

    def probe(self, parts: Mapping[str, Participant], deadline: Deadline, /) -> Mapping[str, bytes]:
        workspace = _part(parts)
        return {_WORKSPACE: workspace.sandbox.read_state(workspace.state, deadline)}


@dataclass(frozen=True, slots=True)
class _RoutePolicy:
    action: Payload

    def propose(self, view: PolicyView, /) -> Payload:
        return self.action

    def observe(self, turn: VisibleTurn, /) -> None:
        return None

    def capture_context(self, deadline: Deadline, /) -> bytes:
        raise CapabilityError("stateless route policy has no checkpoint context")

    def close(self) -> None:
        return None


@dataclass(frozen=True, slots=True)
class _PolicyFactory:
    action: Payload
    spec = PolicySpec(
        identity=_identity("choose-ridge", b"fixed ridge route"),
        capabilities=PolicyCapability(checkpoint="stateless"),
    )

    def create(self, context: bytes | None, deadline: Deadline, /) -> _RoutePolicy:
        deadline.check()
        if context is not None:
            raise RestoreMismatchError("stateless route policy received a checkpoint context")
        return _RoutePolicy(self.action)


class _FrozenEvaluator:
    descriptor = EvaluatorDescriptor(
        identity=_identity("frozen-shortest-route", json_bytes(_ROUTES)),
        scalar=ScalarDescriptor(
            name="shortest-route", unit="binary", direction="maximize", lower=0.0, upper=1.0
        ),
    )

    def score(self, components: Mapping[str, bytes], /) -> Scored:
        if set(components) != {_WORKSPACE}:
            raise RestoreMismatchError("frozen route evaluation requires exactly one workspace")
        state = decode_record(_Workspace, components[_WORKSPACE])
        return Scored(scalar=float(state.files.get("selection.json") == _RECEIPTS["valley"]))


def register_route_profile(registry: ProfileRegistry, sandbox: RouteSandbox) -> None:
    """Register the explicit local route profile under the caller's managed sandbox."""

    def binding() -> ProfileBinding:
        domain = _RouteDomain(sandbox)
        return ProfileBinding(
            domain=domain,
            policy=_PolicyFactory(domain.payload("ridge")),
            evaluator=_FrozenEvaluator(),
            alternatives={"shortest": domain.payload("valley")},
        )

    registered = binding()
    registry.register(
        ProfileSpec(
            name=PROFILE,
            domain=registered.domain.identity,
            policy=registered.policy.spec,
            evaluator=registered.evaluator.descriptor,
            components=tuple(factory.slot for factory in registered.domain.participants),
            alternatives=("shortest",),
        ),
        lambda _workspace: binding(),
    )
