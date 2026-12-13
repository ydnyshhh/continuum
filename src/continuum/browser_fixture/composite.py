"""Controlled browser components composed through the public local execution engine."""

from collections.abc import Callable, Mapping
from contextlib import AbstractContextManager
from dataclasses import dataclass
from importlib.resources import files
from pathlib import Path
from threading import local
from typing import Literal, Protocol, Self

from playwright.sync_api import Browser

from ..core.canonical import encode
from ..core.models import Record
from ..execution import (
    ArtifactIntegrityError,
    ComponentSlot,
    ConsistencyError,
    Deadline,
    Participant,
    ParticipantFactory,
    PolicyView,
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
)
from .records import PLAYWRIGHT_VERSION

type Component = Literal["service", "database", "queue", "browser"]
COMPONENTS: tuple[Component, ...] = ("service", "database", "queue", "browser")


class Action(DomainPayload):
    kind: Literal["enqueue", "dispatch"]


class Progress(DomainPayload):
    pending: int
    completed: int
    target_met: bool


type Projector = Callable[[Mapping[Component, bytes]], Progress]


class RunningApplication(Protocol):
    def quiesce(self, deadline: Deadline, /) -> None: ...
    def resume(self) -> None: ...
    def read(self, component: Component, /) -> bytes: ...
    def apply(self, action: Action, deadline: Deadline, /) -> None: ...
    def observable(self) -> bytes: ...


class Application(Protocol):
    @property
    def name(self) -> str: ...
    @property
    def fingerprint(self) -> str: ...
    def open(
        self, browser: Browser, directory: Path, state: Mapping[Component, bytes] | None, /
    ) -> AbstractContextManager[RunningApplication]: ...
    @property
    def project(self) -> Projector: ...


class _Assembly(local):
    """Bind one fresh ordered set of factories without sharing live session state."""

    pending: "_Branch | None" = None


class _Branch:
    def __init__(self, domain: "CompositeDomain") -> None:
        self.domain = domain
        self.assembly = domain.assembly
        self.initial: dict[Component, bytes | None] = {}
        self.context: AbstractContextManager[RunningApplication] | None = None
        self.app: RunningApplication | None = None

    def attach(self, name: Component, data: bytes | None, deadline: Deadline) -> None:
        if name != COMPONENTS[len(self.initial)]:
            raise ConsistencyError("browser participant factories are out of declared order")
        self.initial[name] = data
        if name != "browser":
            return

        # The handoff is complete before any resource construction can fail.
        self.assembly.pending = None
        supplied: dict[Component, bytes] = {
            key: value for key, value in self.initial.items() if value is not None
        }
        if supplied and len(supplied) != len(COMPONENTS):
            raise ArtifactIntegrityError("browser restore has incomplete declared state")
        context = self.domain.application.open(
            self.domain.browser, self.domain.directory, supplied or None
        )
        self.app = context.__enter__()
        self.context = context
        deadline.check()

    @property
    def running(self) -> RunningApplication:
        if self.app is None:
            raise ConsistencyError("browser live state has not been assembled")
        return self.app

    def close(self) -> None:
        if self.assembly.pending is self:
            self.assembly.pending = None
        if self.context is not None:
            self.app = None
            context, self.context = self.context, None
            context.__exit__(None, None, None)


class _Participant:
    def __init__(self, branch: _Branch, name: Component) -> None:
        self.branch = branch
        self.name: Component = name
        self.paused = False

    def quiesce(self, deadline: Deadline) -> None:
        deadline.check()
        if self.paused:
            raise ConsistencyError("browser component was already quiesced")
        if self.name == "service":
            self.branch.running.quiesce(deadline)
        self.paused = True

    def capture(self, deadline: Deadline) -> bytes:
        if not self.paused:
            raise ConsistencyError("browser state capture requires an active coordinated cut")
        deadline.check()
        return self.branch.running.read(self.name)

    def resume(self) -> None:
        if self.paused and self.name == "service":
            self.branch.running.resume()
        self.paused = False

    def close(self) -> None:
        try:
            self.resume()
        finally:
            if self.name == "service":
                self.branch.close()


@dataclass(frozen=True, slots=True)
class _Factory:
    domain: "CompositeDomain"
    name: Component
    slot: ComponentSlot

    def prepare(self, data: bytes | None, deadline: Deadline) -> Participant:
        deadline.check()
        assembly = self.domain.assembly
        if self.name == "service":
            if assembly.pending is not None:
                raise ConsistencyError("a browser binding is already in progress")
            assembly.pending = _Branch(self.domain)
        branch = assembly.pending
        if branch is None:
            raise ConsistencyError("browser binding is missing its service participant")
        branch.attach(self.name, data, deadline)
        return _Participant(branch, self.name)


class CompositeDomain:
    """Adapt one trusted controlled application without changing execution contracts."""

    def __init__(self, app: Application, browser: Browser, directory: Path) -> None:
        self.application = app
        self.browser = browser
        self.directory = directory
        self.assembly = _Assembly()
        self.registry = CodecRegistry()
        self.actions = self.registry.register("action", self.schema("action"), Action)
        self.observations = self.registry.register("observation", self.schema("progress"), Progress)
        self.identity = self.implementation("domain")
        self.participants: tuple[ParticipantFactory, ...] = tuple(
            _Factory(
                self,
                name,
                ComponentSlot(
                    component_id=name,
                    schema_ref=self.schema(name),
                    backend_fingerprint=app.fingerprint,
                ),
            )
            for name in COMPONENTS
        )

    def schema(self, name: str) -> SchemaRef:
        return SchemaRef(
            namespace=f"continuum.browser.{self.application.name}", name=name, version=1
        )

    def implementation(self, name: str) -> ImplementationRef:
        return ImplementationRef(
            implementation=self.schema(name), configuration_digest=self.application.fingerprint
        )

    def validate_action(self, action: Payload) -> None:
        self.registry.unpack(self.actions, action)

    def validate_observation(self, observation: Payload) -> None:
        self.registry.unpack(self.observations, observation)

    def _resources(self, parts: Mapping[str, Participant]) -> RunningApplication:
        service = parts.get("service")
        if not isinstance(service, _Participant) or service.branch.domain is not self:
            raise ConsistencyError("composite domain has an incompatible service component")
        for name in COMPONENTS:
            part = parts.get(name)
            if not isinstance(part, _Participant) or part.branch is not service.branch:
                raise ConsistencyError("browser components do not share a fresh session")
        return service.branch.running

    def apply(
        self, parts: Mapping[str, Participant], payload: Payload, deadline: Deadline
    ) -> tuple[ObservationStatus, Payload]:
        running = self._resources(parts)
        running.apply(self.registry.unpack(self.actions, payload), deadline)
        deadline.check()
        observed = self.application.project({name: running.read(name) for name in COMPONENTS})
        return "ok", self.registry.pack(self.observations, observed)

    def terminal(self, parts: Mapping[str, Participant]) -> bool:
        # The two-step policy uses the v2 action budget as its lifespan.
        return False

    def probe(self, parts: Mapping[str, Participant], deadline: Deadline) -> Mapping[str, bytes]:
        deadline.check()
        running = self._resources(parts)
        captured: dict[Component, bytes] = {name: running.read(name) for name in COMPONENTS}
        progress = self.application.project(captured)
        return {
            "rendered-observation": running.observable(),
            "causal-progress": progress.model_dump_json().encode("utf-8"),
        }


class _Policy:
    def __init__(self, domain: CompositeDomain) -> None:
        self.domain = domain

    def propose(self, view: PolicyView) -> Payload:
        choice = "dispatch" if view.history else "enqueue"
        return self.domain.registry.pack(self.domain.actions, Action(kind=choice))

    def observe(self, turn: VisibleTurn) -> None:
        pass

    def capture_context(self, deadline: Deadline) -> bytes:
        raise ConsistencyError("stateless test policy has no context")

    def close(self) -> None:
        pass


@dataclass(frozen=True, slots=True)
class CompositePolicy:
    domain: CompositeDomain

    @property
    def spec(self) -> PolicySpec:
        return PolicySpec(
            identity=self.domain.implementation("enqueue-and-dispatch"),
            capabilities=PolicyCapability(checkpoint="stateless"),
        )

    def create(self, context: bytes | None, deadline: Deadline) -> _Policy:
        deadline.check()
        if context is not None:
            raise ConsistencyError("stateless browser policy received a context component")
        return _Policy(self.domain)


@dataclass(frozen=True, slots=True)
class CompositeEvaluator:
    descriptor: EvaluatorDescriptor
    project: Projector

    @classmethod
    def configured(cls, *, name: str, fingerprint: str, project: Projector) -> Self:
        """Bind a frozen projector and its identity without retaining an application owner."""
        descriptor = EvaluatorDescriptor(
            identity=ImplementationRef(
                implementation=SchemaRef(
                    namespace=f"continuum.browser.{name}",
                    name="frozen-progress",
                    version=1,
                ),
                configuration_digest=fingerprint,
            ),
            scalar=ScalarDescriptor(
                name="completed", unit="jobs", direction="maximize", lower=0, upper=1
            ),
        )
        return cls(descriptor, project)

    def score(self, components: Mapping[str, bytes]) -> Scored:
        if set(components) != set(COMPONENTS):
            raise ArtifactIntegrityError("frozen browser state has incompatible component slots")
        result = self.project({name: components[name] for name in COMPONENTS})
        success = result.completed == 1 and result.pending == 0 and result.target_met
        return Scored(scalar=float(success), success=success)


def fingerprint(
    app: bytes, browser: Browser, initial: Mapping[Component, bytes], *sources: str
) -> str:
    package = files(__package__)
    source_hashes = (
        bytes_identity(package.joinpath(name).read_bytes()).encode("ascii")
        for name in ("browser.py", "composite.py", "records.py", *sources)
    )
    return bytes_identity(
        b"\0".join(
            (
                app,
                PLAYWRIGHT_VERSION.encode("ascii"),
                browser.version.encode("ascii"),
                *(initial[name] for name in COMPONENTS),
                *source_hashes,
            )
        )
    )


def read_record[T: Record](model: type[T], data: bytes) -> T:
    try:
        value = model.model_validate_json(data)
        if encode(value) != data:
            raise ValueError("noncanonical browser component")
        return value
    except ValueError as error:
        raise ArtifactIntegrityError(f"invalid browser component {model.__name__}") from error


def browser_timeout_ms(deadline: Deadline) -> float:
    deadline.check()
    # Playwright interprets zero as an unlimited wait.
    return min(5_000, max(1, deadline.remaining() * 1_000))
