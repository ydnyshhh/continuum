"""Independent report workspace and logical scheduling adapters for the public runtime."""

from collections.abc import Callable, Mapping
from dataclasses import dataclass
from pathlib import Path
from tempfile import TemporaryDirectory

from continuum.execution import (
    ComponentSlot,
    Deadline,
    Participant,
    ParticipantFactory,
    Policy,
    PolicyView,
    VisibleTurn,
)
from continuum.v2 import (
    CodecRegistry,
    DomainPayload,
    EvaluatorDescriptor,
    ImplementationRef,
    Invalid,
    InvalidReason,
    ObservationStatus,
    Payload,
    PayloadCodec,
    PolicyCapability,
    PolicySpec,
    SchemaRef,
    Scored,
    bytes_identity,
)

from . import report, scheduling

WORKSPACE = "report-workspace"
REPORT_LEDGER = "report-ledger"
SCHEDULE = "schedule-state"
WORKSPACE_PADDING = b"Synthetic workspace note.\n" * 2_600
_WORKSPACE_DIVIDER = b"\n\n"


class FixtureParticipant:
    """Guard one resource during a coordinator-managed barrier."""

    def __init__(
        self,
        read: Callable[[], bytes],
        write: Callable[[bytes], object],
        cleanup: Callable[[], None] | None = None,
    ) -> None:
        self._read = read
        self._write = write
        self._cleanup = cleanup
        self._paused = False
        self._closed = False

    def read(self) -> bytes:
        if self._closed:
            raise RuntimeError("participant has closed")
        return self._read()

    def write(self, data: bytes) -> None:
        if self._paused or self._closed:
            raise RuntimeError("participant cannot mutate")
        self._write(data)

    def quiesce(self, deadline: Deadline) -> None:
        deadline.check()
        self._paused = True

    def capture(self, deadline: Deadline) -> bytes:
        deadline.check()
        if not self._paused:
            raise RuntimeError("participant was not quiesced")
        return self.read()

    def resume(self) -> None:
        self._paused = False

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        if self._cleanup is not None:
            self._cleanup()


@dataclass(frozen=True, slots=True)
class FixtureFactory:
    slot: ComponentSlot
    initial: bytes
    allocate: Callable[[bytes], FixtureParticipant]

    def prepare(self, data: bytes | None, deadline: Deadline) -> FixtureParticipant:
        deadline.check()
        return self.allocate(self.initial if data is None else data)


def memory(data: bytes) -> FixtureParticipant:
    def read() -> bytes:
        return data

    def write(value: bytes) -> None:
        nonlocal data
        data = value

    return FixtureParticipant(read, write)


def workspace(root: Path, data: bytes) -> FixtureParticipant:
    directory = TemporaryDirectory(prefix="branch-", dir=root)
    path = Path(directory.name) / "report-state.dat"
    try:
        path.write_bytes(data)
    except OSError:
        directory.cleanup()
        raise
    return FixtureParticipant(path.read_bytes, path.write_bytes, directory.cleanup)


def fixture_part(parts: Mapping[str, Participant], name: str) -> FixtureParticipant:
    participant = parts[name]
    if not isinstance(participant, FixtureParticipant):
        raise TypeError("fixture participant has an incompatible implementation")
    return participant


def report_bytes(state: report.ReportState) -> bytes:
    return state.model_dump_json().encode() + _WORKSPACE_DIVIDER + WORKSPACE_PADDING


def read_report(data: bytes) -> report.ReportState:
    header, divider, note = data.partition(_WORKSPACE_DIVIDER)
    if not divider or note != WORKSPACE_PADDING:
        raise ValueError("workspace note bytes diverged")
    return report.ReportState.model_validate_json(header)


def report_transition(
    parts: Mapping[str, Participant], action: report.WriteReport
) -> report.ReportWritten:
    data = fixture_part(parts, WORKSPACE)
    ledger = fixture_part(parts, REPORT_LEDGER)
    state, result = report.apply(read_report(data.read()), action)
    data.write(report_bytes(state))
    ledger.write(str(int(ledger.read()) + 1).encode())
    return result


def report_projection(parts: Mapping[str, Participant]) -> Mapping[str, bytes]:
    line = read_report(fixture_part(parts, WORKSPACE).read()).report
    count = int(fixture_part(parts, REPORT_LEDGER).read())
    return {
        "row": str(None if line is None else line.value).encode(),
        "writes": str(count).encode(),
    }


def report_score(components: Mapping[str, bytes]) -> Scored | Invalid:
    state = read_report(components[WORKSPACE])
    if int(components[REPORT_LEDGER]) != (1 if state.report is not None else 0):
        return Invalid(reason=InvalidReason.INCOMPATIBLE_STATE, detail="report and ledger differ")
    return report.evaluate(state)


def read_schedule(data: bytes) -> scheduling.ScheduleState:
    return scheduling.ScheduleState.model_validate_json(data)


def schedule_transition(
    parts: Mapping[str, Participant], action: scheduling.ScheduleAction
) -> scheduling.ScheduleObservation:
    participant = fixture_part(parts, SCHEDULE)
    state, observation = scheduling.apply(read_schedule(participant.read()), action)
    participant.write(state.model_dump_json().encode())
    return observation


def schedule_projection(parts: Mapping[str, Participant]) -> Mapping[str, bytes]:
    state = read_schedule(fixture_part(parts, SCHEDULE).read())
    return {"assigned": repr(state.assigned_starts).encode()}


@dataclass(frozen=True, slots=True)
class FixtureDomain[Action: DomainPayload, Observation: DomainPayload]:
    identity: ImplementationRef
    participants: tuple[ParticipantFactory, ...]
    registry: CodecRegistry
    actions: PayloadCodec[Action]
    observations: PayloadCodec[Observation]
    transition: Callable[[Mapping[str, Participant], Action], Observation]
    complete: Callable[[Mapping[str, Participant]], bool]
    projection: Callable[[Mapping[str, Participant]], Mapping[str, bytes]]

    def validate_action(self, payload: Payload) -> None:
        self.registry.unpack(self.actions, payload)

    def validate_observation(self, payload: Payload) -> None:
        self.registry.unpack(self.observations, payload)

    def apply(
        self, parts: Mapping[str, Participant], action: Payload, deadline: Deadline
    ) -> tuple[ObservationStatus, Payload]:
        deadline.check()
        observation = self.transition(parts, self.registry.unpack(self.actions, action))
        return "ok", self.registry.pack(self.observations, observation)

    def terminal(self, parts: Mapping[str, Participant]) -> bool:
        return self.complete(parts)

    def probe(self, parts: Mapping[str, Participant], deadline: Deadline) -> Mapping[str, bytes]:
        deadline.check()
        return self.projection(parts)


@dataclass(frozen=True, slots=True)
class FixtureEvaluator:
    descriptor: EvaluatorDescriptor
    evaluate: Callable[[Mapping[str, bytes]], Scored | Invalid]

    def score(self, components: Mapping[str, bytes]) -> Scored | Invalid:
        return self.evaluate(components)


class ReportPolicy:
    def __init__(self, proposed: Payload) -> None:
        self._proposed = proposed

    def propose(self, view: PolicyView) -> Payload:
        return self._proposed

    def observe(self, turn: VisibleTurn) -> None:
        pass

    def capture_context(self, deadline: Deadline) -> bytes:
        raise RuntimeError("stateless policy context must not be captured")

    def close(self) -> None:
        pass


class SchedulePolicy:
    def __init__(
        self,
        registry: CodecRegistry,
        actions: PayloadCodec[scheduling.ScheduleAction],
        observations: PayloadCodec[scheduling.ScheduleObservation],
        cursor: scheduling.PolicyCursor,
    ) -> None:
        self._registry = registry
        self._actions = actions
        self._observations = observations
        self.cursor = cursor

    def propose(self, view: PolicyView) -> Payload:
        filled = {
            self._registry.unpack(self._observations, turn.observation.payload).finish_minute - 1
            for turn in view.history
            if turn.observation.payload.schema_ref == scheduling.OBSERVATION_SCHEMA
        }
        slot = next(slot for slot in range(self.cursor.earliest_start, 6) if slot not in filled)
        return self._registry.pack(
            self._actions, scheduling.ScheduleAction(job=self.cursor.next_job, start_slot=slot)
        )

    def observe(self, turn: VisibleTurn) -> None:
        if turn.observation.payload.schema_ref == scheduling.OBSERVATION_SCHEMA:
            self.cursor = scheduling.PolicyCursor(
                next_job=self.cursor.next_job + 1, earliest_start=self.cursor.earliest_start
            )

    def capture_context(self, deadline: Deadline) -> bytes:
        deadline.check()
        return self.cursor.model_dump_json().encode()

    def close(self) -> None:
        pass


@dataclass(frozen=True, slots=True)
class FixturePolicyFactory:
    spec: PolicySpec
    build: Callable[[bytes | None], Policy]

    def create(self, context: bytes | None, deadline: Deadline) -> Policy:
        deadline.check()
        return self.build(context)


def _slot(component_id: str, schema: SchemaRef, fingerprint: bytes) -> ComponentSlot:
    return ComponentSlot(
        component_id=component_id,
        schema_ref=schema,
        backend_fingerprint=bytes_identity(fingerprint),
    )


def report_domain(root: Path) -> FixtureDomain[report.WriteReport, report.ReportWritten]:
    root.mkdir()
    registry = CodecRegistry()
    ledger_schema = SchemaRef(namespace="example.report", name="write_ledger", version=1)
    return FixtureDomain(
        identity=ImplementationRef(
            implementation=SchemaRef(namespace="example.report", name="workspace_app", version=1),
            configuration_digest=bytes_identity(b"fixed synthetic report workspace"),
        ),
        participants=(
            FixtureFactory(
                _slot(WORKSPACE, report.STATE_SCHEMA, b"report file format v1"),
                report_bytes(report.INITIAL_STATE),
                lambda data: workspace(root, data),
            ),
            FixtureFactory(_slot(REPORT_LEDGER, ledger_schema, b"write ledger v1"), b"0", memory),
        ),
        registry=registry,
        actions=registry.register("action", report.ACTION_SCHEMA, report.WriteReport),
        observations=registry.register(
            "observation", report.OBSERVATION_SCHEMA, report.ReportWritten
        ),
        transition=report_transition,
        complete=lambda parts: report_projection(parts)["row"] != b"None",
        projection=report_projection,
    )


def report_policy(
    domain: FixtureDomain[report.WriteReport, report.ReportWritten],
) -> FixturePolicyFactory:
    proposed = domain.registry.pack(domain.actions, report.ACTION)

    def build(context: bytes | None) -> Policy:
        if context is not None:
            raise ValueError("unexpected context for stateless report policy")
        return ReportPolicy(proposed)

    return FixturePolicyFactory(
        PolicySpec(
            identity=ImplementationRef(
                implementation=SchemaRef(namespace="example.report", name="sum_policy", version=1),
                configuration_digest=bytes_identity(b"sum the declared quantity column"),
            ),
            capabilities=PolicyCapability(checkpoint="stateless"),
        ),
        build,
    )


def schedule_domain() -> FixtureDomain[scheduling.ScheduleAction, scheduling.ScheduleObservation]:
    registry = CodecRegistry()
    return FixtureDomain(
        identity=ImplementationRef(
            implementation=SchemaRef(
                namespace="test.continuum-scheduling", name="logical-schedule", version=1
            ),
            configuration_digest=bytes_identity(b"two-job scheduling fixture"),
        ),
        participants=(
            FixtureFactory(
                _slot(SCHEDULE, scheduling.STATE_SCHEMA, b"logical scheduling state v1"),
                scheduling.INITIAL_STATE.model_dump_json().encode(),
                memory,
            ),
        ),
        registry=registry,
        actions=registry.register("action", scheduling.ACTION_SCHEMA, scheduling.ScheduleAction),
        observations=registry.register(
            "observation", scheduling.OBSERVATION_SCHEMA, scheduling.ScheduleObservation
        ),
        transition=schedule_transition,
        complete=lambda parts: None
        not in read_schedule(fixture_part(parts, SCHEDULE).read()).assigned_starts,
        projection=schedule_projection,
    )


def schedule_policy(
    domain: FixtureDomain[scheduling.ScheduleAction, scheduling.ScheduleObservation],
) -> FixturePolicyFactory:
    def build(context: bytes | None) -> Policy:
        cursor = (
            scheduling.POLICY_CONTEXT
            if context is None
            else scheduling.PolicyCursor.model_validate_json(context)
        )
        return SchedulePolicy(domain.registry, domain.actions, domain.observations, cursor)

    return FixturePolicyFactory(scheduling.CHECKPOINTED_POLICY, build)


REPORT_EVALUATOR = FixtureEvaluator(report.EVALUATOR, report_score)
SCHEDULE_EVALUATOR = FixtureEvaluator(
    scheduling.EVALUATOR,
    lambda components: scheduling.evaluate(read_schedule(components[SCHEDULE])),
)
