"""Small offline scheduling domain implemented against the installed public contracts."""

from typing import Annotated, Self

from pydantic import Field, model_validator

from continuum.v2 import (
    CodecRegistry,
    DomainPayload,
    EvaluatorDescriptor,
    ImplementationRef,
    MetricDescriptor,
    MetricValue,
    PolicyCapability,
    PolicySpec,
    ScalarDescriptor,
    SchemaRef,
    Scored,
    bytes_identity,
    require_policy_checkpoint,
)

_NAMESPACE = "test.continuum-scheduling"
_SLOTS = 6
_SLOT = Annotated[int, Field(ge=0, lt=_SLOTS)]
_MINUTE = Annotated[int, Field(ge=1, le=_SLOTS)]
_JOB = Annotated[int, Field(ge=0, lt=_SLOTS)]

ACTION_SCHEMA = SchemaRef(namespace=_NAMESPACE, name="schedule-job", version=1)
OBSERVATION_SCHEMA = SchemaRef(namespace=_NAMESPACE, name="job-scheduled", version=1)
STATE_SCHEMA = SchemaRef(namespace=_NAMESPACE, name="schedule", version=1)
POLICY_CONTEXT_SCHEMA = SchemaRef(namespace=_NAMESPACE, name="policy-cursor", version=1)


class ScheduleAction(DomainPayload):
    job: _JOB
    start_slot: _SLOT


class ScheduleObservation(DomainPayload):
    finish_minute: _MINUTE
    remaining_jobs: Annotated[int, Field(ge=0, lt=_SLOTS)]


class ScheduleState(DomainPayload):
    deadlines: Annotated[tuple[_MINUTE, ...], Field(min_length=1, max_length=_SLOTS)]
    assigned_starts: Annotated[tuple[_SLOT | None, ...], Field(min_length=1, max_length=_SLOTS)]

    @model_validator(mode="after")
    def consistent_assignments(self) -> Self:
        if len(self.deadlines) != len(self.assigned_starts):
            raise ValueError("each job needs one assignment slot or an unassigned marker")
        occupied = [slot for slot in self.assigned_starts if slot is not None]
        if len(occupied) != len(set(occupied)):
            raise ValueError("two jobs cannot occupy the same slot")
        return self


class PolicyCursor(DomainPayload):
    next_job: _JOB
    earliest_start: _SLOT


POLICY_CONTEXT = PolicyCursor(next_job=0, earliest_start=0)
POLICY_COMPONENT_ID = "policy-cursor"
POLICY_FINGERPRINT = bytes_identity(b"m19-scheduling policy cursor, six single-minute slots")
CHECKPOINTED_POLICY = PolicySpec(
    identity=ImplementationRef(
        implementation=SchemaRef(namespace=_NAMESPACE, name="take-next-slot", version=1),
        configuration_digest=bytes_identity(b"m19-scheduling policy, earliest free slot"),
    ),
    capabilities=PolicyCapability(
        checkpoint="checkpointed",
        context_component_id=POLICY_COMPONENT_ID,
        context_schema=POLICY_CONTEXT_SCHEMA,
        context_backend_fingerprint=POLICY_FINGERPRINT,
    ),
)

EVALUATOR = EvaluatorDescriptor(
    identity=ImplementationRef(
        implementation=SchemaRef(namespace=_NAMESPACE, name="schedule-quality", version=1),
        configuration_digest=bytes_identity(b"m19-scheduling scorer, unfinished jobs finish at 7"),
    ),
    scalar=ScalarDescriptor(
        name="on-time-fraction", unit="fraction", direction="maximize", lower=0.0, upper=1.0
    ),
    metrics=(
        MetricDescriptor(
            name="mean-tardiness",
            unit="minutes",
            direction="minimize",
            lower=0.0,
            upper=6.0,
            required=True,
        ),
    ),
)

INITIAL_STATE = ScheduleState(deadlines=(3, 3), assigned_starts=(None, None))
ACTION = ScheduleAction(job=0, start_slot=0)


def propose(state: ScheduleState, cursor: PolicyCursor) -> ScheduleAction:
    """Use only the declared cursor and schedule to propose an assignment."""
    free_slot = next(
        (
            slot
            for slot in range(cursor.earliest_start, _SLOTS)
            if slot not in state.assigned_starts
        ),
        None,
    )
    if free_slot is None:
        raise ValueError("no slot is available")
    return ScheduleAction(job=cursor.next_job, start_slot=free_slot)


def propose_from_checkpoint() -> ScheduleAction:
    """Check and decode a policy cursor before using its restored value."""
    registry = CodecRegistry()
    codec = registry.register("component", POLICY_CONTEXT_SCHEMA, PolicyCursor)
    component, data = registry.pack_component(
        codec,
        POLICY_CONTEXT,
        component_id=POLICY_COMPONENT_ID,
        backend_fingerprint=POLICY_FINGERPRINT,
    )
    require_policy_checkpoint(CHECKPOINTED_POLICY, context=component)
    cursor = registry.unpack_component(
        codec,
        component,
        data,
        component_id=POLICY_COMPONENT_ID,
        backend_fingerprint=POLICY_FINGERPRINT,
    )
    return propose(INITIAL_STATE, cursor)


def apply(
    state: ScheduleState, action: ScheduleAction
) -> tuple[ScheduleState, ScheduleObservation]:
    """Apply a legal assignment, leaving the original state intact."""
    if action.job >= len(state.deadlines):
        raise ValueError("assignment references an unknown job")
    if state.assigned_starts[action.job] is not None or action.start_slot in state.assigned_starts:
        raise ValueError("job or slot is already assigned")
    assigned = list(state.assigned_starts)
    assigned[action.job] = action.start_slot
    return (
        ScheduleState(deadlines=state.deadlines, assigned_starts=tuple(assigned)),
        ScheduleObservation(
            finish_minute=action.start_slot + 1, remaining_jobs=assigned.count(None)
        ),
    )


def evaluate(state: ScheduleState) -> Scored:
    """Score on-time jobs and observed or penalized tardiness in minutes."""
    finished = (start + 1 if start is not None else _SLOTS + 1 for start in state.assigned_starts)
    offsets = [finish - due for finish, due in zip(finished, state.deadlines, strict=True)]
    on_time = sum(offset <= 0 for offset in offsets)
    return Scored(
        scalar=on_time / len(offsets),
        metrics=(
            MetricValue(
                name="mean-tardiness",
                value=sum(max(0, offset) for offset in offsets) / len(offsets),
            ),
        ),
        success=on_time == len(offsets),
    )
