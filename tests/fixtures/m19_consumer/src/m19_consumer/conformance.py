"""Exercise the same public contract for two unrelated domain implementations."""

from collections.abc import Callable
from dataclasses import dataclass
from typing import assert_type

from continuum.v2 import (
    ActionEnvelope,
    CodecError,
    CodecFailure,
    CodecRegistry,
    ComponentRef,
    DomainPayload,
    Evaluation,
    EvaluatorDescriptor,
    ObservationEnvelope,
    Payload,
    PayloadCodec,
    SchemaRef,
    Scored,
    bytes_identity,
    decode_record,
    encode_record,
    require_observation_for,
)

from . import report, scheduling


@dataclass(frozen=True, slots=True)
class DomainFixture[Action: DomainPayload, Observation: DomainPayload, State: DomainPayload]:
    action_schema: SchemaRef
    observation_schema: SchemaRef
    state_schema: SchemaRef
    action: Action
    observation_type: type[Observation]
    initial_state: State
    transition: Callable[[State, Action], tuple[State, Observation]]
    evaluate: Callable[[State], Scored]
    evaluator: EvaluatorDescriptor


@dataclass(frozen=True, slots=True)
class CheckedAction[Action: DomainPayload]:
    codec: PayloadCodec[Action]
    payload: Payload
    score: Scored


def conformance[Action: DomainPayload, Observation: DomainPayload, State: DomainPayload](
    registry: CodecRegistry,
    fixture: DomainFixture[Action, Observation, State],
    invocation_id: str,
) -> CheckedAction[Action]:
    """Audit an action, its paired observation, and the component evaluated after application."""
    action_codec = registry.register("action", fixture.action_schema, type(fixture.action))
    observation_codec = registry.register(
        "observation", fixture.observation_schema, fixture.observation_type
    )
    state_codec = registry.register("component", fixture.state_schema, type(fixture.initial_state))
    backend = bytes_identity(fixture.state_schema.namespace.encode("utf-8"))
    component_id = "environment"
    initial_ref, initial_bytes = registry.pack_component(
        state_codec, fixture.initial_state, component_id=component_id, backend_fingerprint=backend
    )
    initial = registry.unpack_component(
        state_codec,
        initial_ref,
        initial_bytes,
        component_id=component_id,
        backend_fingerprint=backend,
    )
    assert initial == fixture.initial_state

    action = ActionEnvelope(
        invocation_id=invocation_id,
        origin="policy_selected",
        payload=registry.pack(action_codec, fixture.action),
    )
    action_bytes = encode_record(action)
    read_action = decode_record(ActionEnvelope, action_bytes)
    assert encode_record(read_action) == action_bytes
    restored_action = registry.unpack(action_codec, read_action.payload)
    assert restored_action == fixture.action

    terminal, observation = fixture.transition(initial, restored_action)
    trace = ObservationEnvelope(
        invocation_id=invocation_id,
        status="ok",
        payload=registry.pack(observation_codec, observation),
    )
    trace_bytes = encode_record(trace)
    read_trace = decode_record(ObservationEnvelope, trace_bytes)
    assert encode_record(read_trace) == trace_bytes
    require_observation_for(read_action, read_trace)
    assert registry.unpack(observation_codec, read_trace.payload) == observation

    terminal_ref, terminal_bytes = registry.pack_component(
        state_codec, terminal, component_id=component_id, backend_fingerprint=backend
    )
    retained_ref = decode_record(ComponentRef, encode_record(terminal_ref))
    assert retained_ref == terminal_ref
    retained_terminal = registry.unpack_component(
        state_codec,
        retained_ref,
        terminal_bytes,
        component_id=component_id,
        backend_fingerprint=backend,
    )
    assert retained_terminal == terminal
    assert retained_ref.artifact.digest == bytes_identity(terminal_bytes)
    result = Evaluation(
        evaluator=fixture.evaluator,
        terminal=retained_ref,
        result=fixture.evaluate(retained_terminal),
    )
    read_result = decode_record(Evaluation, encode_record(result))
    assert read_result == result
    assert isinstance(read_result.result, Scored)
    return CheckedAction(action_codec, read_action.payload, read_result.result)


def verify_domains() -> None:
    registry = CodecRegistry()
    report_result = conformance(
        registry,
        DomainFixture(
            action_schema=report.ACTION_SCHEMA,
            observation_schema=report.OBSERVATION_SCHEMA,
            state_schema=report.STATE_SCHEMA,
            action=report.ACTION,
            observation_type=report.ReportWritten,
            initial_state=report.INITIAL_STATE,
            transition=report.apply,
            evaluate=report.evaluate,
            evaluator=report.EVALUATOR,
        ),
        "inv_00000000000000000000000000000001",
    )
    schedule_result = conformance(
        registry,
        DomainFixture(
            action_schema=scheduling.ACTION_SCHEMA,
            observation_schema=scheduling.OBSERVATION_SCHEMA,
            state_schema=scheduling.STATE_SCHEMA,
            action=scheduling.ACTION,
            observation_type=scheduling.ScheduleObservation,
            initial_state=scheduling.INITIAL_STATE,
            transition=scheduling.apply,
            evaluate=scheduling.evaluate,
            evaluator=scheduling.EVALUATOR,
        ),
        "inv_00000000000000000000000000000002",
    )
    assert_type(report_result.codec, PayloadCodec[report.WriteReport])
    assert_type(schedule_result.codec, PayloadCodec[scheduling.ScheduleAction])
    assert_type(registry.unpack(report_result.codec, report_result.payload), report.WriteReport)
    assert_type(
        registry.unpack(schedule_result.codec, schedule_result.payload), scheduling.ScheduleAction
    )

    assert report_result.score.scalar == 1.0
    assert {metric.name: metric.value for metric in report_result.score.metrics} == {
        "absolute_unit_error": 0.0
    }
    assert schedule_result.score.scalar == 0.5
    assert {metric.name: metric.value for metric in schedule_result.score.metrics} == {
        "mean-tardiness": 2.0
    }
    assert scheduling.propose_from_checkpoint() == scheduling.ACTION
    try:
        registry.unpack(report_result.codec, schedule_result.payload)
    except CodecError as error:
        if error.reason != CodecFailure.SCHEMA_MISMATCH:
            raise
    else:
        raise AssertionError("the report codec accepted an incompatible scheduling action")


if __name__ == "__main__":
    verify_domains()
    print("Both detached domains passed Continuum v2 conformance.")
