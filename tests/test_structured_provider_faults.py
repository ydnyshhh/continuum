"""Independent faults at the registered provider's receipt and admission boundary."""

import json
import sqlite3
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from pathlib import Path
from threading import Event

import pytest

from continuum.core.errors import BudgetExceeded
from continuum.execution import (
    ArtifactIntegrityError,
    Deadline,
    JobCancelled,
    Lineage,
    PolicyView,
    VisibleTurn,
)
from continuum.inference import ProviderLimits, UncertainProviderResult
from continuum.integrations.structured_provider import (
    MockToolTransport,
    StructuredProviderFactory,
    StructuredProviderGateway,
    ToolRegistry,
    TransportReply,
)
from continuum.v2 import (
    ActionEnvelope,
    CodecRegistry,
    DomainPayload,
    ObservationEnvelope,
    Payload,
    SchemaRef,
    bytes_identity,
    encode_record,
)

_MODEL = "fixture/receipt-review"
_ACTION = SchemaRef(namespace="review.provider", name="increment", version=1)
_OBSERVATION = SchemaRef(namespace="review.provider", name="incremented", version=1)
_LIMITS = ProviderLimits(
    max_calls=8,
    max_token_exposure=200,
    prompt_reserve_per_request=12,
    max_attempts_per_operation=2,
)


class Increment(DomainPayload):
    amount: int


def _reply(*, tool: str = "increment", usage: dict[str, int] | None = None) -> TransportReply:
    return TransportReply(
        provider_request_id="upstream-repeatable",
        payload=json.dumps(
            {
                "id": "completion-repeatable",
                "model": _MODEL,
                "choices": [
                    {
                        "index": 0,
                        "finish_reason": "tool_calls",
                        "message": {
                            "role": "assistant",
                            "content": None,
                            "tool_calls": [
                                {
                                    "id": "deterministic-call-pair",
                                    "type": "function",
                                    "function": {"name": tool, "arguments": '{"amount":1}'},
                                }
                            ],
                        },
                    }
                ],
                "usage": usage
                if usage is not None
                else {"prompt_tokens": 3, "completion_tokens": 1, "total_tokens": 4},
            }
        ).encode("utf-8"),
    )


def _lineage(number: int) -> Lineage:
    return Lineage(
        experiment_id="exp_" + "a" * 32,
        trajectory_id=f"trj_{number:032x}",
        branch_id=bytes_identity(f"branch {number}".encode()),
        attempt_id=f"att_{number:032x}",
    )


def _view(lineage: Lineage) -> PolicyView:
    return PolicyView((), 4, lineage, Deadline.after(15))


def _turn(payload: Payload, number: int) -> VisibleTurn:
    invocation = f"inv_{number:032x}"
    return VisibleTurn(
        observation=ObservationEnvelope(
            invocation_id=invocation,
            status="ok",
            payload=Payload(kind="observation", schema_ref=_OBSERVATION, json_text="{}"),
        ),
        action=ActionEnvelope(invocation_id=invocation, origin="policy_selected", payload=payload),
    )


def _factory(path: Path, transport: MockToolTransport, *, cancelled=None):
    codecs = CodecRegistry()
    tools = ToolRegistry(codecs)
    tools.register("increment", codecs.register("action", _ACTION, Increment))
    gateway = StructuredProviderGateway(path, transport, _LIMITS)
    factory = StructuredProviderFactory(
        gateway,
        tools,
        model=_MODEL,
        instruction="Run an increment in this controlled offline fixture.",
        max_completion_tokens=5,
        cancelled=cancelled,
    )
    return gateway, factory


def test_restore_rejects_valid_sibling_receipt_spliced_into_canonical_context(tmp_path):
    transport = MockToolTransport((_reply(), _reply()))
    gateway, factory = _factory(tmp_path / "usage.sqlite", transport)
    contexts = []
    for index in (1, 2):
        policy = factory.create(None, Deadline.after(15))
        policy.observe(_turn(policy.propose(_view(_lineage(index))), index))
        original = policy.capture_context(Deadline.after(15))
        with_receipt = factory.create(original, Deadline.after(15))
        assert with_receipt.capture_context(Deadline.after(15)) == original
        contexts.append(json.loads(original))
    a, b = gateway.records()
    assert a.completion == b.completion
    assert a.request.wire == b.request.wire and a.request.context_digest == b.request.context_digest
    assert a.request.lineage != b.request.lineage and a.operation != b.operation
    assert contexts[0]["turns"][0]["receipt"] != contexts[1]["turns"][0]["receipt"]

    contexts[0]["turns"][0]["receipt"] = contexts[1]["turns"][0]["receipt"]
    spliced = json.dumps(contexts[0], sort_keys=True, separators=(",", ":")).encode("utf-8")
    with pytest.raises(ArtifactIntegrityError):
        factory.create(spliced, Deadline.after(15))
    assert len(transport.requests) == 2
    assert gateway.records() == (a, b)


def test_concurrent_duplicate_operation_never_dispatches_twice(tmp_path):
    started = Event()
    release = Event()

    class HoldAfterAdmission(MockToolTransport):
        def send(self, wire, client_request_id, deadline, cancelled):
            started.set()
            if not release.wait(timeout=10):
                raise TimeoutError("test did not release the in-flight transport")
            return super().send(wire, client_request_id, deadline, cancelled)

    transport = HoldAfterAdmission((_reply(),))
    gateway, factory = _factory(tmp_path / "usage.sqlite", transport)
    lineage = _lineage(1)
    first = factory.create(None, Deadline.after(15))
    duplicate = factory.create(None, Deadline.after(15))

    with ThreadPoolExecutor(max_workers=1) as workers:
        in_flight = workers.submit(first.propose, _view(lineage))
        try:
            assert started.wait(timeout=10)
            (reservation,) = gateway.records()
            assert (reservation.status, reservation.token_exposure) == ("admitted", 17)
            with pytest.raises(UncertainProviderResult):
                duplicate.propose(_view(lineage))
        finally:
            release.set()
        action = in_flight.result(timeout=10)

    assert duplicate.propose(_view(lineage)) == action
    (completed,) = gateway.records()
    assert (completed.status, completed.token_exposure) == ("complete", 4)
    assert completed.client_request_id == reservation.client_request_id
    assert len(transport.requests) == 1


def test_cancellation_between_admission_and_send_releases_only_reserved_tokens(tmp_path):
    checks = 0

    def cancelled():
        nonlocal checks
        checks += 1
        return checks == 2

    transport = MockToolTransport((_reply(),))
    gateway, factory = _factory(tmp_path / "usage.sqlite", transport, cancelled=cancelled)
    lineage = _lineage(1)
    policy = factory.create(None, Deadline.after(15))
    with pytest.raises(JobCancelled, match="cancelled"):
        policy.propose(_view(lineage))
    assert not transport.requests
    (stopped,) = gateway.records()
    assert (stopped.status, stopped.token_exposure) == ("not_dispatched", 0)

    assert policy.propose(_view(lineage)).schema_ref == _ACTION
    before, complete = gateway.records()
    assert before == stopped
    assert complete.operation == stopped.operation
    assert complete.client_request_id != stopped.client_request_id
    assert (complete.status, complete.token_exposure) == ("complete", 4)
    assert len(transport.requests) == 1


def test_rejected_tool_cannot_discard_an_observed_provider_overage(tmp_path):
    transport = MockToolTransport(
        (
            _reply(
                tool="unregistered",
                usage={"prompt_tokens": 30, "completion_tokens": 1, "total_tokens": 31},
            ),
            _reply(),
        )
    )
    gateway, factory = _factory(tmp_path / "usage.sqlite", transport)
    first = factory.create(None, Deadline.after(15))
    with pytest.raises((UncertainProviderResult, BudgetExceeded)):
        first.propose(_view(_lineage(1)))

    (receipt,) = gateway.records()
    assert receipt.completion is None
    assert receipt.token_exposure == 31
    second = factory.create(None, Deadline.after(15))
    with pytest.raises(BudgetExceeded):
        second.propose(_view(_lineage(2)))
    assert len(transport.requests) == 1


def test_ledger_rejects_usage_status_even_with_consistent_sqlite_index(tmp_path):
    ledger = tmp_path / "usage.sqlite"
    gateway, factory = _factory(ledger, MockToolTransport((_reply(),)))
    factory.create(None, Deadline.after(15)).propose(_view(_lineage(1)))
    (expected,) = gateway.records()
    assert expected.status == "complete" and expected.token_exposure == 4

    body = json.loads(encode_record(expected))
    body["status"] = "over_budget"
    forged = json.dumps(body, sort_keys=True, separators=(",", ":")).encode("utf-8")
    with closing(sqlite3.connect(ledger)) as db, db:
        db.execute(
            "UPDATE provider_requests SET record=?, status=?, exposure=? WHERE client_id=?",
            (forged, "over_budget", expected.token_reservation, expected.client_request_id),
        )
    with pytest.raises(ArtifactIntegrityError):
        gateway.records()
