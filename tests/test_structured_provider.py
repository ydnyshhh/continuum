"""Fault and context controls for the offline registered-tool provider."""

import json
from collections.abc import Iterable
from pathlib import Path
from threading import Event
from uuid import uuid4

import pytest

from continuum.core.errors import BudgetExceeded, ConfigError
from continuum.execution import (
    ArtifactIntegrityError,
    CapabilityError,
    Deadline,
    JobCancelled,
    Lineage,
    PolicyView,
    VisibleTurn,
)
from continuum.inference import (
    ProviderGateway,
    ProviderLimits,
    ProviderUnavailable,
    UncertainProviderResult,
)
from continuum.integrations.structured_provider import (
    MockToolTransport,
    StructuredProviderFactory,
    StructuredProviderGateway,
    ToolRegistry,
    TransportReply,
)
from continuum.v2 import (
    ActionEnvelope,
    ActionOrigin,
    CodecRegistry,
    DomainPayload,
    ObservationEnvelope,
    Payload,
    SchemaRef,
)

_MODEL = "fixture/model-v1"
_INSTRUCTION = "Set the requested number in the offline fixture."
_ACTION = SchemaRef(namespace="example.provider", name="number-choice", version=1)
_OBSERVATION = SchemaRef(namespace="example.provider", name="number-observation", version=1)
_LIMITS = ProviderLimits(
    max_calls=10,
    max_token_exposure=200,
    prompt_reserve_per_request=12,
    max_attempts_per_operation=2,
)


class ChooseNumber(DomainPayload):
    number: int


def _reply(
    call: str,
    *,
    arguments: str = '{"number": 2}',
    name: str = "set_number",
    model: str = _MODEL,
    usage: dict[str, int] | None = None,
) -> TransportReply:
    return TransportReply(
        provider_request_id=f"upstream-{call}",
        payload=json.dumps(
            {
                "id": f"response-{call}",
                "model": model,
                "choices": [
                    {
                        "index": 0,
                        "finish_reason": "tool_calls",
                        "message": {
                            "role": "assistant",
                            "content": "Only public content.",
                            "tool_calls": [
                                {
                                    "id": call,
                                    "type": "function",
                                    "function": {
                                        "name": name,
                                        "arguments": arguments,
                                    },
                                }
                            ],
                        },
                    }
                ],
                "usage": usage,
            }
        ).encode(),
    )


def _lineage() -> Lineage:
    return Lineage(
        experiment_id=f"exp_{uuid4().hex}",
        trajectory_id=f"trj_{uuid4().hex}",
        branch_id=None,
        attempt_id=f"att_{uuid4().hex}",
    )


def _registry() -> ToolRegistry:
    codecs = CodecRegistry()
    tools = ToolRegistry(codecs)
    tools.register("set_number", codecs.register("action", _ACTION, ChooseNumber))
    return tools


def _fixture(path: Path, replies: Iterable[TransportReply | Exception], *, cancelled=None):
    transport = MockToolTransport(replies)
    gateway = StructuredProviderGateway(path, transport, _LIMITS)
    factory = StructuredProviderFactory(
        gateway,
        _registry(),
        model=_MODEL,
        instruction=_INSTRUCTION,
        max_completion_tokens=5,
        cancelled=cancelled,
    )
    return transport, gateway, factory


def _view(lineage: Lineage, *history: VisibleTurn, deadline: Deadline | None = None) -> PolicyView:
    return PolicyView(history, 4 - len(history), lineage, deadline or Deadline.after(5))


def _turn(payload: Payload, origin: ActionOrigin | None = "policy_selected") -> VisibleTurn:
    invocation = f"inv_{uuid4().hex}"
    return VisibleTurn(
        ObservationEnvelope(
            invocation_id=invocation,
            status="ok",
            payload=Payload(
                kind="observation",
                schema_ref=_OBSERVATION,
                json_text='{"applied":true}',
            ),
        ),
        ActionEnvelope(invocation_id=invocation, origin=origin, payload=payload)
        if origin is not None
        else None,
    )


@pytest.mark.parametrize("visibility", ["forced_alternative", None])
def test_checkpoint_restores_only_accepted_pairs_and_never_fabricates_tool_calls(
    tmp_path, visibility
):
    transport, gateway, factory = _fixture(
        tmp_path / "usage.sqlite",
        (_reply("accepted"), _reply("abandoned"), _reply("sibling")),
    )
    parent = _lineage()
    with_receipt = factory.create(None, Deadline.after(5))
    empty = with_receipt.capture_context(Deadline.after(5))
    action = with_receipt.propose(_view(parent))
    assert with_receipt.capture_context(Deadline.after(5)) == empty
    accepted = _turn(action)
    with_receipt.observe(accepted)
    checkpoint = with_receipt.capture_context(Deadline.after(5))
    with_receipt.propose(_view(parent, accepted))
    assert with_receipt.capture_context(Deadline.after(5)) == checkpoint
    assert b"accepted" in checkpoint and b"abandoned" not in checkpoint

    fork = factory.create(checkpoint, Deadline.after(5))
    assert len(transport.requests) == 2
    forced = _turn(action, visibility)
    fork.observe(forced)
    sibling = parent.model_copy(update={"attempt_id": f"att_{uuid4().hex}"})
    assert fork.propose(_view(sibling, accepted, forced)) == action
    _, sent = transport.requests[-1]
    first, assistant, tool, intervention = json.loads(sent)["messages"]
    assert first == {"role": "user", "content": _INSTRUCTION}
    assert assistant["tool_calls"][0]["function"]["arguments"] == '{"number": 2}'
    assert assistant["tool_calls"][0]["id"] == tool["tool_call_id"] == "accepted"
    assert intervention["role"] == "user"
    assert ("controller_intervention" in intervention["content"]) is (visibility is not None)
    assert ("arguments" in intervention["content"]) is (visibility is not None)
    assert "abandoned" not in sent.decode()
    assert sibling.attempt_id not in sent.decode()
    assert [item.request.lineage for item in gateway.records()] == [parent, parent, sibling]


def test_restore_requires_exact_ledger_and_settings(tmp_path):
    _, _, source = _fixture(tmp_path / "usage.sqlite", (_reply("accepted"),))
    policy = source.create(None, Deadline.after(5))
    policy.observe(_turn(policy.propose(_view(_lineage()))))
    context = policy.capture_context(Deadline.after(5))

    empty, gateway, missing = _fixture(tmp_path / "another.sqlite", ())
    with pytest.raises(ArtifactIntegrityError, match="lacks its settled usage receipt"):
        missing.create(context, Deadline.after(5))
    changed = StructuredProviderFactory(
        gateway,
        _registry(),
        model="fixture/model-v2",
        instruction=_INSTRUCTION,
        max_completion_tokens=5,
    )
    with pytest.raises(CapabilityError, match="incompatible adapter or model"):
        changed.create(context, Deadline.after(5))
    assert not empty.requests


@pytest.mark.parametrize(
    "reply",
    [
        _reply("bad", name="not_registered"),
        _reply("bad", model="fixture/model-other"),
        _reply("bad", arguments='{"number":1,"number":2}'),
        _reply("bad", arguments='{"number":"2"}'),
    ],
)
def test_invalid_provider_response_retains_amount_and_never_redispatches(tmp_path, reply):
    transport, gateway, factory = _fixture(tmp_path / "usage.sqlite", (reply,))
    policy = factory.create(None, Deadline.after(5))
    lineage = _lineage()
    for _ in range(2):
        with pytest.raises(UncertainProviderResult):
            policy.propose(_view(lineage))
    (receipt,) = gateway.records()
    assert receipt.status == "unknown" and receipt.token_exposure == 17
    assert receipt.provider_request_id == reply.provider_request_id
    assert len(transport.requests) == 1


def test_ambiguous_dispatch_retains_unknown_and_verified_non_dispatch_can_retry(tmp_path):
    transport, gateway, factory = _fixture(
        tmp_path / "usage.sqlite",
        (
            ProviderUnavailable("proven no dispatch"),
            _reply("known", usage={"prompt_tokens": 2}),
            UncertainProviderResult("uncertain", provider_request_id="uncertain-1"),
        ),
    )
    policy = factory.create(None, Deadline.after(5))
    lineage = _lineage()
    with pytest.raises(ProviderUnavailable):
        policy.propose(_view(lineage))
    action = policy.propose(_view(lineage))
    assert policy.propose(_view(lineage)) == action
    assert len(transport.requests) == 2
    first = _turn(action)
    policy.observe(first)
    with pytest.raises(UncertainProviderResult):
        policy.propose(_view(lineage, first))
    before, missing, uncertain = gateway.records()
    assert [(r.status, r.token_exposure) for r in (before, missing, uncertain)] == [
        ("not_dispatched", 0),
        ("missing", 17),
        ("unknown", 17),
    ]
    assert (
        missing.operation == before.operation
        and missing.client_request_id != before.client_request_id
    )
    assert uncertain.provider_request_id == "uncertain-1"


def test_decode_failure_cannot_claim_non_dispatch(tmp_path):
    _, receipts, factory = _fixture(tmp_path / "source.sqlite", (_reply("source"),))
    factory.create(None, Deadline.after(5)).propose(_view(_lineage()))
    request = receipts.records()[0].request
    transport = MockToolTransport((_reply("already-delivered"),))
    gateway = StructuredProviderGateway(tmp_path / "usage.sqlite", transport, _LIMITS)

    def decode(_data):
        raise ProviderUnavailable("decoder cannot prove non-dispatch")

    with pytest.raises(UncertainProviderResult):
        gateway.infer(request, Deadline.after(5), decode)
    (receipt,) = gateway.records()
    assert receipt.status == "unknown" and receipt.token_exposure == 17
    assert receipt.provider_request_id == "upstream-already-delivered"


def test_cancellation_and_deadline_never_admit_before_dispatch(tmp_path):
    cancel = Event()
    cancel.set()
    transport, gateway, factory = _fixture(tmp_path / "usage.sqlite", (), cancelled=cancel.is_set)
    policy = factory.create(None, Deadline.after(5))
    lineage = _lineage()
    with pytest.raises(JobCancelled, match="cancelled"):
        policy.propose(_view(lineage))
    cancel.clear()
    with pytest.raises(JobCancelled, match="deadline"):
        policy.propose(_view(lineage, deadline=Deadline(0)))
    assert not transport.requests and not gateway.records()


@pytest.mark.parametrize("mode", ["deadline", "cancel-known", "cancel-unknown"])
def test_inflight_deadline_or_cancel_settles_known_or_unknown_usage(tmp_path, monkeypatch, mode):
    now = [0.0]
    cancel = Event()
    monkeypatch.setattr("continuum.execution.protocols.monotonic", lambda: now[0])

    class SlowMock(MockToolTransport):
        def send(self, wire, request_id, deadline, cancelled):
            if mode == "deadline":
                now[0] = 3.0
            else:
                cancel.set()
            return super().send(wire, request_id, deadline, cancelled)

    result = (
        JobCancelled("cancelled after possible dispatch")
        if mode == "cancel-unknown"
        else _reply(
            "late",
            usage={"prompt_tokens": 3, "completion_tokens": 1, "total_tokens": 4},
        )
    )
    transport = SlowMock((result,))
    gateway = StructuredProviderGateway(tmp_path / "usage.sqlite", transport, _LIMITS)
    factory = StructuredProviderFactory(
        gateway,
        _registry(),
        model=_MODEL,
        instruction=_INSTRUCTION,
        max_completion_tokens=5,
        cancelled=cancel.is_set,
    )
    policy = factory.create(None, Deadline(2.0))
    original = policy.capture_context(Deadline(2.0))
    with pytest.raises(JobCancelled):
        policy.propose(_view(_lineage(), deadline=Deadline(2.0)))
    assert policy.capture_context(Deadline(5.0)) == original
    (receipt,) = gateway.records()
    assert (receipt.status, receipt.token_exposure) == (
        ("unknown", 17) if mode == "cancel-unknown" else ("complete", 4)
    )
    assert len(transport.requests) == 1


def test_budget_overage_fences_later_attempts_and_legacy_profile_is_distinct(tmp_path):
    from continuum.inference import MockChatTransport

    file = tmp_path / "usage.sqlite"
    transport, gateway, factory = _fixture(file, (_reply("over", usage={"prompt_tokens": 30}),))
    for _ in range(2):
        policy = factory.create(None, Deadline.after(5))
        with pytest.raises(BudgetExceeded):
            policy.propose(_view(_lineage()))
    (receipt,) = gateway.records()
    assert receipt.status == "over_budget" and receipt.token_exposure == 30
    assert len(transport.requests) == 1
    with pytest.raises(ConfigError, match="ledger limits or transport identity"):
        ProviderGateway(file, MockChatTransport(()), _LIMITS)


def test_call_id_cannot_be_reused_after_acceptance(tmp_path):
    _, gateway, factory = _fixture(tmp_path / "usage.sqlite", (_reply("duplicate"),) * 2)
    policy = factory.create(None, Deadline.after(5))
    lineage = _lineage()
    accepted = _turn(policy.propose(_view(lineage)))
    policy.observe(accepted)
    before = policy.capture_context(Deadline.after(5))
    with pytest.raises(UncertainProviderResult):
        policy.propose(_view(lineage, accepted))
    assert policy.capture_context(Deadline.after(5)) == before
    assert [receipt.status for receipt in gateway.records()] == ["missing", "unknown"]
    factory.create(before, Deadline.after(5))


def test_registered_tool_requires_its_own_registry_and_unique_name_and_schema():
    owner = CodecRegistry()
    codec = owner.register("action", _ACTION, ChooseNumber)
    with pytest.raises(ConfigError, match="not registered"):
        ToolRegistry(CodecRegistry()).register("foreign", codec)
    local = ToolRegistry(owner)
    local.register("registered", codec)
    with pytest.raises(ConfigError, match="duplicate"):
        local.register("registered", codec)
    with pytest.raises(ConfigError, match="distinct"):
        local.register("second", codec)
