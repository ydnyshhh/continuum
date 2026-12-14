"""Run the registered development tasks through the audited offline tool runtime."""

import json
from pathlib import Path
from shutil import copytree

import pytest
from pydantic import ValidationError

from continuum.execution import (
    ArtifactIntegrityError,
    CapabilityError,
    ConfigError,
    Deadline,
    Experiment,
    Intervention,
    InvalidBoundaryError,
    JobCancelled,
    LocalStore,
)
from continuum.inference import ProviderLimits
from continuum.integrations.structured_provider import (
    MockToolTransport,
    StructuredProviderFactory,
    StructuredProviderGateway,
    TransportReply,
)
from continuum.research.canary_tasks import load_canary_task
from continuum.v2 import Invalid, InvalidReason, Scored

_CALCULATOR = "development-calculator"
_RECORDS = "development-record-lookup"
_TABULAR = Path(__file__).parent / "fixtures" / "swg_visible" / "tabular"
_MODEL = "offline-development-canary"
_INVENTORY = "data/inventory.csv"
_RESTOCKS = "data/restocks.csv"
_ALIASES = "data/warehouse_aliases.json"


def _action(task, name, arguments):
    tool = next(tool for tool in task.tools.snapshot() if tool.name == name)
    return tool.decode(json.dumps(arguments, ensure_ascii=False))


def _reply(identifier, name, arguments):
    return TransportReply(
        payload=json.dumps(
            {
                "id": f"canary-response-{identifier}",
                "model": _MODEL,
                "choices": [
                    {
                        "index": 0,
                        "finish_reason": "tool_calls",
                        "message": {
                            "role": "assistant",
                            "tool_calls": [
                                {
                                    "id": f"canary-call-{identifier}",
                                    "type": "function",
                                    "function": {"name": name, "arguments": json.dumps(arguments)},
                                }
                            ],
                        },
                    }
                ],
                "usage": {"prompt_tokens": 15, "completion_tokens": 4, "total_tokens": 19},
            }
        ).encode("utf-8"),
        provider_request_id=f"fixture-{identifier}",
    )


def test_registered_roots_require_exact_task_and_swg_manifest(tmp_path):
    with pytest.raises(ConfigError, match="unknown Prime development canary task"):
        load_canary_task("exploratory-workspace")
    with pytest.raises(ConfigError, match="requires the verified SWG tabular directory"):
        load_canary_task(_RECORDS)
    with pytest.raises(ArtifactIntegrityError, match="manifest digest mismatch"):
        load_canary_task(_RECORDS, swg_directory=_TABULAR.parent / "retrieval")

    archived = tmp_path / "archive"
    copytree(_TABULAR, archived)
    loaded = load_canary_task(_RECORDS, swg_directory=archived)
    assert (
        loaded.domain.identity == load_canary_task(_RECORDS, swg_directory=_TABULAR).domain.identity
    )
    source = archived / "visible" / _RESTOCKS
    source.write_bytes(source.read_bytes().replace(b"15", b"16"))
    with pytest.raises(ArtifactIntegrityError, match="visible input digest or size mismatch"):
        load_canary_task(_RECORDS, swg_directory=archived)


def test_calculator_accepts_only_typed_bounded_actions_and_authenticates_state():
    task = load_canary_task(_CALCULATOR)
    deadline = Deadline.after(5)
    assert {tool.name for tool in task.tools.snapshot()} == {"lookup", "calculate", "submit"}
    lookup = next(tool for tool in task.tools.snapshot() if tool.name == "lookup")
    assert json.loads(lookup.declaration)["function"]["parameters"]["required"] == ["register"]
    assert _action(task, "lookup", {"register": "a"}).json_text == '{"register":"a"}'
    for name, arguments in (
        ("lookup", {}),
        ("lookup", {"register_name": "a"}),
        ("lookup", {"register": "z"}),
        ("calculate", {"operator": "multiply", "left": 17, "right": 8}),
        ("calculate", {"operator": "add", "left": 1_000_001, "right": 8}),
        ("submit", {"value": True}),
    ):
        with pytest.raises(ValidationError):
            _action(task, name, arguments)

    (factory,) = task.domain.participants
    part = factory.prepare(None, deadline)
    try:
        with pytest.raises(CapabilityError, match="stopped barrier"):
            part.capture(deadline)
        part.quiesce(deadline)
        state = part.capture(deadline)
        part.resume()
        status, result = task.domain.apply(
            {factory.slot.component_id: part},
            _action(task, "calculate", {"operator": "subtract", "left": 25, "right": 3}),
            deadline,
        )
        assert status == "ok"
        assert json.loads(result.json_text) == {"value": 22}
        part.quiesce(deadline)
        assert part.capture(deadline) == state
        part.resume()
    finally:
        part.close()
    components = {factory.slot.component_id: state}
    assert task.evaluator.score(components) == Scored(scalar=0, success=False)
    wrong_root = state.replace(b"[17,8,3]", b"[18,8,3]")
    assert wrong_root != state
    with pytest.raises(ArtifactIntegrityError, match="changes the registered public inputs"):
        factory.prepare(wrong_root, deadline)
    assert task.evaluator.score({factory.slot.component_id: wrong_root}) == Invalid(
        reason=InvalidReason.INVALID_ARTIFACT
    )


def test_first_alternative_uses_public_typed_order_and_rejects_invalid_originals():
    deadline = Deadline.after(5)
    calculator = load_canary_task(_CALCULATOR)
    assert calculator.first_alternative(
        _action(calculator, "lookup", {"register": "a"}), deadline
    ) == _action(calculator, "lookup", {"register": "b"})
    assert calculator.first_alternative(
        _action(calculator, "submit", {"value": 22}), deadline
    ) == _action(calculator, "lookup", {"register": "a"})
    tabular = load_canary_task(_RECORDS, swg_directory=_TABULAR)
    inventory = _action(tabular, "read_visible_asset", {"path": _INVENTORY})
    restocks = _action(tabular, "read_visible_asset", {"path": _RESTOCKS})
    aliases = _action(tabular, "read_visible_asset", {"path": _ALIASES})
    assert tabular.first_alternative(inventory, deadline) == restocks
    assert tabular.first_alternative(restocks, deadline) == inventory
    assert tabular.first_alternative(aliases, deadline) == inventory
    submitted = _action(
        tabular,
        "submit_restock_summary",
        {"rows": [{"warehouse": "east", "sku_count": 1, "total_units": 1}]},
    )
    assert tabular.first_alternative(submitted, deadline) == inventory
    assert calculator.first_alternative(None, deadline) is None
    assert tabular.first_alternative(None, deadline) is None
    outside = _action(tabular, "read_visible_asset", {"path": "private/expected.json"})
    with pytest.raises(CapabilityError, match="outside the pinned visible set"):
        tabular.first_alternative(outside, deadline)
    with pytest.raises(JobCancelled, match="deadline expired"):
        calculator.first_alternative(_action(calculator, "lookup", {"register": "a"}), Deadline(0))


@pytest.mark.parametrize("root", (_CALCULATOR, _RECORDS))
def test_registered_tools_restore_both_arms_and_match_frozen_scores(tmp_path, monkeypatch, root):
    monkeypatch.setattr("continuum.execution.protocols.monotonic", lambda: 0.0)
    task = load_canary_task(root, swg_directory=_TABULAR)
    if root == _CALCULATOR:
        first = ("lookup", {"register": "c"})
        second = ("calculate", {"operator": "add", "left": 17, "right": 8})
        pending = ("lookup", {"register": "a"})
        alternative = ("lookup", {"register": "b"})
        wrong = ("submit", {"value": 25})
        correct = ("submit", {"value": 22})
    else:
        first = ("read_visible_asset", {"path": _INVENTORY})
        second = ("read_visible_asset", {"path": _ALIASES})
        pending = first
        alternative = ("read_visible_asset", {"path": _RESTOCKS})
        rows = [
            {"warehouse": "east", "sku_count": 2, "total_units": 48},
            {"warehouse": "north", "sku_count": 1, "total_units": 13},
            {"warehouse": "south", "sku_count": 3, "total_units": 73},
        ]
        wrong = (
            "submit_restock_summary",
            {"rows": [*rows[:2], {"warehouse": "south", "sku_count": 3, "total_units": 58}]},
        )
        correct = ("submit_restock_summary", {"rows": rows})
    replies = (
        ("first", first),
        ("second", second),
        ("pending", pending),
        ("source-submit", wrong),
        ("original-submit", wrong),
        ("alternative-submit", correct),
    )
    transport = MockToolTransport(_reply(identifier, *action) for identifier, action in replies)
    gateway = StructuredProviderGateway(
        tmp_path / "provider.sqlite3",
        transport,
        ProviderLimits(max_calls=6, max_token_exposure=48_000, prompt_reserve_per_request=6000),
    )
    policy = StructuredProviderFactory(
        gateway, task.tools, model=_MODEL, instruction=task.instruction, max_completion_tokens=2000
    )
    experiment = Experiment(LocalStore(tmp_path / "execution"), task.domain, policy, task.evaluator)
    with experiment.record(4) as source:
        observed = tuple(source.step(source.propose()) for _ in range(2))
        if root == _CALCULATOR:
            assert tuple(json.loads(turn.payload.json_text)["value"] for turn in observed) == (
                3,
                25,
            )
        proposal = source.propose()
        selected = task.first_alternative(proposal.payload, Deadline.after(5))
        assert selected == _action(task, *alternative)
        cut = source.capture(proposal)
        source_result = source.rollout()
    assert len(transport.requests) == 4

    with experiment.fork(cut, Intervention(kind="original")) as original:
        assert len(transport.requests) == 4
        original.step(original.propose())
        assert len(transport.requests) == 4
        original_submission = original.step(original.propose())
        original_result = original.rollout()
    with experiment.fork(cut, Intervention(kind="alternative", payload=selected)) as replaced:
        assert len(transport.requests) == 5
        replaced.step(replaced.propose())
        assert len(transport.requests) == 5
        replacement_submission = replaced.step(replaced.propose())
        with pytest.raises(InvalidBoundaryError, match="terminal state"):
            replaced.propose()
        replacement_result = replaced.rollout()

    assert source_result.evaluation.result == Scored(scalar=0, success=False)
    assert original_result.evaluation.result == Scored(scalar=0, success=False)
    assert replacement_result.evaluation.result == Scored(scalar=1, success=True)
    assert original_submission.payload == replacement_submission.payload
    expected_receipt = (
        {"accepted": True} if root == _CALCULATOR else {"document": "outputs/restock_summary.json"}
    )
    assert json.loads(replacement_submission.payload.json_text) == expected_receipt
    assert original_result.restore_receipt is not None
    assert original_result.restore_receipt == replacement_result.restore_receipt
    assert len(transport.requests) == len(gateway.records()) == 6
    assert len({identifier for identifier, _ in transport.requests}) == 6
    original_wire, replacement_wire = (wire for _, wire in transport.requests[-2:])
    original_history = json.loads(original_wire)["messages"]
    replacement_history = json.loads(replacement_wire)["messages"]
    assert original_history[:-1] == replacement_history[:-1]
    assert original_history[-1] != replacement_history[-1]
    assert b"canary-call-second" in original_wire
    assert b"canary-call-pending" not in original_wire
    assert b"canary-call-pending" not in replacement_wire
