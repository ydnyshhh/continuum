"""Public pinned SWG inputs, structured continuation, and native Inspect parity."""

import asyncio
import json
from importlib.util import find_spec
from pathlib import Path
from shutil import copytree

import pytest
from pydantic import ValidationError

from continuum.artifacts import ArtifactStore
from continuum.execution import (
    ArtifactIntegrityError,
    CapabilityError,
    Experiment,
    Intervention,
    LocalStore,
)
from continuum.inference import ProviderLimits
from continuum.integrations.inspect_frozen import FrozenInspectParity, inspect_frozen_exact
from continuum.integrations.structured_provider import (
    MockToolTransport,
    StructuredProviderFactory,
    StructuredProviderGateway,
    ToolRegistry,
    TransportReply,
)
from continuum.integrations.swg_visible import (
    SUBMISSION_COMPONENT,
    ReadVisibleAsset,
    RestockRow,
    SubmitRestockSummary,
    SubmitServiceConfig,
    VisibleTaskDomain,
    VisibleTaskEvaluator,
    load_visible_task,
)
from continuum.v2 import BlobRef, Scored, bytes_identity

_FIXTURE = Path(__file__).parent / "fixtures" / "swg_visible"
_MANIFESTS = {
    "tabular": "sha256:5f1012ddf485d657dfbb8795c4505926307c0814572b3b3de19775b16024c566",
    "retrieval": "sha256:6912bb5a9e8ff2924d7fc5212a8b362cfcdee7f4ff6a6fc58fccf664e9b36be3",
}
_MODEL = "offline-swg-fixture"


def _reply(step, tool, arguments):
    return TransportReply(
        payload=json.dumps(
            {
                "id": f"swg-reply-{step}",
                "model": _MODEL,
                "choices": [
                    {
                        "index": 0,
                        "finish_reason": "tool_calls",
                        "message": {
                            "role": "assistant",
                            "tool_calls": [
                                {
                                    "id": f"swg-call-{step}",
                                    "type": "function",
                                    "function": {
                                        "name": tool,
                                        "arguments": arguments.model_dump_json(),
                                    },
                                }
                            ],
                        },
                    }
                ],
                "usage": {"prompt_tokens": 9, "completion_tokens": 7, "total_tokens": 16},
            }
        ).encode(),
        provider_request_id=f"swg-provider-{step}",
    )


@pytest.fixture(params=("tabular", "retrieval"))
def visible_run(request, tmp_path):
    family = request.param
    task = load_visible_task(_FIXTURE / family, _MANIFESTS[family])
    domain = VisibleTaskDomain(task)
    evaluator = VisibleTaskEvaluator(task, domain)
    tools = ToolRegistry(domain.codecs)
    tools.register("read_visible_asset", domain.read)
    if family == "tabular":
        common, original, alternative = (
            "data/inventory.csv",
            "data/warehouse_aliases.json",
            "data/restocks.csv",
        )
        submit = "submit_restock_summary"
        tools.register(submit, domain.restock)
        # Independently calculated from the frozen public rows and pending restock of 15 units.
        good = SubmitRestockSummary(
            rows=(
                RestockRow(warehouse="east", sku_count=2, total_units=48),
                RestockRow(warehouse="north", sku_count=1, total_units=13),
                RestockRow(warehouse="south", sku_count=3, total_units=73),
            )
        )
        bad = SubmitRestockSummary(
            rows=(*good.rows[:2], RestockRow(warehouse="south", sku_count=3, total_units=58))
        )
    else:
        common, original, alternative = (
            "config/service_config.json",
            "config/service_config.json",
            "specs/runtime_contract.md",
        )
        submit = "submit_service_config"
        tools.register(submit, domain.service)
        # The fixture contract exposes this complete value set to the agent.
        good = SubmitServiceConfig(
            service_name="ledger-sync",
            base_url="https://svc.internal/v2",
            timeout_seconds=45,
            retry_attempts=3,
            region="ap-south-1",
            enable_shadow_mode=True,
            cohort_limit=250,
        )
        bad = good.model_copy(update={"timeout_seconds": 30})

    transport = MockToolTransport(
        (
            _reply(0, "read_visible_asset", ReadVisibleAsset(path=common)),
            _reply(1, "read_visible_asset", ReadVisibleAsset(path=original)),
            _reply(2, submit, bad),
            _reply(3, submit, bad),
            _reply(4, submit, good),
        )
    )
    gateway = StructuredProviderGateway(
        tmp_path / "provider.sqlite3",
        transport,
        ProviderLimits(max_calls=5, max_token_exposure=1000, prompt_reserve_per_request=16),
    )
    provider = StructuredProviderFactory(
        gateway,
        tools,
        model=_MODEL,
        instruction="Use the fixture's public files and submit the requested result.",
    )
    experiment = Experiment(LocalStore(tmp_path / "local"), domain, provider, evaluator)
    with experiment.record(3) as historical:
        historical.step(historical.propose())
        proposal = historical.propose()
        assert domain.codecs.unpack(domain.read, proposal.payload).path == original
        cut = historical.capture(proposal)
        historical_score = historical.rollout().evaluation.result
        assert isinstance(historical_score, Scored)
        assert historical_score.scalar == 0
    with experiment.fork(cut, Intervention(kind="original")) as retained:
        retained_result = retained.rollout()
    forced = domain.codecs.pack(domain.read, ReadVisibleAsset(path=alternative))
    with experiment.fork(cut, Intervention(kind="alternative", payload=forced)) as replacement:
        replacement_result = replacement.rollout()
    return (
        domain,
        evaluator,
        experiment,
        gateway,
        transport,
        retained_result,
        replacement_result,
        common,
        original,
        alternative,
    )


def test_pinned_visible_families_use_restored_provider_context(visible_run):
    (
        _,
        _,
        experiment,
        gateway,
        transport,
        retained,
        replacement,
        common,
        original,
        alternative,
    ) = visible_run
    assert isinstance(retained.evaluation.result, Scored)
    assert isinstance(replacement.evaluation.result, Scored)
    assert (retained.evaluation.result.scalar, replacement.evaluation.result.scalar) == (0, 1)
    assert retained.restore_receipt is not None
    assert replacement.restore_receipt is not None
    assert retained.lineage != replacement.lineage
    assert retained.parent_cut == replacement.parent_cut
    assert len([event for event in experiment.audit() if event.kind == "restore_succeeded"]) == 2
    assert len(transport.requests) == len(gateway.records()) == 5
    assert {receipt.status for receipt in gateway.records()} == {"complete"}
    assert {receipt.monetary_coverage for receipt in gateway.records()} == {"not_observed"}

    requests = [json.loads(data) for _, data in transport.requests]
    assert {request["model"] for request in requests} == {_MODEL}
    assert not any(b"expected_output.json" in data for _, data in transport.requests)
    original_prefix = requests[1]["messages"]
    assert [message["role"] for message in original_prefix] == ["user", "assistant", "tool"]
    assert json.loads(original_prefix[2]["content"])["payload"]["path"] == common
    assert original_prefix[1]["tool_calls"][0]["id"] == original_prefix[2]["tool_call_id"]
    for request, origin, path in (
        (requests[3], "forced_original", original),
        (requests[4], "forced_alternative", alternative),
    ):
        messages = request["messages"]
        assert messages[:-1] == original_prefix
        last = json.loads(messages[-1]["content"])
        assert messages[-1]["role"] == "user"
        assert last["controller_intervention"] == origin
        assert last["action"]["arguments"]["path"] == path
        assert last["observation"]["payload"]["path"] == path


@pytest.mark.skipif(
    find_spec("inspect_ai") is None, reason="install the pinned Inspect optional extra"
)
def test_actual_inspect_scores_agree_on_both_frozen_branches(visible_run, monkeypatch):
    from inspect_ai import model

    def no_model(*args, **kwargs):
        pytest.fail("frozen scorer must never instantiate an Inspect model")

    monkeypatch.setattr(model, "get_model", no_model)
    _, evaluator, experiment, _, _, retained, replacement, *_ = visible_run
    for outcome, expected in ((retained, 0), (replacement, 1)):
        parity = asyncio.run(
            inspect_frozen_exact(
                experiment,
                experiment.store.put(outcome),
                component_id=SUBMISSION_COMPONENT,
                expected=evaluator.expected_output,
            )
        )
        assert parity.sdk_version == "0.3.167"
        assert (parity.inspect_score, parity.continuum_score) == (expected, expected)
        assert parity.model_calls == 0
    with pytest.raises(ArtifactIntegrityError, match="disagree on the frozen outcome"):
        asyncio.run(
            inspect_frozen_exact(
                experiment,
                experiment.store.put(replacement),
                component_id=SUBMISSION_COMPONENT,
                expected=b"independent intentionally incorrect target",
            )
        )
    with pytest.raises(ArtifactIntegrityError, match="absent from the audited frozen state"):
        asyncio.run(
            inspect_frozen_exact(
                experiment,
                experiment.store.put(replacement),
                component_id="unregistered",
                expected=evaluator.expected_output,
            )
        )


@pytest.mark.parametrize(
    "overrides",
    (
        {"inspect_score": 1},
        {"inspect_score": 1.0},
        {"continuum_score": False},
        {"model_calls": False},
    ),
)
def test_frozen_parity_record_requires_equal_integer_scores(overrides):
    ref = BlobRef(digest=bytes_identity(b"fixture"), size=7)
    good = FrozenInspectParity(
        outcome=ref,
        terminal=ref,
        submitted=ref,
        expected_digest=bytes_identity(b"expected"),
        continuum_score=0,
        inspect_score=0,
    )
    with pytest.raises(ValidationError, match="matching scores|require integer values"):
        FrozenInspectParity.model_validate({**good.model_dump(), **overrides})


def test_visible_loader_rejects_tampering_and_never_reads_hidden_inputs(tmp_path, monkeypatch):
    copytree(_FIXTURE / "tabular", tmp_path / "tabular")
    root = tmp_path / "tabular"
    hidden = root / "visible" / "hidden" / "expected_output.json"
    hidden.parent.mkdir()
    hidden.write_text("synthetic sentinel that must never be read", encoding="utf-8")
    read_named = ArtifactStore.read_named
    reads = []

    def trace(store, *path, **kwargs):
        assert "hidden" not in path
        reads.append(path)
        return read_named(store, *path, **kwargs)

    monkeypatch.setattr(ArtifactStore, "read_named", trace)
    task = load_visible_task(root, _MANIFESTS["tabular"])
    domain = VisibleTaskDomain(task)
    assert set(task.files) == {
        "data/inventory.csv",
        "data/restocks.csv",
        "data/warehouse_aliases.json",
    }
    assert reads == [
        ("manifest.json",),
        ("data", "inventory.csv"),
        ("data", "restocks.csv"),
        ("data", "warehouse_aliases.json"),
    ]
    action = domain.codecs.pack(domain.read, ReadVisibleAsset(path="hidden/expected_output.json"))
    with pytest.raises(CapabilityError, match="outside the pinned visible set"):
        domain.validate_action(action)
    visible = root / "visible" / "data" / "inventory.csv"
    visible.write_bytes(visible.read_bytes().replace(b"31\r\n", b"41\r\n", 1))
    with pytest.raises(ArtifactIntegrityError, match="digest or size mismatch"):
        load_visible_task(root, _MANIFESTS["tabular"])
