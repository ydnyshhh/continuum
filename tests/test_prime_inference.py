"""Prime Hosted wire, evidence and restoration controls through the existing provider policy."""

import http.client
import json
from collections import deque
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from pathlib import Path
from threading import Barrier, Event
from time import time_ns
from types import SimpleNamespace
from uuid import uuid4

import pytest
from pydantic import SecretStr

from continuum.campaign import Attempt, Campaign, CampaignJob, CampaignPolicy, Usage, WorkerProfile
from continuum.campaign.monetary import MonetaryModelLimit, MonetaryPolicy
from continuum.campaign.runtime import (
    PRIME_RUNTIME_IMPLEMENTATION,
    PRIME_SOURCE_IMPLEMENTATION,
    PrimeSourcePlan,
    execute_prime_source,
    execute_runtime_attempt,
    prime_tariff,
    reconcile_runtime_provider,
)
from continuum.core.errors import BudgetExceeded, CapabilityError, ConfigError
from continuum.execution import (
    ArtifactIntegrityError,
    BranchSpec,
    Deadline,
    Experiment,
    Intervention,
    Lineage,
    LocalStore,
    Outcome,
    PolicyView,
    VisibleTurn,
)
from continuum.inference import (
    ProviderLimits,
    ProviderUnavailable,
    TokenUsage,
    UncertainProviderResult,
)
from continuum.integrations import prime_inference as prime_module
from continuum.integrations._structured_gateway import MeteredDispatch, account_metered_dispatch
from continuum.integrations._structured_records import (
    ProviderCompletion,
    ProviderReceipt,
    ProviderRequest,
    ToolSelection,
)
from continuum.integrations.prime_inference import (
    PrimeHostedTransport,
    PrimeProtocolEvidence,
    PrimeSampling,
    PrimeTimeouts,
    PrimeTransportError,
    profile_from_catalog,
)
from continuum.integrations.structured_provider import (
    StructuredProviderFactory,
    StructuredProviderGateway,
    ToolRegistry,
)
from continuum.integrations.swg_visible import (
    ReadVisibleAsset,
    SubmitServiceConfig,
    VisibleTaskDomain,
    VisibleTaskEvaluator,
    load_visible_task,
)
from continuum.v2 import (
    ActionEnvelope,
    CodecRegistry,
    DomainPayload,
    ImplementationRef,
    ObservationEnvelope,
    Payload,
    SchemaRef,
    Scored,
    bytes_identity,
    record_identity,
)

_KIMI_K3 = "moonshotai/kimi-k3"
_GLM_54 = "z-ai/glm-5.4"
_DEEPSEEK_1017 = "deepseek/deepseek-v4.1-flash-1017"
_MODELS = (_KIMI_K3, _GLM_54, _DEEPSEEK_1017)
_DEEPSEEK_PARAMETERS = [
    "max_tokens",
    "max_completion_tokens",
    "temperature",
    "top_p",
    "top_k",
    "stop",
    "frequency_penalty",
    "repetition_penalty",
    "tools",
    "tool_choice",
    "parallel_tool_calls",
    "response_format",
    "reasoning",
    "reasoning_effort",
]
_ACTION = SchemaRef(namespace="example.prime", name="set-number", version=1)
_OBSERVATION = SchemaRef(namespace="example.prime", name="number-result", version=1)
_ARGUMENTS = '{ "number" : 9 }'


class SetNumber(DomainPayload):
    number: int


def catalog(model, *, serving="hosted", parameters=None, input_rate=None):
    deepseek = model == _DEEPSEEK_1017
    if input_rate is None:
        input_rate = 0.04368 if deepseek else "1.20"
    if parameters is None:
        parameters = (
            _DEEPSEEK_PARAMETERS
            if deepseek
            else ["max_tokens", "tools", "tool_choice", "reasoning_effort"]
        )
    max_output = 131072 if deepseek else 943718
    reasoning = {"supported_efforts": ["low", "max"], "default_effort": "max"}
    if deepseek:
        reasoning.update(
            supported_efforts=["none", "low", "high", "max"],
            default_enabled=True,
            mandatory=False,
        )
    row = {
        "id": model,
        "serving": serving,
        "context_window": 1048576,
        "max_output_tokens": max_output,
        "specs": {"context_window": 1048576, "max_output_tokens": max_output},
        "supported_parameters": parameters,
        "reasoning": reasoning,
        "pricing": {
            "input_usd_per_mtok": input_rate,
            "output_usd_per_mtok": 0.70 if deepseek else 4,
            "cache_read_usd_per_mtok": 0.0024 if deepseek else "0.22",
            "cache_write_usd_per_mtok": input_rate,
        },
    }
    if deepseek:
        row["supported_sampling_parameters"] = parameters
    return json.dumps({"data": [row]}).encode("utf-8")


def profile(model, *, tool_choice=None, **kwargs):
    return profile_from_catalog(
        catalog(model),
        model,
        observed_at_utc="2026-12-14T12:00:00Z",
        billing_alias="personal",
        source="offline-fixture",
        protocol=PrimeProtocolEvidence(
            digest=bytes_identity(b"synthetic protocol fixture"),
            source="offline-fixture",
            context_mode="public-tool-pairs" if model == _KIMI_K3 else "required-reasoning-content",
            tool_choice=tool_choice or ("auto" if model == _DEEPSEEK_1017 else "required"),
            max_tokens_includes_all_billed_output=True,
            utf8_upper_bound_verified=True,
            prompt_overhead_tokens=64,
            additional_microusd_per_request=0,
            response_cost_unit="USD",
        ),
        **kwargs,
    )


def reply(model, call_id="first", **replacements):
    value = {
        "id": "response-" + call_id,
        "model": model,
        "choices": [
            {
                "index": 0,
                "finish_reason": "tool_calls",
                "message": {
                    "role": "assistant",
                    "content": "Visible text",
                    "tool_calls": [
                        {
                            "id": call_id,
                            "type": "function",
                            "function": {"name": "set_number", "arguments": _ARGUMENTS},
                        }
                    ],
                },
            }
        ],
        "usage": {
            "prompt_tokens": 35,
            "prompt_tokens_details": {"cached_tokens": 10, "cache_write_tokens": 5},
            "completion_tokens": 5,
            "completion_tokens_details": {"reasoning_tokens": 2},
            "total_tokens": 40,
            "cost": "0.00005",
        },
    }
    if model == _GLM_54:
        value["choices"][0]["message"]["reasoning_content"] = "provider-returned fixture\nπ"
    if model == _DEEPSEEK_1017:
        message = value["choices"][0]["message"]
        message["content"] = None
        message["reasoning_content"] = f"protected synthetic context {call_id}\nπ"
        message["tool_calls"][0]["index"] = 0
        value["usage"]["cost"] = "0.000004"
    value.update(replacements)
    return value


class _Response:
    def __init__(self, data, *, status=200, length=None, block=None, media_type="application/json"):
        self.status = status
        self._data = data if isinstance(data, bytes) else json.dumps(data).encode("utf-8")
        self._len = len(self._data) if length is None else length
        self._block = block
        self._media_type = media_type

    def getheader(self, name, default=None):
        return {
            "content-type": self._media_type,
            "content-length": str(self._len),
            "x-request-id": "prime-request",
        }.get(name, default)

    def read1(self, count):
        if self._block is not None:
            self._block.wait(5)
        read, self._data = self._data[:count], self._data[count:]
        return read

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False


class _HTTP:
    def __init__(self, responses, *, connect_error=False, on_connect=None):
        self._queue = deque(responses)
        self.requests = []
        self.connected = Event()
        self.connect_error = connect_error
        self.on_connect = on_connect

    def open(self, timeout):
        boundary = self

        class Connection(http.client.HTTPConnection):
            def connect(self):
                boundary.connected.set()
                if boundary.connect_error:
                    raise OSError("synthetic connect failure")
                if boundary.on_connect is not None:
                    boundary.on_connect()

            def request(self, method, url, body=None, headers=None, *, encode_chunked=False):
                boundary.requests.append((method, url, body, dict(headers or {})))

            def getresponse(self):
                return boundary._queue.popleft()

        return Connection("disabled.invalid", timeout=timeout)


def _policy(path, model, responses):
    http = _HTTP(responses)
    transport = _fixture_transport(model, http)
    gateway, factory = _factory(path, model, transport)
    return http, gateway, factory


def _fixture_transport(model, http, *, canary=False):
    return PrimeHostedTransport(
        profile(model, tool_choice="auto" if canary else None),
        sampling=PrimeSampling(reasoning_effort="low")
        if canary or model == _DEEPSEEK_1017
        else None,
        connection_factory=http.open,
    )


def _factory(path, model, transport):
    gateway = StructuredProviderGateway(
        path / "provider.sqlite3",
        transport,
        ProviderLimits(max_calls=8, prompt_reserve_per_request=6000, max_token_exposure=60000),
    )
    codecs = CodecRegistry()
    tools = ToolRegistry(codecs)
    tools.register("set_number", codecs.register("action", _ACTION, SetNumber))
    factory = StructuredProviderFactory(
        gateway,
        tools,
        model=model,
        instruction="Set the requested number in this fixture.",
        max_completion_tokens=16,
        dialect=transport.dialect,
    )
    return gateway, factory


def _lineage():
    return Lineage(
        experiment_id="exp_" + uuid4().hex,
        trajectory_id="trj_" + uuid4().hex,
        branch_id=None,
        attempt_id="att_" + uuid4().hex,
    )


def _view(lineage, *prior):
    return PolicyView(prior, 4 - len(prior), lineage, Deadline.after(5))


def _turn(action, *, origin="policy_selected", status="ok"):
    identifier = "inv_" + uuid4().hex
    return VisibleTurn(
        ObservationEnvelope(
            invocation_id=identifier,
            status=status,
            payload=Payload(kind="observation", schema_ref=_OBSERVATION, json_text='{"value":9}'),
        ),
        ActionEnvelope(invocation_id=identifier, origin=origin, payload=action),
    )


def test_profile_negotiates_exact_hosted_catalog_and_fails_closed():
    model = _MODELS[1]
    options = {"observed_at_utc": "2026-12-14T12:00:00Z", "billing_alias": "personal"}
    observed = profile_from_catalog(catalog(model), model, **options)
    assert observed.max_output_tokens == 943718
    assert observed.tariff.input_microusd_per_million == 1_200_000
    assert observed.tariff.cache_read_microusd_per_million == 220_000
    with pytest.raises(CapabilityError, match="context, prompt bound and billed output"):
        PrimeHostedTransport(observed)
    with pytest.raises(CapabilityError, match="not offered through Prime Hosted"):
        profile_from_catalog(catalog(_MODELS[0], serving="gateway"), _MODELS[0], **options)
    with pytest.raises(CapabilityError, match="exact model allowlist"):
        profile_from_catalog(catalog(model), "z-ai/glm-5.3", **options)
    with pytest.raises(ConfigError, match="catalog entry"):
        profile_from_catalog(catalog(model, parameters=["max_tokens"]), model, **options)
    drifted = profile_from_catalog(catalog(model, input_rate="1.21"), model, **options)
    with pytest.raises(CapabilityError, match="changed"):
        observed.require_current(drifted)
    same_facts = profile_from_catalog(
        catalog(model), model, **(options | {"observed_at_utc": "2026-12-14T17:30:01+05:30"})
    )
    observed.require_current(same_facts)
    assert same_facts.observed_at_utc == "2026-12-14T12:00:01Z"
    with pytest.raises(CapabilityError, match="predates"):
        same_facts.require_current(observed)
    with pytest.raises(CapabilityError, match="sampling settings"):
        PrimeHostedTransport(
            profile(model),
            sampling=PrimeSampling(temperature=1.0),
            connection_factory=_HTTP(()).open,
        )


def test_deepseek_profile_binds_the_exact_catalog_snapshot_without_live_authority():
    model = _DEEPSEEK_1017
    options = {"observed_at_utc": "2026-12-14T16:25:08Z", "billing_alias": "personal"}
    observed = profile_from_catalog(catalog(model), model, **options)
    assert observed.model == model and observed.serving == "hosted"
    assert observed.context_window == 1_048_576 and observed.max_output_tokens == 131_072
    assert observed.model_revision is None
    assert observed.reasoning_efforts == ("high", "low", "max", "none")
    assert observed.default_reasoning_effort == "max"
    assert observed.reasoning_default_enabled and observed.reasoning_mandatory is False
    assert observed.tariff.input_microusd_per_million == 43_680
    assert observed.tariff.output_microusd_per_million == 700_000
    assert observed.tariff.cache_read_microusd_per_million == 2_400
    assert observed.tariff.cache_write_microusd_per_million == 43_680
    with pytest.raises(CapabilityError, match="context, prompt bound and billed output"):
        PrimeHostedTransport(observed)
    for alternate in ("deepseek/deepseek-v4.1-flash", "deepseek/deepseek-v4.1-flash-1214"):
        with pytest.raises(CapabilityError, match="exact model allowlist"):
            profile_from_catalog(catalog(alternate), alternate, **options)
    with pytest.raises(CapabilityError, match="not offered through Prime Hosted"):
        profile_from_catalog(catalog(model, serving="gateway"), model, **options)


@pytest.mark.parametrize("fault", ["public", "required", "unset", "off", "temperature", "top_p"])
def test_deepseek_rejects_a_wire_that_cannot_preserve_its_thinking_history(fault):
    model = _DEEPSEEK_1017
    if fault in ("public", "required"):
        offline = profile(model)
        update = (
            {"context_mode": "public-tool-pairs"}
            if fault == "public"
            else {"tool_choice": "required"}
        )
        with pytest.raises(ConfigError, match="catalog entry"):
            profile_from_catalog(
                catalog(model),
                model,
                observed_at_utc=offline.observed_at_utc,
                billing_alias=offline.billing_alias,
                source="offline-fixture",
                protocol=offline.require_protocol().model_copy(update=update),
            )
        return
    sampling = {
        "unset": PrimeSampling(),
        "off": PrimeSampling(reasoning_effort="none"),
        "temperature": PrimeSampling(reasoning_effort="low", temperature=0.5),
        "top_p": PrimeSampling(reasoning_effort="low", top_p=0.975),
    }[fault]
    http = _HTTP(())
    with pytest.raises(CapabilityError, match="explicit thinking effort"):
        PrimeHostedTransport(profile(model), sampling=sampling, connection_factory=http.open)
    assert http.requests == []


@pytest.mark.parametrize("fault", ["duplicate", "limit", "rate", "parameters", "tier"])
def test_catalog_does_not_guess_ambiguous_model_facts(fault):
    model = _MODELS[1]
    data = json.loads(catalog(model))
    row = data["data"][0]
    if fault == "duplicate":
        data["data"].append(row)
    elif fault == "limit":
        row["specs"]["context_window"] -= 1
    elif fault == "rate":
        row["pricing"]["input_usd_per_mtok"] = "0.1234567"
    elif fault == "parameters":
        row["supported_sampling_parameters"] = ["max_tokens"]
    elif fault == "tier":
        row["tier"] = "alternate"
    with pytest.raises((CapabilityError, ConfigError)):
        profile_from_catalog(
            json.dumps(data).encode(),
            model,
            observed_at_utc="2026-12-14T12:00:00Z",
            billing_alias="personal",
        )


@pytest.mark.parametrize("model", _MODELS)
def test_restore_preserves_accepted_pairs_and_new_siblings_dispatch_identical_wires(
    tmp_path, model
):
    http, gateway, factory = _policy(
        tmp_path,
        model,
        [_Response(reply(model, identifier)) for identifier in ("accepted", "pending", "a", "b")],
    )
    lineage = _lineage()
    source = factory.create(None, Deadline.after(5))
    chosen = source.propose(_view(lineage))
    # An actual typed observation can reject a valid provider-selected action.
    accepted = _turn(chosen, status="rejected")
    source.observe(accepted)
    captured = source.capture_context(Deadline.after(5))
    source.propose(_view(lineage, accepted))
    assert source.capture_context(Deadline.after(5)) == captured
    assert b"accepted" in captured and b"pending" not in captured
    if model != _KIMI_K3:
        changed = json.loads(captured)
        changed["turns"][0]["selection"]["reasoning_content"] = "different provider continuation"
        changed_bytes = json.dumps(
            changed, sort_keys=True, separators=(",", ":"), ensure_ascii=False
        ).encode()
        with pytest.raises(ArtifactIntegrityError, match="incompatible tool receipt"):
            factory.create(changed_bytes, Deadline.after(5))
        assert len(http.requests) == 2

    for origin in ("forced_original", "forced_alternative"):
        restored = factory.create(captured, Deadline.after(5))
        before = len(http.requests)
        forced = _turn(chosen, origin=origin)
        restored.observe(forced)
        assert len(http.requests) == before
        restored.propose(_view(_lineage(), accepted, forced))
    method, endpoint, wire, headers = http.requests[-1]
    assert (method, endpoint) == ("POST", "/api/v1/chat/completions")
    assert "Authorization" not in headers
    assert wire == http.requests[-2][2]
    assert http.requests[-2][3]["X-Client-Request-Id"] != headers["X-Client-Request-Id"]
    body = json.loads(wire)
    assert body["usage"] == {"include": True}
    assert body["max_tokens"] == 16
    assert not {"max_completion_tokens", "n", "parallel_tool_calls", "stream"} & body.keys()
    _, assistant, tool, controller = body["messages"]
    assert assistant["tool_calls"][0]["function"]["arguments"] == _ARGUMENTS
    assert assistant["tool_calls"][0]["id"] == tool["tool_call_id"] == "accepted"
    assert json.loads(tool["content"])["status"] == "rejected"
    assert controller["role"] == "user"
    assert json.loads(controller["content"])["controller_intervention"] == "forced"
    assert b"forced_original" not in wire and b"forced_alternative" not in wire
    if model == _GLM_54:
        assert assistant["reasoning_content"] == "provider-returned fixture\nπ"
    elif model == _DEEPSEEK_1017:
        assert assistant["reasoning_content"] == "protected synthetic context accepted\nπ"
        assert assistant["content"] is None
        assert body["tool_choice"] == "auto" and body["reasoning_effort"] == "low"
        assert not {"temperature", "top_p", "thinking"} & body.keys()
    else:
        assert "reasoning_content" not in assistant
    assert b"pending" not in wire
    receipt = gateway.records()[0]
    assert receipt.provider_request_id == "prime-request"
    metering = receipt.completion.metering
    assert metering.cached_input_tokens == 10 and metering.cache_write_input_tokens == 5
    assert metering.reasoning_output_tokens == 2
    assert metering.reported_cost_microusd == (4 if model == _DEEPSEEK_1017 else 50)
    assert "provider-returned" not in metering.model_dump_json()
    assert "protected synthetic context" not in metering.model_dump_json()
    assert len(gateway.records()) == 4


def test_deepseek_retains_every_accepted_tool_pair_and_excludes_the_pending_turn(tmp_path):
    model = _DEEPSEEK_1017
    identifiers = ("first", "second", "pending", "branch")
    http, gateway, factory = _policy(
        tmp_path, model, [_Response(reply(model, identifier)) for identifier in identifiers]
    )
    lineage = _lineage()
    policy = factory.create(None, Deadline.after(5))
    accepted = []
    for _ in range(2):
        turn = _turn(policy.propose(_view(lineage, *accepted)))
        policy.observe(turn)
        accepted.append(turn)
    captured = policy.capture_context(Deadline.after(5))
    policy.propose(_view(lineage, *accepted))
    assert policy.capture_context(Deadline.after(5)) == captured
    restored = factory.create(captured, Deadline.after(5))
    assert len(http.requests) == 3
    restored.propose(_view(_lineage(), *accepted))
    history = json.loads(http.requests[-1][2])["messages"]
    for index, identifier in enumerate(identifiers[:2]):
        assistant, tool = history[2 * index + 1 : 2 * index + 3]
        assert assistant["content"] is None
        assert assistant["reasoning_content"] == f"protected synthetic context {identifier}\nπ"
        assert assistant["tool_calls"][0]["id"] == tool["tool_call_id"] == identifier
        assert assistant["tool_calls"][0]["function"]["arguments"] == _ARGUMENTS
        assert json.loads(tool["content"])["payload"] == {"value": 9}
    assert len(history) == 5
    assert b"pending" not in http.requests[-1][2]
    assert {record.status for record in gateway.records()} == {"complete"}


def _runtime_fixture(tmp_path, model, sequence, *, canary=False):
    task = load_visible_task(
        Path(__file__).parent / "fixtures/swg_visible/retrieval",
        "sha256:6912bb5a9e8ff2924d7fc5212a8b362cfcdee7f4ff6a6fc58fccf664e9b36be3",
    )
    domain = VisibleTaskDomain(task)
    tools = ToolRegistry(domain.codecs)
    tools.register("read_visible_asset", domain.read)
    tools.register("submit_service_config", domain.service)
    read_first = ReadVisibleAsset(path="config/service_config.json")
    read_contract = ReadVisibleAsset(path="specs/runtime_contract.md")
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

    actions = {
        "read": ("read_visible_asset", read_first),
        "bad": ("submit_service_config", bad),
        "good": ("submit_service_config", good),
    }

    def operation(identifier, kind):
        name, action = actions[kind]
        data = reply(model, identifier)
        data["choices"][0]["message"]["tool_calls"][0]["function"] = {
            "name": name,
            "arguments": action.model_dump_json(),
        }
        return _Response(data)

    http = _HTTP(operation(identifier, kind) for identifier, kind in sequence)
    transport = _fixture_transport(model, http, canary=canary)
    max_output = 2000 if canary else 16
    gateway = StructuredProviderGateway(
        tmp_path / "provider.sqlite3",
        transport,
        ProviderLimits(
            max_calls=len(sequence),
            prompt_reserve_per_request=6000,
            max_token_exposure=(6000 + max_output) * len(sequence),
        ),
    )
    factory = StructuredProviderFactory(
        gateway,
        tools,
        model=model,
        instruction="Reconcile the fixture service configuration.",
        max_completion_tokens=max_output,
        dialect=transport.dialect,
    )
    experiment = Experiment(
        LocalStore(tmp_path / "execution"), domain, factory, VisibleTaskEvaluator(task, domain)
    )
    return experiment, transport, gateway, http, domain.codecs.pack(domain.read, read_contract)


@pytest.fixture
def fixed_execution_clock(monkeypatch):
    """Hold execution time steady while comparing semantic evidence."""
    monkeypatch.setattr("continuum.execution.protocols.monotonic", lambda: 0.0)


@pytest.mark.parametrize("model", _MODELS)
def test_prime_dialects_restore_a_fresh_fork_and_reach_frozen_scores(
    tmp_path, fixed_execution_clock, model
):
    experiment, _, gateway, http, alternative_action = _runtime_fixture(
        tmp_path,
        model,
        [
            ("source-accepted", "read"),
            ("source-pending", "read"),
            ("source-submit", "bad"),
            ("original-submit", "bad"),
            ("alternative-submit", "good"),
        ],
    )
    with experiment.record(3) as source:
        source.step(source.propose())
        cut = source.capture(source.propose())
        historical = source.rollout().evaluation.result
    with experiment.fork(cut, Intervention(kind="original")) as original:
        assert len(http.requests) == 3
        original_result = original.rollout()
    intervention = Intervention(kind="alternative", payload=alternative_action)
    with experiment.fork(cut, intervention) as alternative:
        assert len(http.requests) == 4
        alternative_result = alternative.rollout()

    assert isinstance(historical, Scored) and historical.scalar == 0
    assert original_result.restore_receipt is not None
    assert alternative_result.restore_receipt is not None
    original_score = original_result.evaluation.result
    alternative_score = alternative_result.evaluation.result
    assert isinstance(original_score, Scored) and original_score.scalar == 0
    assert isinstance(alternative_score, Scored) and alternative_score.scalar == 1
    assert original_result.lineage != alternative_result.lineage
    assert len(http.requests) == len(gateway.records()) == 5
    original_history = json.loads(http.requests[3][2])["messages"]
    alternative_history = json.loads(http.requests[4][2])["messages"]
    assert original_history[:-1] == alternative_history[:-1]
    assert original_history[-1] != alternative_history[-1]
    assert b"source-pending" not in http.requests[3][2]
    assert b"source-pending" not in http.requests[4][2]


@pytest.mark.parametrize(
    ("model", "expected_settled", "error_status", "crash_at"),
    [
        (_GLM_54, 212, None, None),
        (_DEEPSEEK_1017, 20, None, None),
        (_GLM_54, 0, 429, None),
        (_GLM_54, 0, None, "before_marker"),
        (_GLM_54, 0, None, "after_marker"),
    ],
)
def test_one_campaign_meters_a_source_and_a_separately_leased_fork(
    tmp_path, fixed_execution_clock, monkeypatch, model, expected_settled, error_status, crash_at
):
    # Keep the fixture authority inside its approval and lease windows.
    utc_ns = 1_800_000_000_000_000_000
    monkeypatch.setattr("continuum.campaign._money.time", SimpleNamespace(time_ns=lambda: utc_ns))
    experiment, transport, gateway, http, alternative_action = _runtime_fixture(
        tmp_path,
        model,
        [
            ("seed-accepted", "read"),
            ("seed-pending", "read"),
            ("source-accepted", "read"),
            ("source-pending", "read"),
            ("source-submit", "bad"),
            ("branch-submit", "good"),
        ],
        canary=True,
    )
    # Campaign rosters are immutable. A completed offline seed provides the cut
    # for the predeclared branch, independently of the metered recording slot.
    with experiment.record(3) as seed:
        seed.step(seed.propose())
        seed_cut = seed.capture(seed.propose())
    if error_status is not None:
        http._queue[0] = _Response({"error": {"code": "rate_limit_exceeded"}}, status=error_status)
    policy = experiment.policy_spec.identity
    evaluator = experiment.evaluator_descriptor.identity
    source = PrimeSourcePlan(
        experiment_id=experiment.experiment_id,
        policy=policy,
        evaluator=evaluator,
        actions=3,
    )
    branch = BranchSpec(
        experiment_id=experiment.experiment_id,
        parent_cut=seed_cut,
        policy=policy,
        evaluator=evaluator,
        intervention=Intervention(kind="alternative", payload=alternative_action),
        replicate=0,
    )
    source_allowance = Usage(actions=3, model_requests=3, input_tokens=18_000, output_tokens=6000)
    branch_allowance = Usage(actions=2, model_requests=1, input_tokens=6_000, output_tokens=2000)
    tariff = prime_tariff(transport.profile)
    quote = tariff.quote(6000, 2000)
    assert quote == (15_200 if model == _GLM_54 else 1_663)
    economic = MonetaryPolicy(
        stage="canary-fixture",
        run_id="prime-source-branch-fixture",
        plan_digest=bytes_identity(b"fixture stage plan"),
        approval_digest=bytes_identity(b"fixture-only authority"),
        billing_alias=transport.profile.billing_alias,
        cap_microusd=4 * quote,
        max_requests=4,
        expires_utc_ns=utc_ns + 60_000_000_000,
        models=(
            MonetaryModelLimit(
                model=model,
                profile_digest=transport.profile.identity,
                tariff=tariff,
                cap_microusd=4 * quote,
                max_requests=4,
                max_input_tokens=24_000,
                max_output_tokens=8000,
            ),
        ),
    )
    source_job = CampaignJob(
        slot="source",
        plan=experiment.store.put(source),
        implementation=PRIME_SOURCE_IMPLEMENTATION,
        allowance=source_allowance,
    )
    branch_job = CampaignJob(
        slot="branch",
        plan=experiment.store.put(branch),
        implementation=PRIME_RUNTIME_IMPLEMENTATION,
        allowance=branch_allowance,
    )
    clock = SimpleNamespace(ns=0)
    campaign = Campaign.create(
        tmp_path / "execution",
        CampaignPolicy(
            budget=source_allowance + branch_allowance,
            lease_ms=5000,
            workers=1,
            max_attempts=1,
            money=economic,
        ),
        (source_job, branch_job),
        clock_ns=lambda: clock.ns,
    )
    worker = WorkerProfile(
        implementations=(PRIME_SOURCE_IMPLEMENTATION, PRIME_RUNTIME_IMPLEMENTATION)
    )
    if crash_at is not None:
        assert_expired_admission_reconciliation(
            campaign,
            worker,
            experiment,
            transport,
            gateway,
            http,
            clock,
            quote,
            crash_at,
            monkeypatch,
        )
        return
    captures = []

    def capture_source(session):
        session.step(session.propose())
        captures.append(session.capture(session.propose()))

    def execute(attempt):
        if attempt.lease.job.slot == "source":
            return execute_prime_source(attempt, experiment, transport, observe=capture_source)
        assert len(http.requests) == 5
        return execute_runtime_attempt(attempt, experiment, prime_transport=transport)

    status = campaign.run(worker, execute)
    if error_status is not None:
        assert status.succeeded == 0 and status.queued == 1
        totals = campaign.monetary_status()
        assert totals.blocked and totals.admissions == 1
        assert totals.reserved_microusd == totals.settled_microusd == 0
        assert totals.unresolved_microusd == quote
        (source_result,) = campaign.results()
        ((admission, settlement),) = campaign.provider_records(source_result.attempt_id)
        assert settlement.status == "unknown" and settlement.money.http_status == error_status
        receipt = next(
            item
            for item in gateway.records()
            if item.client_request_id == admission.client_request_id
        )
        assert receipt.http_error.code == "rate_limit_exceeded"
        assert len(http.requests) == 3
        assert sum(event.kind == "provider_dispatch_attempted" for event in campaign.audit()) == 1
        return
    assert status.succeeded == 2
    assert status.spent == Usage(actions=5, model_requests=4, input_tokens=140, output_tokens=20)
    assert len(captures) == 1 and captures[0] != seed_cut
    totals = campaign.monetary_status()
    assert totals.admissions == 4 and totals.settled_microusd == expected_settled
    assert totals.reserved_microusd == totals.unresolved_microusd == 0
    assert not totals.blocked
    records = {record.client_request_id: record for record in gateway.records()}
    assert len(records) == len(http.requests) == 6
    for _, _, wire, headers in http.requests:
        body = json.loads(wire)
        assert (body["model"], body["tool_choice"], body["reasoning_effort"]) == (
            model,
            "auto",
            "low",
        )
        assert body["max_tokens"] == 2000 and body["usage"] == {"include": True}
        assert (
            not {"max_completion_tokens", "parallel_tool_calls", "thinking", "stream"} & body.keys()
        )
        assert "Authorization" not in headers
    for result in campaign.results():
        is_source = result.job.slot == "source"
        outcome = campaign.store.get(Outcome, result.result.artifact)
        assert outcome.lineage.attempt_id == result.attempt_id
        assert outcome.lineage.branch_id == (None if is_source else branch_job.plan.digest)
        assert isinstance(outcome.evaluation.result, Scored)
        assert outcome.evaluation.result.scalar == (0 if is_source else 1)
        assert "protected synthetic context" not in outcome.model_dump_json()
        providers = campaign.provider_records(result.attempt_id)
        assert len(providers) == (3 if is_source else 1)
        for admission, settlement in providers:
            receipt = records[admission.client_request_id]
            assert admission.money.wire_digest == receipt.wire_digest
            assert admission.money.plan_digest == economic.plan_digest
            assert admission.money.approval_digest == economic.approval_digest
            assert settlement.money.raw_usage_digest == receipt.completion.metering.raw_usage_digest
            assert settlement.money.http_status == 200
            assert "protected synthetic context" not in settlement.model_dump_json()
    assert sum(event.kind == "provider_dispatch_attempted" for event in campaign.audit()) == 4


def assert_expired_admission_reconciliation(
    campaign, worker, experiment, transport, gateway, http, clock, quote, crash_at, monkeypatch
):
    class Interrupted(BaseException):
        pass

    def interrupt(attempt, ticket):
        if crash_at == "after_marker":
            campaign.mark_provider_dispatch(attempt.lease, ticket)
        raise Interrupted()

    lease = campaign.claim(worker)
    assert lease is not None and lease.job.slot == "source"
    with monkeypatch.context() as fault:
        fault.setattr(Attempt, "mark_provider_dispatch", interrupt)
        with pytest.raises(Interrupted):
            execute_prime_source(
                Attempt(campaign, lease, campaign.path, 5000), experiment, transport
            )
    admitted = gateway.records()[-1]
    assert admitted.status == "admitted" and len(http.requests) == 2
    key = {"attempt_id": lease.attempt_id, "client_request_id": admitted.client_request_id}
    assert not reconcile_runtime_provider(campaign, gateway, **key)

    clock.ns = 5_001_000_000
    campaign = Campaign(campaign.path, clock_ns=lambda: clock.ns)
    campaign.recover()
    assert campaign.monetary_status().unresolved_microusd == quote
    with pytest.raises(ArtifactIntegrityError, match="requires both the admission"):
        reconcile_runtime_provider(campaign, gateway, **dict(key, client_request_id="seed-request"))

    if crash_at == "before_marker":

        def interrupt_gateway(*args, **kwargs):
            ((_, settlement),) = campaign.provider_records(lease.attempt_id)
            assert settlement.status == "not_dispatched"
            raise Interrupted()

        with monkeypatch.context() as fault:
            fault.setattr(gateway, "_settle", interrupt_gateway)
            with pytest.raises(Interrupted):
                reconcile_runtime_provider(campaign, gateway, **key)
        assert gateway.records()[-1] == admitted
        assert campaign.monetary_status().unresolved_microusd == 0

    campaign = Campaign(campaign.path, clock_ns=lambda: clock.ns)
    gateway = StructuredProviderGateway(gateway.path, transport, gateway.limits)
    resolved = crash_at == "before_marker"
    if resolved:
        reopen = gateway.reconcile_metered_nondispatch
        readers = Barrier(2, timeout=10)

        def close_after_both_read(admitted, certify):
            readers.wait()
            return reopen(admitted, certify)

        with monkeypatch.context() as fault:
            fault.setattr(gateway, "reconcile_metered_nondispatch", close_after_both_read)
            with ThreadPoolExecutor(max_workers=2) as reconcilers:
                results = [
                    reconcilers.submit(reconcile_runtime_provider, campaign, gateway, **key)
                    for _ in range(2)
                ]
                assert all(result.result(timeout=15) for result in results)
        gateway._settle(
            admitted,
            "not_dispatched",
            observe=lambda _: pytest.fail("stale worker repeated settlement"),
        )
    for _ in range(2):
        campaign.recover()
        assert reconcile_runtime_provider(campaign, gateway, **key) is resolved
    assert len(http.requests) == 2
    assert gateway.records()[-1].status == ("not_dispatched" if resolved else "admitted")
    assert campaign.monetary_status().admissions == 1
    assert campaign.monetary_status().unresolved_microusd == (0 if resolved else quote)
    events = campaign.audit()
    assert sum(event.kind == "provider_settled" for event in events) == int(resolved)
    assert sum(event.kind == "provider_dispatch_attempted" for event in events) == int(not resolved)


@pytest.mark.parametrize(
    "fault, retains_usage",
    [
        ("unknown-tool", True),
        ("duplicate-arguments", True),
        ("multiple", True),
        ("length", True),
        ("final-text", True),
        ("refusal", True),
        ("empty", True),
        ("missing-required-reasoning", True),
        ("wrong-model", False),
        ("wrong-serving", False),
        ("bad-totals", False),
        ("nonfinite", False),
        ("malformed", False),
    ],
)
@pytest.mark.parametrize("model", (_GLM_54, _DEEPSEEK_1017))
def test_invalid_prime_response_cannot_be_reused_or_mistaken_for_a_tool(
    tmp_path, fault, retains_usage, model
):
    value = reply(model)
    choice = value["choices"][0]
    message = choice["message"]
    call = message["tool_calls"][0]
    if fault == "unknown-tool":
        call["function"]["name"] = "unregistered"
    elif fault == "duplicate-arguments":
        call["function"]["arguments"] = '{"number":1,"number":2}'
    elif fault == "multiple":
        message["tool_calls"].append(call)
    elif fault in ("length", "final-text"):
        choice["finish_reason"] = "length" if fault == "length" else "stop"
    elif fault == "refusal":
        message["refusal"] = "explicit synthetic refusal"
    elif fault == "empty":
        value["choices"] = []
    elif fault == "missing-required-reasoning":
        del message["reasoning_content"]
    elif fault == "wrong-model":
        value["model"] = _MODELS[0]
    elif fault == "wrong-serving":
        value["serving"] = "gateway"
    elif fault == "bad-totals":
        value["usage"]["total_tokens"] = 100
    elif fault == "nonfinite":
        value["usage"]["total_tokens"] = float("inf")
    elif fault == "malformed":
        value = b'{"model":'
    http, gateway, factory = _policy(tmp_path, model, [_Response(value)])
    policy = factory.create(None, Deadline.after(5))
    lineage = _lineage()
    with pytest.raises(UncertainProviderResult):
        policy.propose(_view(lineage))
    with pytest.raises(UncertainProviderResult):
        policy.propose(_view(lineage))
    assert len(http.requests) == 1
    (receipt,) = gateway.records()
    assert receipt.status == "unknown"
    assert (receipt.rejected_usage is not None) is retains_usage


@pytest.mark.parametrize("fault", ["ordinal", "boolean-ordinal", "namespace", "server-tool"])
def test_deepseek_rejects_unmodeled_tool_calls_without_executing_them(tmp_path, fault):
    value = reply(_DEEPSEEK_1017)
    message = value["choices"][0]["message"]
    call = message["tool_calls"][0]
    if fault == "ordinal":
        call["index"] = 1
    elif fault == "boolean-ordinal":
        call["index"] = False
    elif fault == "namespace":
        call["function"]["namespace"] = "other"
    else:
        message["server_tool_calls"] = [{"id": "unmodeled"}]
    http, gateway, factory = _policy(tmp_path, _DEEPSEEK_1017, [_Response(value)])
    policy = factory.create(None, Deadline.after(5))
    with pytest.raises(UncertainProviderResult):
        policy.propose(_view(_lineage()))
    assert len(http.requests) == 1
    (receipt,) = gateway.records()
    assert receipt.completion is None and receipt.rejected_usage is not None


def test_missing_cache_detail_and_strict_prompt_cap(tmp_path):
    model = _MODELS[0]
    no_cache = reply(model, usage={"prompt_tokens": 1, "completion_tokens": 2, "total_tokens": 3})
    http, gateway, factory = _policy(tmp_path, model, [_Response(no_cache)])
    policy = factory.create(None, Deadline.after(5))
    policy.propose(_view(_lineage()))
    receipt = gateway.records()[0]
    assert receipt.completion.metering.unknown_reason == "cache_detail_unavailable"
    assert receipt.completion.metering.cached_input_tokens is None
    with pytest.raises(BudgetExceeded, match="prompt envelope"):
        gateway.transport.validate_request(http.requests[0][2], 20)
    request = json.loads(http.requests[0][2])
    request["stream"] = True
    with pytest.raises(CapabilityError, match="negotiated wire profile"):
        gateway.transport.validate_request(
            json.dumps(request, sort_keys=True, separators=(",", ":")).encode(), 6000
        )
    del request["stream"]
    request["messages"][0]["content"] = [{"type": "image_url", "image_url": "fixture.invalid"}]
    with pytest.raises(CapabilityError, match="must be text"):
        gateway.transport.validate_request(
            json.dumps(request, sort_keys=True, separators=(",", ":")).encode(), 6000
        )


@pytest.mark.parametrize(
    "partial, reason",
    [(None, "missing_usage"), ({"prompt_tokens": 28}, "partial_usage")],
)
def test_incomplete_usage_stays_reserved(tmp_path, partial, reason):
    model = _MODELS[0]
    _, gateway, factory = _policy(tmp_path, model, [_Response(reply(model, usage=partial))])
    factory.create(None, Deadline.after(5)).propose(_view(_lineage()))
    (receipt,) = gateway.records()
    assert receipt.status == "missing" and receipt.token_exposure == receipt.token_reservation
    assert receipt.completion.metering.unknown_reason == reason
    assert receipt.completion.metering.reported_cost_microusd is None


@pytest.mark.parametrize(
    "fault", ["429", "503", "short-body", "connect", "deadline", "media", "size"]
)
def test_http_boundary_classifies_dispatch_without_retry(fault):
    model = _MODELS[0]
    block = Event() if fault == "deadline" else None
    response = _Response(
        reply(model),
        status=int(fault) if fault.isdecimal() else 200,
        length={"short-body": 20_000, "size": 1_000_000}.get(fault),
        block=block,
        media_type="text/event-stream" if fault == "media" else "application/json",
    )
    http = _HTTP([response], connect_error=fault == "connect")
    transport = PrimeHostedTransport(
        profile(model),
        connection_factory=http.open,
        timeouts=PrimeTimeouts(total_seconds=0.3 if block is not None else 5.0),
    )
    try:
        expected = ProviderUnavailable if fault == "connect" else PrimeTransportError
        with pytest.raises(expected) as raised:
            transport.send(b"{}", "client", Deadline.after(5), None)
        if fault.isdecimal():
            assert raised.value.http_status == int(fault)
        assert len(http.requests) == (0 if fault == "connect" else 1)
    finally:
        if block is not None:
            block.set()


@pytest.mark.parametrize(
    ("status", "body", "expected"),
    [
        (
            400,
            {
                "error": {
                    "code": "unsupported_parameter",
                    "param": "reasoning_effort",
                    "message": "reflected-fixture-secret",
                }
            },
            ("unsupported_parameter", "reasoning_effort", False),
        ),
        (429, {"error": {"code": "rate_limit_exceeded"}}, ("rate_limit_exceeded", None, False)),
        (503, {"error": {"param": "reflected-fixture-secret"}}, None),
        (400, b'{"error":', None),
        (400, b"x" * (8 * 1024 + 1), (None, None, True)),
    ],
)
def test_http_error_persists_only_bounded_allowlisted_diagnostics(tmp_path, status, body, expected):
    model = _DEEPSEEK_1017
    http, gateway, factory = _policy(tmp_path, model, [_Response(body, status=status)])
    with pytest.raises(UncertainProviderResult):
        factory.create(None, Deadline.after(5)).propose(_view(_lineage()))

    (receipt,) = gateway.records()
    assert len(http.requests) == 1
    assert receipt.status == "unknown" and receipt.token_exposure == receipt.token_reservation
    assert receipt.http_status == status and receipt.provider_request_id == "prime-request"
    observed = receipt.http_error
    assert (
        (observed.code, observed.parameter, observed.body_limit_exceeded) if observed else None
    ) == expected
    assert "reflected-fixture-secret" not in receipt.model_dump_json()


def test_http_error_retains_observed_headers_when_body_is_interrupted():
    reading = Event()
    unblock = Event()

    class StalledError(_Response):
        def read1(self, count):
            reading.set()
            return super().read1(count)

    http = _HTTP([StalledError({"error": {}}, status=429, block=unblock)])
    transport = PrimeHostedTransport(profile(_GLM_54), connection_factory=http.open)
    try:
        with pytest.raises(PrimeTransportError) as raised:
            transport.send(b"{}", "client", Deadline.after(5), reading.is_set)
        assert raised.value.http_status == 429
        assert raised.value.provider_request_id == "prime-request"
        assert raised.value.http_error is None
        assert len(http.requests) == 1
    finally:
        unblock.set()


def test_connect_is_never_opened_for_cancelled_or_unscoped_credentials():
    model = _MODELS[0]
    http = _HTTP(())
    with pytest.raises(ConfigError, match="offline profile and no credentials"):
        PrimeHostedTransport(
            profile(model), api_key=SecretStr("synthetic-secret"), connection_factory=http.open
        )
    with pytest.raises(ConfigError, match="authorization header"):
        PrimeHostedTransport(
            profile(model), api_key=SecretStr("invalid\nfixture"), connection_factory=http.open
        )
    transport = PrimeHostedTransport(profile(model), connection_factory=http.open)
    with pytest.raises(ProviderUnavailable, match="stopped before HTTP dispatch"):
        transport.send(b"{}", "client", Deadline.after(5), lambda: True)
    with pytest.raises(ProviderUnavailable, match="identity failed"):
        transport.send(b"{}", "invalid client", Deadline.after(5), None)
    assert not http.connected.is_set()


def _authenticated_fixture(model):
    fixture_proof = profile(model).protocol.model_copy(update={"source": "provider-confirmed"})
    hosted = profile_from_catalog(
        catalog(model),
        model,
        observed_at_utc="2026-12-14T12:00:00Z",
        billing_alias="team-fixture",
        billing_scope="team",
        protocol=fixture_proof,
        inference_write_evidence=bytes_identity(b"synthetic inference entitlement fixture"),
    )
    return hosted, hosted.model_copy(update={"observed_at_utc": "2026-12-14T12:00:01Z"})


@pytest.mark.parametrize(
    "reflection", [None, "direct", "escaped-content", "escaped-argument", "escaped-team"]
)
def test_hosted_http_requires_one_durable_permit_and_drops_credential_reflection(
    tmp_path, monkeypatch, reflection
):
    model = _MODELS[1]
    secret = "prime-synthetic-fixture-secret"
    team = "synthetic-team-fixture-id"
    response = reply(model)
    message = response["choices"][0]["message"]
    if reflection in {"direct", "escaped-content", "escaped-team"}:
        message["content"] = team if reflection == "escaped-team" else secret
    if reflection == "escaped-argument":
        message["tool_calls"][0]["function"]["arguments"] = (
            r'{"number":9,"ignored":"prime\u002dsynthetic-fixture-secret"}'
        )
    body = json.dumps(response).encode()
    if reflection in {"escaped-content", "escaped-team"}:
        reflected = (team if reflection == "escaped-team" else secret).encode()
        body = body.replace(reflected, reflected.replace(b"-", rb"\u002d", 1))
    if reflection != "direct":
        assert secret.encode() not in body and team.encode() not in body
    http = _HTTP([_Response(body)])
    monkeypatch.setattr(prime_module, "_open_https", http.open)
    monkeypatch.setattr(
        prime_module, "_utc_now", lambda: datetime(2026, 12, 14, 12, 0, 2, tzinfo=UTC)
    )
    hosted, rechecked = _authenticated_fixture(model)
    with pytest.raises(CapabilityError, match="current catalog recheck"):
        PrimeHostedTransport(hosted, api_key=SecretStr(secret), team_id=SecretStr(team))
    with pytest.raises(ConfigError, match="approved billing scope"):
        PrimeHostedTransport(hosted, api_key=SecretStr(secret), current_profile=rechecked)
    transport = PrimeHostedTransport(
        hosted,
        api_key=SecretStr(secret),
        team_id=SecretStr(team),
        current_profile=rechecked,
    )
    for name in ("offline", "dialect", "profile", "identity"):
        with pytest.raises(AttributeError):
            setattr(transport, name, None)
    for name in ("model", "identity", "wire_profile"):
        with pytest.raises(AttributeError):
            setattr(transport.dialect, name, None)
    gateway, factory = _factory(tmp_path, model, transport)
    with pytest.raises(ConfigError, match="matching campaign dispatch permit"):
        transport.send(b"{}", "client", Deadline.after(5), None)
    assert not http.connected.is_set()

    observed = []

    def admit(receipt):
        assert gateway.records() == (receipt,)
        observed.append(receipt.status)

        def start():
            assert not http.connected.is_set()
            observed.append("dispatch_attempted")

        def settle(result):
            assert http.connected.is_set()
            observed.append(result.status)

        return MeteredDispatch(start=start, settle=settle, expires_utc_ns=time_ns() + 5_000_000_000)

    with account_metered_dispatch(transport.identity, lambda: None, admit):
        policy = factory.create(None, Deadline.after(5))
        if reflection:
            with pytest.raises(UncertainProviderResult):
                policy.propose(_view(_lineage()))
        else:
            assert policy.propose(_view(_lineage())).json_text == '{"number":9}'

    (record,) = gateway.records()
    assert record.status == ("unknown" if reflection else "complete")
    assert record.rejected_usage is None
    assert observed == ["admitted", "dispatch_attempted", record.status]
    assert record.transport_elapsed_ns is not None and record.http_status == 200
    _, _, sent, headers = http.requests[0]
    assert headers["Authorization"] == f"Bearer {secret}"
    assert headers["X-Prime-Team-ID"] == team
    assert secret.encode() not in sent and team.encode() not in sent
    with pytest.raises(ConfigError, match="matching campaign dispatch permit"):
        transport.send(sent, record.client_request_id, Deadline.after(5), None)
    assert len(http.requests) == 1
    ledger_bytes = gateway.path.read_bytes()
    assert secret.encode() not in ledger_bytes and team.encode() not in ledger_bytes


@pytest.mark.parametrize("guard", ["aged", "missing-expiry", "expired-after-connect"])
def test_hosted_guard_stops_before_post(tmp_path, monkeypatch, guard):
    model = _MODELS[1]
    hosted, rechecked = _authenticated_fixture(model)
    observed = datetime.fromisoformat(rechecked.observed_at_utc)
    current = observed
    clock = time_ns()
    expires = clock + 5_000_000_000

    def advance_at_connect():
        nonlocal clock
        if guard == "expired-after-connect":
            clock = expires

    http = _HTTP([_Response(reply(model))], on_connect=advance_at_connect)
    monkeypatch.setattr(prime_module, "_open_https", http.open)
    monkeypatch.setattr(prime_module, "_utc_now", lambda: current)
    monkeypatch.setattr(prime_module, "time_ns", lambda: clock)

    def build():
        return PrimeHostedTransport(
            hosted,
            api_key=SecretStr("synthetic-key"),
            team_id=SecretStr("synthetic-team"),
            current_profile=rechecked,
        )

    for invalid_age in (timedelta(seconds=-1), timedelta(minutes=5, seconds=1)):
        current = observed + invalid_age
        with pytest.raises(CapabilityError, match="future or older than five minutes"):
            build()
    current = observed
    transport = build()
    gateway, factory = _factory(tmp_path, model, transport)

    def start():
        nonlocal current
        if guard == "aged":
            current = observed + timedelta(minutes=5, seconds=1)

    def admit(receipt):
        assert receipt.status == "admitted"
        return MeteredDispatch(
            start=start,
            settle=lambda result: None,
            expires_utc_ns=None if guard == "missing-expiry" else expires,
        )

    with account_metered_dispatch(transport.identity, lambda: None, admit):
        with pytest.raises(UncertainProviderResult):
            factory.create(None, Deadline.after(5)).propose(_view(_lineage()))

    (record,) = gateway.records()
    assert record.status == "unknown"
    assert not http.requests
    assert http.connected.is_set() is (guard == "expired-after-connect")


def test_legacy_registered_provider_records_keep_their_original_identity():
    implementation = ImplementationRef(
        implementation=SchemaRef(namespace="example.provider", name="test", version=1),
        configuration_digest=bytes_identity(b"test"),
    )
    lineage = Lineage(
        experiment_id="exp_" + "1" * 32,
        trajectory_id="trj_" + "2" * 32,
        branch_id=None,
        attempt_id="att_" + "3" * 32,
    )
    request = ProviderRequest(
        lineage=lineage,
        policy=implementation,
        context_digest=bytes_identity(b"context"),
        remaining_actions=3,
        model="fixture/model",
        max_completion_tokens=4,
        wire_json='{"max_completion_tokens":4,"model":"fixture/model"}',
    )
    completion = ProviderCompletion(
        response_id="up1",
        model=request.model,
        selection=ToolSelection(call_id="tool1", name="set", arguments='{"value":5}'),
        action=Payload(
            kind="action", schema_ref=implementation.implementation, json_text='{"value":5}'
        ),
        usage=TokenUsage(prompt_tokens=2, completion_tokens=3, total_tokens=5),
    )
    receipt = ProviderReceipt(
        client_request_id="req1",
        transport=implementation,
        request=request,
        operation=request.operation,
        wire_digest=bytes_identity(request.wire),
        status="complete",
        token_reservation=8,
        completion=completion,
    )
    assert (
        record_identity(request)
        == "sha256:bef33128c717b7cd499a41a17d575d202dd0664170090bd9825cac3c57297671"
    )
    assert (
        record_identity(receipt)
        == "sha256:f05abbc2adc75aa7d00b60df5c9d1ca6a03fd2c30448cd94d6700839da0f693c"
    )
