"""Run the entire reviewed GLM–DeepSeek canary roster over injected HTTP."""

import json
import time
from dataclasses import dataclass
from pathlib import Path
from types import SimpleNamespace

from test_prime_inference import _HTTP, _fixture_transport, _Response, reply

from continuum.campaign import Campaign, CampaignPolicy, Usage, WorkerProfile
from continuum.campaign._canary import CanarySlot
from continuum.campaign.canary import bind_task_canary_source, create_canary_campaign
from continuum.campaign.monetary import MonetaryModelLimit, MonetaryPolicy
from continuum.campaign.runtime import (
    PRIME_RUNTIME_IMPLEMENTATION,
    PRIME_SOURCE_IMPLEMENTATION,
    PrimeSourcePlan,
    execute_prime_source,
    execute_runtime_attempt,
    prime_tariff,
)
from continuum.core.canonical import decode
from continuum.execution import BranchSpec, Experiment, FrozenState, Outcome
from continuum.inference import ProviderLimits
from continuum.integrations.prime_inference import PrimeHostedTransport
from continuum.integrations.structured_provider import (
    StructuredProviderFactory,
    StructuredProviderGateway,
)
from continuum.research.canary_tasks import CanaryTask, load_canary_task
from continuum.research.live_plan import CANARY_MODELS, CanaryPlan, Slot, verify
from continuum.v2 import Scored, bytes_identity

_BUNDLE = (
    Path(__file__).resolve().parents[1]
    / "docs/research/experiments/live-credit-assignment/deepseek-canary/frozen-plan"
)
_DIGEST = "sha256:23e93f0f5c442af33cc925b24b35cd0e6958a86382fc2ada325452924090a726"
_TABULAR = Path(__file__).parent / "fixtures" / "swg_visible" / "tabular"
_UTC_NS = 1_800_000_000_000_000_000


def _synthetic_http(model, root):
    if root == "development-calculator":
        accepted = ("calculate", {"operator": "add", "left": 17, "right": 8})
        proposed = ("lookup", {"register": "a"})
        submitted = ("submit", {"value": 22})
        branch_step = ("lookup", {"register": "c"})
    else:
        accepted = ("read_visible_asset", {"path": "data/restocks.csv"})
        proposed = ("read_visible_asset", {"path": "data/inventory.csv"})
        submitted = (
            "submit_restock_summary",
            {
                "rows": [
                    {"warehouse": "east", "sku_count": 2, "total_units": 48},
                    {"warehouse": "north", "sku_count": 1, "total_units": 13},
                    {"warehouse": "south", "sku_count": 3, "total_units": 73},
                ]
            },
        )
        branch_step = ("read_visible_asset", {"path": "data/restocks.csv"})

    actions = [
        ("source-accepted", accepted),
        ("source-pending", proposed),
        ("source-submit", submitted),
        *((f"sibling-step-{step}", branch_step) for step in range(6)),
    ]
    responses = []
    for identifier, (name, arguments) in actions:
        value = reply(model, identifier)
        value["choices"][0]["message"]["tool_calls"][0]["function"] = {
            "name": name,
            "arguments": json.dumps(arguments),
        }
        responses.append(_Response(value))
    return _HTTP(responses)


@dataclass(frozen=True)
class _Fixture:
    task: CanaryTask
    transport: PrimeHostedTransport
    http: _HTTP
    provider_path: Path

    def experiment(self, store, protocol, *, experiment_id=None):
        calls = protocol.source_actions + 2 * (protocol.continuation_actions_including_forced - 1)
        input_tokens = protocol.input_admission_tokens
        output_tokens = protocol.output_admission_tokens_including_reasoning
        gateway = StructuredProviderGateway(
            self.provider_path,
            self.transport,
            ProviderLimits(
                max_calls=calls,
                prompt_reserve_per_request=input_tokens,
                max_token_exposure=calls * (input_tokens + output_tokens),
            ),
        )
        policy = StructuredProviderFactory(
            gateway,
            self.task.tools,
            model=self.transport.profile.model,
            instruction=self.task.instruction,
            max_completion_tokens=output_tokens,
            dialect=self.transport.dialect,
        )
        return (
            Experiment(
                store, self.task.domain, policy, self.task.evaluator, experiment_id=experiment_id
            ),
            gateway,
        )


def test_registered_canary_tasks_record_bind_restore_and_settle_the_exact_roster(
    tmp_path, monkeypatch, request
):
    monkeypatch.setattr("continuum.execution.protocols.monotonic", lambda: 0.0)
    fixture_time = SimpleNamespace(
        time_ns=lambda: _UTC_NS,
        perf_counter_ns=time.perf_counter_ns,
        monotonic=time.monotonic,
        sleep=time.sleep,
    )
    monkeypatch.setattr("continuum.campaign._money.time", fixture_time)
    monkeypatch.setattr("continuum.campaign.store.time", fixture_time)
    monkeypatch.delenv("PRIME_API_KEY", raising=False)

    def no_live_connection(_timeout):
        raise AssertionError("an offline canary cannot open a live HTTP connection")

    monkeypatch.setattr("continuum.integrations.prime_inference._open_https", no_live_connection)
    review = verify(_BUNDLE, _DIGEST)
    assert isinstance(review, CanaryPlan) and not review.effective_dispatch_authorized
    (stage,) = review.stages
    protocol = review.protocol
    rows = tuple(decode(Slot, line) for line in (_BUNDLE / "slots.jsonl").read_bytes().splitlines())
    source_rows = tuple(row for row in rows if row.arm is None)
    roots = {root.root_identity(): root.name for root in review.roots}
    quotes = {quote.model: quote for quote in stage.quotes}
    assert {(row.model, roots[row.root]) for row in source_rows} == {
        (model, root) for model in CANARY_MODELS for root in roots.values()
    }
    path = tmp_path / "stage"
    store = Campaign(path).store
    fixtures = {}
    source_plans = {}
    source_experiments = {}
    limits = {}
    for index, row in enumerate(source_rows):
        root = roots[row.root]
        http = _synthetic_http(row.model, root)
        transport = _fixture_transport(row.model, http, canary=True)
        task = load_canary_task(root, swg_directory=_TABULAR)
        fixture = _Fixture(task, transport, http, tmp_path / f"provider-{index}.sqlite3")
        experiment, _ = fixture.experiment(store, protocol)
        fixtures[row.source] = fixture
        source_experiments[row.source] = experiment
        source_plans[row.sample] = PrimeSourcePlan(
            experiment_id=experiment.experiment_id,
            policy=experiment.policy_spec.identity,
            evaluator=experiment.evaluator_descriptor.identity,
            actions=protocol.source_actions,
        )
        profile = transport.profile
        tariff = prime_tariff(profile)
        quote = quotes[row.model]
        assert tariff.quote(6000, 2000) == quote.conditional_token_only_microusd_per_request
        limit = MonetaryModelLimit(
            model=row.model,
            profile_digest=profile.identity,
            tariff=tariff,
            cap_microusd=quote.conditional_token_only_microusd,
            max_requests=stage.request_admissions_per_model,
            max_input_tokens=protocol.input_admission_tokens,
            max_output_tokens=protocol.output_admission_tokens_including_reasoning,
            max_in_flight=stage.proposed_concurrency_per_model,
        )
        assert limits.setdefault(row.model, limit) == limit

    money = MonetaryPolicy(
        stage="canary",
        run_id="offline-registered-tasks",
        plan_digest=_DIGEST,
        approval_digest=bytes_identity(b"synthetic authority for an offline integration test"),
        billing_alias="personal",
        cap_microusd=stage.proposed_cap_microusd,
        max_requests=stage.request_admissions,
        not_before_utc_ns=_UTC_NS,
        expires_utc_ns=_UTC_NS + stage.proposed_wall_seconds * 10**9,
        models=tuple(limits[model] for model in CANARY_MODELS),
    )
    policy = CampaignPolicy(
        budget=Usage(
            actions=stage.source_traces * protocol.source_actions
            + stage.continuations * protocol.continuation_actions_including_forced,
            model_requests=stage.request_admissions,
            input_tokens=stage.maximum_input_tokens,
            output_tokens=stage.maximum_billed_output_tokens,
        ),
        workers=1,
        max_attempts=1,
        lease_ms=5000,
        money=money,
    )
    campaign = create_canary_campaign(
        path,
        policy=policy,
        plan_root=_BUNDLE,
        expected_digest=_DIGEST,
        source_plans=source_plans,
        clock_ns=lambda: 0,
    )
    sources = WorkerProfile(implementations=(PRIME_SOURCE_IMPLEMENTATION,))
    branches = WorkerProfile(implementations=(PRIME_RUNTIME_IMPLEMENTATION,))
    cuts = {}

    def execute_source(attempt):
        slot, _ = campaign.canary_execution_plan(attempt.lease)
        assert slot is not None and slot.arm is None
        fixture = fixtures[slot.source]

        def capture(session):
            session.step(session.propose())
            candidate = session.propose()
            assert fixture.task.first_alternative(candidate.payload, attempt.deadline) is not None
            cuts[slot.source] = session.capture(candidate)

        return execute_prime_source(
            attempt, source_experiments[slot.source], fixture.transport, observe=capture
        )

    status = campaign.run(sources, execute_source)
    assert (status.succeeded, status.queued) == (4, 8)
    assert campaign.claim(branches) is None
    assert campaign.monetary_status().admissions == 12
    bindings = {}
    for row in source_rows:
        fixture = fixtures[row.source]
        assert len(fixture.http.requests) == 3
        binding = bind_task_canary_source(
            campaign, row.sample, task=fixture.task, cut=cuts[row.source]
        )
        assert binding.original is not None and binding.alternative is not None
        branch_plan = store.get(BranchSpec, binding.alternative)
        assert branch_plan.intervention.payload is not None
        arguments = (
            {"register": "b"}
            if fixture.task.root == "development-calculator"
            else {"path": "data/restocks.csv"}
        )
        assert json.loads(branch_plan.intervention.payload.json_text) == arguments
        bindings[row.source] = binding

    reopened = Campaign(path, clock_ns=lambda: 0)
    assert reopened.canary_bindings() == tuple(bindings.values())
    experiments = {}
    gateways = {}
    for source, fixture in fixtures.items():
        experiment_id = source_experiments[source].experiment_id
        experiments[source], gateways[source] = fixture.experiment(
            reopened.store, protocol, experiment_id=experiment_id
        )
        assert len(gateways[source].records()) == 3

    first_branch_wires = {}
    restores = []

    def execute_branch(attempt):
        slot, branch = reopened.canary_execution_plan(attempt.lease)
        assert slot is not None and slot.arm is not None and branch is not None
        fixture = fixtures[slot.source]
        experiment = experiments[slot.source]
        assert reopened.store.get(BranchSpec, branch).action_limit == 4
        start = len(fixture.http.requests)
        fork_plan = experiment.fork_plan

        def restore_without_dispatch(*args, **kwargs):
            session = fork_plan(*args, **kwargs)
            assert len(fixture.http.requests) == start
            restores.append(attempt.lease.attempt_id)
            return session

        with monkeypatch.context() as patch:
            patch.setattr(experiment, "fork_plan", restore_without_dispatch)
            result = execute_runtime_attempt(attempt, experiment, prime_transport=fixture.transport)
        assert len(fixture.http.requests) == start + 3
        first_branch_wires[slot.source, slot.arm] = fixture.http.requests[start][2]
        return result

    final = reopened.run(branches, execute_branch)
    assert final.campaign_id == status.campaign_id
    assert final.succeeded == final.planned == final.attempts == 12
    assert final.reserved == final.unresolved == Usage()
    assert final.spent == Usage(actions=44, model_requests=36, input_tokens=1260, output_tokens=180)
    assert len(set(restores)) == len(restores) == 8
    totals = reopened.monetary_status()
    assert totals.admissions == 36 and totals.settled_microusd == 1044
    assert totals.reserved_microusd == totals.unresolved_microusd == totals.in_flight == 0
    assert not totals.blocked
    assert {model: total.admissions for model, total in totals.models.items()} == dict.fromkeys(
        CANARY_MODELS, 18
    )
    assert {model: total.settled_microusd for model, total in totals.models.items()} == dict(
        zip(CANARY_MODELS, (954, 90), strict=True)
    )

    events = {event.sequence: event for event in reopened.audit()}
    assert sum(event.kind == "canary_source_bound" for event in events.values()) == 4
    assert sum(event.kind == "provider_dispatch_attempted" for event in events.values()) == 36
    request_bindings = reopened.canary_request_bindings()
    assert (
        len(request_bindings)
        == len({item.frozen_request_admission for item in request_bindings})
        == 36
    )
    actual_rows = {row.sample: row for row in rows}
    for accepted in reopened.results():
        slot = reopened.store.get(CanarySlot, accepted.job.plan)
        assert accepted.result.artifact is not None
        outcome = reopened.store.get(Outcome, accepted.result.artifact)
        is_source = slot.arm is None
        assert outcome.lineage.attempt_id == accepted.attempt_id
        assert (outcome.remaining_actions, outcome.parent_cut) == (
            (3, None) if is_source else (0, cuts[slot.source])
        )
        assert outcome.evaluation.result == Scored(scalar=float(is_source), success=is_source)
        assert outcome.evaluation.terminal is not None
        frozen = reopened.store.get(FrozenState, outcome.evaluation.terminal.artifact)
        components = {
            part.component_id: reopened.store.get_blob(part.artifact) for part in frozen.components
        }
        assert fixtures[slot.source].task.evaluator.score(components) == outcome.evaluation.result

        mapped = tuple(item for item in request_bindings if item.attempt_id == accepted.attempt_id)
        assert (
            tuple(item.frozen_request_admission for item in mapped)
            == actual_rows[slot.sample].request_admissions[:3]
        )
        receipts = {
            receipt.client_request_id: receipt for receipt in gateways[slot.source].records()
        }
        provider = {
            admission.client_request_id: (admission, settlement)
            for admission, settlement in reopened.provider_records(accepted.attempt_id)
        }
        assert len(mapped) == len(provider) == 3
        for item in mapped:
            event = events[item.event_sequence]
            assert (item.sample, item.model, item.campaign_id) == (
                slot.sample,
                slot.model,
                final.campaign_id,
            )
            assert event.kind == "provider_admitted" and event.attempt_id == item.attempt_id
            assert event.provider_request == item.client_request_id
            admission, settlement = provider[item.client_request_id]
            receipt = receipts[item.client_request_id]
            assert admission.money.plan_digest == _DIGEST
            assert admission.money.wire_digest == receipt.wire_digest
            assert settlement.money.raw_usage_digest == receipt.completion.metering.raw_usage_digest
            assert settlement.money.http_status == 200

    action_events = 0
    for source, fixture in fixtures.items():
        action_events += sum(
            event.kind == "action_admitted" for event in experiments[source].audit()
        )
        assert len(fixture.http.requests) == 9
        for method, endpoint, wire, headers in fixture.http.requests:
            assert (method, endpoint) == ("POST", "/api/v1/chat/completions")
            body = json.loads(wire)
            assert body["model"] == fixture.transport.profile.model
            assert body["reasoning_effort"] == "low" and body["tool_choice"] == "auto"
            assert body["max_tokens"] == 2000 and body["usage"] == {"include": True}
            assert "Authorization" not in headers and "X-Prime-Team-ID" not in headers
        original, alternative = (
            first_branch_wires[source, arm] for arm in ("original", "alternative-a")
        )
        assert b"source-pending" not in original and b"source-pending" not in alternative
        left, right = (json.loads(wire)["messages"] for wire in (original, alternative))
        accepted_prefix = json.loads(fixture.http.requests[1][2])["messages"]
        assert left[:-1] == right[:-1] == accepted_prefix
        assert left[-2]["tool_call_id"] == "source-accepted" and left[-1] != right[-1]
        assert json.loads(left[-1]["content"])["controller_intervention"] == "forced"
        assert json.loads(right[-1]["content"])["controller_intervention"] == "forced"
    assert action_events == final.spent.actions

    request.node.user_properties.append(
        (
            "offline_canary",
            json.dumps(
                {
                    "plan": _DIGEST,
                    "sources_scored_one": len(source_rows),
                    "branches_scored_zero": len(restores),
                    "source_cut_bindings": len(bindings),
                    "actions": final.spent.actions,
                    "audited_request_bindings": len(request_bindings),
                    "models": {
                        model: total.model_dump(mode="json")
                        for model, total in totals.models.items()
                    },
                    "synthetic_settled_microusd": totals.settled_microusd,
                    "inference_requests_during_restore": 0,
                    "credential_headers": 0,
                    "real_inference_requests": 0,
                },
                sort_keys=True,
            ),
        )
    )
