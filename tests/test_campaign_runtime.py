"""Leased runtime evidence and offline structured provider accounting."""

import json
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from threading import Barrier

import pytest

from continuum.campaign import Attempt, Campaign, CampaignJob, CampaignPolicy, Usage, WorkerProfile
from continuum.campaign.runtime import (
    RUNTIME_IMPLEMENTATION,
    execute_runtime_attempt,
    reconcile_runtime_provider,
)
from continuum.execution import (
    ArtifactIntegrityError,
    BranchSpec,
    Deadline,
    Experiment,
    Intervention,
    LocalStore,
    Outcome,
    RestoreReceipt,
)
from continuum.inference import ProviderLimits, UncertainProviderResult
from continuum.integrations.structured_provider import (
    MockToolTransport,
    StructuredProviderFactory,
    StructuredProviderGateway,
    ToolRegistry,
    TransportReply,
)
from continuum.sdk_example import DEFAULT_PROFILE, builtin_registry
from continuum.v2 import CodecRegistry, DomainPayload, Invalid, Scored

_WORKER = WorkerProfile(implementations=(RUNTIME_IMPLEMENTATION,))
_MODEL = "fixture/campaign-allocation"
_ALLOWANCE = Usage(actions=1, model_requests=1, input_tokens=12, output_tokens=5)


class Allocation(DomainPayload):
    units: int


def _reply(call_id, units, usage, *, tool="allocate"):
    body = {
        "id": f"reply-{call_id}",
        "model": _MODEL,
        "choices": [
            {
                "index": 0,
                "finish_reason": "tool_calls",
                "message": {
                    "role": "assistant",
                    "tool_calls": [
                        {
                            "id": call_id,
                            "type": "function",
                            "function": {
                                "name": tool,
                                "arguments": json.dumps({"units": units}),
                            },
                        }
                    ],
                },
            }
        ],
    }
    if usage is not None:
        body["usage"] = usage
    return TransportReply(provider_request_id=f"mock-{call_id}", payload=json.dumps(body).encode())


def _setup(path, *, replies=None, transport_type=MockToolTransport):
    binding = builtin_registry().create(DEFAULT_PROFILE, path)
    policy = binding.policy
    gateway, transport = None, None
    alternative = next(iter(binding.alternatives.values()))
    if replies is not None:
        transport = transport_type([_reply("seed", 1, None), *replies])
        gateway = StructuredProviderGateway(
            path / "provider.sqlite3",
            transport,
            ProviderLimits(max_calls=10, max_token_exposure=200, prompt_reserve_per_request=12),
        )
        codecs = CodecRegistry()
        tools = ToolRegistry(codecs)
        tools.register("allocate", codecs.register("action", alternative.schema_ref, Allocation))
        policy = StructuredProviderFactory(
            gateway,
            tools,
            model=_MODEL,
            instruction="Allocate units in the offline fixture.",
            max_completion_tokens=5,
        )
    experiment = Experiment(LocalStore(path), binding.domain, policy, binding.evaluator)
    with experiment.record(1) as history:
        cut = history.capture(history.propose())
    intervention = (
        Intervention(kind="open")
        if replies is not None
        else Intervention(kind="alternative", payload=alternative)
    )
    plan = BranchSpec(
        experiment_id=experiment.experiment_id,
        parent_cut=cut,
        intervention=intervention,
        policy=experiment.policy_spec.identity,
        evaluator=experiment.evaluator_descriptor.identity,
        replicate=7,
    )
    return experiment, plan, gateway, transport


def _campaign(path, experiment, plan, *, allowance=_ALLOWANCE, **options):
    return Campaign.create(
        path,
        CampaignPolicy(budget=allowance, lease_ms=1000, workers=1, max_attempts=1),
        (
            CampaignJob(
                slot="allocation",
                plan=experiment.store.put(plan),
                implementation=RUNTIME_IMPLEMENTATION,
                allowance=allowance,
            ),
        ),
        **options,
    )


def _run(campaign, experiment):
    return campaign.run(_WORKER, lambda attempt: execute_runtime_attempt(attempt, experiment))


def test_leased_branch_result_and_admission_bind_the_runtime_evidence(tmp_path, monkeypatch):
    experiment, plan, _, _ = _setup(tmp_path)
    campaign = _campaign(tmp_path, experiment, plan)
    apply = experiment.domain.apply
    score = experiment.evaluator.score

    def admitted_apply(parts, action, deadline):
        assert any(event.kind == "action_admitted" for event in campaign.audit())
        assert experiment.audit()[-1].kind == "action_admitted"
        return apply(parts, action, deadline)

    def frozen_score(components):
        assert experiment.audit()[-1].kind == "frozen"
        return score(components)

    monkeypatch.setattr(experiment.domain, "apply", admitted_apply)
    monkeypatch.setattr(experiment.evaluator, "score", frozen_score)
    status = _run(campaign, experiment)

    assert status.succeeded == 1 and status.spent == Usage(actions=1)
    (accepted,) = campaign.results()
    outcome = campaign.store.get(Outcome, accepted.result.artifact)
    assert outcome.lineage.attempt_id == accepted.attempt_id
    assert outcome.lineage.branch_id == accepted.job.plan.digest
    assert campaign.store.get(BranchSpec, accepted.job.plan) == plan
    assert campaign.store.get(RestoreReceipt, outcome.restore_receipt).cut == plan.parent_cut
    assert isinstance(outcome.evaluation.result, Scored) and outcome.evaluation.result.scalar == 1
    assert [event.kind for event in experiment.audit() if event.lineage == outcome.lineage] == [
        "branch_created",
        "restore_succeeded",
        "proposed",
        "action_admitted",
        "observation",
        "frozen",
        "outcome",
        "closed",
    ]


@pytest.mark.parametrize("failure", ["restore", "action_budget", "evaluator", "plan"])
def test_failed_attempt_is_never_accepted_as_a_score(tmp_path, monkeypatch, failure):
    experiment, plan, _, _ = _setup(tmp_path)
    scored, applied = [], []
    apply = experiment.domain.apply

    def track_apply(parts, action, deadline):
        applied.append(action)
        return apply(parts, action, deadline)

    def fail_score(components):
        scored.append(components)
        raise ValueError("fixture evaluator failure")

    monkeypatch.setattr(experiment.domain, "apply", track_apply)
    monkeypatch.setattr(experiment.evaluator, "score", fail_score)
    allowance = _ALLOWANCE
    if failure == "restore":
        monkeypatch.setattr(experiment.domain, "probe", lambda *_: {"drifted": b"yes"})
    elif failure == "action_budget":
        allowance = Usage()
    elif failure == "plan":
        plan = plan.model_copy(update={"experiment_id": "exp_" + "0" * 32})
    campaign = _campaign(tmp_path, experiment, plan, allowance=allowance)

    status = _run(campaign, experiment)
    assert status.succeeded == 0
    (terminal,) = campaign.results()
    assert terminal.result.artifact is None
    assert len(applied) == len(scored) == int(failure == "evaluator")
    assert status.invalid == int(failure in ("restore", "plan"))
    assert status.evaluator_failed == int(failure == "evaluator")
    assert status.failed == int(failure == "action_budget")
    for event in experiment.audit():
        if event.kind == "outcome":
            outcome = experiment.store.get(Outcome, event.subject)
            assert isinstance(outcome.evaluation.result, Invalid)
    campaign.audit()


def test_concurrent_nominated_attempt_is_started_once(tmp_path, monkeypatch):
    experiment, plan, _, _ = _setup(tmp_path)
    duplicate = Experiment(
        LocalStore(tmp_path),
        experiment.domain,
        experiment.policy,
        experiment.evaluator,
        experiment_id=experiment.experiment_id,
    )
    ref = experiment.store.put(plan)
    ready = Barrier(2, timeout=10)
    attempt_id = "att_" + "f" * 32
    charges = []

    class Control:
        def __init__(self):
            self.deadline = Deadline.after(20)

        def check(self):
            self.deadline.check()

        def phase(self, _):
            self.check()

        def admit_action(self):
            self.check()
            charges.append(1)

    def execute(target):
        ready.wait()
        try:
            with target.fork_plan(ref, attempt_id=attempt_id, control=Control()) as session:
                return session.rollout()
        except ArtifactIntegrityError:
            return None

    with ThreadPoolExecutor(2) as workers:
        outcomes = list(workers.map(execute, (experiment, duplicate)))
    assert sum(item is not None for item in outcomes) == len(charges) == 1
    (winner,) = [outcome for outcome in outcomes if outcome is not None]
    with monkeypatch.context() as patch:
        patch.setattr("continuum.execution.runtime._id", lambda _: winner.lineage.trajectory_id)
        with pytest.raises(ArtifactIntegrityError, match="already started"):
            experiment.fork_plan(ref, attempt_id=attempt_id, control=Control())
    sibling = experiment.store.put(plan.model_copy(update={"replicate": plan.replicate + 1}))
    with pytest.raises(ArtifactIntegrityError):
        experiment.fork_plan(sibling, attempt_id=attempt_id, control=Control())
    assert sum(event.kind == "branch_created" for event in experiment.audit()) == 1


@pytest.mark.parametrize(
    ("reply", "settlement", "spent", "unresolved", "unattributed"),
    [
        (
            _reply("run", 3, {"prompt_tokens": 3, "completion_tokens": 1, "total_tokens": 4}),
            "complete",
            Usage(model_requests=1, input_tokens=3, output_tokens=1),
            Usage(),
            0,
        ),
        (
            _reply("run", 3, {"prompt_tokens": 3, "total_tokens": 7}),
            "partial",
            Usage(model_requests=1, input_tokens=3),
            Usage(output_tokens=5),
            4,
        ),
        (
            _reply("run", 3, None),
            "partial",
            Usage(model_requests=1),
            Usage(input_tokens=12, output_tokens=5),
            0,
        ),
        (
            UncertainProviderResult("synthetic interruption", provider_request_id="mock-run"),
            "unknown",
            Usage(),
            Usage(model_requests=1, input_tokens=12, output_tokens=5),
            0,
        ),
    ],
)
def test_observed_provider_settlement_survives_expired_attempt(
    tmp_path, monkeypatch, reply, settlement, spent, unresolved, unattributed
):
    @dataclass
    class Clock:
        now: int = 10_000_000_000

        def __call__(self):
            return self.now

    clock = Clock()
    experiment, plan, gateway, transport = _setup(tmp_path, replies=[reply])
    campaign = _campaign(tmp_path, experiment, plan, clock_ns=clock)
    send = MockToolTransport.send
    attempts = []

    def expire_before_reply(mock, *args):
        assert mock is transport
        (admission,) = [event for event in campaign.audit() if event.kind == "provider_admitted"]
        attempts.append(admission.attempt_id)
        assert campaign.provider_records(attempts[0])[0][1] is None
        clock.now += 2_000_000_000
        assert campaign.recover().failed == 1
        return send(mock, *args)

    def forbid_score(_):
        pytest.fail("expired attempt reached the evaluator")

    monkeypatch.setattr(MockToolTransport, "send", expire_before_reply)
    monkeypatch.setattr(experiment.evaluator, "score", forbid_score)
    status = _run(campaign, experiment)

    assert status.failed == 1 and status.succeeded == 0
    assert (status.spent, status.unresolved, status.unattributed_tokens) == (
        spent,
        unresolved,
        unattributed,
    )
    ((admitted, observed),) = campaign.provider_records(attempts[0])
    _, gateway_receipt = gateway.records()
    assert observed.status == settlement and observed.provider_request_id == "mock-run"
    assert gateway_receipt.client_request_id == admitted.client_request_id
    assert gateway_receipt.request.lineage.attempt_id == attempts[0]
    assert gateway_receipt.request.lineage.branch_id == experiment.store.put(plan).digest
    assert len(transport.requests) == 2
    assert not any(event.kind == "action_admitted" for event in experiment.audit())
    campaign.audit()


def test_managed_provider_budget_and_context_isolation(tmp_path):
    experiment, plan, gateway, transport = _setup(
        tmp_path,
        replies=[_reply("standalone", 3, {"prompt_tokens": 3, "completion_tokens": 1})],
    )
    campaign = _campaign(tmp_path, experiment, plan, allowance=Usage(actions=1))
    assert _run(campaign, experiment).failed == 1
    seed, rejected = gateway.records()
    assert rejected.status == "not_dispatched"
    assert len(transport.requests) == 1
    assert campaign.provider_records(rejected.request.lineage.attempt_id) == ()

    with experiment.record(1) as independent:
        outcome = independent.rollout()
    assert isinstance(outcome.evaluation.result, Scored)
    assert len(transport.requests) == 2
    assert len(gateway.records()) == 3 and gateway.records()[0] == seed
    assert campaign.status().spent == Usage()


def test_managed_provider_rejects_a_transport_subclass_before_send(tmp_path):
    class IndependentTransport(MockToolTransport):
        pass

    experiment, plan, gateway, transport = _setup(
        tmp_path, replies=[_reply("forbidden", 3, None)], transport_type=IndependentTransport
    )
    campaign = _campaign(tmp_path, experiment, plan)
    status = _run(campaign, experiment)
    assert status.failed == 1 and status.succeeded == 0
    assert len(transport.requests) == len(gateway.records()) == 1
    assert campaign.status().spent == Usage()


def test_managed_provider_rollout_accounts_for_exact_usage_and_accepts_verified_score(tmp_path):
    experiment, plan, gateway, transport = _setup(
        tmp_path,
        replies=[_reply("run", 3, {"prompt_tokens": 3, "completion_tokens": 1, "total_tokens": 4})],
    )
    campaign = _campaign(tmp_path, experiment, plan)
    status = _run(campaign, experiment)

    assert status.succeeded == 1 and status.unresolved == Usage()
    assert status.spent == Usage(actions=1, model_requests=1, input_tokens=3, output_tokens=1)
    (accepted,) = campaign.results()
    outcome = campaign.store.get(Outcome, accepted.result.artifact)
    assert isinstance(outcome.evaluation.result, Scored) and outcome.evaluation.result.scalar == 1
    ((admission, settlement),) = campaign.provider_records(accepted.attempt_id)
    receipt = gateway.records()[-1]
    assert (receipt.client_request_id, receipt.provider_request_id) == (
        admission.client_request_id,
        settlement.provider_request_id,
    )
    assert receipt.request.lineage == outcome.lineage
    assert len(transport.requests) == 2
    campaign.audit()


@pytest.mark.parametrize("tokens", [3, 30])
def test_rejected_tool_reply_preserves_counts_and_provider_overage(tmp_path, tokens):
    reply = _reply(
        "rejected",
        3,
        {"prompt_tokens": tokens, "completion_tokens": 1, "total_tokens": tokens + 1},
        tool="unregistered",
    )
    experiment, plan, gateway, _ = _setup(tmp_path, replies=[reply])
    campaign = _campaign(tmp_path, experiment, plan)
    status = _run(campaign, experiment)

    assert status.failed == 1 and status.succeeded == 0 and status.unresolved == Usage()
    assert status.spent == Usage(model_requests=1, input_tokens=tokens, output_tokens=1)
    assert status.provider_overage == (tokens > 12)
    receipt = gateway.records()[-1]
    ((_, settlement),) = campaign.provider_records(receipt.request.lineage.attempt_id)
    assert settlement.status == ("over_budget" if tokens > 12 else "complete")
    assert not any(event.kind == "action_admitted" for event in experiment.audit())
    campaign.audit()


def test_gateway_settlement_reconciles_after_campaign_transaction_interruption(
    tmp_path, monkeypatch
):
    experiment, plan, gateway, _ = _setup(
        tmp_path, replies=[_reply("run", 3, {"prompt_tokens": 3, "completion_tokens": 1})]
    )
    campaign = _campaign(tmp_path, experiment, plan)
    send = MockToolTransport.send

    def pending_receipt(mock, wire, client, deadline, cancelled):
        receipt = gateway.records()[-1]
        attempt_id = receipt.request.lineage.attempt_id
        assert receipt.client_request_id == client and receipt.status == "admitted"
        assert not reconcile_runtime_provider(
            campaign, gateway, attempt_id=attempt_id, client_request_id=client
        )
        assert campaign.provider_records(attempt_id)[0][1] is None
        return send(mock, wire, client, deadline, cancelled)

    def interrupt_campaign_settlement(_attempt, ticket, _settlement):
        receipt = gateway.records()[-1]
        assert receipt.client_request_id == ticket.client_request_id and receipt.status == "missing"
        assert campaign.provider_records(ticket.attempt_id)[0][1] is None
        raise OSError("injected failure after gateway commit, before campaign settlement")

    monkeypatch.setattr(MockToolTransport, "send", pending_receipt)
    monkeypatch.setattr(Attempt, "settle_provider", interrupt_campaign_settlement)
    status = _run(campaign, experiment)
    assert status.failed == 1 and status.spent == Usage()
    assert status.unresolved == Usage(model_requests=1, input_tokens=12, output_tokens=5)
    seed, receipt = gateway.records()
    attempt_id = receipt.request.lineage.attempt_id

    with pytest.raises(ArtifactIntegrityError):
        reconcile_runtime_provider(
            campaign, gateway, attempt_id=attempt_id, client_request_id=seed.client_request_id
        )
    for _ in range(2):
        assert reconcile_runtime_provider(
            campaign, gateway, attempt_id=attempt_id, client_request_id=receipt.client_request_id
        )
        status = campaign.status()
        assert status.failed == 1 and status.unresolved == Usage()
        assert status.spent == Usage(model_requests=1, input_tokens=3, output_tokens=1)
    assert sum(event.kind == "provider_settled" for event in campaign.audit()) == 1


def test_cancel_after_provider_reservation_releases_confirmed_nondispatch(tmp_path, monkeypatch):
    experiment, plan, gateway, transport = _setup(tmp_path, replies=[_reply("run", 3, None)])
    # Keep the lease live while this test injects cancellation after admission.
    campaign = _campaign(tmp_path, experiment, plan, clock_ns=lambda: 0)
    reserve = Attempt.admit_provider

    def cancel_after_reserve(attempt, admission):
        ticket = reserve(attempt, admission)
        campaign.cancel()
        return ticket

    monkeypatch.setattr(Attempt, "admit_provider", cancel_after_reserve)
    status = _run(campaign, experiment)
    assert status.cancelled == 1 and status.succeeded == 0
    assert status.spent == status.unresolved == Usage()
    receipt = gateway.records()[-1]
    ((_, settlement),) = campaign.provider_records(receipt.request.lineage.attempt_id)
    assert receipt.status == settlement.status == "not_dispatched"
    assert len(transport.requests) == 1
    campaign.audit()


@pytest.mark.parametrize("stage", ["probe", "apply", "score"])
def test_cancel_during_callback_fences_following_effects_and_publications(
    tmp_path, monkeypatch, stage
):
    experiment, plan, _, _ = _setup(tmp_path)
    campaign = _campaign(tmp_path, experiment, plan)
    callbacks = []

    def callback(name, original):
        def invoke(*args):
            callbacks.append(name)
            result = original(*args)
            if name == stage:
                campaign.cancel()
            return result

        return invoke

    for owner, name in (
        (experiment.domain, "probe"),
        (experiment.domain, "apply"),
        (experiment.evaluator, "score"),
    ):
        monkeypatch.setattr(owner, name, callback(name, getattr(owner, name)))

    status = _run(campaign, experiment)
    assert status.cancelled == 1 and status.succeeded == 0
    assert status.spent == Usage(actions=int(stage in ("apply", "score")))
    expected = ("probe", "apply", "score")
    assert callbacks == list(expected[: expected.index(stage) + 1])
    for event in experiment.audit():
        if event.kind == "outcome":
            assert isinstance(
                experiment.store.get(Outcome, event.subject).evaluation.result, Invalid
            )
    campaign.audit()
