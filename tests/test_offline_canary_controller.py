"""Exercise the registered offline controller against the actual injected HTTP boundary."""

import json
from dataclasses import dataclass, replace
from types import SimpleNamespace

import pytest
from test_prime_canary_workflow import (
    _BUNDLE,
    _DIGEST,
    _TABULAR,
    _UTC_NS,
    _Fixture,
    _synthetic_http,
)
from test_prime_inference import _HTTP, _fixture_transport, _Response, reply

from continuum.campaign import (
    Attempt,
    AttemptResult,
    Campaign,
    CampaignPolicy,
    Usage,
    WorkerProfile,
)
from continuum.campaign._canary import CanarySlot
from continuum.campaign.canary import create_canary_campaign
from continuum.campaign.canary_controller import CanaryExecution, OfflineCanaryController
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
from continuum.core.errors import ArtifactIntegrityError, ConfigError, LeaseLost
from continuum.execution import BranchSpec, Deadline, Outcome
from continuum.execution.records import CheckpointManifest
from continuum.research.canary_tasks import load_canary_task
from continuum.research.live_plan import CANARY_MODELS, CanaryPlan, Slot, verify
from continuum.v2 import ActionEnvelope, Scored, bytes_identity

_SOURCES = WorkerProfile(implementations=(PRIME_SOURCE_IMPLEMENTATION,))


@dataclass
class _Clock:
    seconds: float = 0.0
    lease_ns: int = 0
    utc_ns: int = _UTC_NS

    def monotonic(self):
        return self.seconds

    def monotonic_ns(self):
        return self.lease_ns


class _TimedResponse(_Response):
    def __init__(self, data, callback):
        super().__init__(data)
        self.callback = callback

    def __enter__(self):
        self.callback()
        return super().__enter__()


def _reply(model, index, tool, arguments):
    value = reply(model, f"controller-{index}")
    value["choices"][0]["message"]["tool_calls"][0]["function"] = {
        "name": tool,
        "arguments": json.dumps(arguments),
    }
    return value


@dataclass
class _Harness:
    campaign: Campaign
    plan: CanaryPlan
    clock: _Clock
    rows: tuple[Slot, ...]
    fixtures: dict[str, _Fixture]
    experiments: dict[str, str]

    def controller(self, campaign=None):
        campaign = self.campaign if campaign is None else campaign
        registrations = {}
        for sample, fixture in self.fixtures.items():
            experiment, _ = fixture.experiment(
                campaign.store, self.plan.protocol, experiment_id=self.experiments[sample]
            )
            registrations[sample] = CanaryExecution(fixture.task, experiment, fixture.transport)
        return OfflineCanaryController(campaign, registrations, expected_digest=_DIGEST)

    def reopen(self):
        return Campaign(self.campaign.path, clock_ns=self.clock.monotonic_ns)

    def request_count(self):
        return sum(len(fixture.http.requests) for fixture in self.fixtures.values())


@pytest.fixture
def controller_fixture(tmp_path, monkeypatch):
    clock = _Clock()
    monkeypatch.setattr("continuum.execution.protocols.monotonic", clock.monotonic)
    monkeypatch.setattr(
        "continuum.campaign._money.time", SimpleNamespace(time_ns=lambda: clock.utc_ns)
    )

    def unexpected_live(_timeout):
        raise AssertionError("the controller cannot open live HTTPS")

    monkeypatch.setattr("continuum.integrations.prime_inference._open_https", unexpected_live)

    def build(http_for=None, *, lease_ms=60_000, reviewed_wire=True):
        plan = verify(_BUNDLE, _DIGEST)
        assert isinstance(plan, CanaryPlan) and not plan.effective_dispatch_authorized
        (stage,) = plan.stages
        rows = tuple(
            decode(Slot, wire) for wire in (_BUNDLE / "slots.jsonl").read_bytes().splitlines()
        )
        roots = {root.root_identity(): root.name for root in plan.roots}
        quotes = {quote.model: quote for quote in stage.quotes}
        path = tmp_path / "controller"
        store = Campaign(path).store
        plans = {}
        fixtures = {}
        experiments = {}
        limits = {}
        for index, row in enumerate(row for row in rows if row.arm is None):
            root = roots[row.root]
            http = (
                _synthetic_http(row.model, root) if http_for is None else http_for(row, root, clock)
            )
            transport = _fixture_transport(row.model, http, canary=reviewed_wire)
            task = load_canary_task(root, swg_directory=_TABULAR)
            fixture = _Fixture(task, transport, http, tmp_path / f"provider-{index}.sqlite3")
            experiment, _ = fixture.experiment(store, plan.protocol)
            fixtures[row.sample] = fixture
            experiments[row.sample] = experiment.experiment_id
            plans[row.sample] = PrimeSourcePlan(
                experiment_id=experiment.experiment_id,
                policy=experiment.policy_spec.identity,
                evaluator=experiment.evaluator_descriptor.identity,
                actions=plan.protocol.source_actions,
            )
            limits[row.model] = MonetaryModelLimit(
                model=row.model,
                profile_digest=transport.profile.identity,
                tariff=prime_tariff(transport.profile),
                cap_microusd=quotes[row.model].conditional_token_only_microusd,
                max_requests=stage.request_admissions_per_model,
                max_input_tokens=plan.protocol.input_admission_tokens,
                max_output_tokens=plan.protocol.output_admission_tokens_including_reasoning,
                max_in_flight=stage.proposed_concurrency_per_model,
            )
        policy = CampaignPolicy(
            budget=Usage(actions=56, model_requests=48, input_tokens=288_000, output_tokens=96_000),
            workers=1,
            max_attempts=1,
            lease_ms=lease_ms,
            money=MonetaryPolicy(
                stage="canary",
                run_id="offline-controller-controls",
                plan_digest=_DIGEST,
                approval_digest=bytes_identity(b"injected transport controller test only"),
                billing_alias="personal",
                cap_microusd=stage.proposed_cap_microusd,
                max_requests=stage.request_admissions,
                not_before_utc_ns=_UTC_NS,
                expires_utc_ns=_UTC_NS + stage.proposed_wall_seconds * 10**9,
                models=tuple(limits[model] for model in CANARY_MODELS),
            ),
        )
        campaign = create_canary_campaign(
            path,
            policy=policy,
            plan_root=_BUNDLE,
            expected_digest=_DIGEST,
            source_plans=plans,
            clock_ns=clock.monotonic_ns,
        )
        return _Harness(campaign, plan, clock, rows, fixtures, experiments)

    return build


def test_first_eligible_cut_and_partial_branch_restart_keep_exact_roster(
    controller_fixture, monkeypatch, tmp_path
):
    harness = controller_fixture()
    harness.controller().run_sources()
    assert harness.request_count() == 12
    assert harness.campaign.canary_bindings() == ()
    assert harness.campaign.status().queued == 8

    campaign = harness.reopen()
    sample, registered = next(iter(harness.fixtures.items()))
    harness.fixtures[sample] = replace(
        registered, provider_path=tmp_path / "misbound-gateway.sqlite3"
    )
    try:
        with pytest.raises(ArtifactIntegrityError):
            harness.controller(campaign).run_branches()
        assert harness.request_count() == 12 and campaign.canary_bindings() == ()
    finally:
        harness.fixtures[sample] = registered

    restarted = harness.controller(campaign)
    restarted.bind_sources()
    bindings = campaign.canary_bindings()
    assert len(bindings) == 4 and harness.request_count() == 12
    source_samples = {row.source: row.sample for row in harness.rows if row.arm is None}
    for binding in bindings:
        assert binding.cut is not None and binding.alternative is not None
        cut = campaign.store.get(CheckpointManifest, binding.cut)
        assert cut.remaining_actions == 6 and cut.history_head is None
        original = campaign.store.get(ActionEnvelope, cut.proposal)
        fixture = harness.fixtures[source_samples[binding.source]]
        alternative = campaign.store.get(BranchSpec, binding.alternative).intervention.payload
        assert alternative == fixture.task.first_alternative(original.payload, Deadline.after(5))

    original_complete = Campaign.complete
    execute_branch = OfflineCanaryController._execute_branch

    def check_live_denial_then_execute(self, attempt):
        slot = campaign.store.get(CanarySlot, attempt.lease.job.plan)
        sample = source_samples[slot.source]
        fixture = harness.fixtures[sample]
        experiment, _ = fixture.experiment(
            campaign.store, harness.plan.protocol, experiment_id=harness.experiments[sample]
        )
        before = harness.request_count()
        live = SimpleNamespace(profile=fixture.transport.profile, offline=False)
        with pytest.raises(ConfigError, match="only offline transport"):
            execute_runtime_attempt(attempt, experiment, prime_transport=live)
        assert harness.request_count() == before
        assert campaign.provider_records(attempt.lease.attempt_id) == ()
        return execute_branch(self, attempt)

    def commit_then_interrupt(self, lease, result, **kwargs):
        original_complete(self, lease, result, **kwargs)
        if lease.job.implementation == PRIME_RUNTIME_IMPLEMENTATION:
            raise RuntimeError("injected interruption after the first durable branch")

    with monkeypatch.context() as scoped:
        scoped.setattr(Campaign, "complete", commit_then_interrupt)
        scoped.setattr(OfflineCanaryController, "_execute_branch", check_live_denial_then_execute)
        with pytest.raises(RuntimeError, match="first durable branch"):
            restarted.run_branches()
    assert campaign.status().succeeded == 5
    assert harness.request_count() == 15
    assert campaign.status().queued == 7

    final = harness.reopen()
    controller = harness.controller(final)
    report = controller.run()
    assert controller.audit() == report
    assert final.canary_bindings() == bindings
    assert len(report.sources) == 4
    for source in report.sources:
        assert source.accepted_source_tool_continuation
        (decision,) = source.decisions
        assert decision.reason == "eligible" and decision.remaining_actions == 6
        assert source.cut == decision.checkpoint
        requests = harness.fixtures[source.source_sample].http.requests
        left, right = (json.loads(requests[position][2])["messages"] for position in (3, 6))
        assert left[:-1] == right[:-1]
        assert left[-1] != right[-1]
        assert json.loads(left[-1]["content"])["controller_intervention"] == "forced"
        assert json.loads(right[-1]["content"])["controller_intervention"] == "forced"
        assert not any(message.get("role") == "tool" for message in left[:-1])
    status = final.status()
    assert (status.planned, status.succeeded, status.attempts, status.queued) == (12, 12, 12, 0)
    assert status.spent.actions == 44 and status.spent.model_requests == 36
    assert harness.request_count() == 36
    admissions = final.canary_request_bindings()
    planned = {item for row in harness.rows for item in row.request_admissions}
    used = {admission.frozen_request_admission for admission in admissions}
    assert len(planned) == 48 and len(admissions) == len(used) == 36
    assert used <= planned and len(planned - used) == 12
    assert set(report.unused_request_admissions) == planned - used
    before = final.audit()
    assert harness.controller(harness.reopen()).run() == report
    assert final.audit() == before and harness.request_count() == 36


def test_successful_immediate_submission_leaves_two_unavailable_siblings(controller_fixture):
    submitted = None

    def http_for(row, root, _clock):
        nonlocal submitted
        if submitted is None and root == "development-calculator":
            submitted = row
            return _HTTP([_Response(_reply(row.model, 0, "submit", {"value": 22}))])
        return _synthetic_http(row.model, root)

    harness = controller_fixture(http_for)
    controller = harness.controller()
    report = controller.run()
    assert submitted is not None
    binding = next(
        item for item in harness.campaign.canary_bindings() if item.source == submitted.source
    )
    assert binding.cut is None and binding.original is None and binding.alternative is None
    source_audit = next(item for item in report.sources if item.source_sample == submitted.sample)
    (decision,) = source_audit.decisions
    assert decision.reason == "terminal_submission" and decision.alternative is None
    assert not source_audit.accepted_source_tool_continuation
    source_results = [
        result
        for result in harness.campaign.results()
        if harness.campaign.store.get(CanarySlot, result.job.plan).source == submitted.source
    ]
    (source,) = [
        result
        for result in source_results
        if result.job.implementation == PRIME_SOURCE_IMPLEMENTATION
    ]
    assert harness.campaign.store.get(Outcome, source.result.artifact).evaluation.result == Scored(
        scalar=1,
        success=True,
    )
    assert harness.campaign.status().invalid == 2
    assert harness.campaign.status().queued == 0
    assert len(harness.fixtures[submitted.sample].http.requests) == 1
    planned_siblings = {
        row.sample for row in harness.rows if row.source == submitted.source and row.arm
    }
    absent = [row for row in report.slots if row.sample in planned_siblings]
    assert len(absent) == 2 and {row.reason for row in absent} == {"canary_missing_cut"}
    assert controller.audit() == report


def test_audit_refuses_a_later_first_published_cut(controller_fixture, tmp_path):
    harness = controller_fixture()
    campaign = harness.campaign
    lease = campaign.claim(_SOURCES)
    assert lease is not None
    slot = campaign.store.get(CanarySlot, lease.job.plan)
    fixture = harness.fixtures[slot.sample]
    experiment, _ = fixture.experiment(
        campaign.store, harness.plan.protocol, experiment_id=harness.experiments[slot.sample]
    )

    def later(session):
        session.step(session.propose())
        session.capture(session.propose())

    result = execute_prime_source(
        Attempt(campaign, lease, tmp_path, campaign.policy().lease_ms),
        experiment,
        fixture.transport,
        observe=later,
    )
    campaign.complete(lease, result)
    with pytest.raises(ArtifactIntegrityError):
        harness.controller(campaign).bind_sources()
    assert campaign.canary_bindings() == ()


def test_expired_stage_reports_all_unspent_admissions_without_http(controller_fixture):
    harness = controller_fixture()
    harness.clock.utc_ns += 1_800_000_000_000
    report = harness.controller().run()
    assert report.status.planned == report.status.queued == 12
    assert len(report.slots) == 12
    assert not report.request_bindings and len(report.unused_request_admissions) == 48
    assert report.status.attempts == harness.request_count() == 0


def test_unreviewed_wire_settings_are_rejected_before_claim(controller_fixture):
    harness = controller_fixture(reviewed_wire=False)
    with pytest.raises(ConfigError, match="reviewed wire settings"):
        harness.controller()
    assert harness.request_count() == harness.campaign.monetary_status().admissions == 0


@pytest.mark.parametrize(
    ("seconds_per_reply", "seconds_per_action", "reason", "admissions", "actions"),
    [(5.1, 0, "proposal_timeout", 1, 0), (4.8, 0.5, "operation_timeout", 6, 5)],
    ids=["proposal-limit", "cumulative-job-limit"],
)
def test_post_dispatch_deadline_keeps_exposure_and_stops_admissions(
    controller_fixture,
    monkeypatch,
    seconds_per_reply,
    seconds_per_action,
    reason,
    admissions,
    actions,
):
    def http_for(row, root, clock):
        tool, arguments = (
            ("lookup", {"register": "a"})
            if root == "development-calculator"
            else ("read_visible_asset", {"path": "data/inventory.csv"})
        )

        def delay():
            clock.seconds += seconds_per_reply

        return _HTTP(
            [_TimedResponse(_reply(row.model, index, tool, arguments), delay) for index in range(6)]
        )

    harness = controller_fixture(http_for)

    def timed_apply(original):
        def apply(domain, participants, action, deadline):
            harness.clock.seconds += seconds_per_action
            return original(domain, participants, action, deadline)

        return apply

    for domain_type in {type(fixture.task.domain) for fixture in harness.fixtures.values()}:
        monkeypatch.setattr(domain_type, "apply", timed_apply(domain_type.apply))

    harness.controller().run()
    assert harness.request_count() == admissions
    campaign = harness.reopen()
    evidence = campaign.canary_missing_sources()
    assert len(evidence) == 2 and {row.source_reason for row in evidence} == {reason}
    assert {row.source_status for row in evidence} == {"cancelled"}
    assert campaign.status().spent.actions == actions
    prior = campaign.monetary_status()
    assert prior.admissions == admissions and prior.unresolved_microusd > 0
    assert prior.blocked and prior.reserved_microusd == 0 and prior.in_flight == 0
    harness.controller(campaign).run()
    assert harness.request_count() == admissions
    assert campaign.monetary_status() == prior


class _InterruptedSettlement(BaseException):
    pass


@pytest.mark.parametrize("uncertain", [False, True], ids=["known-receipt", "unknown-receipt"])
def test_restart_reconciles_matching_receipt_and_fences_expired_source(
    controller_fixture, monkeypatch, uncertain
):
    def http_for(row, root, _clock):
        http = _synthetic_http(row.model, root)
        if uncertain:
            http._queue[0] = _Response(b"synthetically malformed completion")
        return http

    harness = controller_fixture(http_for, lease_ms=5_000)
    leases = []
    old_claim = Campaign.claim

    def observe_lease(self, *args, **kwargs):
        lease = old_claim(self, *args, **kwargs)
        if lease is not None:
            leases.append(lease)
        return lease

    def crash_after_gateway_receipt(self, ticket, settlement):
        raise _InterruptedSettlement

    with monkeypatch.context() as scoped:
        scoped.setattr(Campaign, "claim", observe_lease)
        scoped.setattr(Campaign, "settle_provider", crash_after_gateway_receipt)
        with pytest.raises(_InterruptedSettlement):
            harness.controller().run_sources()
    (old_lease,) = leases
    assert harness.request_count() == 1
    (admitted,) = harness.campaign.canary_request_bindings()
    assert harness.campaign.status().active == 1
    assert harness.campaign.monetary_status().reserved_microusd > 0

    harness.clock.lease_ns += 5_001_000_000
    campaign = harness.reopen()
    campaign.recover()
    evidence = campaign.canary_missing_sources()
    assert len(evidence) == 2 and {row.source_reason for row in evidence} == {"lease_expired"}
    assert {row.source_attempt for row in evidence} == {old_lease.attempt_id}
    with pytest.raises(LeaseLost):
        campaign.complete(old_lease, AttemptResult(status="failed", reason="stale_publish"))

    assert campaign.monetary_status().unresolved_microusd > 0
    controller = harness.controller(campaign)
    report = controller.run()
    assert controller.audit() == report
    if uncertain:
        assert campaign.monetary_status().blocked and harness.request_count() == 1
        assert campaign.monetary_status().unresolved_microusd > 0
    else:
        assert campaign.status().succeeded == 9 and campaign.status().queued == 0
        assert harness.request_count() == 28
        assert campaign.monetary_status().unresolved_microusd == 0
    bindings = campaign.canary_request_bindings()
    assert (
        sum(row.frozen_request_admission == admitted.frozen_request_admission for row in bindings)
        == 1
    )
    assert sum(row.attempt_id == old_lease.attempt_id for row in bindings) == 1
