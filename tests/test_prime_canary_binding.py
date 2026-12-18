"""Deferred canary bindings under the existing scheduler and monetary ledger."""

import sqlite3
from pathlib import Path
from types import SimpleNamespace

import pytest
from test_prime_inference import _runtime_fixture
from test_prime_provider_money import _admission

from continuum.campaign import (
    PHASES,
    Attempt,
    AttemptResult,
    Campaign,
    CampaignPolicy,
    ProviderSettlement,
    Usage,
    WorkerProfile,
)
from continuum.campaign._canary import CanarySlot, slot_name
from continuum.campaign.canary import create_canary_campaign
from continuum.campaign.monetary import MonetaryEvidence, MonetaryModelLimit, MonetaryPolicy
from continuum.campaign.runtime import (
    PRIME_RUNTIME_IMPLEMENTATION,
    PRIME_SOURCE_IMPLEMENTATION,
    PrimeSourcePlan,
    execute_prime_source,
    execute_runtime_attempt,
    prime_tariff,
)
from continuum.core.canonical import decode
from continuum.core.errors import ArtifactIntegrityError, BudgetExceeded, ConfigError
from continuum.execution import BranchSpec, Experiment, Outcome
from continuum.research.live_plan import Slot
from continuum.v2 import Scored, bytes_identity, record_identity

_BUNDLE = (
    Path(__file__).resolve().parents[1]
    / "docs/research/experiments/live-credit-assignment/deepseek-canary/frozen-plan"
)
_DIGEST = "sha256:23e93f0f5c442af33cc925b24b35cd0e6958a86382fc2ada325452924090a726"
_UTC_NS = 1_800_000_000_000_000_000
_SOURCES = WorkerProfile(implementations=(PRIME_SOURCE_IMPLEMENTATION,))
_BRANCHES = WorkerProfile(implementations=(PRIME_RUNTIME_IMPLEMENTATION,))


@pytest.fixture
def stage(tmp_path, monkeypatch):
    monkeypatch.setattr("continuum.execution.protocols.monotonic", lambda: 0.0)
    monkeypatch.setattr("continuum.campaign._money.time", SimpleNamespace(time_ns=lambda: _UTC_NS))
    root = tmp_path / "stage"
    store = Campaign(root).store
    rows = [decode(Slot, row) for row in (_BUNDLE / "slots.jsonl").read_bytes().splitlines()]
    experiments = {}
    sources = {}
    limits = {}
    scenarios = {}
    for index, row in enumerate(slot for slot in rows if slot.arm is None):
        resources = tmp_path / f"source-{index}"
        resources.mkdir()
        sequence = [
            ("accepted-prefix", "read"),
            ("pending-source-selection", "read"),
            ("historical-submit", "bad"),
        ]
        for continuation in rows:
            if continuation.source == row.source and continuation.arm == "original":
                sequence.extend((f"bounded-step-{step}", "read") for step in range(3))
            if continuation.source == row.source and continuation.arm == "alternative-a":
                sequence.append(("alternative-submit", "good"))
        scenario = _runtime_fixture(resources, row.model, sequence, canary=True)
        existing, transport, _, _, _ = scenario
        experiment = Experiment(store, existing.domain, existing.policy, existing.evaluator)
        experiments[row.source] = experiment
        scenarios[row.source] = scenario
        sources[row.sample] = PrimeSourcePlan(
            experiment_id=experiment.experiment_id,
            policy=experiment.policy_spec.identity,
            evaluator=experiment.evaluator_descriptor.identity,
            actions=6,
        )
        limits[row.model] = MonetaryModelLimit(
            model=row.model,
            profile_digest=transport.profile.identity,
            tariff=prime_tariff(transport.profile),
            cap_microusd=400_000,
            max_requests=24,
            max_input_tokens=6000,
            max_output_tokens=2000,
        )
    policy = CampaignPolicy(
        budget=Usage(actions=56, model_requests=48, input_tokens=288_000, output_tokens=96_000),
        max_attempts=1,
        lease_ms=10_000,
        money=MonetaryPolicy(
            stage="canary",
            run_id="offline-cut-binding",
            plan_digest=_DIGEST,
            approval_digest=bytes_identity(b"offline verification fixture"),
            billing_alias=next(iter(scenarios.values()))[1].profile.billing_alias,
            cap_microusd=5_000_000,
            max_requests=48,
            not_before_utc_ns=_UTC_NS,
            expires_utc_ns=_UTC_NS + 60_000_000_000,
            models=tuple(limits.values()),
        ),
    )
    campaign = create_canary_campaign(
        root,
        policy=policy,
        plan_root=_BUNDLE,
        expected_digest=_DIGEST,
        source_plans=sources,
        clock_ns=lambda: 0,
    )
    return campaign, rows, experiments, scenarios


def test_fresh_cuts_bind_and_reopen_under_one_authority(stage, monkeypatch):
    campaign, rows, experiments, scenarios = stage
    first = next(row for row in rows if row.arm is None)
    assert campaign.claim(_BRANCHES) is None
    assert campaign.next_claim_delay(_BRANCHES) is None
    with pytest.raises(ConfigError, match="accepted campaign result"):
        campaign.bind_canary_source(first.sample, cut=None)
    cuts = {}

    def source(attempt):
        slot, _ = campaign.canary_execution_plan(attempt.lease)
        _, transport, _, _, _ = scenarios[slot.source]

        def capture(session):
            session.step(session.propose())
            cuts[slot.source] = session.capture(session.propose())

        return execute_prime_source(attempt, experiments[slot.source], transport, observe=capture)

    source_status = campaign.run(_SOURCES, source)
    assert source_status.succeeded == 4 and source_status.queued == 8
    assert campaign.monetary_status().admissions == 12
    assert campaign.claim(_BRANCHES) is None
    requested = [row for row in rows if row.arm is None]
    first, second = requested[:2]
    with pytest.raises(ArtifactIntegrityError, match="first published cut"):
        campaign.bind_canary_source(first.sample, cut=cuts[second.source])
    append = campaign._append

    def interrupted(*args, **kwargs):
        append(*args, **kwargs)
        raise OSError("simulated exit after binding event, before relational index")

    with monkeypatch.context() as fault:
        fault.setattr(campaign, "_append", interrupted)
        with pytest.raises(OSError, match="simulated exit"):
            campaign.bind_canary_source(
                first.sample, cut=cuts[first.source], alternative=scenarios[first.source][4]
            )
    campaign = Campaign(campaign.path, clock_ns=lambda: 0)
    assert campaign.canary_bindings() == ()
    assert not any(event.kind == "canary_source_bound" for event in campaign.audit())
    assert campaign.claim(_BRANCHES) is None
    for row in requested:
        alternate = scenarios[row.source][4]
        bound = campaign.bind_canary_source(row.sample, cut=cuts[row.source], alternative=alternate)
        assert (
            campaign.bind_canary_source(row.sample, cut=cuts[row.source], alternative=alternate)
            == bound
        )
        with pytest.raises(ArtifactIntegrityError, match="already bound differently"):
            campaign.bind_canary_source(row.sample, cut=cuts[row.source])
    assert len(campaign.canary_bindings()) == 4
    assert campaign.status().attempts == 4

    resumed = Campaign(campaign.path, clock_ns=lambda: 0)
    assert resumed.canary_bindings() == campaign.canary_bindings()

    def branch(attempt):
        slot, plan = resumed.canary_execution_plan(attempt.lease)
        assert resumed.store.get(BranchSpec, plan).action_limit == 4
        _, transport, _, _, _ = scenarios[slot.source]
        return execute_runtime_attempt(attempt, experiments[slot.source], prime_transport=transport)

    status = resumed.run(_BRANCHES, branch)
    assert status.campaign_id == source_status.campaign_id
    assert status.succeeded == status.attempts == 12
    totals = resumed.monetary_status()
    assert totals.admissions == 28
    assert totals.unresolved_microusd == totals.reserved_microusd == 0
    events = resumed.audit()
    assert sum(event.kind == "canary_source_bound" for event in events) == 4
    assert sum(event.kind == "provider_dispatch_attempted" for event in events) == 28
    projected = resumed.canary_request_bindings()
    assert len(projected) == len({row.frozen_request_admission for row in projected}) == 28
    for row in rows:
        admitted = [request for request in projected if request.sample == row.sample]
        assert [request.frozen_request_admission for request in admitted] == list(
            row.request_admissions[: len(admitted)]
        )
        assert all(request.model == row.model for request in admitted)
    by_sequence = {event.sequence: event for event in events}
    assert all(
        by_sequence[request.event_sequence].provider_request == request.client_request_id
        for request in projected
    )
    for accepted in resumed.results():
        slot = resumed.store.get(CanarySlot, accepted.job.plan)
        if slot.arm is None:
            continue
        outcome = resumed.store.get(Outcome, accepted.result.artifact)
        score = outcome.evaluation.result
        assert outcome.parent_cut == cuts[slot.source]
        assert isinstance(score, Scored)
        assert (score.scalar, outcome.remaining_actions) == (
            (0, 0) if slot.arm == "original" else (1, 2)
        )
        providers = resumed.provider_records(accepted.attempt_id)
        assert len(providers) == (3 if slot.arm == "original" else 1)
        assert {admission.model for admission, _ in providers} == {slot.model}
    for source_id, experiment in experiments.items():
        assert experiment.audit()
        _, _, gateway, http, _ = scenarios[source_id]
        assert len(gateway.records()) == len(http.requests) == 7
        assert all("Authorization" not in headers for _, _, _, headers in http.requests)
        assert all(b"pending-source-selection" not in wire for _, _, wire, _ in http.requests[3:])

    with sqlite3.connect(resumed.path / "campaign.sqlite3") as database:
        database.execute("DELETE FROM canary_bindings WHERE source=?", (first.source,))
    with pytest.raises(ArtifactIntegrityError, match="binding"):
        resumed.audit()


def test_canary_refuses_cross_model_and_live_transport_before_admission(stage):
    campaign, _, experiments, scenarios = stage
    lease = campaign.claim(_SOURCES)
    assert lease is not None
    slot, _ = campaign.canary_execution_plan(lease)
    experiment = experiments[slot.source]
    _, transport, _, _, _ = scenarios[slot.source]
    money = campaign.policy().money
    wrong_model = next(
        index for index, model in enumerate(money.models) if model.model != slot.model
    )
    wrong_transport = next(
        scenario[1] for scenario in scenarios.values() if scenario[1].profile.model != slot.model
    )
    attempt = Attempt(campaign, lease, campaign.path, 10_000)
    with pytest.raises(ConfigError, match="reviewed canary slot"):
        execute_prime_source(attempt, experiment, wrong_transport)
    live = SimpleNamespace(profile=transport.profile, offline=False)
    with pytest.raises(ConfigError, match="only offline transport"):
        execute_prime_source(attempt, experiment, live)
    campaign.advance(lease, *PHASES[:3])
    admission = _admission(money, "cross-model-request", model_index=wrong_model).model_copy(
        update={"output_tokens": 12}
    )
    with pytest.raises(ConfigError, match="outside its frozen canary slot"):
        campaign.admit_provider(lease, admission)
    assert campaign.provider_records(lease.attempt_id) == ()
    assert campaign.monetary_status().admissions == 0
    assert "provider_admitted" not in {event.kind for event in campaign.audit()}


def test_missing_cut_invalidates_its_two_declared_siblings_without_dispatch(stage):
    campaign, _, experiments, scenarios = stage
    source_lease = campaign.claim(_SOURCES)
    assert source_lease is not None
    source, _ = campaign.canary_execution_plan(source_lease)
    experiment = experiments[source.source]
    _, transport, _, http, _ = scenarios[source.source]
    outcome = execute_prime_source(
        Attempt(campaign, source_lease, campaign.path, 10_000), experiment, transport
    )
    campaign.complete(source_lease, outcome)
    receipt = campaign.bind_canary_source(source.sample, cut=None)
    assert receipt.cut is None and receipt.original is None and receipt.alternative is None
    assert campaign.canary_bindings() == (receipt,)
    status = campaign.run(
        _BRANCHES,
        lambda attempt: execute_runtime_attempt(attempt, experiment, prime_transport=transport),
    )
    assert (status.succeeded, status.invalid, status.queued) == (1, 2, 9)
    assert len(http.requests) == campaign.monetary_status().admissions == 3
    assert len(campaign.canary_request_bindings()) == 3
    assert (
        sum(result.result.reason == "canary_missing_branch" for result in campaign.results()) == 2
    )


def test_terminal_sources_close_frozen_dependents_without_leasing_them(stage):
    campaign, rows, _, _ = stage
    sources = [row for row in rows if row.arm is None]
    for count in range(1, len(sources) + 1):
        lease = campaign.claim(_SOURCES)
        assert lease is not None
        campaign.complete(lease, AttemptResult(status="invalid", reason="source_invalid"))
        status = campaign.status()
        assert (status.invalid, status.queued, status.attempts) == (
            count * 3,
            12 - count * 3,
            count,
        )

    reopened = Campaign(campaign.path, clock_ns=lambda: 0)
    assert reopened.recover() == reopened.recover()
    dispositions = [event for event in reopened.audit() if event.kind == "canary_missing_source"]
    assert {event.slot for event in dispositions} == {
        slot_name(row.sample) for row in rows if row.arm is not None
    }
    assert all(event.attempt_id is None for event in dispositions)
    assert reopened.canary_request_bindings() == ()
    assert reopened.claim(_BRANCHES) is None
    assert reopened.next_claim_delay(_BRANCHES) is None


@pytest.mark.parametrize("uncertain_source", [False, True])
def test_mixed_canary_completes_without_admitting_failed_source_dependents(stage, uncertain_source):
    campaign, rows, experiments, scenarios = stage
    sources = [row for row in rows if row.arm is None]
    missing = sources[-1] if uncertain_source else sources[0]
    invalid = AttemptResult(status="invalid", reason="invalid_source")
    expected_exposure = 0
    cuts = {}

    def record_cut(session, source):
        session.step(session.propose())
        cuts[source] = session.capture(session.propose())

    def claim_missing_source(registry):
        lease = registry.claim(_SOURCES)
        assert lease is not None and lease.job.slot == slot_name(missing.sample)
        return lease

    if not uncertain_source:
        source_lease = claim_missing_source(campaign)
        campaign.complete(source_lease, invalid)

    for source in (row for row in sources if row != missing):
        lease = campaign.claim(_SOURCES)
        assert lease is not None and lease.job.slot == slot_name(source.sample)
        _, transport, _, _, alternative = scenarios[source.source]
        assert transport.offline
        result = execute_prime_source(
            Attempt(campaign, lease, campaign.path, 10_000),
            experiments[source.source],
            transport,
            observe=lambda session, source=source: record_cut(session, source.source),
        )
        campaign.complete(lease, result)
        campaign.bind_canary_source(source.sample, cut=cuts[source.source], alternative=alternative)

    reopened = Campaign(campaign.path, clock_ns=lambda: 0)

    def branch(attempt):
        slot, _ = reopened.canary_execution_plan(attempt.lease)
        assert slot is not None and slot.source != missing.source
        _, transport, _, _, _ = scenarios[slot.source]
        assert transport.offline
        return execute_runtime_attempt(attempt, experiments[slot.source], prime_transport=transport)

    siblings = reopened.run(_BRANCHES, branch)
    assert (siblings.succeeded, siblings.queued, siblings.active) == (
        9,
        3 if uncertain_source else 0,
        0,
    )
    assert reopened.monetary_status().admissions == 21
    if uncertain_source:
        # Record one synthetic failed dispatch on the source ledger without invoking transport.
        source_lease = claim_missing_source(reopened)
        reopened.advance(source_lease, *PHASES[:3])
        money = reopened.policy().money
        assert money is not None
        index = next(i for i, model in enumerate(money.models) if model.model == missing.model)
        admission = _admission(money, "uncertain-source-dispatch", model_index=index)
        ticket = reopened.admit_provider(source_lease, admission)
        reopened.mark_provider_dispatch(source_lease, ticket)
        reopened.settle_provider(
            ticket,
            ProviderSettlement(
                status="unknown",
                billing="tariff_estimate",
                provider_request_id="synthetic-failed-request",
                money=MonetaryEvidence(
                    http_status=400,
                    raw_response_digest=bytes_identity(b"synthetic failure response"),
                ),
            ),
        )
        expected_exposure = money.models[index].tariff.quote(
            admission.input_tokens, admission.output_tokens
        )
        assert expected_exposure > 0
        reopened.complete(source_lease, invalid)

    final = Campaign(reopened.path, clock_ns=lambda: 0)
    events = final.audit()
    status = final.recover()
    assert (status.planned, status.succeeded, status.invalid) == (12, 9, 3)
    assert (status.queued, status.active, status.attempts) == (0, 0, 10)
    assert final.recover() == status
    assert final.audit() == events
    dispositions = final.canary_missing_sources()
    assert {row.sample for row in dispositions} == {
        row.sample for row in rows if row.source == missing.source and row.arm is not None
    }
    assert len(dispositions) == 2
    assert all(
        row.source == missing.source
        and row.source_attempt == source_lease.attempt_id
        and row.source_status == "invalid"
        and row.source_reason == "invalid_source"
        and row.source_result == record_identity(invalid)
        for row in dispositions
    )
    assert len(final.results()) == 10
    admissions = final.canary_request_bindings()
    assert len(admissions) == final.monetary_status().admissions == 21 + uncertain_source
    assert not {row.sample for row in dispositions} & {row.sample for row in admissions}
    assert len(scenarios[missing.source][3].requests) == 0
    money = final.monetary_status()
    assert money.unresolved_microusd == expected_exposure
    assert money.blocked == uncertain_source
    assert status.unresolved.model_requests == int(uncertain_source)
    assert final.claim(_BRANCHES) is None
    assert final.next_claim_delay(_BRANCHES) is None


@pytest.mark.parametrize(
    ("disposition", "reason"),
    [
        ("failed", "source_exhausted"),
        ("evaluator_failed", "source_evaluation_failed"),
        ("cancelled", "operation_timeout"),
        ("expired", "lease_expired"),
    ],
)
def test_terminal_source_cases_explain_their_unleased_dependents(stage, disposition, reason):
    campaign, _, _, _ = stage
    now = 0
    campaign = Campaign(campaign.path, clock_ns=lambda: now)
    lease = campaign.claim(_SOURCES)
    assert lease is not None
    if disposition == "expired":
        now += campaign.policy().lease_ms * 1_000_000
        expected_status = "failed"
    else:
        if disposition == "evaluator_failed":
            campaign.advance(lease, *PHASES[:5])
        campaign.complete(
            lease,
            AttemptResult(status=disposition, reason=reason, retryable=disposition == "failed"),
        )
        expected_status = disposition
    status = campaign.recover()
    assert (status.queued, status.active, status.attempts) == (9, 0, 1)
    dispositions = campaign.canary_missing_sources()
    assert len(dispositions) == 2
    assert all(
        row.source_attempt == lease.attempt_id
        and row.source_status == expected_status
        and row.source_reason == reason
        for row in dispositions
    )
    assert campaign.canary_request_bindings() == ()


def test_interrupted_terminal_propagation_rolls_back_as_one_transaction(stage, monkeypatch):
    campaign, _, _, _ = stage
    lease = campaign.claim(_SOURCES)
    assert lease is not None
    before = campaign.audit()
    result = AttemptResult(status="invalid", reason="source_invalid")
    append = campaign._append

    def interrupted(*args, **kwargs):
        append(*args, **kwargs)
        if kwargs["kind"] == "canary_missing_source":
            raise OSError("simulated exit during dependent publication")

    with monkeypatch.context() as fault:
        fault.setattr(campaign, "_append", interrupted)
        with pytest.raises(OSError, match="simulated exit"):
            campaign.complete(lease, result)
    reopened = Campaign(campaign.path, clock_ns=lambda: 0)
    assert reopened.audit() == before
    assert reopened.recover().active == 1
    assert reopened.canary_missing_sources() == ()
    reopened.complete(lease, result)
    reopened.complete(lease, result)
    assert len(reopened.canary_missing_sources()) == 2
    assert reopened.canary_request_bindings() == ()


@pytest.mark.parametrize("cancel", [False, True])
def test_recovery_closes_dependents_stranded_by_an_older_source_failure(stage, monkeypatch, cancel):
    campaign, _, _, _ = stage
    source = campaign.claim(_SOURCES)
    assert source is not None
    with monkeypatch.context() as older:
        older.setattr(campaign, "_resolve_missing_canary_sources", lambda db: None)
        campaign.complete(source, AttemptResult(status="invalid", reason="source_invalid"))
    assert campaign.status().queued == 11
    assert "canary_missing_source" not in {event.kind for event in campaign.audit()}

    reopened = Campaign(campaign.path, clock_ns=lambda: 0)
    if cancel:
        reopened.cancel()
        status = reopened.status()
        assert (status.invalid, status.queued, status.cancelled, status.attempts) == (3, 0, 9, 1)
    else:
        status = reopened.recover()
        assert (status.invalid, status.queued, status.cancelled, status.attempts) == (3, 9, 0, 1)
    events = reopened.audit()
    assert sum(event.kind == "canary_missing_source" for event in events) == 2
    assert reopened.recover() == status
    assert reopened.audit() == events


def test_frozen_admission_cannot_be_reused_after_release(stage, monkeypatch):
    campaign, rows, _, _ = stage
    money = campaign.policy().money
    assert money is not None
    first = next(row for row in rows if row.arm is None)

    def execute(attempt):
        slot, _ = campaign.canary_execution_plan(attempt.lease)
        assert slot is not None and slot.sample == first.sample
        for phase in PHASES[:3]:
            attempt.phase(phase)
        index = next(i for i, model in enumerate(money.models) if model.model == slot.model)
        admission = _admission(money, "released-canary-admission", model_index=index)
        ticket = attempt.admit_provider(admission)
        monkeypatch.setattr(
            "continuum.campaign._money.time", SimpleNamespace(time_ns=lambda: money.expires_utc_ns)
        )
        try:
            attempt.mark_provider_dispatch(ticket)
        except BudgetExceeded:
            attempt.settle_provider(
                ticket, ProviderSettlement(status="not_dispatched", billing="tariff_estimate")
            )
            raise
        pytest.fail("expired approval unexpectedly marked dispatch")

    stopped = campaign.run(_SOURCES, execute)
    assert (stopped.failed, stopped.invalid, stopped.queued, stopped.attempts) == (1, 2, 9, 1)
    events = campaign.audit()
    assert {"monetary_deferred", "provider_dispatch_attempted"}.isdisjoint(
        event.kind for event in events
    )
    (binding,) = campaign.canary_request_bindings()
    assert binding.frozen_request_admission == first.request_admissions[0]
