"""Conformance for local campaign monetary reservations and request fencing."""

import sqlite3
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from dataclasses import dataclass
from threading import Barrier

import pytest

from continuum.campaign import (
    PHASES,
    AttemptResult,
    Campaign,
    CampaignEvent,
    CampaignJob,
    CampaignPolicy,
    ProviderAdmission,
    ProviderSettlement,
    Usage,
    WorkerClaimScope,
    WorkerProfile,
)
from continuum.campaign.monetary import (
    MonetaryEvidence,
    MonetaryModelLimit,
    MonetaryPolicy,
    MonetaryRequest,
    Tariff,
)
from continuum.core.errors import (
    ArtifactIntegrityError,
    BudgetExceeded,
    CapabilityError,
    ConfigError,
    LeaseLost,
)
from continuum.remote_campaign import Coordinator
from continuum.remote_campaign.records import AdmitProvider
from continuum.v2 import (
    ImplementationRef,
    SchemaRef,
    bytes_identity,
    decode_record,
    encode_record,
    record_identity,
)

_MODEL = "prime-fixture/model"
_IMPL = ImplementationRef(
    implementation=SchemaRef(namespace="test.campaign", name="money", version=1),
    configuration_digest=bytes_identity(b"controlled campaign money fixture"),
)
_RESERVATION = 84


def _digest(label):
    return bytes_identity(label.encode("ascii"))


@dataclass
class _Clock:
    ns: int = 1_000_000_000

    def now(self):
        return self.ns


def _policy(
    *,
    stage_cap=336,
    model_cap=336,
    stage_requests=4,
    model_requests=4,
    in_flight=4,
    two_models=False,
    cache_write_rate=None,
):
    tariff = Tariff(
        input_microusd_per_million=1_000_000,
        output_microusd_per_million=2_000_000,
        cache_read_microusd_per_million=500_000,
        cache_write_microusd_per_million=cache_write_rate,
        evidence_digest=_digest("fixture-tariff"),
    )
    model = MonetaryModelLimit(
        model=_MODEL,
        profile_digest=_digest("fixture-profile"),
        tariff=tariff,
        cap_microusd=model_cap,
        max_requests=model_requests,
        max_input_tokens=60,
        max_output_tokens=12,
        max_in_flight=in_flight,
    )
    models = (model,)
    if two_models:
        models += (
            model.model_copy(
                update={"model": "prime-fixture/other", "profile_digest": _digest("other-profile")}
            ),
        )
    return MonetaryPolicy(
        stage="canary",
        run_id="fixture-canary-run",
        plan_digest=_digest("fixture-approved-plan"),
        approval_digest=_digest("fixture-owner-approval"),
        billing_alias="test-wallet",
        cap_microusd=stage_cap,
        max_requests=stage_requests,
        expires_utc_ns=time.time_ns() + 600_000_000_000,
        models=models,
    )


def _campaign(root, *, monetary_policy=None, max_attempts=2):
    clock = _Clock()
    local = Campaign(root, clock_ns=clock.now)
    plan = local.store.put_blob(b"immutable synthetic job plan")
    output = local.store.put_blob(b"immutable synthetic result")
    allowance = Usage(actions=1, model_requests=4, input_tokens=240, output_tokens=48)
    jobs = tuple(
        CampaignJob(slot=slot, plan=plan, implementation=_IMPL, allowance=allowance)
        for slot in ("first", "second")
    )
    campaign = Campaign.create(
        root,
        CampaignPolicy(
            budget=allowance + allowance,
            workers=2,
            lease_ms=50,
            max_attempts=max_attempts,
            money=monetary_policy,
        ),
        jobs,
        clock_ns=clock.now,
    )
    worker = WorkerProfile(implementations=(_IMPL,))
    return campaign, worker, clock, output


def _claim(campaign, worker):
    lease = campaign.claim(worker)
    assert lease is not None
    campaign.advance(lease, *PHASES[:3])
    return lease


def _admission(policy, request_id, *, model_index=0):
    model = policy.models[model_index]
    return ProviderAdmission(
        client_request_id=request_id,
        model=model.model,
        endpoint_class="hosted_metered",
        input_tokens=60,
        output_tokens=12,
        money=MonetaryRequest(
            operation=_digest(f"operation-{request_id}"),
            wire_digest=_digest(f"exact-request-bytes-{request_id}"),
            profile_digest=model.profile_digest,
            tariff_digest=model.tariff.identity,
            plan_digest=policy.plan_digest,
            approval_digest=policy.approval_digest,
        ),
    )


def _complete(*, cache=10, cache_write=None, reported_cost=None):
    return ProviderSettlement(
        status="complete",
        billing="tariff_estimate",
        provider_request_id="provider-example",
        input_tokens=40,
        output_tokens=8,
        reported_total_tokens=48,
        cached_tokens=cache,
        reasoning_tokens=2,
        money=MonetaryEvidence(
            raw_usage_digest=_digest("synthetic-known-usage"),
            raw_response_digest=_digest("synthetic-response"),
            cache_write_tokens=cache_write,
            reported_cost_microusd=reported_cost,
        ),
    )


@pytest.mark.parametrize("hold_at", ["before_claim", "before_admission", "before_dispatch"])
def test_monetary_hold_preserves_queued_job_until_reconciled(tmp_path, hold_at):
    policy = _policy()
    campaign, worker, _, artifact = _campaign(tmp_path, monetary_policy=policy, max_attempts=1)
    first = _claim(campaign, worker)
    ticket = campaign.admit_provider(first, _admission(policy, "req-first"))
    campaign.mark_provider_dispatch(first, ticket)

    def create_hold():
        campaign.settle_provider(
            ticket,
            ProviderSettlement(
                status="unknown", billing="tariff_estimate", money=MonetaryEvidence(http_status=503)
            ),
        )
        campaign.complete(first, AttemptResult(status="failed", reason="uncertain_dispatch"))

    calls = []

    def execute(attempt):
        calls.append(attempt.lease.job.slot)
        for phase in PHASES[:3]:
            attempt.phase(phase)
        if hold_at == "before_admission" and len(calls) == 1:
            create_hold()
        second = attempt.admit_provider(_admission(policy, f"req-second-{len(calls)}"))
        if hold_at == "before_dispatch" and len(calls) == 1:
            create_hold()
        try:
            attempt.mark_provider_dispatch(second)
        except BudgetExceeded:
            attempt.settle_provider(
                second, ProviderSettlement(status="not_dispatched", billing="tariff_estimate")
            )
            raise
        attempt.settle_provider(second, _complete())
        for phase in PHASES[3:]:
            attempt.phase(phase)
        return AttemptResult(status="succeeded", artifact=artifact)

    if hold_at == "before_claim":
        create_hold()
    held = campaign.run(worker, execute)
    hold_after_claim = hold_at != "before_claim"
    assert (held.failed, held.queued, held.active) == (1, 1, 0)
    assert calls == (["second"] if hold_after_claim else [])
    assert campaign.monetary_status().admissions == 1 + int(hold_at == "before_dispatch")
    assert _event_count(campaign, "monetary_deferred") == int(hold_after_claim)
    campaign.recover()
    campaign.audit()

    campaign.settle_provider(ticket, _complete(reported_cost=51))
    resumed = campaign.run(worker, execute)
    assert (resumed.failed, resumed.succeeded, resumed.queued) == (1, 1, 0)
    assert campaign.results()[1].generation == 1 + int(hold_after_claim)
    assert _event_count(campaign, "provider_dispatch_attempted") == 2
    campaign.audit()


def test_in_flight_model_reservation_defers_unstarted_work(tmp_path):
    policy = _policy(in_flight=1)
    campaign, worker, _, artifact = _campaign(tmp_path, monetary_policy=policy, max_attempts=1)
    first = _claim(campaign, worker)
    reserved = campaign.admit_provider(first, _admission(policy, "req-in-flight"))
    calls = 0

    def execute(attempt):
        nonlocal calls
        calls += 1
        for phase in PHASES[:3]:
            attempt.phase(phase)
        ticket = attempt.admit_provider(_admission(policy, "req-after-in-flight"))
        attempt.mark_provider_dispatch(ticket)
        attempt.settle_provider(ticket, _complete())
        for phase in PHASES[3:]:
            attempt.phase(phase)
        return AttemptResult(status="succeeded", artifact=artifact)

    paused = campaign.run(worker, execute)
    assert calls == 1 and (paused.active, paused.queued, paused.failed) == (1, 1, 0)
    campaign.audit()
    campaign.mark_provider_dispatch(first, reserved)
    campaign.settle_provider(reserved, _complete())
    campaign.advance(first, *PHASES[3:])
    campaign.complete(first, AttemptResult(status="succeeded", artifact=artifact))
    assert campaign.run(worker, execute).succeeded == 2
    assert calls == 2
    campaign.audit()


def test_legacy_pause_reason_counts_as_ordinary_retry(tmp_path):
    campaign, worker, _, _ = _campaign(tmp_path, max_attempts=2)
    legacy = AttemptResult(status="failed", reason="monetary_admission_paused", retryable=True)
    first = _claim(campaign, worker)
    campaign.complete(first, legacy)
    assert _event_count(campaign, "retried") == 1
    campaign.audit()

    other = _claim(campaign, worker)
    assert other.job.slot != first.job.slot
    campaign.complete(other, AttemptResult(status="invalid", reason="fixture_invalid"))
    retry = _claim(campaign, worker)
    assert retry.job.slot == first.job.slot and retry.generation == 2
    campaign.complete(retry, legacy)
    assert campaign.results()[0].result == legacy
    assert campaign.status().failed == 1
    assert _event_count(campaign, "monetary_deferred") == 0
    campaign.audit()


def _event_count(campaign, kind):
    return sum(event.kind == kind for event in campaign.audit())


def test_tariff_uses_disjoint_cache_buckets_and_rounds_once():
    tariff = Tariff(
        input_microusd_per_million=999_999,
        output_microusd_per_million=1_500_000,
        cache_read_microusd_per_million=125_001,
        cache_write_microusd_per_million=2_500_000,
        additional_microusd_per_request=3,
        evidence_digest=_digest("fixture-priced-cache-buckets"),
    )
    assert tariff.quote(3, 1) == 12
    assert tariff.observed(3, 1, 1, 1) == 9
    assert tariff.observed(3, 1, 1, None) == 10
    assert tariff.observed(3, 1, None, None) == 12
    with pytest.raises(ValueError, match="cache category"):
        tariff.observed(3, 1, 2, 2)
    with pytest.raises(ValueError, match="cache category"):
        tariff.model_copy(update={"cache_write_microusd_per_million": None}).observed(3, 1, 1, 1)


def test_historical_provider_and_campaign_records_keep_canonical_identities():
    historical_usage = Usage(actions=2, input_tokens=50, output_tokens=12, model_requests=1)
    admission = ProviderAdmission(
        client_request_id="req-historical",
        model="offline-fixture",
        input_tokens=50,
        output_tokens=12,
    )
    settlement = ProviderSettlement(
        status="complete",
        provider_request_id="reply-1",
        input_tokens=23,
        output_tokens=8,
        reported_total_tokens=31,
    )
    event = CampaignEvent(
        campaign_id="sha256:" + "a" * 64,
        sequence=1,
        previous=None,
        kind="provider_settled",
        at_ns=0,
        slot="legacy",
        attempt_id="att_" + "b" * 32,
        generation=1,
        rollout_id="sha256:" + "a" * 64,
        subject=record_identity(settlement),
        provider_request=admission.client_request_id,
        settlement=settlement,
    )
    for record, expected in (
        (
            CampaignPolicy(budget=historical_usage),
            "296a284cd22ea8bfbb6df0511597c29b6bd79406a5732140b4326507f7543c0c",
        ),
        (admission, "2b879e24254de705c2af16b19861d11c80521f7ae4ef2a74d788efb809c59dc2"),
        (settlement, "814e418b75e5d49f3b7b048fc5073171816f1dfbd6ee95d62b9abf4cbdbdce85"),
        (event, "462f7983bb2a7236b3c532bc2aedc5b7eb8dd20fae71406fd435b416e7a07455"),
    ):
        data = encode_record(record)
        assert bytes_identity(data) == f"sha256:{expected}"
        restored = decode_record(type(record), data)
        assert restored == record
        assert encode_record(restored) == data


@pytest.mark.parametrize("limiting_dimension", ["stage_budget", "model_budget", "model_in_flight"])
def test_concurrent_admissions_cannot_oversubscribe_money_or_model(tmp_path, limiting_dimension):
    policy = _policy(
        stage_cap=_RESERVATION if limiting_dimension == "stage_budget" else 336,
        model_cap=_RESERVATION if limiting_dimension in ("stage_budget", "model_budget") else 336,
        in_flight=1 if limiting_dimension == "model_in_flight" else 4,
        two_models=limiting_dimension == "stage_budget",
    )
    campaign, worker, _, _ = _campaign(tmp_path, monetary_policy=policy)
    leases = (_claim(campaign, worker), _claim(campaign, worker))
    barrier = Barrier(2, timeout=15)

    def contend(item):
        slot, lease = item
        barrier.wait()
        try:
            model = slot if limiting_dimension == "stage_budget" else 0
            return campaign.admit_provider(
                lease, _admission(policy, f"req-{slot}", model_index=model)
            )
        except BudgetExceeded:
            return None

    with ThreadPoolExecutor(max_workers=2) as pool:
        results = tuple(pool.map(contend, enumerate(leases)))
    assert sum(result is not None for result in results) == 1
    status = campaign.monetary_status()
    assert status.admissions == 1
    assert status.reserved_microusd == _RESERVATION
    assert status.settled_microusd == status.unresolved_microusd == 0
    assert _event_count(campaign, "provider_admitted") == 1
    if limiting_dimension == "model_in_flight":
        granted = results[0] or results[1]
        assert granted is not None
        winner = int(results[0] is None)
        campaign.mark_provider_dispatch(leases[winner], granted)
        campaign.settle_provider(granted, _complete())
        campaign.admit_provider(leases[1 - winner], _admission(policy, "req-after-completion"))
        assert campaign.monetary_status().admissions == 2


@pytest.mark.parametrize("limiting_dimension", ["stage", "model"])
def test_settlement_releases_reservation_but_not_request_count(tmp_path, limiting_dimension):
    policy = _policy(
        stage_requests=1 if limiting_dimension == "stage" else 4,
        model_requests=1,
        two_models=limiting_dimension == "stage",
    )
    campaign, worker, _, _ = _campaign(tmp_path, monetary_policy=policy)
    lease = _claim(campaign, worker)
    ticket = campaign.admit_provider(lease, _admission(policy, "req-first"))
    campaign.mark_provider_dispatch(lease, ticket)
    settlement = _complete()
    campaign.settle_provider(ticket, settlement)
    campaign.settle_provider(ticket, settlement)
    assert settlement.money is not None
    changed = settlement.money.model_copy(update={"raw_response_digest": _digest("substitute")})
    with pytest.raises(ArtifactIntegrityError):
        campaign.settle_provider(ticket, settlement.model_copy(update={"money": changed}))

    status = campaign.monetary_status()
    assert status.settled_microusd == 51
    assert status.reserved_microusd == status.unresolved_microusd == 0
    assert status.admissions == 1
    with pytest.raises(BudgetExceeded):
        campaign.admit_provider(
            lease, _admission(policy, "req-second", model_index=int(limiting_dimension == "stage"))
        )
    assert _event_count(campaign, "provider_settled") == 1


def test_settled_spend_counts_against_new_reservations(tmp_path):
    policy = _policy(stage_cap=_RESERVATION, model_cap=_RESERVATION, two_models=True)
    campaign, worker, _, _ = _campaign(tmp_path, monetary_policy=policy)
    first = _claim(campaign, worker)
    ticket = campaign.admit_provider(first, _admission(policy, "req-first"))
    campaign.mark_provider_dispatch(first, ticket)
    campaign.settle_provider(ticket, _complete())
    status = campaign.monetary_status()
    assert status.settled_microusd == 51
    assert status.reserved_microusd == status.unresolved_microusd == 0
    with pytest.raises(BudgetExceeded):
        campaign.admit_provider(first, _admission(policy, "req-other-model", model_index=1))


def test_stale_attempt_can_reconcile_partial_exposure_but_never_publish(tmp_path):
    policy = _policy()
    campaign, worker, clock, result = _campaign(tmp_path, monetary_policy=policy)
    lease = _claim(campaign, worker)
    ticket = campaign.admit_provider(lease, _admission(policy, "req-stale"))
    campaign.mark_provider_dispatch(lease, ticket)
    clock.ns += 51_000_000
    with pytest.raises(LeaseLost):
        campaign.check(lease)
    campaign.claim(worker)
    campaign = Campaign(tmp_path, clock_ns=clock.now)

    partial = ProviderSettlement(
        status="partial",
        billing="tariff_estimate",
        provider_request_id="provider-example",
        input_tokens=40,
        money=MonetaryEvidence(
            raw_usage_digest=_digest("synthetic-partial-usage"),
            raw_response_digest=_digest("synthetic-partial-response"),
        ),
    )
    campaign.settle_provider(ticket, partial)
    mid = campaign.monetary_status()
    assert mid.unresolved_microusd > 0
    assert mid.reserved_microusd == 0
    with pytest.raises(LeaseLost):
        campaign.complete(lease, AttemptResult(status="succeeded", artifact=result))
    campaign.settle_provider(ticket, _complete())
    final = campaign.monetary_status()
    assert final.settled_microusd == 51
    assert final.reserved_microusd == final.unresolved_microusd == 0
    (outcome,) = campaign.results()
    assert outcome.result.status == "failed"
    assert outcome.result.reason == "lease_expired"
    assert outcome.result.artifact is None
    assert campaign.status().succeeded == 0
    assert _event_count(campaign, "provider_settled") == 2


def test_mark_is_one_shot_and_bound_to_the_admitted_lease(tmp_path):
    policy = _policy()
    campaign, worker, _, result = _campaign(tmp_path, monetary_policy=policy)
    first, second = _claim(campaign, worker), _claim(campaign, worker)
    request = _admission(policy, "req-mark")
    ticket = campaign.admit_provider(first, request)
    alias = request.model_copy(update={"client_request_id": "req-mark-alias"})
    with pytest.raises((ArtifactIntegrityError, ConfigError)):
        campaign.admit_provider(first, alias)

    with pytest.raises((ArtifactIntegrityError, LeaseLost)):
        campaign.mark_provider_dispatch(second, ticket)
    with pytest.raises((ArtifactIntegrityError, ConfigError)):
        campaign.settle_provider(ticket, _complete())
    campaign.mark_provider_dispatch(first, ticket)
    with pytest.raises((ArtifactIntegrityError, ConfigError)):
        campaign.mark_provider_dispatch(first, ticket)
    campaign.settle_provider(ticket, _complete(cache=None))
    assert campaign.monetary_status().settled_microusd == 56
    with pytest.raises((ArtifactIntegrityError, ConfigError)):
        campaign.admit_provider(first, alias)
    campaign.advance(first, *PHASES[3:])
    completion = AttemptResult(status="succeeded", artifact=result)
    campaign.complete(first, completion)
    campaign.complete(first, completion)
    assert len(campaign.results()) == 1
    assert _event_count(campaign, "provider_dispatch_attempted") == 1


def test_confirmed_nondispatch_releases_cost_but_fences_the_reused_ticket(tmp_path):
    policy = _policy()
    campaign, worker, _, _ = _campaign(tmp_path, monetary_policy=policy)
    lease = _claim(campaign, worker)
    request = _admission(policy, "req-never-sent")
    ticket = campaign.admit_provider(lease, request)
    campaign.settle_provider(
        ticket,
        ProviderSettlement(status="not_dispatched", billing="tariff_estimate"),
    )
    status = campaign.monetary_status()
    assert status.admissions == 1
    assert status.reserved_microusd == status.unresolved_microusd == status.settled_microusd == 0
    with pytest.raises((ArtifactIntegrityError, ConfigError)):
        campaign.mark_provider_dispatch(lease, ticket)
    replacement = campaign.admit_provider(
        lease, request.model_copy(update={"client_request_id": "req-replacement"})
    )
    assert replacement.client_request_id != ticket.client_request_id
    assert _event_count(campaign, "provider_admitted") == 2


def test_tariff_or_approval_substitution_cannot_start_a_request(tmp_path):
    policy = _policy()
    campaign, worker, _, _ = _campaign(tmp_path, monetary_policy=policy)
    lease = _claim(campaign, worker)
    for field in ("tariff_digest", "approval_digest", "profile_digest", "plan_digest"):
        admission = _admission(policy, f"req-{field}")
        assert admission.money is not None
        modified = admission.money.model_copy(update={field: _digest(f"wrong-{field}")})
        with pytest.raises((ArtifactIntegrityError, ConfigError)):
            campaign.admit_provider(lease, admission.model_copy(update={"money": modified}))
    assert campaign.monetary_status().admissions == 0
    assert _event_count(campaign, "provider_admitted") == 0


def test_reported_cost_above_reservation_is_retained_and_closes_admission(tmp_path):
    policy = _policy()
    campaign, worker, _, result = _campaign(tmp_path, monetary_policy=policy)
    lease = _claim(campaign, worker)
    ticket = campaign.admit_provider(lease, _admission(policy, "req-overage"))
    campaign.mark_provider_dispatch(lease, ticket)
    metering = _complete(reported_cost=_RESERVATION + 1)
    with pytest.raises(ConfigError, match="overage status"):
        campaign.settle_provider(ticket, metering)
    campaign.settle_provider(ticket, metering.model_copy(update={"status": "over_budget"}))
    status = campaign.monetary_status()
    assert status.blocked
    assert status.settled_microusd >= _RESERVATION + 1
    with pytest.raises(BudgetExceeded):
        campaign.admit_provider(lease, _admission(policy, "req-overage-followup"))
    campaign.advance(lease, *PHASES[3:])
    with pytest.raises(BudgetExceeded):
        campaign.complete(lease, AttemptResult(status="succeeded", artifact=result))
    assert _event_count(campaign, "provider_settled") == 1


def test_approval_expiry_after_reservation_blocks_dispatch_but_allows_local_release(
    tmp_path, monkeypatch
):
    utc = _Clock(time.time_ns())
    monkeypatch.setattr(time, "time_ns", utc.now)
    policy = _policy()
    campaign, worker, _, _ = _campaign(tmp_path, monetary_policy=policy)
    lease = _claim(campaign, worker)
    ticket = campaign.admit_provider(lease, _admission(policy, "req-expired-approval"))
    utc.ns = policy.expires_utc_ns
    with pytest.raises(BudgetExceeded, match="time window"):
        campaign.mark_provider_dispatch(lease, ticket)
    assert campaign.monetary_status().blocked
    assert _event_count(campaign, "provider_dispatch_attempted") == 0
    campaign.settle_provider(
        ticket, ProviderSettlement(status="not_dispatched", billing="tariff_estimate")
    )
    assert campaign.monetary_status().exposed_microusd == 0


def test_complete_usage_cannot_drop_partial_provider_cost_and_cache_facts(tmp_path):
    policy = _policy(cache_write_rate=1_500_000)
    campaign, worker, _, _ = _campaign(tmp_path, monetary_policy=policy)
    lease = _claim(campaign, worker)
    ticket = campaign.admit_provider(lease, _admission(policy, "req-partial-cost"))
    campaign.mark_provider_dispatch(lease, ticket)
    campaign.settle_provider(
        ticket,
        ProviderSettlement(
            status="partial",
            billing="tariff_estimate",
            provider_request_id="provider-example",
            input_tokens=40,
            money=MonetaryEvidence(
                raw_usage_digest=_digest("partial-cost-usage"),
                cache_write_tokens=5,
                reported_cost_microusd=80,
            ),
        ),
    )
    with pytest.raises(ArtifactIntegrityError, match="observed monetary facts"):
        campaign.settle_provider(ticket, _complete(cache_write=5))
    with pytest.raises(ArtifactIntegrityError, match="observed monetary facts"):
        without_writes = _complete(reported_cost=80).model_copy(update={"status": "over_budget"})
        campaign.settle_provider(ticket, without_writes)
    assert campaign.monetary_status().unresolved_microusd == 114
    terminal = _complete(cache_write=5, reported_cost=80).model_copy(
        update={"status": "over_budget"}
    )
    campaign.settle_provider(ticket, terminal)
    status = campaign.monetary_status()
    assert status.blocked
    assert status.settled_microusd == 80
    assert status.unresolved_microusd == 0


def test_unverified_cost_holds_full_quote_until_supported_late_value(tmp_path):
    policy = _policy()
    campaign, worker, _, artifact = _campaign(tmp_path, monetary_policy=policy)
    lease = _claim(campaign, worker)
    ticket = campaign.admit_provider(lease, _admission(policy, "req-unverified-cost"))
    campaign.mark_provider_dispatch(lease, ticket)
    partial = _complete().model_copy(
        update={
            "status": "partial",
            "money": MonetaryEvidence(
                raw_usage_digest=_digest("tokens-with-unverified-cost"),
                raw_response_digest=_digest("unverified-cost-response"),
                unverified_cost_format=True,
            ),
        }
    )
    campaign.settle_provider(ticket, partial)
    pending = campaign.monetary_status()
    assert pending.blocked and pending.unresolved_microusd == _RESERVATION
    assert pending.settled_microusd == pending.reserved_microusd == 0
    with pytest.raises(BudgetExceeded):
        campaign.admit_provider(lease, _admission(policy, "req-followup-unverified"))
    campaign.advance(lease, *PHASES[3:])
    result = AttemptResult(status="succeeded", artifact=artifact)
    with pytest.raises(BudgetExceeded, match="unresolved monetary"):
        campaign.complete(lease, result)

    with pytest.raises(ArtifactIntegrityError, match="authoritative monetary evidence"):
        campaign.settle_provider(ticket, _complete())
    resolved = _complete(reported_cost=51)
    changed_tokens = resolved.model_copy(update={"output_tokens": 9, "reported_total_tokens": 49})
    with pytest.raises(ArtifactIntegrityError, match="observed facts"):
        campaign.settle_provider(ticket, changed_tokens)
    assert campaign.monetary_status() == pending
    assert campaign.provider_records(lease.attempt_id)[0][1] == partial

    campaign.settle_provider(ticket, resolved)
    status = campaign.monetary_status()
    assert not status.blocked and status.settled_microusd == 51
    assert status.unresolved_microusd == status.reserved_microusd == 0
    campaign.complete(lease, result)
    assert campaign.status().spent == Usage(model_requests=1, input_tokens=40, output_tokens=8)
    assert [item.result for item in campaign.results()] == [result]
    assert _event_count(campaign, "provider_settled") == 2


def test_ambiguous_dispatch_is_held_and_never_reused(tmp_path):
    policy = _policy()
    campaign, worker, _, result = _campaign(tmp_path, monetary_policy=policy)
    lease = _claim(campaign, worker)
    request = _admission(policy, "req-uncertain")
    ticket = campaign.admit_provider(lease, request)
    campaign.mark_provider_dispatch(lease, ticket)
    uncertain = ProviderSettlement(
        status="unknown",
        billing="tariff_estimate",
        money=MonetaryEvidence(http_status=503),
    )
    campaign.settle_provider(ticket, uncertain)
    status = campaign.monetary_status()
    assert status.unresolved_microusd == _RESERVATION
    assert status.settled_microusd == status.reserved_microusd == 0
    with pytest.raises((ArtifactIntegrityError, BudgetExceeded, ConfigError)):
        campaign.admit_provider(lease, request)
    with pytest.raises(BudgetExceeded):
        campaign.admit_provider(lease, _admission(policy, "req-followup"))
    campaign.advance(lease, *PHASES[3:])
    with pytest.raises(BudgetExceeded):
        campaign.complete(lease, AttemptResult(status="succeeded", artifact=result))
    assert _event_count(campaign, "provider_admitted") == 1


def test_paid_admission_has_no_implicit_default_policy(tmp_path):
    campaign, worker, _, _ = _campaign(tmp_path)
    lease = _claim(campaign, worker)
    with pytest.raises(ConfigError):
        campaign.admit_provider(lease, _admission(_policy(), "req-unauthorized"))
    assert campaign.provider_records(lease.attempt_id) == ()


def test_remote_worker_cannot_claim_a_monetary_campaign(tmp_path):
    campaign, worker, _, _ = _campaign(tmp_path, monetary_policy=_policy())
    plan = campaign.store.put_blob(b"immutable synthetic job plan")
    scope = WorkerClaimScope(owner="remote-worker", workers=1, plans=frozenset((plan,)))
    with pytest.raises((CapabilityError, ConfigError)):
        campaign.claim(worker, scope=scope)
    assert campaign.status().attempts == 0
    assert campaign.claim(worker) is not None


def test_remote_provider_message_refuses_hosted_metered_admission(tmp_path, monkeypatch):
    campaign, worker, _, _ = _campaign(tmp_path)
    lease = _claim(campaign, worker)
    coordinator = object.__new__(Coordinator)
    coordinator.campaign = campaign
    monkeypatch.setattr(Coordinator, "_assignment", lambda *_: (lease, lease.job.timeout_ms))

    def unexpected_admission(*_args, **_kwargs):
        raise AssertionError("the remote endpoint passed paid admission into the authority")

    monkeypatch.setattr(campaign, "admit_provider", unexpected_admission)
    message = AdmitProvider(
        token=f"{lease.attempt_id}.{'a' * 64}", admission=_admission(_policy(), "req-remote")
    )
    with pytest.raises(CapabilityError, match="local controller"):
        coordinator.dispatch("remote-worker", "admit-provider", encode_record(message))
    assert campaign.provider_records(lease.attempt_id) == ()


def test_monetary_audit_rebuilds_projection_instead_of_trusting_it(tmp_path):
    policy = _policy()
    campaign, worker, _, _ = _campaign(tmp_path, monetary_policy=policy)
    lease = _claim(campaign, worker)
    ticket = campaign.admit_provider(lease, _admission(policy, "req-projection"))
    campaign.mark_provider_dispatch(lease, ticket)
    campaign.settle_provider(ticket, _complete())
    assert _event_count(campaign, "provider_settled") == 1

    with closing(sqlite3.connect(tmp_path / "campaign.sqlite3")) as db:
        assert db.execute("UPDATE provider_money SET exposure=exposure-1").rowcount == 1
        db.commit()
    with pytest.raises(ArtifactIntegrityError, match="projection differs"):
        campaign.audit()
