"""Generic remote campaign authority and evidence with a direct test transport."""

from pathlib import Path
from time import perf_counter_ns
from types import SimpleNamespace

import pytest

import continuum.remote_campaign.worker as worker_module
from continuum.campaign import (
    AttemptResult,
    Campaign,
    CampaignJob,
    CampaignPolicy,
    ProviderAdmission,
    ProviderSettlement,
    Resources,
    Usage,
    WorkerProfile,
)
from continuum.campaign.runtime import RUNTIME_IMPLEMENTATION
from continuum.core.errors import (
    ArtifactIntegrityError,
    ArtifactWriteError,
    CapabilityError,
    JobCancelled,
    LeaseLost,
)
from continuum.execution import (
    BranchSpec,
    Experiment,
    Intervention,
    LocalStore,
    ProfileBinding,
    ProfileRegistry,
    ProfileSpec,
)
from continuum.remote_campaign import (
    ArtifactCache,
    Coordinator,
    JobSource,
    RuntimeBuild,
    Worker,
    WorkerCapacity,
    pack_source,
)
from continuum.remote_campaign.records import (
    Ack,
    AdmitProvider,
    Advance,
    Fence,
    ProviderGrant,
    SettleProvider,
    WorkerRegistration,
)
from continuum.v2 import Scored, bytes_identity, decode_record, encode_record

_CONSUMER = Path(__file__).parent / "fixtures" / "m19_consumer" / "src"
_BUILD = RuntimeBuild(
    revision="a" * 40,
    wheel=bytes_identity(b"wheel"),
    lock=bytes_identity(b"lock"),
    version="0.1.0.dev0",
)


class Link:
    def __init__(self, coordinator):
        self.coordinator = coordinator
        self.drop = None
        self.omit_action_charge = False
        self.final_request = None
        self.operations = []

    def request(self, route, body):
        self.operations.append(route)
        if route == "admit-action" and self.omit_action_charge:
            return encode_record(Ack(remaining_ns=1_000_000_000))
        response = self.coordinator.dispatch("worker", route, body)
        if route == "complete":
            self.final_request = body
        if route == self.drop:
            raise ArtifactWriteError(f"lost {route} acknowledgement")
        return response

    def download(self, token, ref):
        self.operations.append("download")
        return self.coordinator.open_download("worker", token, ref)

    def upload(self, token, ref, source):
        self.operations.append("upload")
        self.coordinator.receive_upload("worker", token, ref, source)


def setup(root, monkeypatch, profile="schedule", *, jobs=2, clock=None, provider=False):
    monkeypatch.syspath_prepend(str(_CONSUMER))
    from m19_consumer import runtime_domains as fixture

    def binding(path):
        if profile == "report":
            domain = fixture.report_domain(path)
            return ProfileBinding(domain, fixture.report_policy(domain), fixture.REPORT_EVALUATOR)
        domain = fixture.schedule_domain()
        return ProfileBinding(domain, fixture.schedule_policy(domain), fixture.SCHEDULE_EVALUATOR)

    selected = binding(root / "coordinator-workspace")
    coordinator_root = root / "campaign"
    local = Experiment(
        LocalStore(coordinator_root), selected.domain, selected.policy, selected.evaluator
    )
    declaration = ProfileSpec(
        name=profile,
        domain=local.domain_identity,
        policy=local.policy_spec,
        evaluator=local.evaluator_descriptor,
        components=local.component_slots,
    )
    registry = ProfileRegistry()
    registry.register(declaration, binding)
    with local.record(3) as recording:
        if profile == "schedule":
            recording.step(recording.propose())
        cut = recording.capture(recording.propose())
    plan = local.store.put(
        BranchSpec(
            experiment_id=local.experiment_id,
            parent_cut=cut,
            intervention=Intervention(kind="original"),
            policy=local.policy_spec.identity,
            evaluator=local.evaluator_descriptor.identity,
        )
    )
    source, _ = pack_source(local.store, plan)
    allowance = Usage(
        actions=3,
        model_requests=int(provider),
        input_tokens=5 * provider,
        output_tokens=7 * provider,
    )
    budget = Usage(
        actions=jobs * 3 + 3,
        model_requests=jobs * provider,
        input_tokens=5 * jobs * provider,
        output_tokens=7 * jobs * provider,
    )
    policy = CampaignPolicy(budget=budget, lease_ms=20_000, capacity=Resources(cpu=2), workers=2)
    specs = tuple(
        CampaignJob(
            slot=f"job-{i}",
            plan=plan,
            implementation=RUNTIME_IMPLEMENTATION,
            resources=Resources(cpu=1),
            allowance=allowance,
            timeout_ms=30_000,
        )
        for i in range(jobs)
    )
    options = {"clock_ns": clock} if clock is not None else {}
    campaign = Campaign.create(coordinator_root, policy, specs, **options)
    cache = ArtifactCache(root / "coordinator-cache")
    capacity = WorkerCapacity(
        profile=WorkerProfile(
            implementations=(RUNTIME_IMPLEMENTATION,), resources=Resources(cpu=1)
        ),
        workers=1,
    )

    def connect():
        return Coordinator(
            Campaign(coordinator_root, **options),
            cache,
            build=_BUILD,
            secret=b"proof" * 8,
            workers={"worker": capacity, "other": capacity},
            sources={plan: JobSource(bundle=source, profile=declaration)},
        )

    link = Link(connect())
    runner = Worker(
        link,
        ArtifactCache(root / "worker-cache"),
        root / "worker",
        build=_BUILD,
        registry=registry,
        boot=bytes_identity(b"synthetic boot"),
    )
    return campaign, runner, link, connect, local, cut


@pytest.mark.parametrize("profile", ("report", "schedule"))
def test_remote_worker_audits_parity_and_reuses_verified_cache(tmp_path, monkeypatch, profile):
    campaign, worker, link, _, local, cut = setup(tmp_path, monkeypatch, profile)
    worker.register(profile)
    first = worker.claim(profile)
    assert first is not None
    assert worker.claim(profile) is None
    cold = worker.execute(first, profile)
    second = worker.claim(profile)
    assert second is not None and second.attempt_id != first.attempt_id
    warm = worker.execute(second, profile)
    assert cold.downloaded_bytes > 0 and cold.misses > 0 and cold.uploaded_bytes > 0
    assert warm.hits == cold.misses and warm.downloaded_bytes == 0 and warm.misses == 0
    with local.fork(cut, Intervention(kind="original")) as baseline:
        expected = baseline.rollout()
    accepted = campaign.results()
    assert len(accepted) == 2 and campaign.status().succeeded == 2
    for receipt in accepted:
        outcome = link.coordinator.audit_outcome(receipt)
        assert isinstance(outcome.evaluation.result, Scored)
        assert outcome.evaluation.result == expected.evaluation.result
        assert outcome.parent_cut == cut and outcome.restore_receipt == expected.restore_receipt
        assert outcome.lineage.attempt_id == receipt.attempt_id
    assert campaign.audit()


def test_artifact_transfers_renew_when_due_without_a_separate_check(tmp_path, monkeypatch):
    _, worker, link, _, _, _ = setup(tmp_path, monkeypatch, jobs=1)
    grant = worker.claim("schedule")
    assert grant is not None
    clock = SimpleNamespace(now=0)
    monkeypatch.setattr(
        worker_module,
        "time",
        SimpleNamespace(monotonic_ns=lambda: clock.now, perf_counter_ns=perf_counter_ns),
    )
    request = link.request
    boundaries = {"check", "stage"}

    def advance_before_transfer(route, body):
        response = request(route, body)
        if route in boundaries:
            boundaries.remove(route)
            clock.now += 7_000_000_000
        return response

    monkeypatch.setattr(link, "request", advance_before_transfer)
    link.operations.clear()
    result = worker.execute(grant, "schedule")
    assert result.result.status == "succeeded"
    assert result.misses > 0 and result.uploaded_bytes > 0
    operations = link.operations
    assert operations[: 2 + result.misses] == ["check", "heartbeat"] + ["download"] * result.misses
    staged = operations.index("stage")
    assert "phase" in operations[:staged] and "admit-action" in operations[:staged]
    uploads = operations[staged + 2 : -2]
    assert operations[staged + 1] == "heartbeat" and uploads == ["upload"] * len(uploads)
    assert uploads and operations[-2:] == ["check", "complete"]


@pytest.mark.parametrize("transfer", ("download", "upload"))
@pytest.mark.parametrize("reason", ("expiry", "cancellation"))
def test_coordinator_fences_artifacts_when_authority_changes_before_transfer(
    tmp_path, monkeypatch, transfer, reason
):
    now = [1_000_000_000]
    campaign, worker, link, _, _, _ = setup(tmp_path, monkeypatch, jobs=1, clock=lambda: now[0])
    grant = worker.claim("schedule")
    assert grant is not None
    perform = getattr(link, transfer)
    objects = []

    def revoke_before_transfer(token, ref, *args):
        objects.append(ref)
        if reason == "cancellation":
            campaign.cancel()
        else:
            now[0] += 31_000_000_000
        return perform(token, ref, *args)

    monkeypatch.setattr(link, transfer, revoke_before_transfer)
    if reason == "expiry":
        with pytest.raises(LeaseLost):
            worker.execute(grant, "schedule")
    else:
        assert worker.execute(grant, "schedule").result.status == "cancelled"
        assert campaign.status().cancelled == 1
    (ref,) = objects
    cache = worker.cache if transfer == "download" else link.coordinator.artifacts
    assert not cache.materialize(LocalStore(tmp_path / "inspection"), ref)
    assert campaign.status().succeeded == 0


def test_lost_commit_ack_is_idempotent_across_restart(tmp_path, monkeypatch):
    campaign, worker, link, connect, _, _ = setup(tmp_path, monkeypatch, jobs=1)
    grant = worker.claim("schedule")
    assert grant is not None
    link.drop = "complete"
    with pytest.raises(ArtifactWriteError, match="lost complete acknowledgement"):
        worker.execute(grant, "schedule")
    (result,) = campaign.results()
    previous = campaign.audit()
    assert link.final_request is not None
    restarted = connect()
    restarted.dispatch("worker", "complete", link.final_request)
    assert campaign.audit() == previous
    assert restarted.audit_outcome(result).lineage.attempt_id == grant.attempt_id


def test_lost_admission_ack_preserves_charge_and_rejects_stale_retry(tmp_path, monkeypatch):
    now = [1_000_000_000]
    campaign, worker, link, connect, _, _ = setup(
        tmp_path, monkeypatch, jobs=1, clock=lambda: now[0]
    )
    original = worker.claim("schedule")
    assert original is not None
    link.drop = "admit-action"
    with pytest.raises(ArtifactWriteError, match="lost admit-action acknowledgement"):
        worker.execute(original, "schedule")
    assert campaign.results() == ()
    now[0] += 20_100_000_000
    campaign.recover()
    assert campaign.status().spent.actions == 1
    link.coordinator = connect()
    link.drop = None
    with pytest.raises(LeaseLost):
        worker.complete(original, AttemptResult(status="failed", reason="stale_attempt"))
    replacement = worker.claim("schedule")
    assert replacement is not None and replacement.generation == original.generation + 1
    assert worker.execute(replacement, "schedule").result.status == "succeeded"
    assert len(campaign.results()) == 1 and campaign.status().spent.actions > 1


def test_remote_result_cannot_omit_authoritative_action_charges(tmp_path, monkeypatch):
    campaign, worker, link, _, _, _ = setup(tmp_path, monkeypatch, jobs=1)
    grant = worker.claim("schedule")
    assert grant is not None
    link.omit_action_charge = True
    with pytest.raises(ArtifactIntegrityError, match="durable action admissions"):
        worker.execute(grant, "schedule")
    assert campaign.results() == ()


def test_other_worker_cannot_renew_grant_or_fetch_plan(tmp_path, monkeypatch):
    _, worker, link, _, _, _ = setup(tmp_path, monkeypatch)
    grant = worker.claim("schedule")
    assert grant is not None
    with pytest.raises(CapabilityError, match="does not belong"):
        link.coordinator.dispatch("other", "heartbeat", encode_record(Fence(token=grant.token)))
    with pytest.raises(CapabilityError, match="does not belong"):
        with link.coordinator.open_download("other", grant.token, grant.job.plan):
            pytest.fail("another principal received the leased plan")


def test_mismatched_runtime_build_is_rejected_before_admission(tmp_path, monkeypatch):
    campaign, worker, link, _, _, _ = setup(tmp_path, monkeypatch)
    advert = WorkerRegistration(
        build=_BUILD.model_copy(update={"wheel": bytes_identity(b"different wheel")}),
        profile=worker.registry.describe("schedule"),
        boot=worker.boot,
    )
    with pytest.raises(CapabilityError, match="exact runtime build"):
        link.request("claim", encode_record(advert))
    assert campaign.status().attempts == 0


def test_cancellation_fences_remote_admission_and_preserves_provider_exposure(
    tmp_path, monkeypatch
):
    now = [1_000_000_000]
    campaign, worker, link, _, _, _ = setup(
        tmp_path, monkeypatch, jobs=1, clock=lambda: now[0], provider=True
    )
    grant = worker.claim("schedule")
    assert grant is not None
    for phase in ("restoring", "validating", "running"):
        link.request("phase", encode_record(Advance(token=grant.token, phase=phase)))
    admit = AdmitProvider(
        token=grant.token,
        admission=ProviderAdmission(
            client_request_id="mock-1",
            model="offline/mock",
            input_tokens=5,
            output_tokens=7,
        ),
    )
    ticket = decode_record(
        ProviderGrant, link.request("admit-provider", encode_record(admit))
    ).ticket
    campaign.cancel()
    with pytest.raises(JobCancelled):
        link.request("admit-action", encode_record(Fence(token=grant.token)))
    now[0] += 20_100_000_000
    campaign.recover()
    assert campaign.status().unresolved == Usage(model_requests=1, input_tokens=5, output_tokens=7)
    assert campaign.status().cancelled == 1 and worker.claim("schedule") is None
    settlement = SettleProvider(
        token=grant.token,
        ticket=ticket,
        settlement=ProviderSettlement(
            status="partial",
            input_tokens=4,
        ),
    )
    message = encode_record(settlement)
    link.request("settle-provider", message)
    evidence = campaign.audit()
    link.request("settle-provider", message)
    assert campaign.audit() == evidence
    assert campaign.status().spent == Usage(model_requests=1, input_tokens=4)
    assert campaign.status().unresolved == Usage(output_tokens=7)


def test_worker_heartbeat_cannot_extend_coordinator_attempt_deadline(tmp_path, monkeypatch):
    now = [1_000_000_000]
    _, worker, link, _, _, _ = setup(tmp_path, monkeypatch, jobs=1, clock=lambda: now[0])
    grant = worker.claim("schedule")
    assert grant is not None
    message = encode_record(Fence(token=grant.token))
    now[0] += 19_000_000_000
    remaining = decode_record(Ack, link.request("heartbeat", message)).remaining_ns
    assert remaining == 11_000_000_000
    now[0] += 11_000_000_000
    with pytest.raises(LeaseLost):
        link.request("heartbeat", message)
