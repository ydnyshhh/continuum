"""Bridge local campaign leases to verified execution of immutable branch plans."""

from collections.abc import Callable
from typing import Annotated, Literal, Protocol

from pydantic import Field

from ..core.errors import BudgetExceeded
from ..execution import (
    MAX_SESSION_ACTIONS,
    ArtifactIntegrityError,
    BranchSpec,
    CapabilityError,
    ConfigError,
    Deadline,
    Experiment,
    FrozenState,
    LocalStore,
    Outcome,
    RestoreMismatchError,
    RestoreReceipt,
    Session,
)
from ..execution.records import EventKind, ExperimentId, Lineage
from ..inference import UncertainProviderResult
from ..integrations._structured_gateway import (
    MeteredDispatch,
    account_metered_dispatch,
    account_offline_dispatch,
)
from ..integrations.prime_inference import PrimeHostedTransport, ProviderProfile
from ..integrations.structured_provider import (
    MockToolTransport,
    ProviderReceipt,
    StructuredProviderGateway,
)
from ..v2 import (
    ActionEnvelope,
    BlobRef,
    ImplementationRef,
    InvalidReason,
    SchemaRef,
    Scored,
    bytes_identity,
    record_identity,
)
from ..v2.records import V2Record
from . import _money
from .monetary import MonetaryEvidence, MonetaryPolicy, MonetaryRequest, Tariff
from .records import (
    AttemptResult,
    Lease,
    Phase,
    ProviderAdmission,
    ProviderSettlement,
    ProviderStatus,
    ProviderTicket,
)
from .runner import Attempt
from .store import Campaign

RUNTIME_IMPLEMENTATION = ImplementationRef(
    implementation=SchemaRef(namespace="continuum.campaign", name="local-runtime", version=1),
    configuration_digest=bytes_identity(b"trusted-local-runtime-offline-provider-v1"),
)
PRIME_RUNTIME_IMPLEMENTATION = ImplementationRef(
    implementation=SchemaRef(
        namespace="continuum.campaign", name="local-metered-runtime", version=1
    ),
    configuration_digest=bytes_identity(b"trusted-local-runtime-prime-metered-v1"),
)
PRIME_SOURCE_IMPLEMENTATION = ImplementationRef(
    implementation=SchemaRef(
        namespace="continuum.campaign", name="local-metered-source", version=1
    ),
    configuration_digest=bytes_identity(b"trusted-local-source-prime-metered-v1"),
)


class PrimeSourcePlan(V2Record):
    """An immutable source-recording slot leased by the existing local campaign runner."""

    record_kind: Literal["campaign-metered-source-plan"] = "campaign-metered-source-plan"
    experiment_id: ExperimentId
    policy: ImplementationRef
    evaluator: ImplementationRef
    actions: Annotated[int, Field(ge=1, le=MAX_SESSION_ACTIONS)]


class RuntimeAttempt(Protocol):
    """Authority and local artifacts required by the generic campaign binding."""

    @property
    def lease(self) -> Lease: ...
    @property
    def deadline(self) -> Deadline: ...
    @property
    def store(self) -> LocalStore: ...
    def check(self) -> None: ...
    def phase(self, name: Phase) -> None: ...
    def admit_action(self) -> None: ...
    def admit_provider(self, admission: ProviderAdmission) -> ProviderTicket: ...
    def settle_provider(self, ticket: ProviderTicket, settlement: ProviderSettlement) -> None: ...


def _settlement(receipt: ProviderReceipt) -> ProviderSettlement:
    usage = receipt.completion.usage if receipt.completion is not None else None
    if receipt.rejected_usage is not None:
        usage = receipt.rejected_usage.usage
    inputs = usage.prompt_tokens if usage is not None else None
    outputs = usage.completion_tokens if usage is not None else None
    total = usage.total_tokens if usage is not None else None
    status: ProviderStatus
    if receipt.status in ("not_dispatched", "over_budget"):
        status = receipt.status
    elif inputs is not None and outputs is not None:
        status = "complete"
    elif receipt.completion is not None or receipt.rejected_usage is not None:
        status = "partial"
    else:
        status = "unknown"
    return ProviderSettlement(
        status=status,
        provider_request_id=receipt.provider_request_id,
        input_tokens=inputs,
        output_tokens=outputs,
        reported_total_tokens=total,
    )


def _admission(receipt: ProviderReceipt) -> ProviderAdmission:
    request = receipt.request
    return ProviderAdmission(
        client_request_id=receipt.client_request_id,
        model=request.model,
        input_tokens=receipt.token_reservation - request.max_completion_tokens,
        output_tokens=request.max_completion_tokens,
    )


def prime_tariff(profile: ProviderProfile) -> Tariff:
    """Project the verified profile into the campaign's exact USD tariff contract."""
    tariff, protocol = profile.tariff, profile.require_protocol()
    return Tariff(
        evidence_digest=profile.catalog_sha256,
        input_microusd_per_million=tariff.input_microusd_per_million,
        output_microusd_per_million=tariff.output_microusd_per_million,
        cache_read_microusd_per_million=tariff.cache_read_microusd_per_million,
        cache_write_microusd_per_million=tariff.cache_write_microusd_per_million,
        additional_microusd_per_request=protocol.additional_microusd_per_request,
    )


def _metered_admission(
    receipt: ProviderReceipt,
    transport: PrimeHostedTransport,
    policy: MonetaryPolicy,
) -> ProviderAdmission:
    profile = transport.profile
    request = receipt.request
    if (
        request.model != profile.model
        or request.wire_profile != "prime-chat-v1"
        or policy.billing_alias != profile.billing_alias
        or receipt.transport != transport.identity
    ):
        raise ArtifactIntegrityError("Prime request differs from its metered scope")
    return ProviderAdmission(
        client_request_id=receipt.client_request_id,
        model=request.model,
        endpoint_class="hosted_metered",
        input_tokens=receipt.token_reservation - request.max_completion_tokens,
        output_tokens=request.max_completion_tokens,
        money=MonetaryRequest(
            operation=receipt.operation,
            wire_digest=receipt.wire_digest,
            profile_digest=profile.identity,
            tariff_digest=prime_tariff(profile).identity,
            plan_digest=policy.plan_digest,
            approval_digest=policy.approval_digest,
        ),
    )


def _metered_settlement(
    receipt: ProviderReceipt,
    policy: MonetaryPolicy,
    admission: ProviderAdmission,
) -> ProviderSettlement:
    generic = _settlement(receipt)
    if generic.status == "not_dispatched":
        return ProviderSettlement(status="not_dispatched", billing="tariff_estimate")
    evidence = None
    if receipt.completion is not None:
        evidence = receipt.completion.metering
    elif receipt.rejected_usage is not None:
        evidence = receipt.rejected_usage.metering
    price = MonetaryEvidence(
        raw_usage_digest=evidence.raw_usage_digest if evidence is not None else None,
        raw_response_digest=evidence.raw_response_digest if evidence is not None else None,
        cache_write_tokens=evidence.cache_write_input_tokens if evidence is not None else None,
        reported_cost_microusd=evidence.reported_cost_microusd if evidence is not None else None,
        transport_elapsed_ns=receipt.transport_elapsed_ns,
        http_status=receipt.http_status,
        unverified_cost_format=evidence is not None
        and evidence.unknown_reason == "unverified_cost_format",
    )
    if generic.status == "complete" and price.raw_usage_digest is None:
        return ProviderSettlement(
            status="unknown",
            billing="tariff_estimate",
            provider_request_id=generic.provider_request_id,
            money=price,
        )
    status = (
        "partial"
        if generic.status == "complete" and price.unverified_cost_format
        else generic.status
    )
    result = ProviderSettlement(
        status=status,
        billing="tariff_estimate",
        money=price,
        provider_request_id=generic.provider_request_id,
        input_tokens=generic.input_tokens,
        output_tokens=generic.output_tokens,
        reported_total_tokens=generic.reported_total_tokens,
        cached_tokens=evidence.cached_input_tokens if evidence is not None else None,
        reasoning_tokens=evidence.reasoning_output_tokens if evidence is not None else None,
    )
    if result.status != "over_budget" and _money.overage(policy, admission, result):
        result = result.model_copy(update={"status": "over_budget"})
    return result


def _match_receipt(admitted: ProviderReceipt, settled: ProviderReceipt) -> None:
    if (
        settled.status == "admitted"
        or settled.model_copy(
            update={
                "status": "admitted",
                "provider_request_id": None,
                "completion": None,
                "rejected_usage": None,
                "transport_elapsed_ns": None,
                "http_status": None,
                "http_error": None,
            }
        )
        != admitted
    ):
        raise ArtifactIntegrityError("provider settlement differs from its admission")


def _reserve_metered(
    attempt: Attempt,
    experiment_id: str,
    branch_id: str | None,
    policy_id: ImplementationRef,
    transport: PrimeHostedTransport,
    receipt: ProviderReceipt,
) -> MeteredDispatch:
    request = receipt.request
    if (
        receipt.status != "admitted"
        or request.policy != policy_id
        or request.lineage.experiment_id != experiment_id
        or request.lineage.branch_id != branch_id
        or request.lineage.attempt_id != attempt.lease.attempt_id
    ):
        raise ArtifactIntegrityError("Prime provider dispatch crosses its leased execution scope")
    monetary = attempt.campaign.policy().money
    if monetary is None:
        raise ConfigError("Prime provider requires an approved local monetary policy")
    admission = _metered_admission(receipt, transport, monetary)
    ticket = attempt.admit_provider(admission)

    def observe(settled: ProviderReceipt) -> None:
        _match_receipt(receipt, settled)
        evidence = _metered_settlement(settled, monetary, admission)
        attempt.settle_provider(ticket, evidence)
        if evidence.status == "over_budget":
            raise BudgetExceeded("Prime usage or tariff exceeded its reservation")
        if evidence.money is not None and evidence.money.unverified_cost_format:
            raise UncertainProviderResult("Prime reported cost in an unverified billing format")

    return MeteredDispatch(
        lambda: attempt.mark_provider_dispatch(ticket), observe, monetary.expires_utc_ns
    )


def _reserve(
    attempt: RuntimeAttempt, plan: BranchSpec, receipt: ProviderReceipt
) -> Callable[[ProviderReceipt], None]:
    request, lease = receipt.request, attempt.lease
    lineage = request.lineage
    if (
        receipt.status != "admitted"
        or request.policy != plan.policy
        or lineage.experiment_id != plan.experiment_id
        or lineage.branch_id != lease.job.plan.digest
        or lineage.attempt_id != lease.attempt_id
    ):
        raise ArtifactIntegrityError("offline provider dispatch crosses its leased branch plan")
    ticket = attempt.admit_provider(_admission(receipt))

    def observe(settled: ProviderReceipt) -> None:
        _match_receipt(receipt, settled)
        attempt.settle_provider(ticket, _settlement(settled))

    return observe


def reconcile_runtime_provider(
    campaign: Campaign,
    gateway: StructuredProviderGateway,
    *,
    attempt_id: str,
    client_request_id: str,
) -> bool:
    """Replay a matched settlement or close a proven expired nondispatch.

    Recover the campaign before reconciling an expired admission. Return False while
    an admitted receipt still lacks definitive evidence of its dispatch disposition.
    """
    transport = gateway.transport
    monetary = campaign.policy().money
    matches = [
        receipt for receipt in gateway.records() if receipt.client_request_id == client_request_id
    ]
    admissions = [
        admission
        for admission, _ in campaign.provider_records(attempt_id)
        if admission.client_request_id == client_request_id
    ]
    if len(matches) != 1 or len(admissions) != 1:
        raise ArtifactIntegrityError("reconciliation requires both the admission and its receipt")
    (receipt,), (admission,) = matches, admissions
    if isinstance(transport, PrimeHostedTransport) and monetary is not None:
        expected = _metered_admission(receipt, transport, monetary)
    elif type(transport) is MockToolTransport and monetary is None:
        expected = _admission(receipt)
    else:
        raise ConfigError("provider reconciliation requires the matching campaign billing policy")
    if receipt.request.lineage.attempt_id != attempt_id or expected != admission:
        raise ArtifactIntegrityError("gateway receipt differs from its campaign admission")
    ticket = ProviderTicket(
        campaign_id=campaign.status().campaign_id,
        attempt_id=attempt_id,
        client_request_id=client_request_id,
        admission_digest=record_identity(admission),
    )
    if receipt.status == "admitted":
        if monetary is None:
            return False
        return gateway.reconcile_metered_nondispatch(
            receipt, lambda: campaign.reconcile_expired_nondispatch(ticket)
        )
    observed = (
        _metered_settlement(receipt, monetary, admission)
        if monetary is not None
        else _settlement(receipt)
    )
    campaign.settle_provider(ticket, observed)
    return True


def _invalid(outcome: Outcome) -> AttemptResult:
    reason = outcome.evaluation.result
    if isinstance(reason, Scored):
        raise ArtifactIntegrityError("a scored outcome requires accepted evidence")
    if reason.reason == InvalidReason.EVALUATOR_ERROR:
        return AttemptResult(status="evaluator_failed", reason=reason.reason.value)
    if reason.reason == InvalidReason.CANCELLED:
        return AttemptResult(status="cancelled", reason=reason.reason.value)
    if reason.reason == InvalidReason.EXECUTION_ERROR and outcome.evaluation.terminal is None:
        return AttemptResult(status="failed", reason=reason.reason.value)
    return AttemptResult(status="invalid", reason=reason.reason.value)


def _verify_publications(
    attempt: RuntimeAttempt, lineage: Lineage, publications: tuple[tuple[EventKind, BlobRef], ...]
) -> None:
    for kind, subject in publications:
        marker = attempt.store.find_event(
            lineage.experiment_id, kind, subject, attempt_id=attempt.lease.attempt_id
        )
        if marker is None or marker.lineage != lineage:
            raise ArtifactIntegrityError("campaign outcome lacks its exact runtime publication")


def execute_runtime_attempt(
    attempt: RuntimeAttempt,
    experiment: Experiment,
    *,
    prime_transport: PrimeHostedTransport | None = None,
    proposal_timeout: float | None = None,
) -> AttemptResult:
    """Restore, execute and verify one leased branch in its local attempt store.

    The local metered profile uses the same restore and action admission path as the
    shipped mock profile. Phase metrics and deadlines cover elapsed execution.
    """
    lease = attempt.lease
    if prime_transport is not None and not isinstance(attempt, Attempt):
        raise ConfigError("Prime execution requires the trusted local attempt")
    expected = RUNTIME_IMPLEMENTATION if prime_transport is None else PRIME_RUNTIME_IMPLEMENTATION
    if lease.job.implementation != expected:
        raise ConfigError("campaign job does not select the trusted runtime implementation")
    if lease.job.allowance.active_ms or lease.job.allowance.environment_ms:
        raise ConfigError("the local runtime binding does not meter elapsed usage allowances")
    if not attempt.store.shares_storage(experiment.store):
        raise ConfigError("campaign and execution must share the exact local store")
    plan_ref = lease.job.plan
    if isinstance(attempt, Attempt) and prime_transport is not None:
        slot, concrete = attempt.campaign.canary_execution_plan(lease)
        if slot is not None:
            if slot.arm is None or slot.model != prime_transport.profile.model:
                raise ConfigError("Prime continuation does not match its reviewed canary slot")
            if not prime_transport.offline:
                raise ConfigError("reviewed canary binding permits only offline transport")
            if concrete is None:
                return AttemptResult(status="invalid", reason="canary_missing_branch")
            plan_ref = concrete
    attempt.phase("restoring")
    plan = attempt.store.get(BranchSpec, plan_ref)

    def admit(receipt: ProviderReceipt) -> Callable[[ProviderReceipt], None]:
        return _reserve(attempt, plan, receipt)

    def meter(receipt: ProviderReceipt) -> MeteredDispatch:
        if not isinstance(attempt, Attempt) or prime_transport is None:
            raise ConfigError("Prime execution requires the trusted local attempt")
        return _reserve_metered(
            attempt,
            plan.experiment_id,
            plan_ref.digest,
            plan.policy,
            prime_transport,
            receipt,
        )

    accounting = (
        account_offline_dispatch(attempt.check, admit)
        if prime_transport is None
        else account_metered_dispatch(prime_transport.identity, attempt.check, meter)
    )
    with accounting:
        try:
            session = experiment.fork_plan(plan_ref, attempt_id=lease.attempt_id, control=attempt)
        except (ArtifactIntegrityError, CapabilityError, RestoreMismatchError):
            return AttemptResult(status="invalid", reason="restore_invalid")
        with session:
            outcome = session.rollout(proposal_timeout=proposal_timeout)
            if outcome.evaluation.terminal is not None:
                attempt.phase("cleanup")

    attempt.check()
    if not isinstance(outcome.evaluation.result, Scored):
        return _invalid(outcome)
    reference, lineage = session.outcome_ref, outcome.lineage
    restore = outcome.restore_receipt
    terminal = outcome.evaluation.terminal
    if (
        reference is None
        or restore is None
        or terminal is None
        or lineage.experiment_id != plan.experiment_id
        or lineage.branch_id != plan_ref.digest
        or lineage.attempt_id != lease.attempt_id
        or outcome.parent_cut != plan.parent_cut
        or outcome.evaluation.evaluator.identity != plan.evaluator
        or attempt.store.get(Outcome, reference) != outcome
    ):
        raise ArtifactIntegrityError("runtime outcome does not match its leased plan and restore")
    restored = attempt.store.get(RestoreReceipt, restore)
    frozen = attempt.store.get(FrozenState, terminal.artifact)
    if restored.cut != plan.parent_cut or frozen.history_head != outcome.history_head:
        raise ArtifactIntegrityError("runtime outcome has incompatible restored or frozen evidence")
    for component in (*restored.components, *frozen.components):
        attempt.store.get_blob(component.artifact)
    publications: tuple[tuple[EventKind, BlobRef], ...] = (
        ("branch_created", plan_ref),
        ("restore_succeeded", restore),
        ("frozen", terminal.artifact),
        ("outcome", reference),
    )
    _verify_publications(attempt, lineage, publications)
    attempt.phase("committing")
    return AttemptResult(status="succeeded", artifact=reference)


def execute_prime_source(
    attempt: Attempt,
    experiment: Experiment,
    transport: PrimeHostedTransport,
    *,
    observe: Callable[[Session], None] | None = None,
    proposal_timeout: float | None = None,
    capture_before: Callable[[ActionEnvelope, int, Deadline], bool] | None = None,
) -> AttemptResult:
    """Record a leased source with the same session and campaign budget as branch execution."""
    lease = attempt.lease
    if lease.job.implementation != PRIME_SOURCE_IMPLEMENTATION:
        raise ConfigError("campaign job does not select the metered source implementation")
    if lease.job.allowance.active_ms or lease.job.allowance.environment_ms:
        raise ConfigError("the local runtime binding does not meter elapsed usage allowances")
    if not attempt.store.shares_storage(experiment.store):
        raise ConfigError("campaign and execution must share the exact local store")
    slot, plan_ref = attempt.campaign.canary_execution_plan(lease)
    if slot is not None:
        if slot.arm is not None or slot.model != transport.profile.model:
            raise ConfigError("Prime source does not match its reviewed canary slot")
        if not transport.offline:
            raise ConfigError("reviewed canary binding permits only offline transport")
    if plan_ref is None:
        raise ConfigError("Prime source does not have a concrete recording plan")
    plan = attempt.store.get(PrimeSourcePlan, plan_ref)
    if (plan.experiment_id, plan.policy, plan.evaluator) != (
        experiment.experiment_id,
        experiment.policy_spec.identity,
        experiment.evaluator_descriptor.identity,
    ) or plan.actions > lease.job.allowance.actions:
        raise ArtifactIntegrityError("source plan differs from its leased execution scope")

    def meter(receipt: ProviderReceipt) -> MeteredDispatch:
        return _reserve_metered(attempt, plan.experiment_id, None, plan.policy, transport, receipt)

    attempt.phase("restoring")
    with account_metered_dispatch(transport.identity, attempt.check, meter):
        with experiment.record(
            plan.actions, attempt_id=lease.attempt_id, control=attempt
        ) as session:
            if observe is not None:
                observe(session)
            outcome = session.rollout(
                proposal_timeout=proposal_timeout, capture_before=capture_before
            )
            if outcome.evaluation.terminal is not None:
                attempt.phase("cleanup")
    attempt.check()
    if not isinstance(outcome.evaluation.result, Scored):
        return _invalid(outcome)
    reference, lineage = session.outcome_ref, outcome.lineage
    terminal = outcome.evaluation.terminal
    if (
        reference is None
        or terminal is None
        or lineage.experiment_id != plan.experiment_id
        or lineage.attempt_id != lease.attempt_id
        or lineage.branch_id is not None
        or outcome.parent_cut is not None
        or outcome.restore_receipt is not None
        or outcome.evaluation.evaluator.identity != plan.evaluator
        or attempt.store.get(Outcome, reference) != outcome
    ):
        raise ArtifactIntegrityError("source outcome differs from its campaign lease")
    frozen = attempt.store.get(FrozenState, terminal.artifact)
    if frozen.history_head != outcome.history_head:
        raise ArtifactIntegrityError("source outcome differs from its frozen history")
    for component in frozen.components:
        attempt.store.get_blob(component.artifact)
    _verify_publications(attempt, lineage, (("frozen", terminal.artifact), ("outcome", reference)))
    attempt.phase("committing")
    return AttemptResult(status="succeeded", artifact=reference)
