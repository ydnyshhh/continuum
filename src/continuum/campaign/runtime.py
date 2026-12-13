"""Bridge local campaign leases to verified execution of immutable branch plans."""

from collections.abc import Callable
from typing import Protocol

from ..execution import (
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
)
from ..execution.records import EventKind
from ..integrations._structured_gateway import account_offline_dispatch
from ..integrations.structured_provider import (
    MockToolTransport,
    ProviderReceipt,
    StructuredProviderGateway,
)
from ..v2 import (
    BlobRef,
    ImplementationRef,
    InvalidReason,
    SchemaRef,
    Scored,
    bytes_identity,
    record_identity,
)
from .records import (
    AttemptResult,
    Lease,
    Phase,
    ProviderAdmission,
    ProviderSettlement,
    ProviderStatus,
    ProviderTicket,
)
from .store import Campaign

RUNTIME_IMPLEMENTATION = ImplementationRef(
    implementation=SchemaRef(namespace="continuum.campaign", name="local-runtime", version=1),
    configuration_digest=bytes_identity(b"trusted-local-runtime-offline-provider-v1"),
)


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
        if (
            settled.model_copy(
                update={
                    "status": "admitted",
                    "provider_request_id": None,
                    "completion": None,
                    "rejected_usage": None,
                }
            )
            != receipt
            or settled.status == "admitted"
        ):
            raise ArtifactIntegrityError("offline provider settlement differs from its admission")
        attempt.settle_provider(ticket, _settlement(settled))

    return observe


def reconcile_runtime_provider(
    campaign: Campaign,
    gateway: StructuredProviderGateway,
    *,
    attempt_id: str,
    client_request_id: str,
) -> bool:
    """Replay exact settled mock evidence after an interrupted campaign settlement.

    Return False when the matched gateway receipt is still admitted. Its
    dispatch or usage remains uncertain and its campaign exposure stays reserved.
    """
    if type(gateway.transport) is not MockToolTransport:
        raise ConfigError("campaign provider reconciliation requires the shipped offline mock")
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
    if receipt.request.lineage.attempt_id != attempt_id or _admission(receipt) != admission:
        raise ArtifactIntegrityError("gateway receipt differs from its campaign admission")
    if receipt.status == "admitted":
        return False
    ticket = ProviderTicket(
        campaign_id=campaign.status().campaign_id,
        attempt_id=attempt_id,
        client_request_id=client_request_id,
        admission_digest=record_identity(admission),
    )
    campaign.settle_provider(ticket, _settlement(receipt))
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


def execute_runtime_attempt(attempt: RuntimeAttempt, experiment: Experiment) -> AttemptResult:
    """Restore, execute and verify one leased branch in its local attempt store.

    This profile accounts for admitted actions and structured mock dispatches made
    synchronously on the calling thread. Phase metrics and deadlines cover elapsed
    execution. Active and environment usage meters are outside this binding.
    """
    lease = attempt.lease
    if lease.job.implementation != RUNTIME_IMPLEMENTATION:
        raise ConfigError("campaign job does not select the trusted runtime implementation")
    if lease.job.allowance.active_ms or lease.job.allowance.environment_ms:
        raise ConfigError("the local runtime binding does not meter elapsed usage allowances")
    if not attempt.store.shares_storage(experiment.store):
        raise ConfigError("campaign and execution must share the exact local store")
    attempt.phase("restoring")
    plan = attempt.store.get(BranchSpec, lease.job.plan)

    def admit(receipt: ProviderReceipt) -> Callable[[ProviderReceipt], None]:
        return _reserve(attempt, plan, receipt)

    with account_offline_dispatch(attempt.check, admit):
        try:
            session = experiment.fork_plan(
                lease.job.plan, attempt_id=lease.attempt_id, control=attempt
            )
        except (ArtifactIntegrityError, CapabilityError, RestoreMismatchError):
            return AttemptResult(status="invalid", reason="restore_invalid")
        with session:
            outcome = session.rollout()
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
        or lineage.branch_id != lease.job.plan.digest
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
        ("branch_created", lease.job.plan),
        ("restore_succeeded", restore),
        ("frozen", terminal.artifact),
        ("outcome", reference),
    )
    for kind, subject in publications:
        marker = attempt.store.find_event(
            plan.experiment_id, kind, subject, attempt_id=lease.attempt_id
        )
        if marker is None or marker.lineage != lineage:
            raise ArtifactIntegrityError("campaign outcome lacks its exact runtime publication")
    attempt.phase("committing")
    return AttemptResult(status="succeeded", artifact=reference)
