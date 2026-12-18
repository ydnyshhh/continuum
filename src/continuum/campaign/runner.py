"""Bounded cooperative workers for the single-host campaign profile."""

import time
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Literal

from ..artifacts import check_directory
from ..attempt_storage import ownership
from ..core.errors import (
    ArtifactIntegrityError,
    ArtifactWriteError,
    BudgetExceeded,
    ConfigError,
    EvaluationError,
    JobCancelled,
    LeaseLost,
    RestoreMismatchError,
)
from ..execution import Deadline, LocalStore
from ._money import MonetaryAdmissionPaused
from .records import (
    AttemptResult,
    CampaignStatus,
    Lease,
    Phase,
    ProviderAdmission,
    ProviderSettlement,
    ProviderTicket,
    WorkerProfile,
)
from .store import Campaign


class Attempt:
    """Capabilities bound to one admitted attempt and its disposable local scratch."""

    def __init__(self, campaign: Campaign, lease: Lease, scratch: Path, lease_ms: int) -> None:
        self.campaign = campaign
        self.lease = lease
        self.scratch = scratch
        self.deadline = Deadline.after(lease.job.timeout_ms / 1000)
        self._renew_ns = lease_ms * 1_000_000 // 3
        self._last_renewal = time.monotonic_ns()

    @property
    def store(self) -> LocalStore:
        return self.campaign.store

    def check(self) -> None:
        """Check both the operation timeout and the currently persisted fence."""
        if not self._renew_if_due():
            self.campaign.check(self.lease)
        self.deadline.check()

    def _renew_if_due(self) -> bool:
        self.deadline.check()
        now = time.monotonic_ns()
        if now - self._last_renewal >= self._renew_ns:
            self.campaign.heartbeat(self.lease)
            self._last_renewal = now
            self.deadline.check()
            return True
        return False

    def phase(self, name: Phase) -> None:
        self._renew_if_due()
        self.campaign.advance(self.lease, name, deadline=self.deadline)
        self.deadline.check()

    def admit_action(self) -> None:
        self._renew_if_due()
        self.campaign.admit_action(self.lease, deadline=self.deadline)
        self.deadline.check()

    def charge_runtime(self, *, active_ms: int, environment_ms: int = 0) -> None:
        self._renew_if_due()
        self.campaign.charge_runtime(self.lease, active_ms=active_ms, environment_ms=environment_ms)
        self.deadline.check()

    def admit_provider(self, admission: ProviderAdmission) -> ProviderTicket:
        self._renew_if_due()
        ticket = self.campaign.admit_provider(self.lease, admission, deadline=self.deadline)
        try:
            self.deadline.check()
        except JobCancelled:
            billing = "tariff_estimate" if admission.money is not None else "offline_no_billing"
            self.settle_provider(
                ticket, ProviderSettlement(status="not_dispatched", billing=billing)
            )
            raise
        return ticket

    def mark_provider_dispatch(self, ticket: ProviderTicket) -> None:
        self._renew_if_due()
        self.campaign.mark_provider_dispatch(self.lease, ticket)

    def settle_provider(self, ticket: ProviderTicket, settlement: ProviderSettlement) -> None:
        if (
            ticket.attempt_id != self.lease.attempt_id
            or ticket.campaign_id != self.lease.campaign_id
        ):
            raise ArtifactIntegrityError("provider settlement crosses the attempt scope")
        self.campaign.settle_provider(ticket, settlement)


type Execute = Callable[[Attempt], AttemptResult]


def classify_execution_error(error: Exception) -> AttemptResult:
    """Map a trusted execution failure to the campaign's durable disposition."""
    if isinstance(error, JobCancelled):
        return AttemptResult(status="cancelled", reason="operation_cancelled")
    if isinstance(error, EvaluationError):
        return AttemptResult(status="evaluator_failed", reason="evaluator_error")
    if isinstance(error, ArtifactIntegrityError | RestoreMismatchError):
        return AttemptResult(status="invalid", reason="integrity_or_restore_invalid")
    if isinstance(error, ArtifactWriteError | OSError):
        return AttemptResult(status="failed", reason="local_io_failure", retryable=True)
    if isinstance(error, BudgetExceeded):
        return AttemptResult(status="failed", reason="budget_exceeded")
    return AttemptResult(status="failed", reason="executor_error")


def _execute(
    campaign: Campaign,
    lease: Lease,
    executor: Execute,
    attempts: Path,
    lease_ms: int,
) -> Literal["deferred"] | None:
    deadline = None
    try:
        with ownership(attempts, lease.attempt_id) as held:
            if not held:
                raise LeaseLost("campaign scratch is already owned")
            with TemporaryDirectory(prefix=f"{lease.attempt_id}-", dir=attempts) as scratch:
                attempt = Attempt(campaign, lease, Path(scratch), lease_ms)
                deadline = attempt.deadline
                attempt.check()
                result = executor(attempt)
                if result.status != "cancelled":
                    attempt.check()
    except LeaseLost:
        return
    except MonetaryAdmissionPaused as error:
        try:
            if campaign.defer_monetary_attempt(lease, error):
                return "deferred"
        except LeaseLost:
            return
        except JobCancelled as cancellation:
            result = classify_execution_error(cancellation)
        else:
            result = classify_execution_error(error)
    except Exception as error:
        result = classify_execution_error(error)
    try:
        campaign.complete(lease, result, deadline=deadline)
    except JobCancelled:
        reason = (
            "operation_timeout"
            if deadline is not None and deadline.remaining() == 0
            else ("campaign_cancelled")
        )
        try:
            campaign.complete(lease, AttemptResult(status="cancelled", reason=reason))
        except LeaseLost:
            return
    except LeaseLost:
        return
    except BudgetExceeded:
        try:
            campaign.complete(lease, AttemptResult(status="failed", reason="budget_exceeded"))
        except LeaseLost:
            return


def run(
    campaign: Campaign,
    worker: WorkerProfile,
    execute: Execute,
    *,
    workers: int,
) -> CampaignStatus:
    """Run one finite local worker pool. A blocked callback must cooperate to stop."""
    policy = campaign.policy()
    worker = WorkerProfile.model_validate(worker)
    if type(workers) is not int or not 1 <= workers <= policy.workers or not callable(execute):
        raise ConfigError("worker count or executor is incompatible with the campaign")
    campaign.recover()
    attempts = campaign.path / "attempts"
    check_directory(attempts, create=True)

    def drain() -> None:
        while True:
            if (lease := campaign.claim(worker)) is not None:
                if _execute(campaign, lease, execute, attempts, policy.lease_ms) == "deferred":
                    return
                continue
            if (delay := campaign.next_claim_delay(worker)) is None:
                return
            time.sleep(delay)

    with ThreadPoolExecutor(max_workers=workers) as pool:
        for future in tuple(pool.submit(drain) for _ in range(workers)):
            future.result()
    return campaign.recover()
