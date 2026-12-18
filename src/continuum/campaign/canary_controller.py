"""Run and audit the registered canary through injected transports only."""

from collections.abc import Mapping
from dataclasses import dataclass
from typing import cast

from ..core.canonical import decode
from ..core.errors import (
    ArtifactIntegrityError,
    ConfigError,
    JobCancelled,
    ProposalDeadlineExceeded,
)
from ..execution import BranchSpec, Deadline, Experiment
from ..execution.records import AttemptStart, CheckpointManifest, RuntimeEvent, Turn
from ..integrations._prime_protocol import PrimeChatDialect, PrimeSampling
from ..integrations.prime_inference import PrimeHostedTransport
from ..integrations.structured_provider import ProviderReceipt, StructuredProviderFactory
from ..research.canary_tasks import CanaryTask
from ..research.live_plan import CanaryPlan, Slot
from ..v2 import ActionEnvelope, BlobRef, ObservationEnvelope, Payload
from ..v2._json import read_canonical_object
from . import _canary
from ._canary import CanaryBinding, CanaryMissingSource, CanaryRequestBinding, CanarySlot
from .monetary import MonetaryStatus
from .records import AcceptedResult, AttemptResult, CampaignStatus, WorkerProfile
from .runner import Attempt
from .runtime import (
    PRIME_RUNTIME_IMPLEMENTATION,
    PRIME_SOURCE_IMPLEMENTATION,
    PrimeSourcePlan,
    execute_prime_source,
    execute_runtime_attempt,
    reconcile_runtime_provider,
)
from .store import Campaign

_PROPOSAL_SECONDS = 5.0
_SOURCES = WorkerProfile(implementations=(PRIME_SOURCE_IMPLEMENTATION,))
_BRANCHES = WorkerProfile(implementations=(PRIME_RUNTIME_IMPLEMENTATION,))


@dataclass(frozen=True, slots=True)
class CanaryExecution:
    task: CanaryTask
    experiment: Experiment
    transport: PrimeHostedTransport

    @property
    def provider(self) -> StructuredProviderFactory:
        factory = self.experiment.policy
        if type(factory) is not StructuredProviderFactory:
            raise ConfigError("canary requires the registered structured policy")
        return factory


@dataclass(frozen=True, slots=True)
class CanaryDecision:
    """Public proposal facts reconstructed from the exact execution journal."""

    proposal_sequence: int
    proposal: ActionEnvelope
    remaining_actions: int
    alternative: Payload | None
    reason: str
    checkpoint: BlobRef | None


@dataclass(frozen=True, slots=True)
class CanarySourceAudit:
    source_sample: str
    attempt_id: str | None
    decisions: tuple[CanaryDecision, ...]
    cut: BlobRef | None
    accepted_source_tool_continuation: bool


@dataclass(frozen=True, slots=True)
class CanarySlotAudit:
    sample: str
    arm: str | None
    status: str
    reason: str | None
    attempt_id: str | None = None
    artifact: BlobRef | None = None
    source_reason: str | None = None


@dataclass(frozen=True, slots=True)
class CanaryControllerReport:
    status: CampaignStatus
    monetary: MonetaryStatus
    sources: tuple[CanarySourceAudit, ...]
    slots: tuple[CanarySlotAudit, ...]
    planned_samples: tuple[str, ...]
    request_bindings: tuple[CanaryRequestBinding, ...]
    unused_request_admissions: tuple[str, ...]
    missing_sources: tuple[CanaryMissingSource, ...]


class OfflineCanaryController:
    """Reopen the same local campaign and provider ledgers at each durable boundary."""

    def __init__(
        self,
        campaign: Campaign,
        registrations: Mapping[str, CanaryExecution],
        *,
        expected_digest: str,
    ) -> None:
        policy = campaign.policy()
        if policy.canary is None or policy.canary.plan.digest != expected_digest:
            raise ConfigError("the controller requires the pinned canary plan")
        self.campaign = campaign
        self._registrations = dict(registrations)
        self._rows = _canary.read_slots(campaign.store, policy.canary)
        self._sources = {slot.sample: slot for slot in campaign.canary_sources()}
        self._by_source = {slot.source: slot.sample for slot in self._sources.values()}
        self._sample_sources = {row.sample: self._by_source[row.source] for row in self._rows}
        if set(self._registrations) != set(self._sources):
            raise ConfigError("register each exact reviewed source sample once")
        plan = decode(CanaryPlan, campaign.store.get_blob(policy.canary.plan))
        roots = {root.root_identity(): root.name for root in plan.roots}
        for sample, source in self._sources.items():
            execution = self._registrations[sample]
            experiment, transport = execution.experiment, execution.transport
            if type(transport) is not PrimeHostedTransport or not transport.offline:
                raise ConfigError("the canary controller requires offline injected transport")
            if (
                execution.provider.gateway.transport is not transport
                or transport.profile.model != source.model
                or roots.get(source.root) != execution.task.root
                or experiment.domain is not execution.task.domain
                or experiment.evaluator is not execution.task.evaluator
                or not campaign.store.shares_storage(experiment.store)
            ):
                raise ConfigError("source registration differs from the approved offline roster")
            execution.task.reviewed_menu()
            reviewed_dialect = PrimeChatDialect(
                transport.profile, PrimeSampling(reasoning_effort=plan.protocol.reasoning_effort)
            )
            if (
                transport.profile.require_protocol().tool_choice != plan.protocol.tool_choice
                or transport.dialect.identity != reviewed_dialect.identity
            ):
                raise ConfigError("canary transport differs from the reviewed wire settings")
            expected_policy = StructuredProviderFactory(
                execution.provider.gateway,
                execution.task.tools,
                model=source.model,
                instruction=execution.task.instruction,
                max_completion_tokens=plan.protocol.output_admission_tokens_including_reasoning,
                dialect=reviewed_dialect,
            )
            if experiment.policy_spec != expected_policy.spec:
                raise ConfigError("canary policy differs from the reviewed task and tool protocol")
            recording = self._recording(source)
            if (
                recording.experiment_id,
                recording.policy,
                recording.evaluator,
                recording.actions,
            ) != (
                experiment.experiment_id,
                experiment.policy_spec.identity,
                experiment.evaluator_descriptor.identity,
                plan.protocol.source_actions,
            ):
                raise ConfigError("source registration differs from the immutable recording plan")

    def _recording(self, source: CanarySlot) -> PrimeSourcePlan:
        return self.campaign.store.get(PrimeSourcePlan, source.source_plan)

    def _recover(self) -> None:
        status = self.campaign.recover()
        if status.active:
            raise ConfigError("wait for existing offline canary leases to complete or expire")
        for admission in self.campaign.canary_request_bindings():
            execution = self._registrations[self._sample_sources[admission.sample]]
            gateway = execution.provider.gateway
            matches = [
                receipt
                for receipt in gateway.records()
                if receipt.client_request_id == admission.client_request_id
            ]
            if len(matches) != 1:
                raise ArtifactIntegrityError("canary gateway lacks its exact campaign admission")
            (receipt,) = matches
            request, settlement = next(
                (request, settled)
                for request, settled in self.campaign.provider_records(admission.attempt_id)
                if request.client_request_id == admission.client_request_id
            )
            if (
                receipt.request.lineage.attempt_id != admission.attempt_id
                or receipt.request.model != admission.model
                or receipt.transport != execution.transport.identity
                or request.money is None
                or request.money.wire_digest != receipt.wire_digest
            ):
                raise ArtifactIntegrityError(
                    "canary gateway receipt crosses its campaign admission"
                )
            if (
                settlement is None
                or settlement.status in ("unknown", "partial")
                or (settlement.status == "not_dispatched" and matches[0].status == "admitted")
            ):
                reconcile_runtime_provider(
                    self.campaign,
                    gateway,
                    attempt_id=admission.attempt_id,
                    client_request_id=admission.client_request_id,
                )

    def _execute_source(self, attempt: Attempt) -> AttemptResult:
        slot = self.campaign.store.get(CanarySlot, attempt.lease.job.plan)
        execution = self._registrations[slot.sample]
        selected = False

        def select(proposal: ActionEnvelope, remaining: int, deadline: Deadline) -> bool:
            nonlocal selected
            if not selected and remaining > 0:
                reason, _ = execution.task.reviewed_alternative(proposal.payload, deadline)
                selected = reason == "eligible"
                return selected
            return False

        try:
            return execute_prime_source(
                attempt,
                execution.experiment,
                execution.transport,
                proposal_timeout=_PROPOSAL_SECONDS,
                capture_before=select,
            )
        except JobCancelled as error:
            return _cancelled_attempt(attempt, error)

    def _execute_branch(self, attempt: Attempt) -> AttemptResult:
        slot = self.campaign.store.get(CanarySlot, attempt.lease.job.plan)
        execution = self._registrations[self._by_source[slot.source]]
        try:
            return execute_runtime_attempt(
                attempt,
                execution.experiment,
                prime_transport=execution.transport,
                proposal_timeout=_PROPOSAL_SECONDS,
            )
        except JobCancelled as error:
            return _cancelled_attempt(attempt, error)

    def run_sources(self) -> CampaignStatus:
        """Recover the ledger and execute only still-claimable source slots."""
        self._recover()
        return self.campaign.run(_SOURCES, self._execute_source)

    def _accepted_slots(self) -> dict[str, AcceptedResult]:
        return {
            self.campaign.store.get(CanarySlot, accepted.job.plan).sample: accepted
            for accepted in self.campaign.results()
        }

    def _source_audit(self, sample: str, accepted: AcceptedResult | None) -> CanarySourceAudit:
        if accepted is None:
            return CanarySourceAudit(sample, None, (), None, False)
        execution = self._registrations[sample]
        events = tuple(
            event
            for event in execution.experiment.audit()
            if event.lineage.attempt_id == accepted.attempt_id
        )
        if not events:
            if accepted.result.status == "succeeded":
                raise ArtifactIntegrityError("accepted source lacks an execution journal")
            return CanarySourceAudit(sample, accepted.attempt_id, (), None, False)
        return _replay_source(sample, execution, accepted, events)

    def _check_binding(self, summary: CanarySourceAudit, binding: CanaryBinding) -> None:
        alternative = next(
            (entry.alternative for entry in summary.decisions if entry.checkpoint is not None),
            None,
        )
        bound = (
            self.campaign.store.get(BranchSpec, binding.alternative).intervention.payload
            if binding.alternative is not None
            else None
        )
        if (
            binding.source_attempt != summary.attempt_id
            or binding.cut != summary.cut
            or bound != alternative
        ):
            raise ArtifactIntegrityError(
                "campaign binding differs from the first eligible proposal"
            )

    def bind_sources(self) -> tuple[CanaryBinding, ...]:
        """Build or confirm sibling bindings from accepted source journals."""
        self.campaign.audit()
        current = {binding.source: binding for binding in self.campaign.canary_bindings()}
        for sample, accepted in self._accepted_slots().items():
            if sample not in self._sources or accepted.result.status != "succeeded":
                continue
            summary = self._source_audit(sample, accepted)
            previous = current.get(self._sources[sample].source)
            if previous is not None:
                self._check_binding(summary, previous)
                continue
            alternative = next(
                (entry.alternative for entry in summary.decisions if entry.checkpoint is not None),
                None,
            )
            self.campaign.bind_canary_source(sample, cut=summary.cut, alternative=alternative)
        return self.campaign.canary_bindings()

    def run_branches(self) -> CampaignStatus:
        """Resume eligible siblings after proving all available source bindings."""
        self._recover()
        self.bind_sources()
        return self.campaign.run(_BRANCHES, self._execute_branch)

    def run(self) -> CanaryControllerReport:
        self.run_sources()
        self.run_branches()
        return self.audit()

    def audit(self) -> CanaryControllerReport:
        """Recompute source decisions and retain every planned sample and request ID."""
        requests = self.campaign.canary_request_bindings()
        consumed = {binding.frozen_request_admission for binding in requests}
        accepted = self._accepted_slots()
        summaries = {
            sample: self._source_audit(sample, accepted.get(sample)) for sample in self._sources
        }
        bindings = {binding.source: binding for binding in self.campaign.canary_bindings()}
        for binding in bindings.values():
            self._check_binding(summaries[self._by_source[binding.source]], binding)
        status = self.campaign.status()
        missing_sources = self.campaign.canary_missing_sources()
        missing = {row.sample: row for row in missing_sources}
        return CanaryControllerReport(
            status=status,
            monetary=self.campaign.monetary_status(),
            sources=tuple(summaries.values()),
            slots=tuple(
                _audit_slot(
                    row,
                    accepted.get(row.sample),
                    missing.get(row.sample),
                    bindings.get(row.source),
                    status.cancellation_requested,
                )
                for row in self._rows
            ),
            planned_samples=tuple(row.sample for row in self._rows),
            request_bindings=requests,
            unused_request_admissions=tuple(
                request
                for row in self._rows
                for request in row.request_admissions
                if request not in consumed
            ),
            missing_sources=missing_sources,
        )


def _cancelled_attempt(attempt: Attempt, error: JobCancelled) -> AttemptResult:
    if isinstance(error, ProposalDeadlineExceeded):
        return AttemptResult(status="cancelled", reason="proposal_timeout")
    if attempt.deadline.remaining() == 0:
        return AttemptResult(status="cancelled", reason="operation_timeout")
    raise error


def _audit_slot(
    row: Slot,
    accepted: AcceptedResult | None,
    missing: CanaryMissingSource | None,
    binding: CanaryBinding | None,
    cancelled: bool,
) -> CanarySlotAudit:
    if missing is not None:
        return CanarySlotAudit(
            row.sample,
            row.arm,
            "invalid",
            "canary_missing_source",
            source_reason=missing.source_reason,
        )
    if accepted is not None:
        result = accepted.result
        reason = result.reason
        if reason == "canary_missing_branch" and binding is not None:
            reason = "canary_missing_cut" if binding.cut is None else "canary_missing_alternative"
        return CanarySlotAudit(
            row.sample, row.arm, result.status, reason, accepted.attempt_id, result.artifact
        )
    if cancelled:
        return CanarySlotAudit(row.sample, row.arm, "cancelled", "campaign_cancelled")
    reason = "awaiting_source" if row.arm is not None and binding is None else "awaiting_attempt"
    return CanarySlotAudit(row.sample, row.arm, "pending", reason)


def _replay_source(
    sample: str,
    execution: CanaryExecution,
    accepted: AcceptedResult,
    events: tuple[RuntimeEvent, ...],
) -> CanarySourceAudit:
    store = execution.experiment.store
    start = events[0]
    if start.kind != "record_started" or start.subject is None:
        raise ArtifactIntegrityError("source journal does not begin with its recording")
    remaining = store.get(AttemptStart, start.subject).remaining_actions
    cut = None
    decisions: list[CanaryDecision] = []
    tool_turns: dict[int, tuple[ActionEnvelope, ObservationEnvelope]] = {}
    first_eligible_seen = False
    for index, event in enumerate(events[1:], start=1):
        if event.kind == "action_admitted":
            if first_eligible_seen and cut is None:
                raise ArtifactIntegrityError(
                    "source applied its first eligible proposal without a cut"
                )
            remaining -= 1
        elif event.kind == "proposed" and cut is None and event.subject is not None:
            proposal = store.get(ActionEnvelope, event.subject)
            reason, candidate = execution.task.reviewed_alternative(
                proposal.payload, Deadline.after(5)
            )
            if first_eligible_seen:
                raise ArtifactIntegrityError("source skipped its first eligible proposal")
            first_eligible_seen = reason == "eligible"
            following = events[index + 1] if index + 1 < len(events) else None
            if following is not None and following.kind == "checkpoint":
                if reason != "eligible" or following.subject is None:
                    raise ArtifactIntegrityError(
                        "checkpoint was published for an excluded proposal"
                    )
                manifest = store.get(CheckpointManifest, following.subject)
                if (
                    manifest.proposal_sequence != event.sequence
                    or manifest.remaining_actions != remaining
                ):
                    raise ArtifactIntegrityError("checkpoint does not anchor the selected proposal")
                cut = following.subject
            elif reason == "eligible" and accepted.result.status == "succeeded":
                raise ArtifactIntegrityError(
                    "first eligible proposal did not publish its checkpoint"
                )
            decisions.append(
                CanaryDecision(event.sequence, proposal, remaining, candidate, reason, cut)
            )
        elif event.kind == "checkpoint" and event.subject != cut:
            raise ArtifactIntegrityError("source published an unexpected additional checkpoint")
        elif event.kind == "observation" and event.subject is not None:
            turn = store.get(Turn, event.subject)
            action = store.get(ActionEnvelope, turn.action)
            observation = store.get(ObservationEnvelope, turn.observation)
            if observation.status == "ok":
                tool_turns[remaining + 1] = (action, observation)
    continued = _accepted_continuation(execution, accepted.attempt_id, tool_turns)
    return CanarySourceAudit(sample, accepted.attempt_id, tuple(decisions), cut, continued)


def _accepted_continuation(
    execution: CanaryExecution,
    attempt_id: str,
    tool_turns: Mapping[int, tuple[ActionEnvelope, ObservationEnvelope]],
) -> bool:
    gateway = execution.provider.gateway
    decisions: dict[int, ProviderReceipt] = {}
    for receipt in gateway.records():
        remaining = receipt.request.remaining_actions
        if receipt.request.lineage.attempt_id != attempt_id or remaining not in tool_turns:
            continue
        if receipt.completion is None or remaining in decisions:
            raise ArtifactIntegrityError("source tool action lacks a unique completed request")
        action, observation = tool_turns[remaining]
        gateway.verify_acceptance(receipt, action, observation)
        decisions[remaining] = receipt
    if decisions.keys() != tool_turns.keys():
        raise ArtifactIntegrityError("source tool action lacks its accepted gateway receipt")
    for remaining, first in decisions.items():
        second = decisions.get(remaining - 1)
        if (
            first.completion is not None
            and second is not None
            and _contains_tool_reply(second, first.completion.selection.call_id)
        ):
            return True
    return False


def _contains_tool_reply(receipt: ProviderReceipt, call_id: str) -> bool:
    wire = receipt.request.wire
    messages = read_canonical_object(wire, max_bytes=len(wire)).get("messages")
    if not isinstance(messages, list):
        return False
    for item in cast(list[object], messages):
        if isinstance(item, dict):
            message = cast(dict[str, object], item)
            if message.get("role") == "tool" and message.get("tool_call_id") == call_id:
                return True
    return False
