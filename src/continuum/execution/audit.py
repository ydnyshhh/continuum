"""Rebuild and verify the execution journal's causal projection."""

from dataclasses import dataclass

from ..core.errors import ArtifactIntegrityError
from ..v2 import (
    ActionEnvelope,
    BlobRef,
    ComponentRef,
    EvaluatorDescriptor,
    ImplementationRef,
    Invalid,
    InvalidReason,
    ObservationEnvelope,
    PolicySpec,
    Scored,
    record_identity,
    require_observation_for,
    require_policy_checkpoint,
)
from .controls import NOOP_ACTION, NOOP_OBSERVATION, terminal_reference
from .protocols import ComponentSlot
from .records import (
    AttemptStart,
    BranchSpec,
    CheckpointManifest,
    Failure,
    FrozenState,
    Lineage,
    Outcome,
    RestoreReceipt,
    RuntimeEvent,
    Turn,
    TurnVisibility,
)
from .store import LocalStore


def _verify(condition: bool, message: str) -> None:
    if not condition:
        raise ArtifactIntegrityError(message)


def _subject(event: RuntimeEvent) -> BlobRef:
    if event.subject is None:
        raise ArtifactIntegrityError("execution event is missing its required subject")
    return event.subject


def _match_slots(slots: tuple[ComponentSlot, ...], refs: tuple[ComponentRef, ...]) -> None:
    _verify(
        tuple((slot.component_id, slot.schema_ref, slot.backend_fingerprint) for slot in slots)
        == tuple((ref.component_id, ref.schema_ref, ref.backend_fingerprint) for ref in refs),
        "published components differ from the recorded attempt slots",
    )


@dataclass(slots=True)
class _Action:
    event: RuntimeEvent
    action: ActionEnvelope
    visibility: TurnVisibility


@dataclass(slots=True)
class _Attempt:
    lineage: Lineage
    domain: ImplementationRef
    evaluator: EvaluatorDescriptor
    policy: PolicySpec
    remaining: int
    slots: tuple[ComponentSlot, ...]
    parent: BlobRef | None = None
    latest: BlobRef | None = None
    branch: BranchSpec | None = None
    restore: BlobRef | None = None
    history: BlobRef | None = None
    proposal: _Action | None = None
    admitted: _Action | None = None
    frozen: BlobRef | None = None
    has_admitted: bool = False
    failure: InvalidReason | None = None
    complete: bool = False
    closed: bool = False


class JournalAudit:
    def __init__(self, store: LocalStore, experiment_id: str) -> None:
        self.store = store
        self.experiment_id = experiment_id
        self.sequence = 0
        self.digest: str | None = None
        self.managed_plan: BlobRef | None = None
        self.attempts: dict[str, _Attempt] = {}
        self.trajectories: set[str] = set()
        self.invocations: set[str] = set()
        self.cuts: dict[BlobRef, CheckpointManifest] = {}

    def _start(self, event: RuntimeEvent, ref: BlobRef) -> _Attempt:
        lineage = event.lineage
        _verify(event.invocation_id is None, "attempt creation cannot carry an invocation")
        if event.kind == "record_started":
            initial = self.store.get(AttemptStart, ref)
            _verify(lineage.branch_id is None, "root recording declares a branch")
            return _Attempt(
                lineage,
                initial.domain,
                initial.evaluator,
                initial.policy,
                initial.remaining_actions,
                initial.slots,
            )
        branch = self.store.get(BranchSpec, ref)
        parent = self.cuts.get(branch.parent_cut)
        if parent is None:
            raise ArtifactIntegrityError("branch source is not a preceding published cut")
        _verify(
            ref.digest == lineage.branch_id
            and branch.experiment_id == self.experiment_id
            and branch.policy == parent.policy.identity
            and branch.evaluator == parent.evaluator.identity,
            "branch identity or execution bindings differ from its source cut",
        )
        return _Attempt(
            lineage,
            parent.domain,
            parent.evaluator,
            parent.policy,
            branch.action_budget(parent.remaining_actions),
            self.attempts[parent.lineage.attempt_id].slots,
            parent=branch.parent_cut,
            latest=branch.parent_cut,
            branch=branch,
            history=parent.history_head,
        )

    def _propose(self, event: RuntimeEvent, attempt: _Attempt, ref: BlobRef) -> None:
        _verify(
            attempt.branch is None or attempt.restore is not None,
            "a branch proposed an action before verified restoration",
        )
        _verify(
            attempt.proposal is None
            and attempt.admitted is None
            and attempt.frozen is None
            and attempt.remaining > 0,
            "proposal is outside its action boundary",
        )
        action = self.store.get(ActionEnvelope, ref)
        _verify(
            action.invocation_id == event.invocation_id
            and action.invocation_id not in self.invocations,
            "proposal invocation is repeated or differs from its event",
        )
        branch = attempt.branch if not attempt.has_admitted else None
        schema = None
        visibility: TurnVisibility = "policy_selected"
        if branch is None or branch.intervention.kind == "open":
            _verify(
                action.origin == "policy_selected"
                and action.payload.schema_ref != NOOP_ACTION.schema_ref,
                "open proposal does not have ordinary policy origin",
            )
        else:
            visibility = branch.intervention.visibility
            kind = branch.intervention.kind
            if kind == "original":
                original = self.cuts[branch.parent_cut]
                schema = self.store.get(ActionEnvelope, original.proposal).payload
            elif kind == "alternative":
                schema = branch.intervention.payload
            else:
                schema = NOOP_ACTION
            expected_origin = {
                "original": "forced_original",
                "alternative": "forced_alternative",
                "no_op": "forced_noop",
            }[kind]
            _verify(
                action.origin == expected_origin and action.payload == schema,
                "proposal does not perform the recorded branch treatment",
            )
        self.invocations.add(action.invocation_id)
        attempt.proposal = _Action(event, action, visibility)

    def _checkpoint(self, event: RuntimeEvent, attempt: _Attempt, ref: BlobRef) -> None:
        manifest = self.store.get(CheckpointManifest, ref)
        proposal = attempt.proposal
        if proposal is None or attempt.admitted is not None or ref in self.cuts:
            raise ArtifactIntegrityError("checkpoint was not published at an unused proposal")
        if attempt.latest is not None:
            previous = self.cuts[attempt.latest]
            _verify(
                previous.proposal_sequence < manifest.proposal_sequence,
                "checkpoint did not advance its proposal watermark",
            )
        _verify(
            manifest.lineage == event.lineage
            and manifest.parent_cut == attempt.latest
            and manifest.proposal == proposal.event.subject
            and manifest.proposal_sequence == proposal.event.sequence
            and manifest.proposal_event == record_identity(proposal.event)
            and manifest.history_head == attempt.history
            and manifest.domain == attempt.domain
            and manifest.policy == attempt.policy
            and manifest.evaluator == attempt.evaluator
            and manifest.remaining_actions == attempt.remaining,
            "checkpoint does not preserve its attempt, complete prefix or budget",
        )
        context_id = manifest.policy.capabilities.context_component_id
        context = next(
            (item for item in manifest.components if item.component_id == context_id), None
        )
        require_policy_checkpoint(manifest.policy, context=context)
        _match_slots(attempt.slots, tuple(item for item in manifest.components if item != context))
        for component in manifest.components:
            self.store.get_blob(component.artifact)
        self.cuts[ref] = manifest
        attempt.latest = ref

    def _restore(self, attempt: _Attempt, ref: BlobRef) -> None:
        if attempt.parent is None or attempt.restore is not None or attempt.proposal is not None:
            raise ArtifactIntegrityError("restore is outside its branch-start boundary")
        receipt = self.store.get(RestoreReceipt, ref)
        source = self.cuts[attempt.parent]
        _verify(
            receipt.cut == attempt.parent
            and receipt.components == source.components
            and receipt.probes == source.probes,
            "restore evidence differs from the selected cut",
        )
        attempt.restore = ref

    def _admit(self, event: RuntimeEvent, attempt: _Attempt, ref: BlobRef) -> None:
        pending = attempt.proposal
        if pending is None or attempt.admitted is not None or attempt.frozen is not None:
            raise ArtifactIntegrityError("admission has no pending proposal")
        _verify(
            pending.event.subject == ref
            and pending.action.invocation_id == event.invocation_id
            and attempt.remaining > 0,
            "admission does not match the approved proposal or budget",
        )
        attempt.remaining -= 1
        attempt.proposal = None
        attempt.admitted = pending
        attempt.has_admitted = True

    def _observe(self, event: RuntimeEvent, attempt: _Attempt, ref: BlobRef) -> None:
        admitted = attempt.admitted
        if admitted is None:
            raise ArtifactIntegrityError("observation has no admitted action")
        turn = self.store.get(Turn, ref)
        observation = self.store.get(ObservationEnvelope, turn.observation)
        require_observation_for(admitted.action, observation)
        _verify(
            turn.lineage == attempt.lineage
            and turn.action == admitted.event.subject
            and turn.previous == attempt.history
            and turn.visibility == admitted.visibility
            and observation.invocation_id == event.invocation_id,
            "observation violates action, visibility or prefix lineage",
        )
        if admitted.action.payload == NOOP_ACTION:
            _verify(
                observation.payload == NOOP_OBSERVATION and observation.status == "ok",
                "no-op has no matching control receipt",
            )
        else:
            _verify(
                observation.payload.schema_ref != NOOP_OBSERVATION.schema_ref,
                "domain observation cannot impersonate a control receipt",
            )
        attempt.history = ref
        attempt.admitted = None

    def _freeze(self, attempt: _Attempt, ref: BlobRef) -> None:
        _verify(
            attempt.frozen is None
            and attempt.proposal is None
            and attempt.admitted is None
            and (attempt.branch is None or attempt.restore is not None),
            "frozen state is outside its terminal boundary",
        )
        frozen = self.store.get(FrozenState, ref)
        _verify(frozen.history_head == attempt.history, "frozen state has the wrong history")
        _match_slots(attempt.slots, frozen.components)
        for item in frozen.components:
            self.store.get_blob(item.artifact)
        attempt.frozen = ref

    def _outcome(self, attempt: _Attempt, ref: BlobRef) -> None:
        outcome = self.store.get(Outcome, ref)
        evaluation = outcome.evaluation
        terminal = (
            terminal_reference(attempt.frozen, attempt.domain)
            if attempt.frozen is not None
            else None
        )
        _verify(
            not attempt.complete
            and outcome.lineage == attempt.lineage
            and outcome.remaining_actions == attempt.remaining
            and outcome.history_head == attempt.history
            and outcome.parent_cut == attempt.parent
            and outcome.restore_receipt == attempt.restore
            and terminal == evaluation.terminal
            and evaluation.evaluator == attempt.evaluator,
            "outcome does not bind its attempt, verified frozen state, and evaluator",
        )
        if isinstance(evaluation.result, Scored):
            _verify(
                attempt.failure is None
                and attempt.frozen is not None
                and attempt.admitted is None
                and attempt.proposal is None
                and (attempt.branch is None or attempt.has_admitted),
                "invalid or incomplete execution cannot publish a score",
            )
        if isinstance(evaluation.result, Invalid):
            if attempt.failure is None:
                _verify(
                    attempt.frozen is not None, "scoreless evaluation has no failure or terminal"
                )
            else:
                _verify(
                    evaluation.result.reason == attempt.failure,
                    "invalid outcome does not preserve its causal failure reason",
                )
        attempt.complete = True

    def _advance(self, event: RuntimeEvent) -> None:
        lineage = event.lineage
        if event.kind in ("record_started", "branch_created"):
            _verify(
                lineage.attempt_id not in self.attempts
                and lineage.trajectory_id not in self.trajectories,
                "attempt or trajectory identity was reused",
            )
            self.attempts[lineage.attempt_id] = self._start(event, _subject(event))
            self.trajectories.add(lineage.trajectory_id)
            return
        attempt = self.attempts.get(lineage.attempt_id)
        if attempt is None or attempt.lineage != lineage or attempt.closed:
            raise ArtifactIntegrityError("journal event has no matching open attempt")
        if attempt.failure is not None or attempt.complete:
            _verify(
                event.kind in ("outcome", "failed", "closed"),
                "terminal attempt continued executing",
            )
        paired = event.kind in ("proposed", "action_admitted", "observation")
        _verify(paired == (event.invocation_id is not None), "unexpected invocation binding")
        if event.kind == "closed":
            _verify(event.subject is None, "close event has an unused subject")
            attempt.closed = True
            return
        ref = _subject(event)
        match event.kind:
            case "proposed":
                self._propose(event, attempt, ref)
            case "checkpoint":
                self._checkpoint(event, attempt, ref)
            case "managed_plan":
                _verify(
                    self.managed_plan is None
                    and len(self.attempts) == 1
                    and attempt.branch is None
                    and attempt.latest is not None
                    and attempt.proposal is not None
                    and not attempt.has_admitted,
                    "managed plan must bind the first checkpoint before execution",
                )
                self.store.get_blob(ref)
                self.managed_plan = ref
            case "restore_succeeded":
                self._restore(attempt, ref)
            case "action_admitted":
                self._admit(event, attempt, ref)
            case "observation":
                self._observe(event, attempt, ref)
            case "frozen":
                self._freeze(attempt, ref)
            case "outcome":
                self._outcome(attempt, ref)
            case "failed":
                failure = self.store.get(Failure, ref)
                if not attempt.complete:
                    attempt.failure = failure.reason
            case _:
                raise ArtifactIntegrityError("unrecognized execution event")

    def advance(self, events: tuple[RuntimeEvent, ...]) -> None:
        for event in events:
            _verify(
                event.lineage.experiment_id == self.experiment_id
                and event.sequence == self.sequence + 1
                and event.previous == self.digest,
                "execution journal sequence or causal digest diverged",
            )
            self._advance(event)
            self.sequence = event.sequence
            self.digest = record_identity(event)


def audit(store: LocalStore, experiment_id: str) -> tuple[RuntimeEvent, ...]:
    events = store.events(experiment_id)
    JournalAudit(store, experiment_id).advance(events)
    return events
