"""Local execution over typed v2 envelopes and coordinated component cuts."""

from collections.abc import Callable, Iterator, Mapping
from contextlib import ExitStack, contextmanager
from dataclasses import dataclass
from threading import Lock
from types import MappingProxyType, TracebackType
from typing import Self
from uuid import uuid4
from weakref import WeakValueDictionary

from ..core.errors import (
    ArtifactIntegrityError,
    ArtifactWriteError,
    BudgetExceeded,
    CapabilityError,
    InvalidBoundaryError,
    IsolationError,
    JobCancelled,
    LeaseLost,
    ProposalDeadlineExceeded,
    RestoreMismatchError,
)
from ..v2 import (
    ActionEnvelope,
    ActionOrigin,
    BlobRef,
    ComponentRef,
    Evaluation,
    EvaluatorDescriptor,
    ImplementationRef,
    Invalid,
    InvalidReason,
    ObservationEnvelope,
    ObservationStatus,
    Payload,
    PolicySpec,
    bytes_identity,
    record_identity,
    require_observation_for,
    require_policy_checkpoint,
)
from .audit import JournalAudit, audit
from .controls import NOOP_ACTION, NOOP_OBSERVATION, NOOP_SCHEMA, terminal_reference
from .protocols import (
    AttemptControl,
    ComponentSlot,
    Deadline,
    Domain,
    Evaluator,
    ExecutionPhase,
    Participant,
    Policy,
    PolicyFactory,
    PolicyView,
    VisibleTurn,
)
from .records import (
    MAX_PROBES,
    MAX_SESSION_ACTIONS,
    AttemptStart,
    BranchSpec,
    CheckpointManifest,
    EventKind,
    Failure,
    FrozenState,
    Intervention,
    Lineage,
    Outcome,
    ProbeReading,
    RestoreReceipt,
    RuntimeEvent,
    Turn,
)
from .records import (
    TurnVisibility as Visibility,
)
from .store import AttemptAlreadyStarted, LocalStore, reference_blob

_MAX_NONWEAK_INSTANCES = 512
_MAX_HISTORY = MAX_SESSION_ACTIONS
_MAX_COMPONENTS = 32
_MAX_PROBE_BYTES = 64 * 1024


def _id(prefix: str) -> str:
    return f"{prefix}_{uuid4().hex}"


def _reason(error: Exception) -> InvalidReason:
    if isinstance(error, JobCancelled | LeaseLost):
        return InvalidReason.CANCELLED
    if isinstance(error, CapabilityError):
        return InvalidReason.UNSUPPORTED_CAPABILITY
    if isinstance(error, ArtifactIntegrityError):
        return InvalidReason.INVALID_ARTIFACT
    if isinstance(error, RestoreMismatchError):
        return InvalidReason.INCOMPATIBLE_STATE
    return InvalidReason.EXECUTION_ERROR


def _visible(
    action: ActionEnvelope, observation: ObservationEnvelope, visibility: Visibility
) -> VisibleTurn:
    return VisibleTurn(
        observation=observation, action=None if visibility == "audit_only" else action
    )


def _validate_action(domain: Domain, payload: Payload) -> None:
    if payload.kind != "action" or payload.schema_ref == NOOP_SCHEMA:
        raise CapabilityError("expected a registered domain action")
    domain.validate_action(payload)


def _record_failure(store: LocalStore, lineage: Lineage, reason: InvalidReason) -> None:
    _publish_exact(store, "failed", lineage, store.put(Failure(reason=reason)))


def _publish_exact(
    store: LocalStore,
    kind: EventKind,
    lineage: Lineage,
    subject: BlobRef,
    *,
    invocation_id: str | None = None,
    retry: bool = False,
) -> RuntimeEvent:
    def committed() -> RuntimeEvent | None:
        event = store.find_event(
            lineage.experiment_id, kind, subject, attempt_id=lineage.attempt_id
        )
        if event is not None and (event.lineage != lineage or event.invocation_id != invocation_id):
            raise ArtifactIntegrityError("publication receipt has different lineage or invocation")
        return event

    if retry and (receipt := committed()) is not None:
        return receipt
    try:
        return store.append(kind, lineage, subject=subject, invocation_id=invocation_id)
    except AttemptAlreadyStarted:
        raise
    except Exception:
        receipt = committed()
        if receipt is None:
            raise
        return receipt


def _invalid(
    evaluator: EvaluatorDescriptor,
    lineage: Lineage,
    reason: InvalidReason,
    cut: BlobRef | None,
    history: BlobRef | None,
    remaining: int,
    *,
    restore_receipt: BlobRef | None = None,
    terminal: ComponentRef | None = None,
) -> Outcome:
    return Outcome(
        lineage=lineage,
        parent_cut=cut,
        history_head=history,
        evaluation=Evaluation(
            evaluator=evaluator, terminal=terminal, result=Invalid(reason=reason)
        ),
        remaining_actions=remaining,
        restore_receipt=restore_receipt,
    )


@dataclass(frozen=True, slots=True)
class _Pending:
    action: ActionEnvelope
    ref: BlobRef
    event: RuntimeEvent
    visibility: Visibility


class Experiment:
    """Own a trusted domain, continuation factory, evaluator and local experiment scope."""

    def __init__(
        self,
        store: LocalStore,
        domain: Domain,
        policy: PolicyFactory,
        evaluator: Evaluator,
        *,
        experiment_id: str | None = None,
    ) -> None:
        self.store = store
        self.domain = domain
        self.policy = policy
        self.evaluator = evaluator
        self.experiment_id = experiment_id if experiment_id is not None else _id("exp")
        self._domain = ImplementationRef.model_validate(domain.identity)
        self._policy = PolicySpec.model_validate(policy.spec)
        self._evaluator = EvaluatorDescriptor.model_validate(evaluator.descriptor)
        self._factories = tuple(domain.participants)
        self._slots = tuple(ComponentSlot.model_validate(item.slot) for item in self._factories)
        names = {slot.component_id for slot in self._slots}
        count = len(self._slots) + int(self._policy.capabilities.checkpoint == "checkpointed")
        if not self._slots or count > _MAX_COMPONENTS or len(names) != len(self._slots):
            raise CapabilityError("component slots must be nonempty, bounded and unique")
        if self._policy.capabilities.context_component_id in names:
            raise CapabilityError("policy context uses an environment component slot")
        self._instances: WeakValueDictionary[int, Participant | Policy] = WeakValueDictionary()
        self._nonweak_instances: dict[int, Participant | Policy] = {}
        self._instance_lock = Lock()
        self._audit_state: JournalAudit | None = None
        self._audit_lock = Lock()

    @property
    def domain_identity(self) -> ImplementationRef:
        return self._domain

    @property
    def policy_spec(self) -> PolicySpec:
        return self._policy

    @property
    def evaluator_descriptor(self) -> EvaluatorDescriptor:
        return self._evaluator

    @property
    def component_slots(self) -> tuple[ComponentSlot, ...]:
        return self._slots

    def _claim(self, instance: Participant | Policy, resources: ExitStack) -> None:
        with self._instance_lock:
            key = id(instance)
            if key in self._instances or key in self._nonweak_instances:
                raise IsolationError("a factory returned a previously used live instance")
            resources.callback(instance.close)
            try:
                self._instances[key] = instance
            except TypeError:
                if len(self._nonweak_instances) >= _MAX_NONWEAK_INSTANCES:
                    raise IsolationError(
                        "local experiment exceeded its nonweak instance limit"
                    ) from None
                self._nonweak_instances[key] = instance

    def _binding(self, slot: ComponentSlot, reference: ComponentRef) -> None:
        if (reference.component_id, reference.schema_ref, reference.backend_fingerprint) != (
            slot.component_id,
            slot.schema_ref,
            slot.backend_fingerprint,
        ):
            raise CapabilityError("component slot, schema or backend fingerprint does not match")

    def _component_bindings(
        self, manifest: CheckpointManifest
    ) -> tuple[dict[str, ComponentRef], ComponentRef | None]:
        references = {item.component_id: item for item in manifest.components}
        context_id = self._policy.capabilities.context_component_id
        context = references.pop(context_id, None) if context_id is not None else None
        require_policy_checkpoint(self._policy, context=context)
        if set(references) != {slot.component_id for slot in self._slots}:
            raise CapabilityError("checkpoint has different component slots")
        for slot in self._slots:
            self._binding(slot, references[slot.component_id])
        return references, context

    def _resources(
        self, stack: ExitStack, manifest: CheckpointManifest | None, deadline: Deadline
    ) -> tuple[Mapping[str, Participant], Policy]:
        components: dict[str, bytes] = {}
        if manifest is not None:
            references, context = self._component_bindings(manifest)
            components = {
                name: self.store.get_blob(item.artifact) for name, item in references.items()
            }
            context_bytes = self.store.get_blob(context.artifact) if context is not None else None
        else:
            context_bytes = None

        parts: dict[str, Participant] = {}
        for factory, slot in zip(self._factories, self._slots, strict=True):
            deadline.check()
            part = factory.prepare(components.get(slot.component_id), deadline)
            self._claim(part, stack)
            parts[slot.component_id] = part
        deadline.check()
        policy = self.policy.create(context_bytes, deadline)
        self._claim(policy, stack)
        deadline.check()
        return MappingProxyType(parts), policy

    def record(
        self,
        actions: int,
        *,
        timeout: float = 5.0,
        attempt_id: str | None = None,
        control: AttemptControl | None = None,
    ) -> "Session":
        """Start recording a fresh trajectory with the declared action budget."""
        if (attempt_id is None) != (control is None):
            raise ValueError("nominated source attempts require their execution control")
        deadline = control.deadline if control is not None else Deadline.after(timeout)
        if type(actions) is not int or not 1 <= actions <= MAX_SESSION_ACTIONS:
            raise ValueError("invalid local action budget")
        lineage = Lineage(
            experiment_id=self.experiment_id,
            trajectory_id=_id("trj"),
            branch_id=None,
            attempt_id=_id("att") if attempt_id is None else attempt_id,
        )
        start = self.store.put(
            AttemptStart(
                domain=self._domain,
                policy=self._policy,
                evaluator=self._evaluator,
                remaining_actions=actions,
                slots=self._slots,
            )
        )
        if control is not None:
            control.check()
        _publish_exact(self.store, "record_started", lineage, start)
        try:
            with ExitStack() as resources:
                if control is not None:
                    control.phase("validating")
                parts, policy = self._resources(resources, None, deadline)
                if control is not None:
                    control.phase("running")
                return Session(
                    self, lineage, parts, policy, resources.pop_all(), actions, control=control
                )
        except Exception as error:
            self._terminate_setup(lineage, _reason(error), None, None, actions)
            raise

    def _cut(self, ref: BlobRef) -> tuple[CheckpointManifest, ActionEnvelope]:
        with self._audit_lock:
            state = self._audit_state or JournalAudit(self.store, self.experiment_id)
            try:
                state.advance(self.store.events(self.experiment_id, after=state.sequence))
            except Exception:
                self._audit_state = None
                raise
            self._audit_state = state
        expected = state.cuts.get(ref)
        marker = self.store.find_event(self.experiment_id, "checkpoint", ref)
        if marker is None or expected is None:
            raise ArtifactIntegrityError("checkpoint is not published in this experiment")
        manifest = self.store.get(CheckpointManifest, ref)
        if (
            manifest != expected
            or manifest.lineage != marker.lineage
            or manifest.proposal_sequence >= marker.sequence
        ):
            raise ArtifactIntegrityError("checkpoint publication lineage does not match")
        if (manifest.domain, manifest.policy, manifest.evaluator) != (
            self._domain,
            self._policy,
            self._evaluator,
        ):
            raise CapabilityError(
                "checkpoint has incompatible domain, policy or evaluator bindings"
            )
        event = self.store.event_at(self.experiment_id, manifest.proposal_sequence)
        proposal = self.store.get(ActionEnvelope, manifest.proposal)
        if (
            event.lineage != manifest.lineage
            or event.kind != "proposed"
            or event.subject != manifest.proposal
            or event.invocation_id != proposal.invocation_id
            or record_identity(event) != manifest.proposal_event
        ):
            raise ArtifactIntegrityError("checkpoint proposal does not match its recorded lineage")
        return manifest, proposal

    def _history(
        self, head: BlobRef | None, cutoff: int, deadline: Deadline
    ) -> tuple[VisibleTurn, ...]:
        history: list[VisibleTurn] = []
        while head is not None:
            deadline.check()
            if len(history) >= _MAX_HISTORY:
                raise ArtifactIntegrityError("checkpoint history exceeds its action bound")
            marker = self.store.find_event(self.experiment_id, "observation", head)
            turn = self.store.get(Turn, head)
            if marker is None or marker.lineage != turn.lineage or marker.sequence >= cutoff:
                raise ArtifactIntegrityError("checkpoint history is not a preceding observation")
            action = self.store.get(ActionEnvelope, turn.action)
            observation = self.store.get(ObservationEnvelope, turn.observation)
            require_observation_for(action, observation)
            if marker.invocation_id != action.invocation_id:
                raise ArtifactIntegrityError("turn invocation differs from its publication")
            history.append(_visible(action, observation, turn.visibility))
            cutoff = marker.sequence
            head = turn.previous
        return tuple(reversed(history))

    def validate_checkpoint(self, cut: BlobRef, *, timeout: float = 5.0) -> CheckpointManifest:
        """Validate published lineage, bindings and stored bytes without opening resources."""
        deadline = Deadline.after(timeout)
        manifest, _ = self._cut(cut)
        self._component_bindings(manifest)
        for component in manifest.components:
            deadline.check()
            self.store.get_blob(component.artifact)
        self._history(manifest.history_head, manifest.proposal_sequence, deadline)
        deadline.check()
        return manifest

    def restore(self, cut: BlobRef, *, replicate: int = 0, timeout: float = 5.0) -> "Session":
        """Open and verify a fresh session without proposing or applying an action.

        This is the open continuation path and records a new branch attempt.
        Enter the returned session as a context manager to guarantee cleanup.
        """
        return self.fork(cut, Intervention(kind="open"), replicate=replicate, timeout=timeout)

    def fork(
        self,
        cut: BlobRef,
        intervention: Intervention,
        *,
        replicate: int = 0,
        timeout: float = 5.0,
    ) -> "Session":
        """Verify a published cut in fresh resources, then stage its first treatment."""
        deadline = Deadline.after(timeout)
        spec = BranchSpec(
            experiment_id=self.experiment_id,
            parent_cut=cut,
            intervention=intervention,
            policy=self._policy.identity,
            evaluator=self._evaluator.identity,
            replicate=replicate,
        )
        return self._fork(spec, deadline)

    def fork_plan(self, plan: BlobRef, *, attempt_id: str, control: AttemptControl) -> "Session":
        """Open a verified, already staged branch plan under a fresh nominated attempt ID."""
        control.check()
        spec = self.store.get(BranchSpec, plan)
        return self._fork(spec, control.deadline, plan, attempt_id, control)

    def _fork(
        self,
        spec: BranchSpec,
        deadline: Deadline,
        branch: BlobRef | None = None,
        attempt_id: str | None = None,
        control: AttemptControl | None = None,
    ) -> "Session":
        cut, treatment = spec.parent_cut, spec.intervention
        if (spec.experiment_id, spec.policy, spec.evaluator) != (
            self.experiment_id,
            self._policy.identity,
            self._evaluator.identity,
        ):
            raise CapabilityError("branch plan has incompatible experiment, policy or evaluator")
        manifest, proposal = self._cut(cut)
        remaining = spec.action_budget(manifest.remaining_actions)
        deadline.check()
        if treatment.payload is not None:
            _validate_action(self.domain, treatment.payload)
        if branch is None:
            branch = self.store.put(spec)
        lineage = Lineage(
            experiment_id=self.experiment_id,
            trajectory_id=_id("trj"),
            branch_id=branch.digest,
            attempt_id=attempt_id if attempt_id is not None else _id("att"),
        )
        deadline.check()
        if control is not None:
            control.check()
        _publish_exact(self.store, "branch_created", lineage, branch)
        restore_receipt = None
        try:
            with ExitStack() as resources:
                history = self._history(manifest.history_head, manifest.proposal_sequence, deadline)
                if control is not None:
                    control.check()
                parts, policy = self._resources(resources, manifest, deadline)
                if control is not None:
                    control.phase("validating")
                components, probes = _snapshot(self, parts, policy, deadline, checkpoint=True)
                if (components, probes) != (manifest.components, manifest.probes):
                    raise RestoreMismatchError("restored components or independent probes diverged")
                if self.domain.terminal(parts):
                    raise RestoreMismatchError("restored state cannot admit its pending action")
                deadline.check()
                receipt = self.store.put(
                    RestoreReceipt(cut=cut, components=components, probes=probes)
                )
                deadline.check()
                if control is not None:
                    control.check()
                _publish_exact(self.store, "restore_succeeded", lineage, receipt)
                restore_receipt = receipt
                if control is not None:
                    control.phase("running")
                return Session(
                    self,
                    lineage,
                    parts,
                    policy,
                    resources.pop_all(),
                    remaining,
                    parent_cut=cut,
                    history_head=manifest.history_head,
                    history=history,
                    restore_receipt=receipt,
                    first=(treatment, proposal),
                    control=control,
                )
        except Exception as error:
            self._terminate_setup(
                lineage,
                _reason(error),
                cut,
                manifest.history_head,
                remaining,
                restore_receipt=restore_receipt,
            )
            raise

    def _terminate_setup(
        self,
        lineage: Lineage,
        reason: InvalidReason,
        cut: BlobRef | None,
        history: BlobRef | None,
        actions: int,
        *,
        restore_receipt: BlobRef | None = None,
    ) -> None:
        _record_failure(self.store, lineage, reason)
        outcome = _invalid(
            self._evaluator, lineage, reason, cut, history, actions, restore_receipt=restore_receipt
        )
        _publish_exact(self.store, "outcome", lineage, self.store.put(outcome))
        self.store.append("closed", lineage)

    def audit(self) -> tuple[RuntimeEvent, ...]:
        """Read and verify persisted local execution and branch lineage."""
        return audit(self.store, self.experiment_id)


def _context(experiment: Experiment, policy: Policy, deadline: Deadline) -> bytes | None:
    if experiment.policy_spec.capabilities.checkpoint != "checkpointed":
        return None
    deadline.check()
    data = policy.capture_context(deadline)
    if type(data) is not bytes:
        raise ArtifactIntegrityError("policy context must return immutable bytes")
    deadline.check()
    return data


def _component(slot: ComponentSlot, artifact: BlobRef) -> ComponentRef:
    return ComponentRef(
        component_id=slot.component_id,
        schema_ref=slot.schema_ref,
        artifact=artifact,
        backend_fingerprint=slot.backend_fingerprint,
    )


def _read_components(
    experiment: Experiment,
    parts: Mapping[str, Participant],
    policy: Policy,
    deadline: Deadline,
    reference: Callable[[bytes], BlobRef],
    *,
    checkpoint: bool,
) -> tuple[ComponentRef, ...]:
    components: list[ComponentRef] = []
    for slot in experiment.component_slots:
        deadline.check()
        components.append(_component(slot, reference(parts[slot.component_id].capture(deadline))))
    if checkpoint:
        policy_spec = experiment.policy_spec
        context = _context(experiment, policy, deadline)
        context_ref = None
        if context is not None:
            capability = policy_spec.capabilities
            identifier = capability.context_component_id
            schema = capability.context_schema
            backend = capability.context_backend_fingerprint
            if identifier is None or schema is None or backend is None:
                raise CapabilityError("policy context slot is incomplete")
            context_ref = _component(
                ComponentSlot(
                    component_id=identifier,
                    schema_ref=schema,
                    backend_fingerprint=backend,
                ),
                reference(context),
            )
            components.append(context_ref)
        require_policy_checkpoint(policy_spec, context=context_ref)
    deadline.check()
    return tuple(components)


def _snapshot(
    experiment: Experiment,
    parts: Mapping[str, Participant],
    policy: Policy,
    deadline: Deadline,
    *,
    checkpoint: bool,
) -> tuple[tuple[ComponentRef, ...], tuple[ProbeReading, ...]]:
    with ExitStack() as paused:
        for part in parts.values():
            deadline.check()
            paused.callback(part.resume)
            part.quiesce(deadline)
        components = _read_components(
            experiment, parts, policy, deadline, experiment.store.put_blob, checkpoint=checkpoint
        )
        if not checkpoint:
            return components, ()
        observed = experiment.domain.probe(parts, deadline)
        if not 1 <= len(observed) <= MAX_PROBES:
            raise CapabilityError("a cut requires a bounded nonempty independent probe profile")
        probes: list[ProbeReading] = []
        for name, data in sorted(observed.items()):
            deadline.check()
            if type(data) is not bytes or len(data) > _MAX_PROBE_BYTES:
                raise ArtifactIntegrityError("a probe returned invalid or oversized bytes")
            probes.append(ProbeReading(name=name, digest=bytes_identity(data)))
        if components != _read_components(
            experiment, parts, policy, deadline, reference_blob, checkpoint=True
        ):
            raise RestoreMismatchError("a probe changed declared checkpoint state")
        return components, tuple(probes)


class Session:
    """One isolated local trajectory or attempt. Use it as a context manager."""

    def __init__(
        self,
        experiment: Experiment,
        lineage: Lineage,
        parts: Mapping[str, Participant],
        policy: Policy,
        resources: ExitStack,
        actions: int,
        *,
        parent_cut: BlobRef | None = None,
        history_head: BlobRef | None = None,
        history: tuple[VisibleTurn, ...] = (),
        restore_receipt: BlobRef | None = None,
        first: tuple[Intervention, ActionEnvelope] | None = None,
        control: AttemptControl | None = None,
    ) -> None:
        self.lineage = lineage
        self._experiment = experiment
        self._parts = parts
        self._policy = policy
        self._resources = resources
        self._remaining = actions
        self._parent_cut = parent_cut
        self._latest_cut = parent_cut
        self._history_head = history_head
        self._history = history
        self._first = first
        self._restore_receipt = restore_receipt
        self._control = control
        self._pending: _Pending | None = None
        self._failure: InvalidReason | None = None
        self._terminal: ComponentRef | None = None
        self._outcome: Outcome | None = None
        self._outcome_ref: BlobRef | None = None
        self._prepared_outcome: Outcome | None = None
        self._last_capture: tuple[str, BlobRef] | None = None
        self._closed = False
        self._operation_lock = Lock()

    @property
    def remaining_actions(self) -> int:
        return self._remaining

    @property
    def restore_receipt(self) -> BlobRef | None:
        """Return the verified restore receipt of a branch session."""
        return self._restore_receipt

    @property
    def outcome_ref(self) -> BlobRef | None:
        """Return the exact published outcome reference after a committed rollout."""
        return self._outcome_ref

    def __enter__(self) -> Self:
        if self._closed:
            raise InvalidBoundaryError("session is closed")
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        error: BaseException | None,
        trace: TracebackType | None,
    ) -> None:
        self.close()

    @contextmanager
    def _operation(self, *, result_ok: bool = False) -> Iterator[None]:
        if not self._operation_lock.acquire(blocking=False):
            raise InvalidBoundaryError("another local session operation is active")
        try:
            if self._closed:
                raise InvalidBoundaryError("session is closed")
            if not result_ok and (self._prepared_outcome is not None or self._failure is not None):
                raise InvalidBoundaryError("session is already finished or invalid")
            yield
        finally:
            self._operation_lock.release()

    def _failed(self, reason: InvalidReason) -> None:
        self._failure = reason
        _record_failure(self._experiment.store, self.lineage, reason)

    def _check(self, deadline: Deadline) -> None:
        deadline.check()
        if self._control is not None:
            self._control.check()

    def _phase(self, name: ExecutionPhase) -> None:
        if self._control is not None:
            self._control.phase(name)

    def _admission(self, deadline: Deadline) -> None:
        if not self._can_act(deadline):
            raise InvalidBoundaryError("terminal state or exhausted action budget")

    def _can_act(self, deadline: Deadline) -> bool:
        self._check(deadline)
        has_action = self._remaining > 0 and not self._experiment.domain.terminal(self._parts)
        self._check(deadline)
        return has_action

    def _propose(self, deadline: Deadline) -> ActionEnvelope:
        if self._pending is not None:
            return self._pending.action
        origin: ActionOrigin = "policy_selected"
        visibility: Visibility = "policy_selected"
        treatment, original = self._first if self._first is not None else (None, None)
        if treatment is None or treatment.kind == "open":
            before = _context(self._experiment, self._policy, deadline)
            self._check(deadline)
            payload = Payload.model_validate(
                self._policy.propose(
                    PolicyView(self._history, self._remaining, self.lineage, deadline)
                )
            )
            self._check(deadline)
            if before != _context(self._experiment, self._policy, deadline):
                raise CapabilityError("policy proposal changed checkpoint context")
        else:
            visibility = treatment.visibility
            if treatment.kind == "original" and original is not None:
                origin, payload = "forced_original", original.payload
            elif treatment.kind == "alternative" and treatment.payload is not None:
                origin, payload = "forced_alternative", treatment.payload
            elif treatment.kind == "no_op":
                origin, payload = "forced_noop", NOOP_ACTION
            else:
                raise InvalidBoundaryError("branch treatment has no applicable action")

        if not (origin in ("forced_original", "forced_noop") and payload == NOOP_ACTION):
            _validate_action(self._experiment.domain, payload)
        envelope = ActionEnvelope(invocation_id=_id("inv"), origin=origin, payload=payload)
        ref = self._experiment.store.put(envelope)
        self._check(deadline)
        event = _publish_exact(
            self._experiment.store,
            "proposed",
            self.lineage,
            ref,
            invocation_id=envelope.invocation_id,
        )
        self._pending = _Pending(envelope, ref, event, visibility)
        return envelope

    def propose(self, *, timeout: float = 5.0) -> ActionEnvelope:
        with self._operation():
            return self._public_propose(Deadline.after(timeout))

    def _public_propose(self, deadline: Deadline) -> ActionEnvelope:
        self._admission(deadline)
        try:
            return self._propose(deadline)
        except Exception as error:
            self._failed(_reason(error))
            raise

    def _matching_pending(self, proposal: ActionEnvelope) -> _Pending:
        if self._pending is None or self._pending.action != proposal:
            raise InvalidBoundaryError("action proposal is stale or belongs to another session")
        return self._pending

    def capture(self, proposal: ActionEnvelope, *, timeout: float = 5.0) -> BlobRef:
        """Stage a complete quiescent cut before publishing its single durable marker."""
        deadline = Deadline.after(timeout)
        with self._operation():
            return self._capture(proposal, deadline)

    def _capture(self, proposal: ActionEnvelope, deadline: Deadline) -> BlobRef:
        pending = self._matching_pending(proposal)
        if self._last_capture is not None and self._last_capture[0] == proposal.invocation_id:
            return self._last_capture[1]
        if self._experiment.policy_spec.capabilities.checkpoint == "unsupported":
            raise CapabilityError("policy declares checkpointing unsupported")
        if self._control is not None:
            deadline = Deadline(min(deadline.expires_at, self._control.deadline.expires_at))
        self._check(deadline)
        try:
            components, probes = _snapshot(
                self._experiment, self._parts, self._policy, deadline, checkpoint=True
            )
            manifest = CheckpointManifest(
                lineage=self.lineage,
                parent_cut=self._latest_cut,
                proposal_event=record_identity(pending.event),
                proposal_sequence=pending.event.sequence,
                proposal=pending.ref,
                history_head=self._history_head,
                components=components,
                policy=self._experiment.policy_spec,
                evaluator=self._experiment.evaluator_descriptor,
                domain=self._experiment.domain_identity,
                remaining_actions=self._remaining,
                probes=probes,
            )
            ref = self._experiment.store.put(manifest)
            self._check(deadline)
            _publish_exact(self._experiment.store, "checkpoint", self.lineage, ref)
        except Exception as error:
            self._failed(_reason(error))
            raise
        self._latest_cut = ref
        self._last_capture = (proposal.invocation_id, ref)
        return ref

    def _step(self, pending: _Pending, deadline: Deadline) -> ObservationEnvelope:
        proposal = pending.action
        if self._control is not None:
            self._control.admit_action()
        _publish_exact(
            self._experiment.store,
            "action_admitted",
            self.lineage,
            pending.ref,
            invocation_id=proposal.invocation_id,
        )
        self._remaining -= 1
        self._pending = None
        self._first = None
        self._check(deadline)
        if proposal.payload == NOOP_ACTION:
            status: ObservationStatus = "ok"
            payload = NOOP_OBSERVATION
        else:
            status, payload = self._experiment.domain.apply(self._parts, proposal.payload, deadline)
            self._check(deadline)
            payload = Payload.model_validate(payload)
            if payload.kind != "observation" or payload.schema_ref == NOOP_SCHEMA:
                raise CapabilityError("expected a registered domain observation")
            self._experiment.domain.validate_observation(payload)
        self._check(deadline)
        observation = ObservationEnvelope(
            invocation_id=proposal.invocation_id,
            status=status,
            payload=payload,
        )
        visible = _visible(proposal, observation, pending.visibility)
        turn = self._experiment.store.put(
            Turn(
                lineage=self.lineage,
                previous=self._history_head,
                action=pending.ref,
                observation=self._experiment.store.put(observation),
                visibility=pending.visibility,
            )
        )
        self._check(deadline)
        self._policy.observe(visible)
        self._check(deadline)
        _publish_exact(
            self._experiment.store,
            "observation",
            self.lineage,
            turn,
            invocation_id=observation.invocation_id,
        )
        self._history_head = turn
        self._history = (*self._history, visible)
        return observation

    def step(self, proposal: ActionEnvelope, *, timeout: float = 5.0) -> ObservationEnvelope:
        with self._operation():
            return self._public_step(proposal, Deadline.after(timeout))

    def _public_step(self, proposal: ActionEnvelope, deadline: Deadline) -> ObservationEnvelope:
        pending = self._matching_pending(proposal)
        self._admission(deadline)
        try:
            return self._step(pending, deadline)
        except Exception as error:
            self._failed(_reason(error))
            raise

    def _score(self, deadline: Deadline) -> Evaluation:
        if self._pending is not None:
            raise InvalidBoundaryError("a pending proposal prevents terminal evaluation")
        experiment = self._experiment
        self._phase("freezing")
        self._check(deadline)
        components, _ = _snapshot(
            self._experiment, self._parts, self._policy, deadline, checkpoint=False
        )
        frozen = experiment.store.put(
            FrozenState(components=components, history_head=self._history_head)
        )
        terminal = terminal_reference(frozen, experiment.domain_identity)
        verified = MappingProxyType(
            {item.component_id: experiment.store.get_blob(item.artifact) for item in components}
        )
        self._check(deadline)
        _publish_exact(experiment.store, "frozen", self.lineage, frozen)
        self._terminal = terminal
        if self._control is not None:
            self._phase("evaluating")
            self._check(deadline)
        try:
            deadline.check()
            result = experiment.evaluator.score(verified)
            deadline.check()
            evaluation = Evaluation(
                evaluator=experiment.evaluator_descriptor, terminal=terminal, result=result
            )
        except Exception as error:
            reason = (
                _reason(error) if isinstance(error, JobCancelled) else InvalidReason.EVALUATOR_ERROR
            )
            self._failed(reason)
            evaluation = Evaluation(
                evaluator=experiment.evaluator_descriptor,
                terminal=terminal,
                result=Invalid(reason=reason),
            )
        if self._control is not None:
            self._check(deadline)
        return evaluation

    def _rollout_proposal(self, deadline: Deadline, timeout: float | None) -> ActionEnvelope:
        if timeout is None:
            return self._public_propose(deadline)
        operation = Deadline.after(timeout)
        if deadline.expires_at <= operation.expires_at:
            return self._public_propose(deadline)
        try:
            return self._public_propose(operation)
        except JobCancelled as error:
            if operation.remaining() == 0 and deadline.remaining() > 0:
                raise ProposalDeadlineExceeded("local proposal deadline expired") from error
            raise

    def rollout(
        self,
        *,
        timeout: float | None = None,
        proposal_timeout: float | None = None,
        capture_before: Callable[[ActionEnvelope, int, Deadline], bool] | None = None,
    ) -> Outcome:
        """Run to a terminal result with optional bounded proposal and capture policies."""
        if proposal_timeout is not None and self._control is None:
            raise ValueError("per-proposal deadlines require a controlled execution")
        deadline = (
            self._control.deadline
            if timeout is None and self._control is not None
            else Deadline.after(5.0 if timeout is None else timeout)
        )
        with self._operation(result_ok=True):
            if self._outcome is not None:
                return self._outcome
            if self._prepared_outcome is not None:
                self._check(deadline)
                return self._commit_outcome(self._prepared_outcome, retry=True)
            experiment = self._experiment
            evaluation = None
            if self._failure is None:
                try:
                    while self._can_act(deadline):
                        proposal = self._rollout_proposal(deadline, proposal_timeout)
                        if capture_before is not None:
                            capture_deadline = Deadline(
                                min(deadline.expires_at, Deadline.after(5).expires_at)
                            )
                            if capture_before(proposal, self._remaining, capture_deadline):
                                self._capture(proposal, capture_deadline)
                        self._public_step(proposal, deadline)
                    if self._first is not None:
                        raise RestoreMismatchError("restored branch did not execute its treatment")
                    evaluation = self._score(deadline)
                except Exception as error:
                    if self._failure is None:
                        self._failed(_reason(error))
                    if self._control is not None and isinstance(
                        error,
                        JobCancelled | LeaseLost | BudgetExceeded | ArtifactWriteError | OSError,
                    ):
                        raise
            if evaluation is None:
                outcome = _invalid(
                    experiment.evaluator_descriptor,
                    self.lineage,
                    self._failure or InvalidReason.EXECUTION_ERROR,
                    self._parent_cut,
                    self._history_head,
                    self._remaining,
                    restore_receipt=self._restore_receipt,
                    terminal=self._terminal,
                )
            else:
                outcome = Outcome(
                    lineage=self.lineage,
                    parent_cut=self._parent_cut,
                    history_head=self._history_head,
                    evaluation=evaluation,
                    remaining_actions=self._remaining,
                    restore_receipt=self._restore_receipt,
                )
            self._prepared_outcome = outcome
            return self._commit_outcome(outcome)

    def _commit_outcome(self, outcome: Outcome, *, retry: bool = False) -> Outcome:
        store = self._experiment.store
        ref = store.put(outcome)
        if self._control is not None:
            self._control.check()
        _publish_exact(store, "outcome", self.lineage, ref, retry=retry)
        self._outcome = outcome
        self._outcome_ref = ref
        return outcome

    def close(self) -> None:
        if not self._operation_lock.acquire(blocking=False):
            raise InvalidBoundaryError("cannot close while a local session operation is active")
        try:
            if self._closed:
                return
            self._closed = True
            try:
                self._resources.close()
            except Exception as error:
                self._failed(InvalidReason.EXECUTION_ERROR)
                raise IsolationError(
                    "one or more local resources could not be cleaned up"
                ) from error
            finally:
                self._experiment.store.append("closed", self.lineage)
        finally:
            self._operation_lock.release()
