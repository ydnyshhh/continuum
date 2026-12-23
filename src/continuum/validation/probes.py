"""Required, non-scoring probes and their integration with ordinary restore."""

from contextlib import closing
from datetime import UTC, datetime
from typing import Literal

from ..artifacts import ArtifactRef, digest_leaf
from ..checkpoints import (
    CheckpointManifest,
    CheckpointStore,
    EnvironmentSnapshot,
    RestoreEvidence,
    restore,
)
from ..comparison import ComparisonPlan, execute_plan, rollout_identity, verify_plan
from ..core.canonical import decode, encode, identity
from ..core.errors import (
    ArtifactIntegrityError,
    CapabilityError,
    ContinuumError,
    IsolationError,
    RestoreMismatchError,
)
from ..core.models import Component, FrozenTerminalState
from ..core.protocols import Evaluator, Policy, StateBackend
from ..events import Ledger
from .models import (
    ProbeCheck,
    ProbeEvidence,
    ProbeFailure,
    ProbeLayer,
    ProbePlan,
    TransitionAnchor,
    ValidatedExecution,
    ValidatedOutcome,
)


class FidelityRejected(RestoreMismatchError):
    """Required local validation was unable to verify the declared state."""

    def __init__(self, evidence: ProbeEvidence) -> None:
        self.evidence = evidence
        super().__init__(f"required fidelity probe failed at {evidence.first_failure}")


def plan_for_checkpoint(
    store: CheckpointStore,
    checkpoint_id: str,
    *,
    transition: TransitionAnchor | None = None,
    required: tuple[Component, ...] | None = None,
) -> ProbePlan:
    """Bind static expectations to an intact cut and accept a separately known transition."""
    manifest = store.read_checkpoint(checkpoint_id)
    snapshot = store.get(EnvironmentSnapshot, manifest.environment)
    return ProbePlan(
        checkpoint_id=checkpoint_id,
        capabilities=manifest.backend,
        policy=manifest.policy,
        required=manifest.required if required is None else required,
        environment=identity(snapshot),
        transcript=manifest.transcript.digest,
        budget=manifest.budget.digest,
        transition=transition,
    )


def _admit(plan: ProbePlan, backend: StateBackend, policy: Policy) -> None:
    supplied = {*backend.capabilities.components, "agent_context", "budget"}
    if (
        backend.capabilities != plan.capabilities
        or policy.identity != plan.policy
        or getattr(policy, "supports_checkpoint", True) is not True
        or not set(plan.required).issubset(supplied)
    ):
        raise CapabilityError("the backend or policy cannot supply the requested fidelity")


def _check_manifest(plan: ProbePlan, manifest: CheckpointManifest) -> None:
    if (
        manifest.backend != plan.capabilities
        or manifest.policy != plan.policy
        or not set(plan.required).issubset(manifest.required)
    ):
        raise CapabilityError("the checkpoint does not declare the requested fidelity")


def _expectations(plan: ProbePlan) -> dict[ProbeLayer, str]:
    expected: dict[ProbeLayer, str] = {
        "integrity": plan.checkpoint_id,
        "environment": plan.environment,
        "agent_context": plan.transcript,
        "budget": plan.budget,
    }
    if plan.transition is not None:
        expected["transition"] = identity(plan.transition)
    return expected


def probe_restore(
    store: CheckpointStore,
    plan: ProbePlan,
    backend: StateBackend,
    policy: Policy,
    *,
    attempt_id: str | None = None,
) -> ProbeEvidence:
    """Verify a committed cut and close every environment before returning evidence."""
    _admit(plan, backend, policy)
    expected = _expectations(plan)
    observed: dict[ProbeLayer, str] = {}
    transition_observed = None
    started: Literal[0, 1] = 0

    def evidence(
        failed_at: ProbeLayer | None = None, failure: ProbeFailure | None = None
    ) -> ProbeEvidence:
        return ProbeEvidence(
            probe_plan_id=identity(plan),
            checkpoint_id=plan.checkpoint_id,
            capabilities=plan.capabilities,
            policy=plan.policy,
            required=plan.required,
            attempt_id=attempt_id,
            checked_at_utc=datetime.now(UTC).isoformat(timespec="microseconds"),
            checks=tuple(
                ProbeCheck(layer=layer, expected=digest, observed=observed.get(layer))
                for layer, digest in expected.items()
            ),
            passed=failure is None,
            first_failure=failed_at,
            failure=failure,
            transition_observed=transition_observed,
            probe_actions_started=started,
        )

    try:
        manifest = store.read_checkpoint(plan.checkpoint_id)
        snapshot = store.get(EnvironmentSnapshot, manifest.environment)
    except (ArtifactIntegrityError, OSError):
        return evidence("integrity", "artifact_integrity")
    _check_manifest(plan, manifest)
    observed["integrity"] = identity(manifest)
    declared: tuple[tuple[ProbeLayer, str], ...] = (
        ("environment", identity(snapshot)),
        ("agent_context", manifest.transcript.digest),
        ("budget", manifest.budget.digest),
    )
    for layer, actual in declared:
        if actual != expected[layer]:
            observed[layer] = actual
            return evidence(layer, "declared_mismatch")

    if plan.transition is not None:
        try:
            with closing(backend.restore(snapshot.fragment)) as clone:
                observed["environment"] = identity(EnvironmentSnapshot(fragment=clone.snapshot()))
                if observed["environment"] != plan.environment:
                    return evidence("environment", "declared_mismatch")
                started = 1
                text = clone.apply(plan.transition.action)
                transition_observed = TransitionAnchor(
                    action=plan.transition.action,
                    observation=text,
                    environment_after=identity(EnvironmentSnapshot(fragment=clone.snapshot())),
                )
                observed["transition"] = identity(transition_observed)
        except (ContinuumError, OSError):
            if not started:
                return evidence("environment", "restore")
            return evidence("transition", "execution")
        if observed["transition"] != expected["transition"]:
            return evidence("transition", "declared_mismatch")

    try:
        with restore(store, plan.checkpoint_id, backend, policy) as restored:
            view = restored.session.view
            observed["environment"] = identity(snapshot)
            observed["agent_context"] = identity(view.transcript)
            observed["budget"] = identity(view.budget)
    except ArtifactIntegrityError:
        observed.pop("integrity", None)
        return evidence("integrity", "artifact_integrity")
    except (RestoreMismatchError, IsolationError, OSError):
        observed.pop("environment", None)
        return evidence("environment", "restore")
    layers: tuple[ProbeLayer, ...] = ("environment", "agent_context", "budget")
    for layer in layers:
        if observed[layer] != expected[layer]:
            return evidence(layer, "declared_mismatch")
    return evidence()


def _audit_execution(store: CheckpointStore, execution: ValidatedExecution) -> None:
    comparison = store.get(ComparisonPlan, execution.comparison_plan)
    probes = store.get(ProbePlan, execution.probe_plan)
    manifest = store.read_checkpoint(comparison.checkpoint_id)
    verify_plan(store, manifest, comparison)
    _check_manifest(probes, manifest)
    specs = tuple((arm, repeat) for arm in comparison.arms for repeat in range(comparison.repeats))
    if (
        identity(comparison) != execution.comparison_plan_id
        or comparison.checkpoint_id != probes.checkpoint_id
        or len(specs) != len(execution.outcomes)
    ):
        raise ArtifactIntegrityError("validation receipt differs from its registered plan")
    attempts: set[str] = set()
    for (arm, repeat), result in zip(specs, execution.outcomes, strict=True):
        row = result.outcome
        evidence = store.get(ProbeEvidence, result.evidence)
        layers = tuple((check.layer, check.expected) for check in evidence.checks)
        if (
            row.plan_id != execution.comparison_plan_id
            or row.checkpoint_id != comparison.checkpoint_id
            or row.experiment_id != comparison.experiment_id
            or row.arm != arm.name
            or row.repeat != repeat
            or row.rollout_id != rollout_identity(comparison, arm, repeat)
            or row.attempt_id in attempts
            or row.evaluator != comparison.evaluator
            or row.policy != comparison.policy
            or evidence.attempt_id != row.attempt_id
            or evidence.probe_plan_id != execution.probe_plan.digest
            or evidence.checkpoint_id != row.checkpoint_id
            or evidence.capabilities != probes.capabilities
            or evidence.policy != probes.policy
            or evidence.required != probes.required
            or layers != tuple(_expectations(probes).items())
            or (not evidence.passed and row.invalid_reason != "restore_failed")
        ):
            raise ArtifactIntegrityError("attempt contradicts its required validation evidence")
        attempts.add(row.attempt_id)
        if row.restore_evidence is not None:
            restored = store.get(RestoreEvidence, row.restore_evidence)
            if (
                restored.checkpoint_id != row.checkpoint_id
                or restored.backend != manifest.backend.backend
                or restored.required != manifest.required
                or restored.environment_digest != manifest.environment.digest
                or restored.transcript_digest != manifest.transcript.digest
                or restored.budget_digest != manifest.budget.digest
            ):
                raise ArtifactIntegrityError("treatment restore differs from the validated cut")
        if row.terminal is not None:
            store.get(FrozenTerminalState, row.terminal)


def read_validated_execution(store: CheckpointStore, execution_id: str) -> ValidatedExecution:
    """Verify a published comparison-to-probe inventory and its immutable references."""
    data = store.read_named("validations", digest_leaf(execution_id), "manifest.json")
    execution = decode(ValidatedExecution, data)
    if identity(execution) != execution_id:
        raise ArtifactIntegrityError("validation receipt digest mismatch")
    _audit_execution(store, execution)
    return execution


def execute_validated_plan(
    store: CheckpointStore,
    comparison: ComparisonPlan,
    probes: ProbePlan,
    backend: StateBackend,
    policy: Policy,
    evaluator: Evaluator,
    ledger: Ledger,
) -> ValidatedExecution:
    """Require probe evidence per attempt before ordinary branch restore and scoring."""
    _admit(probes, backend, policy)
    if probes.checkpoint_id != comparison.checkpoint_id:
        raise CapabilityError("probe plan does not apply to the comparison checkpoint")
    manifest = store.read_checkpoint(comparison.checkpoint_id)
    verify_plan(store, manifest, comparison)
    _check_manifest(probes, manifest)
    plan_ref = store.put(probes)
    comparison_ref = store.put(comparison)
    reports: dict[str, ArtifactRef] = {}

    def before_restore(attempt_id: str) -> None:
        report = probe_restore(store, probes, backend, policy, attempt_id=attempt_id)
        reports[attempt_id] = store.put(report)
        if not report.passed:
            raise FidelityRejected(report)

    outcomes = execute_plan(
        store, comparison, backend, policy, evaluator, ledger, before_restore=before_restore
    )
    execution = ValidatedExecution(
        comparison_plan_id=identity(comparison),
        comparison_plan=comparison_ref,
        probe_plan=plan_ref,
        outcomes=tuple(
            ValidatedOutcome(outcome=outcome, evidence=reports[outcome.attempt_id])
            for outcome in outcomes
        ),
    )
    _audit_execution(store, execution)
    store.write_named(
        "validations", digest_leaf(identity(execution)), "manifest.json", data=encode(execution)
    )
    return execution
