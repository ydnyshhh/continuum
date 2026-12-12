"""Explicit offline profiles, plan sizing and managed local experiments."""

import tomllib
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import Annotated, Literal, Self, cast

from pydantic import Field, ValidationError, model_validator

from ..artifacts import ArtifactStore, read_bounded_file, staged_output
from ..core.errors import ArtifactIntegrityError, CapabilityError, ConfigError
from ..v2 import (
    MAX_RECORD_BYTES,
    BlobRef,
    DomainPayload,
    EvaluatorDescriptor,
    ImplementationRef,
    Invalid,
    InvalidReason,
    Payload,
    PolicySpec,
    Scored,
    bytes_identity,
    decode_record,
    encode_record,
    record_identity,
)
from ..v2.records import Digest, Name, V2Record
from .audit import audit
from .protocols import ComponentSlot, Domain, Evaluator, PolicyFactory
from .records import (
    MAX_SESSION_ACTIONS,
    AttemptStart,
    BranchSpec,
    ExperimentId,
    Intervention,
    Outcome,
)
from .runtime import Experiment
from .store import LocalStore

_DEFAULT_ARMS = ("original", "open", "no_op")
_MAX_ARMS = 8
_MAX_REPEATS = 32
_MAX_MANAGED_ACTIONS = 4096
_MAX_CONFIG_BYTES = 16 * 1024
_MANIFEST = "managed-run.json"

ConfigField = Literal["schema_version", "profile", "actions", "repeats", "arms", "timeout_ms"]
_CFG_FIELDS = frozenset(("schema_version", "profile", "actions", "repeats", "arms", "timeout_ms"))


class ProfileSpec(V2Record):
    """The expected public identity and capabilities of one registered profile."""

    record_kind: Literal["execution-profile"] = "execution-profile"
    name: Name
    domain: ImplementationRef
    policy: PolicySpec
    evaluator: EvaluatorDescriptor
    components: Annotated[tuple[ComponentSlot, ...], Field(min_length=1, max_length=32)]
    alternatives: Annotated[tuple[Name, ...], Field(max_length=(_MAX_ARMS - 1))] = ()

    @model_validator(mode="after")
    def distinct_entries(self) -> Self:
        identifiers = {component.component_id for component in self.components}
        context_id = self.policy.capabilities.context_component_id
        if (
            len(identifiers) != len(self.components)
            or context_id in identifiers
            or len(identifiers) + int(context_id is not None) > 32
        ):
            raise ValueError("profile components and policy context must be bounded and distinct")
        if len(set(self.alternatives)) != len(self.alternatives) or set(
            self.alternatives
        ).intersection(_DEFAULT_ARMS):
            raise ValueError("profile alternatives must be distinct from each other and controls")
        return self


@dataclass(frozen=True, slots=True)
class ProfileBinding:
    """A trusted constructor's local adapters and registered alternative actions."""

    domain: Domain
    policy: PolicyFactory
    evaluator: Evaluator
    alternatives: Mapping[str, Payload] = field(default_factory=dict[str, Payload])


class ProfileRegistry:
    """Register trusted constructor code explicitly, outside experiment documents."""

    def __init__(self) -> None:
        self._entries: dict[str, tuple[ProfileSpec, Callable[[Path], ProfileBinding]]] = {}

    def register(self, spec: ProfileSpec, build: Callable[[Path], ProfileBinding]) -> None:
        try:
            validated = ProfileSpec.model_validate(spec)
        except ValidationError as error:
            raise ConfigError("invalid execution profile declaration") from error
        if not callable(build):
            raise ConfigError("execution profile requires a callable constructor")
        if validated.name in self._entries:
            raise ConfigError("execution profile is already registered")
        self._entries[validated.name] = (validated, build)

    def profiles(self) -> tuple[ProfileSpec, ...]:
        """List static declarations in name order without invoking constructors."""
        return tuple(
            spec for spec, _ in sorted(self._entries.values(), key=lambda item: item[0].name)
        )

    def _entry(self, name: str) -> tuple[ProfileSpec, Callable[[Path], ProfileBinding]]:
        try:
            return self._entries[name]
        except KeyError as error:
            raise ConfigError("configuration selects an unregistered execution profile") from error

    def describe(self, name: str) -> ProfileSpec:
        """Return one declaration without invoking its constructor."""
        return self._entry(name)[0]

    def create(self, name: str, workspace: Path) -> ProfileBinding:
        """Invoke one explicitly registered constructor for a managed run."""
        return self._entry(name)[1](workspace)


class ExecutionConfig(V2Record):
    """Bounded, versioned settings for a fresh, finite offline run."""

    record_kind: Literal["execution-settings"] = "execution-settings"
    profile: Name
    actions: Annotated[int, Field(ge=1, le=MAX_SESSION_ACTIONS)] = 3
    repeats: Annotated[int, Field(ge=1, le=_MAX_REPEATS)] = 2
    arms: Annotated[tuple[Name, ...], Field(min_length=1, max_length=_MAX_ARMS)] = _DEFAULT_ARMS
    timeout_ms: Annotated[int, Field(ge=1, le=120_000)] = 5000

    @model_validator(mode="after")
    def ordered_controls(self) -> Self:
        if "original" not in self.arms or len(self.arms) != len(set(self.arms)):
            raise ValueError("arms must include the original control and contain no duplicates")
        return self


class ResolvedConfig(V2Record):
    """Effective settings and the provenance of explicit values, without a file path."""

    record_kind: Literal["execution-resolved-settings"] = "execution-resolved-settings"
    config: ExecutionConfig
    file_fields: tuple[ConfigField, ...] = ()
    override_fields: tuple[Literal["profile", "actions", "repeats"], ...] = ()

    @model_validator(mode="after")
    def canonical_sources(self) -> Self:
        if any(
            source != tuple(sorted(set(source)))
            for source in (self.file_fields, self.override_fields)
        ):
            raise ValueError("configuration provenance must be sorted and unique")
        return self


def resolve_config(
    path: Path | None = None,
    *,
    default_profile: str | None = None,
    profile: str | None = None,
    actions: int | None = None,
    repeats: int | None = None,
) -> ResolvedConfig:
    """Resolve bounded UTF-8 TOML from defaults, file fields and explicit overrides."""
    try:
        values: dict[str, object] = {}
        if path is not None:
            data = read_bounded_file(path.absolute(), limit=_MAX_CONFIG_BYTES)
            values = tomllib.loads(data.decode("utf-8"))
        if values.keys() - _CFG_FIELDS:
            raise ValueError("unknown config fields")
        file_fields = cast(tuple[ConfigField, ...], tuple(sorted(values)))
        if isinstance(arms := values.get("arms"), list):
            values["arms"] = tuple(cast(list[object], arms))
        if default_profile is not None:
            values.setdefault("profile", default_profile)
        overrides = {
            key: value
            for key, value in (("profile", profile), ("actions", actions), ("repeats", repeats))
            if value is not None
        }
        values.update(overrides)
        return ResolvedConfig(
            config=ExecutionConfig.model_validate(values),
            file_fields=file_fields,
            override_fields=cast(
                tuple[Literal["profile", "actions", "repeats"], ...], tuple(sorted(overrides))
            ),
        )
    except (ValueError, RecursionError, ArtifactIntegrityError) as error:
        raise ConfigError("invalid bounded offline experiment settings") from error


class PlanPreview(V2Record):
    """A checked upper bound before any profile constructor or runtime is called."""

    record_kind: Literal["execution-plan-preview"] = "execution-plan-preview"
    profile: ProfileSpec
    resolved: ResolvedConfig
    resolved_digest: Digest
    planned_branches: Annotated[int, Field(ge=1, le=(_MAX_ARMS * _MAX_REPEATS))]
    max_action_admissions: Annotated[int, Field(ge=2, le=_MAX_MANAGED_ACTIONS)]
    provider_calls: Literal[0] = 0

    @model_validator(mode="after")
    def bounds_match_settings(self) -> Self:
        config = self.resolved.config
        if (
            self.profile.name != config.profile
            or self.resolved_digest != record_identity(self.resolved)
            or self.profile.policy.capabilities.checkpoint == "unsupported"
            or set(config.arms) - set(_DEFAULT_ARMS + self.profile.alternatives)
            or self.planned_branches != len(config.arms) * config.repeats
            or self.max_action_admissions != (self.planned_branches + 1) * config.actions
            or type(self.provider_calls) is not int
        ):
            raise ValueError("plan does not match its resolved profile and limits")
        return self


def plan_experiment(registry: ProfileRegistry, resolved: ResolvedConfig) -> PlanPreview:
    """Size an offline experiment and check its declared capability without starting it."""
    settings = ResolvedConfig.model_validate(resolved)
    config = settings.config
    profile = registry.describe(config.profile)
    if profile.policy.capabilities.checkpoint == "unsupported":
        raise CapabilityError("selected profile does not declare checkpoint support")
    if set(config.arms) - set(_DEFAULT_ARMS + profile.alternatives):
        raise ConfigError("configuration selects an unavailable comparison arm")
    branches = len(config.arms) * config.repeats
    action_limit = (branches + 1) * config.actions
    if action_limit > _MAX_MANAGED_ACTIONS:
        raise ConfigError("planned history and branches exceed the managed action limit")
    return PlanPreview(
        profile=profile,
        resolved=settings,
        resolved_digest=record_identity(settings),
        planned_branches=branches,
        max_action_admissions=action_limit,
    )


class _Arm(V2Record):
    record_kind: Literal["execution-managed-arm"] = "execution-managed-arm"
    name: Name
    intervention: Intervention


class _ManagedRun(V2Record):
    record_kind: Literal["execution-managed-run"] = "execution-managed-run"
    experiment_id: ExperimentId
    plan: PlanPreview
    checkpoint: BlobRef
    arms: Annotated[tuple[BlobRef, ...], Field(min_length=1, max_length=_MAX_ARMS)]


class OutcomeSummary(DomainPayload):
    """A scored or invalid result and its complete outcome reference."""

    arm: Name | None
    replicate: Annotated[int, Field(ge=0, lt=_MAX_REPEATS)] | None
    reference: BlobRef
    scalar: float | None
    reason: InvalidReason | None

    @model_validator(mode="after")
    def distinct_status(self) -> Self:
        if (self.scalar is None) == (self.reason is None):
            raise ValueError("an outcome has either a valid score or a typed invalid reason")
        if (self.arm is None) != (self.replicate is None):
            raise ValueError("only a sampled branch carries an arm and replicate")
        return self


class ExperimentReport(V2Record):
    """The audited projection of a complete managed offline run."""

    record_kind: Literal["execution-managed-report"] = "execution-managed-report"
    experiment_id: ExperimentId
    plan: PlanPreview
    checkpoints: Annotated[tuple[BlobRef, ...], Field(min_length=1, max_length=1)]
    historical: OutcomeSummary
    outcomes: Annotated[tuple[OutcomeSummary, ...], Field(max_length=(_MAX_ARMS * _MAX_REPEATS))]
    n_valid: Annotated[int, Field(ge=0)]
    n_invalid: Annotated[int, Field(ge=0)]

    @model_validator(mode="after")
    def agreed_counts(self) -> Self:
        valid = sum(row.reason is None for row in self.outcomes)
        if (
            self.historical.arm is not None
            or len(self.outcomes) != self.plan.planned_branches
            or any(row.arm is None for row in self.outcomes)
            or self.n_valid != valid
            or self.n_invalid != len(self.outcomes) - valid
        ):
            raise ValueError("projection does not cover its planned branches")
        return self


def _arm_definitions(plan: PlanPreview, binding: ProfileBinding) -> tuple[_Arm, ...]:
    alternatives = dict(binding.alternatives)
    if set(alternatives) != set(plan.profile.alternatives):
        raise CapabilityError("profile constructor does not match declared alternative names")
    arms: list[_Arm] = []
    for name in plan.resolved.config.arms:
        if name in _DEFAULT_ARMS:
            intervention = Intervention(kind=name)
        else:
            payload = Payload.model_validate(alternatives[name])
            binding.domain.validate_action(payload)
            intervention = Intervention(kind="alternative", payload=payload)
        if any(arm.intervention == intervention for arm in arms):
            raise ConfigError("comparison arms resolve to the same effective treatment")
        arms.append(_Arm(name=name, intervention=intervention))
    return tuple(arms)


def _bound_experiment(store: LocalStore, plan: PlanPreview, binding: ProfileBinding) -> Experiment:
    experiment = Experiment(store, binding.domain, binding.policy, binding.evaluator)
    if (
        experiment.domain_identity,
        experiment.policy_spec,
        experiment.evaluator_descriptor,
        experiment.component_slots,
    ) != (
        plan.profile.domain,
        plan.profile.policy,
        plan.profile.evaluator,
        plan.profile.components,
    ):
        raise CapabilityError("profile constructor does not match its static declaration")
    return experiment


def _branch_spec(manifest: _ManagedRun, arm: _Arm, replicate: int) -> BranchSpec:
    profile = manifest.plan.profile
    return BranchSpec(
        experiment_id=manifest.experiment_id,
        parent_cut=manifest.checkpoint,
        policy=profile.policy.identity,
        evaluator=profile.evaluator.identity,
        intervention=arm.intervention,
        replicate=replicate,
    )


def _committed_invalid(experiment: Experiment, branch_id: str) -> bool:
    events = tuple(event for event in experiment.audit() if event.lineage.branch_id == branch_id)
    if not events or events[0].kind != "branch_created" or events[-1].kind != "closed":
        return False
    return any(
        event.kind == "outcome"
        and event.subject is not None
        and isinstance(experiment.store.get(Outcome, event.subject).evaluation.result, Invalid)
        for event in events
    )


def run_experiment(
    output: Path, registry: ProfileRegistry, resolved: ResolvedConfig
) -> ExperimentReport:
    """Execute and publish one complete offline comparison in a new directory."""
    plan = plan_experiment(registry, resolved)
    config = plan.resolved.config
    timeout = config.timeout_ms / 1000
    with staged_output(output) as stage:
        store = LocalStore(stage)
        binding = registry.create(plan.profile.name, stage / "workspaces")
        experiment = _bound_experiment(store, plan, binding)
        arms = _arm_definitions(plan, binding)
        with experiment.record(config.actions, timeout=timeout) as session:
            cut = session.capture(session.propose(timeout=timeout), timeout=timeout)
            root = _ManagedRun(
                experiment_id=experiment.experiment_id,
                plan=plan,
                checkpoint=cut,
                arms=tuple(store.put(arm) for arm in arms),
            )
            store.append("managed_plan", session.lineage, subject=store.put(root))
            ArtifactStore(stage).write_named(_MANIFEST, data=encode_record(root))
            session.rollout(timeout=timeout)
        for arm in arms:
            for replicate in range(config.repeats):
                try:
                    continuation = experiment.fork(
                        cut, arm.intervention, replicate=replicate, timeout=timeout
                    )
                except Exception:
                    # A failed restore can already be a durable, typed result.
                    if _committed_invalid(
                        experiment, record_identity(_branch_spec(root, arm, replicate))
                    ):
                        continue
                    raise
                with continuation:
                    continuation.rollout(timeout=timeout)
        result = audit_experiment(stage)
    return result


def _expected_branches(store: LocalStore, manifest: _ManagedRun) -> dict[str, tuple[str, int]]:
    config = manifest.plan.resolved.config
    arms = tuple(store.get(_Arm, ref) for ref in manifest.arms)
    if tuple(arm.name for arm in arms) != config.arms:
        raise ArtifactIntegrityError("managed arm definitions differ from the resolved plan")
    branches: dict[str, tuple[str, int]] = {}
    for arm in arms:
        expected_kind = arm.name if arm.name in _DEFAULT_ARMS else "alternative"
        if arm.intervention.kind != expected_kind:
            raise ArtifactIntegrityError("managed arm does not represent its declared treatment")
        for replicate in range(config.repeats):
            digest = record_identity(_branch_spec(manifest, arm, replicate))
            if digest in branches:
                raise ArtifactIntegrityError("managed plan has duplicate branch identities")
            branches[digest] = (arm.name, replicate)
    return branches


def _summarize(
    store: LocalStore, ref: BlobRef, arm: str | None, replicate: int | None
) -> OutcomeSummary:
    result = store.get(Outcome, ref).evaluation.result
    return OutcomeSummary(
        arm=arm,
        replicate=replicate,
        reference=ref,
        scalar=result.scalar if isinstance(result, Scored) else None,
        reason=None if isinstance(result, Scored) else result.reason,
    )


def audit_experiment(output: Path) -> ExperimentReport:
    """Audit the committed SDK report from stored data without loading profile code."""
    data = ArtifactStore(output).read_named(_MANIFEST, limit=MAX_RECORD_BYTES)
    manifest = decode_record(_ManagedRun, data)
    store = LocalStore(output)
    events = audit(store, manifest.experiment_id)
    starts = tuple(event for event in events if event.kind == "record_started")
    cuts = tuple(event for event in events if event.kind == "checkpoint")
    plans = tuple(event for event in events if event.kind == "managed_plan")
    if len(starts) != 1 or len(cuts) != 1 or cuts[0].subject != manifest.checkpoint:
        raise ArtifactIntegrityError(
            "managed run does not contain exactly its published source cut"
        )
    root = starts[0]
    if root.subject is None or cuts[0].lineage != root.lineage:
        raise ArtifactIntegrityError("managed source cut and original recording do not match")
    reference = BlobRef(digest=bytes_identity(data), size=len(data))
    if (
        len(plans) != 1
        or plans[0].subject != reference
        or plans[0].lineage != root.lineage
        or plans[0].sequence <= cuts[0].sequence
    ):
        raise ArtifactIntegrityError("managed manifest differs from its authoritative plan event")
    profile = manifest.plan.profile
    start = store.get(AttemptStart, root.subject)
    if start != AttemptStart(
        domain=profile.domain,
        policy=profile.policy,
        evaluator=profile.evaluator,
        slots=profile.components,
        remaining_actions=manifest.plan.resolved.config.actions,
    ):
        raise ArtifactIntegrityError("recording does not match the managed profile and budget")

    branches = _expected_branches(store, manifest)
    created: set[str] = set()
    closed = {event.lineage.attempt_id for event in events if event.kind == "closed"}
    attempts = {root.lineage.attempt_id}
    outcomes: dict[str, OutcomeSummary] = {}
    historical: OutcomeSummary | None = None
    for event in events:
        digest = event.lineage.branch_id
        if event.kind == "branch_created":
            if digest is None or digest not in branches or digest in created:
                raise ArtifactIntegrityError("managed run has an unplanned or duplicate branch")
            created.add(digest)
            attempts.add(event.lineage.attempt_id)
        elif event.kind == "outcome" and event.subject is not None:
            if digest is None:
                historical = _summarize(store, event.subject, None, None)
            elif digest in created and digest not in outcomes:
                arm, replicate = branches[digest]
                outcomes[digest] = _summarize(store, event.subject, arm, replicate)
            else:
                raise ArtifactIntegrityError("managed outcome is unplanned or duplicated")
    if historical is None or outcomes.keys() != branches.keys() or attempts != closed:
        raise ArtifactIntegrityError(
            "managed run is missing a completed and closed planned attempt"
        )
    ordered = tuple(outcomes[digest] for digest in branches)
    n_valid = sum(row.reason is None for row in ordered)
    return ExperimentReport(
        experiment_id=manifest.experiment_id,
        plan=manifest.plan,
        checkpoints=(manifest.checkpoint,),
        historical=historical,
        outcomes=ordered,
        n_valid=n_valid,
        n_invalid=len(ordered) - n_valid,
    )
