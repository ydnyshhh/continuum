"""Capture and restore an explicit, versioned pre-action state."""

from contextlib import nullcontext
from dataclasses import dataclass
from pathlib import Path
from typing import Annotated, Literal, Self, cast

from pydantic import Field, model_validator

from .artifacts import ArtifactRef, ArtifactStore, digest_leaf
from .backends.workspace import checked_tree
from .cas import WorkspaceCAS, WorkspaceManifest, WorkspaceTerminal, workspace_digest
from .core.canonical import decode, digest, encode, identity
from .core.errors import (
    ArtifactIntegrityError,
    CapabilityError,
    ConsistencyError,
    InvalidBoundaryError,
    IsolationError,
    RestoreMismatchError,
)
from .core.models import (
    Budget,
    Capabilities,
    CaptureRequest,
    Component,
    Decision,
    Digest,
    FrozenTerminalState,
    Identity,
    PolicyView,
    RunId,
    StateFragment,
    Transcript,
    VersionedRecord,
    WorkspaceFragment,
)
from .core.protocols import Policy, StateBackend
from .runtime import Session


class EnvironmentSnapshot(VersionedRecord):
    fragment: StateFragment


class CheckpointManifest(VersionedRecord):
    experiment_id: RunId
    proposal_event: Digest
    config_digest: Digest
    evaluator: Identity
    policy: Identity
    backend: Capabilities
    required: Annotated[tuple[Component, ...], Field(min_length=1, max_length=5)]
    environment: ArtifactRef
    transcript: ArtifactRef
    budget: ArtifactRef
    decision: ArtifactRef

    @model_validator(mode="after")
    def validate_requirements(self) -> Self:
        if len(set(self.required)) != len(self.required) or not set(self.required).issubset(
            _components(self.backend)
        ):
            raise ValueError("requirements do not match declared backend coverage")
        return self


class RestoreEvidence(VersionedRecord):
    checkpoint_id: Digest
    backend: Identity
    required: tuple[Component, ...]
    environment_digest: Digest
    transcript_digest: Digest
    budget_digest: Digest
    guarantee: Literal["declared_equality"] = "declared_equality"


@dataclass(frozen=True, slots=True)
class RestoredBranch:
    session: Session
    evidence: RestoreEvidence

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    def close(self) -> None:
        self.session.close()


def _components(capabilities: Capabilities) -> set[Component]:
    return {*capabilities.components, "agent_context", "budget"}


def _matches_backend(fragment: StateFragment, capabilities: Capabilities) -> bool:
    expected_method = "filesystem" if fragment.kind == "workspace" else "logical_serialized"
    return (
        fragment.backend == capabilities.backend
        and capabilities.components == (fragment.kind,)
        and capabilities.capture_method == expected_method
    )


@dataclass(frozen=True, slots=True)
class _CheckpointState:
    manifest: CheckpointManifest
    environment: EnvironmentSnapshot
    view: PolicyView


class CheckpointStore(ArtifactStore):
    def __init__(self, root: Path) -> None:
        super().__init__(root)
        self.cas = WorkspaceCAS(self.root)

    def put(self, record: VersionedRecord) -> ArtifactRef:
        if isinstance(record, EnvironmentSnapshot) and isinstance(
            record.fragment, WorkspaceFragment
        ):
            return self.cas.put_workspace(record.fragment, retain=True)
        if isinstance(record, FrozenTerminalState) and isinstance(
            record.environment, WorkspaceFragment
        ):
            return self.cas.put_terminal(record)
        return super().put(record)

    def get[T: VersionedRecord](self, schema: type[T], ref: ArtifactRef) -> T:
        if schema is EnvironmentSnapshot and ref.schema_name == WorkspaceManifest.__name__:
            return cast(T, EnvironmentSnapshot(fragment=self.cas.get_workspace(ref)))
        if schema is FrozenTerminalState and ref.schema_name == WorkspaceTerminal.__name__:
            return cast(T, self.cas.get_terminal(ref))
        return super().get(schema, ref)

    def path_for_checkpoint(self, checkpoint_id: str) -> Path:
        return self.root / "checkpoints" / digest_leaf(checkpoint_id) / "manifest.json"

    def publish_checkpoint(self, manifest: CheckpointManifest) -> str:
        data = encode(manifest)
        self._resolve(decode(CheckpointManifest, data))
        checkpoint_id = digest(data)
        if manifest.environment.schema_name == WorkspaceManifest.__name__:
            self.cas.retain_checkpoint(checkpoint_id, manifest.environment)
        self.write_named("checkpoints", digest_leaf(checkpoint_id), "manifest.json", data=data)
        return checkpoint_id

    def read_checkpoint(self, checkpoint_id: str) -> CheckpointManifest:
        return self._load(checkpoint_id).manifest

    def _load(self, checkpoint_id: str) -> _CheckpointState:
        data = self.read_named("checkpoints", digest_leaf(checkpoint_id), "manifest.json")
        if digest(data) != checkpoint_id:
            raise ArtifactIntegrityError("checkpoint manifest digest mismatch")
        return self._resolve(decode(CheckpointManifest, data))

    def _resolve(self, manifest: CheckpointManifest) -> _CheckpointState:
        snapshot = self.get(EnvironmentSnapshot, manifest.environment)
        prefix = self.get(Transcript, manifest.transcript)
        budget = self.get(Budget, manifest.budget)
        decision = self.get(Decision, manifest.decision)
        if not _matches_backend(snapshot.fragment, manifest.backend):
            raise ArtifactIntegrityError("checkpoint environment does not match backend capability")
        if isinstance(snapshot.fragment, WorkspaceFragment):
            try:
                checked_tree(snapshot.fragment)
            except IsolationError as error:
                raise ArtifactIntegrityError("invalid checkpoint workspace tree") from error
        if decision.boundary != "before_action":
            raise InvalidBoundaryError("checkpoint does not permit before-action substitution")
        if (
            decision.generation != len(prefix.receipts)
            or any(receipt.action.kind == "submit" for receipt in prefix.receipts)
            or budget.remaining_actions == 0
            or decision.generation + budget.remaining_actions > 64
        ):
            raise ArtifactIntegrityError("checkpoint prefix, decision, and budget disagree")
        return _CheckpointState(manifest, snapshot, PolicyView(transcript=prefix, budget=budget))


def capture(
    store: CheckpointStore,
    session: Session,
    decision: Decision,
    backend: StateBackend,
    request: CaptureRequest,
    *,
    experiment_id: str,
    proposal_event: str,
    config_digest: str,
    evaluator: Identity,
) -> CheckpointManifest:
    """Hold the session barrier until all captured records and their manifest are published."""
    if getattr(session.policy, "supports_checkpoint", True) is not True:
        raise CapabilityError("policy requires context outside this checkpoint format")
    if decision.boundary != "before_action":
        raise InvalidBoundaryError("only a before-action decision can be captured")
    capabilities = backend.capabilities
    unavailable = set(request.required) - _components(capabilities)
    if unavailable:
        raise CapabilityError(
            f"unavailable checkpoint components: {', '.join(sorted(unavailable))}"
        )
    barrier = session._capture_barrier(decision)  # pyright: ignore[reportPrivateUsage]
    with barrier as (fragment, view):
        if not _matches_backend(fragment, capabilities):
            raise ConsistencyError("session state does not match the requested backend")
        stage = (
            store.cas.stage_workspace(fragment)
            if isinstance(fragment, WorkspaceFragment)
            else nullcontext(store.put(EnvironmentSnapshot(fragment=fragment)))
        )
        with stage as environment:
            manifest = CheckpointManifest(
                experiment_id=experiment_id,
                proposal_event=proposal_event,
                config_digest=config_digest,
                evaluator=evaluator,
                policy=session.policy.identity,
                backend=capabilities,
                required=request.required,
                environment=environment,
                transcript=store.put(view.transcript),
                budget=store.put(view.budget),
                decision=store.put(decision),
            )
            store.publish_checkpoint(manifest)
            return manifest


def restore(
    store: CheckpointStore, checkpoint_id: str, backend: StateBackend, policy: Policy
) -> RestoredBranch:
    """Open independent declared state only after recapture and context verification."""
    if getattr(policy, "supports_checkpoint", True) is not True:
        raise CapabilityError("policy requires context outside this checkpoint format")
    state = store._load(checkpoint_id)  # pyright: ignore[reportPrivateUsage]
    manifest = state.manifest
    capabilities = backend.capabilities
    if capabilities != manifest.backend:
        raise CapabilityError("restore backend capabilities do not match the checkpoint")
    if policy.identity != manifest.policy:
        raise CapabilityError("restore policy identity does not match the checkpoint")
    environment = backend.restore(state.environment.fragment)
    try:
        observed = EnvironmentSnapshot(fragment=environment.snapshot())
        session = Session(environment, policy, state.view)
        view = session.view
        observed_digest = identity(observed)
        if manifest.environment.schema_name == WorkspaceManifest.__name__ and isinstance(
            observed.fragment, WorkspaceFragment
        ):
            observed_digest = workspace_digest(observed.fragment)
        evidence = RestoreEvidence(
            checkpoint_id=checkpoint_id,
            backend=capabilities.backend,
            required=manifest.required,
            environment_digest=observed_digest,
            transcript_digest=identity(view.transcript),
            budget_digest=identity(view.budget),
        )
        if (
            evidence.environment_digest != manifest.environment.digest
            or evidence.transcript_digest != manifest.transcript.digest
            or evidence.budget_digest != manifest.budget.digest
        ):
            raise RestoreMismatchError("restored environment, context, or budget does not match")
    except BaseException:
        environment.close()
        raise
    return RestoredBranch(session=session, evidence=evidence)
