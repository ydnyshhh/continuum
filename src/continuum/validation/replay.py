"""Historical effect reexecution for a deterministic, local logical fixture."""

from pathlib import Path
from typing import Literal

from pydantic import model_validator

from ..backends.logical import LogicalBackend
from ..checkpoints import CheckpointStore, restore
from ..core.canonical import identity
from ..core.errors import CapabilityError, ContinuumError
from ..core.models import Action, Digest, Identity, PolicyView, Record, RunId, VersionedRecord
from .history import load_fixture_history


class ReplayDivergence(Record):
    layer: Literal["request", "observation", "terminal"]
    sequence: int
    expected: Digest | None
    observed: Digest | None


class ReplayReport(VersionedRecord):
    method: Literal["verify_by_reexecution"] = "verify_by_reexecution"
    experiment_id: RunId
    checkpoint_id: Digest
    source_events_digest: Digest
    matched_actions: int
    terminal_anchor: Digest
    verified: bool
    first_divergence: ReplayDivergence | None

    @model_validator(mode="after")
    def check_status(self) -> "ReplayReport":
        if self.verified != (self.first_divergence is None):
            raise ValueError("replay status and divergence disagree")
        return self


class _RecordedInput:
    """Supply the checked historical request while preserving its original attribution."""

    def __init__(self, policy: Identity, initial: Action) -> None:
        self.identity = policy
        self.action = initial

    def propose(self, view: PolicyView) -> Action:
        return self.action


def replay_logical(
    root: Path, *, experiment_id: str | None = None, requests: tuple[Action, ...] | None = None
) -> ReplayReport:
    """Replay recorded effects locally, stopping before the first divergent request."""
    history = load_fixture_history(root, experiment_id)
    backend = LogicalBackend()
    if history.manifest.backend != backend.capabilities:
        raise CapabilityError("historical replay supports only the registered logical fixture")
    supplied = (
        tuple(step.receipt.action for step in history.steps) if requests is None else requests
    )
    recorded = _RecordedInput(history.manifest.policy, history.decision.action)
    matched = 0

    def report(divergence: ReplayDivergence | None = None) -> ReplayReport:
        return ReplayReport(
            experiment_id=history.experiment.experiment_id,
            checkpoint_id=history.experiment.checkpoint_id,
            source_events_digest=history.experiment.events_digest,
            matched_actions=matched,
            terminal_anchor=history.terminal_ref.digest,
            verified=divergence is None,
            first_divergence=divergence,
        )

    with restore(
        CheckpointStore(root), history.experiment.checkpoint_id, backend, recorded
    ) as restored:
        session = restored.session
        for index, step in enumerate(history.steps):
            expected = step.receipt.action
            requested = supplied[index] if index < len(supplied) else None
            if requested is None or requested != expected:
                return report(
                    ReplayDivergence(
                        layer="request",
                        sequence=step.sequence,
                        expected=identity(expected),
                        observed=identity(requested) if requested is not None else None,
                    )
                )
            recorded.action = requested
            expected_receipt = identity(step.receipt)
            try:
                actual = identity(session.step(session.propose()))
            except ContinuumError:
                actual = None
            if actual != expected_receipt:
                return report(
                    ReplayDivergence(
                        layer="observation",
                        sequence=step.sequence,
                        expected=expected_receipt,
                        observed=actual,
                    )
                )
            matched += 1
        if len(supplied) > matched:
            return report(
                ReplayDivergence(
                    layer="request",
                    sequence=history.terminal_sequence,
                    expected=None,
                    observed=identity(supplied[matched]),
                )
            )
        try:
            terminal = identity(session.freeze())
        except ContinuumError:
            terminal = None
        if terminal != history.terminal_ref.digest:
            return report(
                ReplayDivergence(
                    layer="terminal",
                    sequence=history.terminal_sequence,
                    expected=history.terminal_ref.digest,
                    observed=terminal,
                )
            )
    return report()
