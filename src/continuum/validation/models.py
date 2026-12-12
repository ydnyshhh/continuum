"""Versioned fidelity plans, observations and execution receipts."""

from typing import Annotated, Literal, Self

from pydantic import Field, model_validator

from ..artifacts import ArtifactRef
from ..comparison import Outcome
from ..core.models import (
    Action,
    AttemptId,
    Capabilities,
    Component,
    Digest,
    Identity,
    Record,
    Text,
    VersionedRecord,
)

ProbeLayer = Literal["integrity", "environment", "agent_context", "budget", "transition"]
ProbeFailure = Literal["artifact_integrity", "declared_mismatch", "execution", "restore"]


class TransitionAnchor(Record):
    action: Action
    observation: Text
    environment_after: Digest


class ProbePlan(VersionedRecord):
    checkpoint_id: Digest
    capabilities: Capabilities
    policy: Identity
    required: Annotated[tuple[Component, ...], Field(min_length=1, max_length=5)]
    environment: Digest
    transcript: Digest
    budget: Digest
    transition: TransitionAnchor | None = None

    @model_validator(mode="after")
    def unique_components(self) -> Self:
        if len(set(self.required)) != len(self.required):
            raise ValueError("probe requirements must be unique")
        return self


class ProbeCheck(Record):
    layer: ProbeLayer
    expected: Digest
    observed: Digest | None
    comparison: Literal["exact_digest"] = "exact_digest"


class ProbeEvidence(VersionedRecord):
    probe_plan_id: Digest
    checkpoint_id: Digest
    capabilities: Capabilities
    policy: Identity
    required: tuple[Component, ...]
    attempt_id: AttemptId | None = None
    checks: Annotated[tuple[ProbeCheck, ...], Field(min_length=4, max_length=5)]
    checked_at_utc: str
    passed: bool
    first_failure: ProbeLayer | None
    failure: ProbeFailure | None
    transition_observed: TransitionAnchor | None = None
    probe_actions_started: Literal[0, 1] = 0
    exclusions: tuple[str, ...] = (
        "process state",
        "external services and state",
        "hidden provider state",
        "unregistered behavior outside the specified next transition",
    )

    @model_validator(mode="after")
    def check_status(self) -> Self:
        if self.passed != (self.failure is None) or self.passed != (self.first_failure is None):
            raise ValueError("probe status and failure details disagree")
        if self.passed and any(check.observed != check.expected for check in self.checks):
            raise ValueError("passing evidence requires positive observations for every check")
        if self.transition_observed is not None and not self.probe_actions_started:
            raise ValueError("observed transition requires an executed probe action")
        return self


class ValidatedOutcome(Record):
    outcome: Outcome
    evidence: ArtifactRef


class ValidatedExecution(VersionedRecord):
    comparison_plan_id: Digest
    comparison_plan: ArtifactRef
    probe_plan: ArtifactRef
    outcomes: tuple[ValidatedOutcome, ...]
