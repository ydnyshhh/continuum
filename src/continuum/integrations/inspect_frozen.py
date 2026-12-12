"""Compare pinned Inspect scoring against one audited, frozen local output."""

from typing import Literal, Protocol, Self, cast

from pydantic import field_validator, model_validator

from ..core.errors import ArtifactIntegrityError, CapabilityError
from ..execution import Experiment, FrozenState, Outcome
from ..v2 import BlobRef, Scored, bytes_identity
from ..v2.records import Digest, V2Record
from ._sdk import INSPECT_VERSION, require_sdk, sdk_module


class _NativeScore(Protocol):
    value: object


class FrozenInspectParity(V2Record):
    """Scoring evidence for one audited outcome and one frozen component."""

    record_kind: Literal["inspect-frozen-parity"] = "inspect-frozen-parity"
    sdk_version: Literal["0.3.167"] = INSPECT_VERSION
    outcome: BlobRef
    terminal: BlobRef
    submitted: BlobRef
    expected_digest: Digest
    continuum_score: Literal[0, 1]
    inspect_score: Literal[0, 1]
    model_calls: Literal[0] = 0

    @field_validator("continuum_score", "inspect_score", "model_calls", mode="before")
    @classmethod
    def strict_integer(cls, value: object) -> int:
        if type(value) is not int:
            raise ValueError("parity scores and model calls require integer values")
        return value

    @model_validator(mode="after")
    def matching_scores(self) -> Self:
        if self.continuum_score != self.inspect_score:
            raise ValueError("frozen parity evidence requires matching scores")
        return self


async def inspect_frozen_exact(
    experiment: Experiment,
    outcome_ref: BlobRef,
    *,
    component_id: str,
    expected: bytes,
) -> FrozenInspectParity:
    """Use Inspect's actual text matcher on exact digests without invoking any model."""
    if type(expected) is not bytes:
        raise TypeError("expected frozen output must be immutable bytes")
    if not any(
        event.kind == "outcome" and event.subject == outcome_ref for event in experiment.audit()
    ):
        raise ArtifactIntegrityError("outcome is outside the audited experiment")
    store = experiment.store
    outcome = store.get(Outcome, outcome_ref)
    score, terminal = outcome.evaluation.result, outcome.evaluation.terminal
    if not isinstance(score, Scored) or score.scalar not in (0, 1) or terminal is None:
        raise CapabilityError("Inspect exact parity requires a valid binary frozen outcome")
    frozen = store.get(FrozenState, terminal.artifact)
    component = next(
        (item for item in frozen.components if item.component_id == component_id), None
    )
    if component is None:
        raise ArtifactIntegrityError("requested component is absent from the audited frozen state")
    actual_digest = bytes_identity(store.get_blob(component.artifact))
    expected_digest = bytes_identity(expected)

    require_sdk("inspect-ai", INSPECT_VERSION, "inspect")
    scorer = sdk_module("inspect_ai.scorer")
    solver = sdk_module("inspect_ai.solver")
    model = sdk_module("inspect_ai.model")

    # Construct a completed task state directly. No model instance or solver generation is used.
    target = scorer.Target(expected_digest)
    state = solver.TaskState(
        model=model.ModelName("mockllm/model"),
        sample_id=outcome_ref.digest,
        epoch=0,
        input="Audited frozen submission digest",
        messages=[],
        target=target,
        output=model.ModelOutput.from_content(model="mockllm/model", content=actual_digest),
        completed=True,
    )
    native = cast(
        _NativeScore, await scorer.match(location="exact", ignore_case=False)(state, target)
    )
    if native.value not in ("C", "I"):
        raise ArtifactIntegrityError("unexpected Inspect exact score value")
    continuum: Literal[0, 1] = 1 if score.scalar == 1 else 0
    inspect: Literal[0, 1] = 1 if native.value == "C" else 0
    if continuum != inspect:
        raise ArtifactIntegrityError("Inspect and Continuum disagree on the frozen outcome")
    return FrozenInspectParity(
        outcome=outcome_ref,
        terminal=terminal.artifact,
        submitted=component.artifact,
        expected_digest=expected_digest,
        continuum_score=continuum,
        inspect_score=inspect,
    )
