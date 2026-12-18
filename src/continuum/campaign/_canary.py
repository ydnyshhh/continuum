"""Records and independent checks for deferred offline canary cut bindings."""

from base64 import b32encode
from dataclasses import dataclass
from typing import TYPE_CHECKING, Annotated, Literal, Self

from pydantic import Field, StringConstraints, model_validator

from ..core.errors import ArtifactIntegrityError, ConfigError
from ..execution import BranchSpec, Intervention, LocalStore, Outcome
from ..execution.records import AttemptId, CheckpointManifest, Turn
from ..v2 import ActionEnvelope, BlobRef, Payload, Scored, decode_record, record_identity
from ..v2.records import Digest, Name, V2Record

if TYPE_CHECKING:
    from ..research.live_plan import Slot
    from .records import (
        AttemptResult,
        CampaignEvent,
        CampaignJob,
        CampaignPolicy,
        ProviderAdmission,
    )

type CanaryModel = Literal["z-ai/glm-5.4", "deepseek/deepseek-v4.1-flash-1017"]
type CanaryArm = Literal["original", "alternative-a"]

MODEL_IDS = frozenset(("z-ai/glm-5.4", "deepseek/deepseek-v4.1-flash-1017"))
SCHEMA = """
CREATE TABLE canary_bindings (
    source TEXT PRIMARY KEY NOT NULL,
    event INTEGER NOT NULL REFERENCES events(sequence),
    body BLOB NOT NULL
) STRICT;
"""


class CanaryAuthority(V2Record):
    """Pin the reviewed plan and its roster while restricting this path to offline work."""

    record_kind: Literal["campaign-offline-canary-authority"] = "campaign-offline-canary-authority"
    plan: BlobRef
    slots: BlobRef


class CanarySlot(V2Record):
    """An immutable scheduler slot whose source binding is known before any claim."""

    record_kind: Literal["campaign-offline-canary-slot"] = "campaign-offline-canary-slot"
    sample: Digest
    source: Digest
    root: Digest
    model: CanaryModel
    arm: CanaryArm | None
    request_admissions: Annotated[tuple[Digest, ...], Field(min_length=3, max_length=6)]
    source_plan: BlobRef


class CanaryBinding(V2Record):
    """The accepted source result and exact cut and treatments chosen for its siblings."""

    record_kind: Literal["campaign-offline-canary-binding"] = "campaign-offline-canary-binding"
    source: Digest
    source_attempt: AttemptId
    outcome: BlobRef
    cut: BlobRef | None
    checkpoint_event: Digest | None
    original: BlobRef | None
    alternative: BlobRef | None

    @model_validator(mode="after")
    def match_cut(self) -> Self:
        if (self.cut is None) != (self.checkpoint_event is None) or (self.cut is None) != (
            self.original is None
        ):
            raise ValueError("canary binding needs both the recorded cut and original arm")
        if self.cut is None and self.alternative is not None:
            raise ValueError("a canary alternative requires a cut")
        return self

    def branch(self, arm: CanaryArm) -> BlobRef | None:
        return self.original if arm == "original" else self.alternative


class CanaryRequestBinding(V2Record):
    """Read-only audit projection from the campaign admission to the frozen request slot."""

    record_kind: Literal["campaign-offline-canary-request-binding"] = (
        "campaign-offline-canary-request-binding"
    )
    campaign_id: Digest
    sample: Digest
    model: CanaryModel
    attempt_id: AttemptId
    client_request_id: Annotated[str, StringConstraints(min_length=1, max_length=200)]
    event_sequence: Annotated[int, Field(ge=1)]
    frozen_request_admission: Digest


class CanaryMissingSource(V2Record):
    """Audited terminal source that made a planned continuation unavailable."""

    record_kind: Literal["campaign-offline-canary-missing-source"] = (
        "campaign-offline-canary-missing-source"
    )
    campaign_id: Digest
    sample: Digest
    source: Digest
    source_attempt: AttemptId
    source_status: Literal["invalid", "failed", "evaluator_failed", "cancelled"]
    source_reason: Name
    source_result: Digest
    event_sequence: Annotated[int, Field(ge=1)]


@dataclass(frozen=True, slots=True)
class CanaryAudit:
    requests: tuple[CanaryRequestBinding, ...] = ()
    missing_sources: tuple[CanaryMissingSource, ...] = ()


def slot_name(sample: str) -> str:
    raw = bytes.fromhex(sample.removeprefix("sha256:"))
    return "c_" + b32encode(raw).decode("ascii").lower().rstrip("=")


def read_slots(store: LocalStore, authority: CanaryAuthority) -> tuple["Slot", ...]:
    from ..core.canonical import decode
    from ..research.live_plan import INPUT_LIMIT, SLOT_LIMIT, CanaryPlan, Slot

    if authority.plan.size > INPUT_LIMIT or authority.slots.size > SLOT_LIMIT:
        raise ArtifactIntegrityError("canary review exceeds the planning reader's size bounds")
    plan = decode(CanaryPlan, store.get_blob(authority.plan))
    if authority.slots.digest != plan.slots_sha256:
        raise ArtifactIntegrityError("reviewed canary differs from its declared request roster")
    rows = tuple(decode(Slot, raw) for raw in store.get_blob(authority.slots).splitlines())
    if (
        len(rows) != 12
        or len({row.sample for row in rows}) != 12
        or len({request for row in rows for request in row.request_admissions}) != 48
        or any(
            row.stage != "canary"
            or row.model not in MODEL_IDS
            or row.source_model != row.model
            or row.arm not in (None, "original", "alternative-a")
            or row.repeat != 0
            or (row.phase, row.cut, len(row.request_admissions))
            != (("source", None, 6) if row.arm is None else ("restore-control", 0, 3))
            for row in rows
        )
    ):
        raise ArtifactIntegrityError(
            "reviewed canary roster is incompatible with its offline scope"
        )
    return rows


def check_roster(
    store: LocalStore, policy: "CampaignPolicy", jobs: tuple["CampaignJob", ...]
) -> dict[str, CanarySlot]:
    from .runtime import PRIME_RUNTIME_IMPLEMENTATION, PRIME_SOURCE_IMPLEMENTATION, PrimeSourcePlan

    authority, money = policy.canary, policy.money
    if authority is None or money is None:
        raise ConfigError("canary bindings require one scoped monetary campaign")
    if (
        authority.plan.digest != money.plan_digest
        or money.stage != "canary"
        or money.cap_microusd > 5_000_000
        or money.max_requests > 48
        or money.expires_utc_ns - money.not_before_utc_ns > 1800 * 10**9
        or policy.max_attempts != 1
        or frozenset(limit.model for limit in money.models) != MODEL_IDS
        or any(
            limit.max_requests > 24
            or limit.max_input_tokens > 6000
            or limit.max_output_tokens > 2000
            or limit.max_in_flight != 1
            for limit in money.models
        )
    ):
        raise ConfigError("canary campaign policy exceeds the reviewed stage scope")
    expected = {slot_name(row.sample): row for row in read_slots(store, authority)}
    actual = {job.slot: store.get(CanarySlot, job.plan) for job in jobs}
    if expected.keys() != actual.keys() or len(actual) != len(jobs):
        raise ConfigError("canary campaign requires precisely the reviewed roster")
    sources = {slot.source: slot for slot in actual.values() if slot.arm is None}
    if len(sources) != 4:
        raise ArtifactIntegrityError("canary source identities collide")
    experiment_ids = {
        store.get(PrimeSourcePlan, slot.source_plan).experiment_id for slot in sources.values()
    }
    if len(experiment_ids) != 4:
        raise ArtifactIntegrityError("canary source experiments must be distinct")
    for job in jobs:
        slot, row = actual[job.slot], expected[job.slot]
        source = sources.get(slot.source)
        calls, actions, implementation = (
            (6, 6, PRIME_SOURCE_IMPLEMENTATION)
            if slot.arm is None
            else (3, 4, PRIME_RUNTIME_IMPLEMENTATION)
        )
        if (
            (slot.sample, slot.source, slot.root, slot.model, slot.arm, slot.request_admissions)
            != (row.sample, row.source, row.root, row.model, row.arm, row.request_admissions)
            or source is None
            or (source.source_plan, source.root, source.model)
            != (slot.source_plan, slot.root, slot.model)
            or job.implementation != implementation
            or (
                job.allowance.actions,
                job.allowance.model_requests,
                job.allowance.input_tokens,
                job.allowance.output_tokens,
                job.allowance.active_ms,
                job.allowance.environment_ms,
            )
            != (actions, calls, calls * 6000, calls * 2000, 0, 0)
            or store.get(PrimeSourcePlan, slot.source_plan).actions != 6
        ):
            raise ArtifactIntegrityError("canary job differs from its authorized slot")
    return actual


def source_cut(
    store: LocalStore,
    slot: CanarySlot,
    source_attempt: str,
    outcome_ref: BlobRef,
    cut: BlobRef | None,
) -> tuple[CheckpointManifest, str] | None:
    from .runtime import PrimeSourcePlan

    source = store.get(PrimeSourcePlan, slot.source_plan)
    outcome = store.get(Outcome, outcome_ref)
    if (
        outcome.lineage.experiment_id != source.experiment_id
        or outcome.lineage.attempt_id != source_attempt
        or outcome.lineage.branch_id is not None
        or outcome.parent_cut is not None
        or outcome.evaluation.evaluator.identity != source.evaluator
        or not isinstance(outcome.evaluation.result, Scored)
    ):
        raise ArtifactIntegrityError("source binding needs its accepted exact runtime outcome")
    events = store.events(source.experiment_id)
    marker = next(
        (
            event
            for event in events
            if event.kind == "outcome"
            and event.lineage == outcome.lineage
            and event.subject == outcome_ref
        ),
        None,
    )
    if marker is None:
        raise ArtifactIntegrityError("source outcome has no matching runtime publication")
    checkpoint = next(
        (
            event
            for event in events
            if event.kind == "checkpoint"
            and event.lineage == outcome.lineage
            and event.sequence < marker.sequence
        ),
        None,
    )
    if cut is None:
        if checkpoint is not None:
            raise ArtifactIntegrityError("missing cut conflicts with the recorded source cut")
        return None
    if checkpoint is None or checkpoint.subject != cut:
        raise ArtifactIntegrityError(
            "binding requires the first published cut of the accepted source"
        )
    manifest = store.get(CheckpointManifest, cut)
    if (
        manifest.lineage != outcome.lineage
        or manifest.parent_cut is not None
        or manifest.policy.identity != source.policy
        or manifest.evaluator.identity != source.evaluator
        or manifest.remaining_actions > source.actions
    ):
        raise ArtifactIntegrityError("canary cut does not match the accepted source scope")
    head = outcome.history_head
    for _ in range(source.actions):
        if head is None:
            break
        turn = store.get(Turn, head)
        if turn.lineage != outcome.lineage:
            raise ArtifactIntegrityError("source history crosses the accepted attempt")
        if turn.previous == manifest.history_head and turn.action == manifest.proposal:
            return manifest, record_identity(checkpoint)
        head = turn.previous
    raise ArtifactIntegrityError("selected cut has no recorded original action in the source")


def construct_branch(
    store: LocalStore, cut: BlobRef, manifest: CheckpointManifest, replacement: Payload | None
) -> BranchSpec:
    proposal = store.get(ActionEnvelope, manifest.proposal)
    if replacement is not None and replacement == proposal.payload:
        raise ConfigError("canary alternative must differ from the recorded action")
    return BranchSpec(
        experiment_id=manifest.lineage.experiment_id,
        parent_cut=cut,
        policy=manifest.policy.identity,
        evaluator=manifest.evaluator.identity,
        intervention=(
            Intervention(kind="original")
            if replacement is None
            else Intervention(kind="alternative", payload=replacement)
        ),
        action_limit=4,
    )


def verify_binding(store: LocalStore, slot: CanarySlot, binding: CanaryBinding) -> None:
    if slot.arm is not None or slot.source != binding.source:
        raise ArtifactIntegrityError("canary binding crosses its source")
    proof = source_cut(store, slot, binding.source_attempt, binding.outcome, binding.cut)
    if proof is None:
        return
    manifest, event = proof
    if binding.checkpoint_event != event or binding.original is None or binding.cut is None:
        raise ArtifactIntegrityError("canary binding differs from its recorded checkpoint")
    original = construct_branch(store, binding.cut, manifest, None)
    if store.get(BranchSpec, binding.original) != original:
        raise ArtifactIntegrityError("canary original branch differs from the recorded action")
    if binding.alternative is not None:
        alternative = store.get(BranchSpec, binding.alternative)
        replacement = alternative.intervention.payload
        if (
            replacement is None
            or construct_branch(store, binding.cut, manifest, replacement) != alternative
        ):
            raise ArtifactIntegrityError("canary alternative differs from its approved cut")


def from_row(row: "Slot", source_plan: BlobRef) -> CanarySlot:
    return CanarySlot.model_validate(
        {
            "sample": row.sample,
            "source": row.source,
            "root": row.root,
            "model": row.model,
            "arm": row.arm,
            "request_admissions": row.request_admissions,
            "source_plan": source_plan,
        }
    )


def verify_result(
    store: LocalStore,
    slot: CanarySlot,
    attempt: str,
    result: "AttemptResult",
    binding: CanaryBinding | None,
) -> None:
    from .runtime import PrimeSourcePlan

    if result.status != "succeeded":
        return
    if result.artifact is None:
        raise ArtifactIntegrityError("a successful canary slot needs a runtime result")
    branch = None if slot.arm is None or binding is None else binding.branch(slot.arm)
    if slot.arm is not None and branch is None:
        raise ArtifactIntegrityError("a missing canary branch cannot succeed")
    source = store.get(PrimeSourcePlan, slot.source_plan)
    outcome = store.get(Outcome, result.artifact)
    if (
        outcome.lineage.attempt_id != attempt
        or outcome.lineage.experiment_id != source.experiment_id
        or outcome.lineage.branch_id != (branch.digest if branch is not None else None)
        or outcome.parent_cut != (binding.cut if binding is not None else None)
        or outcome.evaluation.evaluator.identity != source.evaluator
        or not isinstance(outcome.evaluation.result, Scored)
    ):
        raise ArtifactIntegrityError("canary result differs from its authorized execution plan")
    event = store.find_event(source.experiment_id, "outcome", result.artifact, attempt_id=attempt)
    if event is None or event.lineage != outcome.lineage:
        raise ArtifactIntegrityError("canary result has no exact runtime publication")


def audit(
    store: LocalStore,
    slots: dict[str, CanarySlot],
    encoded_bindings: list[tuple[str, int, bytes]],
    events: list["CampaignEvent"],
    results: dict[str, "AttemptResult"],
    admissions: dict[tuple[str, str], "ProviderAdmission"],
) -> CanaryAudit:
    by_sequence = {
        sequence: decode_record(CanaryBinding, raw) for _, sequence, raw in encoded_bindings
    }
    if any(by_sequence[sequence].source != source for source, sequence, _ in encoded_bindings):
        raise ArtifactIntegrityError("canary binding table index disagrees with its receipt")
    source_results: dict[str, tuple[str, BlobRef]] = {}
    failed_sources: dict[str, tuple[str, AttemptResult]] = {}
    bound: dict[str, CanaryBinding] = {}
    requests_per_attempt: dict[str, int] = {}
    request_bindings: list[CanaryRequestBinding] = []
    missing_sources: list[CanaryMissingSource] = []
    observed: set[int] = set()
    for event in events:
        if event.slot is None:
            continue
        slot = slots[event.slot]
        attempt = event.attempt_id
        binding = bound.get(slot.source)
        if event.kind == "canary_source_bound":
            recorded = by_sequence.get(event.sequence)
            if (
                recorded is None
                or binding is not None
                or slot.arm is not None
                or source_results.get(slot.source) != (recorded.source_attempt, recorded.outcome)
                or event.subject != record_identity(recorded)
            ):
                raise ArtifactIntegrityError(
                    "canary binding is missing or precedes source acceptance"
                )
            verify_binding(store, slot, recorded)
            observed.add(event.sequence)
            bound[slot.source] = recorded
        elif event.kind == "canary_missing_source":
            failure = failed_sources.get(slot.source)
            if slot.arm is None or binding is not None or failure is None:
                raise ArtifactIntegrityError("canary missing-source disposition lacks its failure")
            source_attempt, result = failure
            result_digest = record_identity(result)
            if (
                result.status == "succeeded"
                or result.reason is None
                or event.subject != result_digest
            ):
                raise ArtifactIntegrityError("canary missing-source disposition lacks its failure")
            missing_sources.append(
                CanaryMissingSource(
                    campaign_id=event.campaign_id,
                    sample=slot.sample,
                    source=slot.source,
                    source_attempt=source_attempt,
                    source_status=result.status,
                    source_reason=result.reason,
                    source_result=result_digest,
                    event_sequence=event.sequence,
                )
            )
        elif (
            slot.arm is None
            and attempt is not None
            and event.kind in ("failed", "invalid", "evaluator_failed", "cancelled")
        ):
            failed_sources[slot.source] = (attempt, results[attempt])
        elif event.kind == "leased" and slot.arm is not None and binding is None:
            raise ArtifactIntegrityError("canary branch was leased before source binding")
        elif event.kind == "provider_admitted" and attempt is not None and event.provider_request:
            row = admissions[attempt, event.provider_request]
            count = requests_per_attempt.get(attempt, 0)
            if (
                row.model != slot.model
                or count >= len(slot.request_admissions)
                or (slot.arm is not None and (binding is None or binding.branch(slot.arm) is None))
            ):
                raise ArtifactIntegrityError(
                    "provider request does not bind its frozen canary slot"
                )
            requests_per_attempt[attempt] = count + 1
            request_bindings.append(
                CanaryRequestBinding(
                    campaign_id=event.campaign_id,
                    sample=slot.sample,
                    model=slot.model,
                    attempt_id=attempt,
                    client_request_id=event.provider_request,
                    event_sequence=event.sequence,
                    frozen_request_admission=slot.request_admissions[count],
                )
            )
        elif event.kind == "succeeded" and attempt is not None:
            result = results[attempt]
            verify_result(store, slot, attempt, result, binding if slot.arm is not None else None)
            if slot.arm is None and result.artifact is not None:
                source_results[slot.source] = (attempt, result.artifact)
    if observed != by_sequence.keys() or len(by_sequence) != len(encoded_bindings):
        raise ArtifactIntegrityError("canary campaign binding indices are incomplete")
    if len({binding.frozen_request_admission for binding in request_bindings}) != len(
        request_bindings
    ):
        raise ArtifactIntegrityError("canary request admission was reused")
    return CanaryAudit(tuple(request_bindings), tuple(missing_sources))
