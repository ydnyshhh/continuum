"""Replay a frozen offline judge prefix and continue only unadmitted decisions."""

from collections.abc import Callable, Mapping
from pathlib import Path
from random import Random
from shutil import copytree
from typing import Annotated, Literal

from pydantic import Field, StringConstraints, ValidationError, model_validator

from continuum.artifacts import is_linklike, read_bounded_file, staged_output, write_immutable_bytes
from continuum.campaign.offline_reconciliation import (
    OfflineAdmissionCopy,
    RetainedAdmission,
    VerifiedDisposition,
)
from continuum.core.canonical import digest, encode, json_bytes
from continuum.core.errors import ArtifactIntegrityError, ConfigError
from continuum.core.models import Digest, Name, Record
from continuum.execution import (
    BranchSpec,
    CheckpointManifest,
    Intervention,
    LocalStore,
    Outcome,
    RuntimeEvent,
)
from continuum.execution.audit import audit
from continuum.execution.records import AttemptId, ExperimentId
from continuum.v2 import BlobRef, Scored, record_identity

from .retained_replay import RetainedDecision, RetainedDecisionReplay

_MAX_BALLOT_BYTES = 16_384
MINIMUM_GAIN = 50
PASS_SCHEDULE = (
    "direct",
    "skeptic",
    "adjudicate",
    "challenger_a",
    "challenger_b",
    "adjudicate",
    "adjudicate",
)
type Phase = Literal["discovery", "reference"]
type Disposition = Literal["valid", "invalid", "missing", "dependency-missing", "discovery-missing"]
type VerifyProof = Callable[[RetainedAdmission, bytes], VerifiedDisposition]
Actor = Annotated[Name, StringConstraints(max_length=16)]
Label = Annotated[Name, StringConstraints(max_length=24)]
Score = Annotated[int, Field(ge=0, le=1000)]


def pass_inputs(number: int) -> tuple[tuple[int, ...], bool]:
    """Return required earlier panels and whether the ballot sees discovery."""
    if not 1 <= number <= len(PASS_SCHEDULE):
        raise ValueError("judge pass is outside the frozen schedule")
    if number in (3, 7):
        return (1, 2), number == 7
    if number == 6:
        return (1, 2, 4, 5), False
    return (), False


class JudgeSlot(Record):
    actor: Actor
    number: Annotated[int, Field(ge=1, le=7)]
    judge: Actor

    @property
    def key(self) -> str:
        return f"{self.actor}-pass-{self.number}-{self.judge}"


class Option(Record):
    label: Label
    intervention: Intervention


class Source(Record):
    actor: Actor
    experiment: ExperimentId
    attempt: AttemptId
    outcome: BlobRef
    cut: BlobRef
    options: Annotated[tuple[Option, ...], Field(min_length=1, max_length=6)]

    @model_validator(mode="after")
    def check_options(self) -> "Source":
        labels = {option.label for option in self.options}
        if (
            len(labels) != len(self.options)
            or labels & {"keep", "original"}
            or any(option.intervention.kind != "alternative" for option in self.options)
        ):
            raise ValueError("options must uniquely identify alternatives to the implicit original")
        return self


class JudgePlan(Record):
    seed: Name
    sources: tuple[Source, Source]
    horizon: Annotated[int, Field(ge=1, le=32)]

    @model_validator(mode="after")
    def check_sources(self) -> "JudgePlan":
        left, right = self.sources
        if left.actor == right.actor or left.experiment == right.experiment:
            raise ValueError("each actor must have a separate retained source trajectory")
        keys = [slot.key for slot in (*self.slots(), *self.slots(replay=True))]
        if len(keys) != len(set(keys)):
            raise ValueError("frozen judge slot keys must be unambiguous")
        return self

    def slots(self, *, replay: bool = False) -> tuple[JudgeSlot, ...]:
        return tuple(
            JudgeSlot(actor=source.actor, number=number, judge=judge)
            for source, peer in (self.sources[::-1], self.sources)
            for number in ((7,) if replay else range(1, 7))
            for judge in (source.actor, peer.actor)
        )


class Estimate(Record):
    candidate: Label
    base: Score
    alternative: Score
    evidence: Annotated[tuple[Name, ...], Field(min_length=1, max_length=8)]


class Vote(Record):
    pick: Label
    values: Annotated[tuple[Estimate, ...], Field(min_length=1, max_length=6)]


class PublicDiscovery(Record):
    arm: Name
    actions: Annotated[int, Field(ge=1, le=32)]
    evidence: Name


class JudgePacket(Record):
    options: tuple[Name, ...]
    priority: tuple[Name, ...]
    prior: tuple[Vote, ...]
    minimum_gain: Literal[50] = MINIMUM_GAIN
    discovery: tuple[PublicDiscovery, ...] | None = None

    @property
    def evidence_ids(self) -> frozenset[str]:
        return frozenset(("source-trace", *(row.evidence for row in self.discovery or ())))


class ArchivedBallot(Record):
    slot: JudgeSlot
    wire_digest: Digest
    response: Annotated[str, Field(max_length=_MAX_BALLOT_BYTES)] | None


class RetainedPrefix(Record):
    plan: JudgePlan
    prior: Annotated[tuple[ArchivedBallot, ...], Field(max_length=23)]
    held: RetainedAdmission


class Ballot(Record):
    slot: JudgeSlot
    disposition: Disposition
    origin: Literal["archive", "reconciliation", "injected", "unrequested"]
    wire_digest: Digest | None = None
    vote: Vote | None = None
    requires: tuple[Name, ...] = ()


class PhaseOutcome(Record):
    actor: Name
    arm: Name
    reference: BlobRef


class JudgeResumeReport(Record):
    mode: Literal["synthetic-offline"] = "synthetic-offline"
    paid_dispatch_authorized: Literal[False] = False
    prefix_digest: Digest
    reconciliation_digest: Digest
    reconciliation_status: Literal["final-charge", "terminal-no-charge"]
    reconciled_microusd: Annotated[int, Field(ge=0)]
    trace_seal: Digest
    reference_seal: Digest
    ballots: tuple[Ballot, ...]
    discovery: tuple[PhaseOutcome, ...]
    reference: tuple[PhaseOutcome, ...]
    injected_slots: tuple[Name, ...]


type RunPhase = Callable[[Path, Phase, JudgePlan], tuple[PhaseOutcome, ...]]
type Journals = dict[str, tuple[RuntimeEvent, ...]]


def judge_packet(
    plan: JudgePlan,
    source: Source,
    slot: JudgeSlot,
    prior: Mapping[str, Ballot],
    discovery: tuple[PublicDiscovery, ...] | None = None,
) -> tuple[JudgePacket | None, tuple[str, ...]]:
    """Build the frozen, anonymous packet or identify all unavailable input ballots."""
    passes, include_discovery = pass_inputs(slot.number)
    names = tuple(item.actor for item in plan.sources)
    if source.actor != slot.actor or slot.judge not in names:
        raise ConfigError("judge slot is outside its frozen source")
    required = tuple(
        JudgeSlot(actor=source.actor, number=number, judge=name).key
        for number in passes
        for name in names
    )
    missing = tuple(key for key in required if key not in prior or prior[key].vote is None)
    if missing or (include_discovery and discovery is None):
        return None, missing
    if not include_discovery and discovery is not None:
        raise ConfigError("trace ballots cannot inspect discovery")
    choices = sorted(option.label for option in source.options)
    priority = tuple(choices)
    display_pass = 1 if slot.number == 2 else 3 if slot.number == 7 else slot.number
    rng = Random(digest(json_bytes([plan.seed, source.actor, display_pass])))
    rng.shuffle(choices)
    if (slot.judge == names[1]) != (slot.number == 2):
        choices.reverse()
    inputs = [prior[key].vote for key in required]
    votes = [vote for vote in inputs if vote is not None]
    rng.shuffle(votes)
    return JudgePacket(
        options=tuple(choices), priority=priority, prior=tuple(votes), discovery=discovery
    ), ()


def judge_wire(slot: JudgeSlot, packet: JudgePacket) -> bytes:
    """Bind the fixture wire to exactly one operation and its canonical packet."""
    return json_bytes(
        {
            "slot": slot.model_dump(mode="json"),
            "packet": packet.model_dump(mode="json", exclude_none=True),
        }
    )


def classify_ballot(
    slot: JudgeSlot,
    packet: JudgePacket,
    response: bytes | None,
    *,
    origin: Literal["archive", "reconciliation", "injected"],
) -> Ballot:
    wire_digest = digest(judge_wire(slot, packet))
    if response is None:
        return Ballot(slot=slot, disposition="missing", origin=origin, wire_digest=wire_digest)
    vote = None
    if len(response) <= _MAX_BALLOT_BYTES:
        try:
            parsed = Vote.model_validate_json(response)
        except ValidationError:
            pass
        else:
            if encode(parsed) == response and _valid_vote(packet, parsed):
                vote = parsed
    return Ballot(
        slot=slot,
        disposition="invalid" if vote is None else "valid",
        origin=origin,
        wire_digest=wire_digest,
        vote=vote,
    )


def _valid_vote(packet: JudgePacket, vote: Vote) -> bool:
    values = {value.candidate: value for value in vote.values}
    if (
        len(values) != len(vote.values)
        or values.keys() != set(packet.options)
        or len({value.base for value in vote.values}) != 1
        or any(
            set(value.evidence) - packet.evidence_ids
            or len(set(value.evidence)) != len(value.evidence)
            for value in vote.values
        )
    ):
        return False
    gains = {name: value.alternative - value.base for name, value in values.items()}
    best = max(packet.priority, key=gains.__getitem__)
    return vote.pick == (best if gains[best] >= packet.minimum_gain else "keep")


class FixtureJudgeTransport:
    """An in-memory response roster with no provider client or network capability."""

    def __init__(self, replies: Mapping[str, bytes | None]) -> None:
        self._replies = dict(replies)
        self._packets: dict[str, JudgePacket] = {}

    @property
    def requests(self) -> tuple[str, ...]:
        return tuple(self._packets)

    def packet(self, slot: str) -> JudgePacket:
        return self._packets[slot]

    def reply(self, slot: JudgeSlot, packet: JudgePacket) -> bytes | None:
        key = slot.key
        if key not in self._replies or key in self._packets:
            raise ConfigError("injected judge slot is unavailable or already consumed")
        self._packets[key] = packet
        return self._replies[key]


def _read_prefix(path: Path, expected: str) -> RetainedPrefix:
    wire = read_bounded_file(path)
    if digest(wire) != expected:
        raise ArtifactIntegrityError("retained judge prefix differs from its expected digest")
    prefix = RetainedPrefix.model_validate_json(wire)
    if encode(prefix) != wire:
        raise ArtifactIntegrityError("retained judge prefix is not canonical")
    return prefix


def _validate_sources(store: LocalStore, plan: JudgePlan) -> Journals:
    journals: Journals = {}
    for source in plan.sources:
        events = audit(store, source.experiment)
        outcome = store.get(Outcome, source.outcome)
        cut = store.get(CheckpointManifest, source.cut)
        lineage = outcome.lineage
        published = {(event.kind, event.subject) for event in events if event.lineage == lineage}
        if (
            lineage.experiment_id != source.experiment
            or lineage.attempt_id != source.attempt
            or lineage != cut.lineage
            or outcome.parent_cut is not None
            or not isinstance(outcome.evaluation.result, Scored)
            or cut.remaining_actions < plan.horizon
            or any(event.lineage != lineage for event in events)
            or not {("outcome", source.outcome), ("checkpoint", source.cut), ("closed", None)}
            <= published
        ):
            raise ArtifactIntegrityError(
                "retained judge source lacks its committed outcome and cut"
            )
        journals[source.actor] = events
    return journals


def _phase_readback(
    store: LocalStore,
    plan: JudgePlan,
    phase: Phase,
    rows: tuple[PhaseOutcome, ...],
    before: Journals,
) -> tuple[Journals, dict[str, tuple[PublicDiscovery, ...]]]:
    expected = {
        (source.actor, arm): (source, intervention)
        for source in plan.sources
        for arm, intervention in (
            ("original", Intervention(kind="original", visibility="audit_only")),
            *((option.label, option.intervention) for option in source.options),
        )
    }
    if len(rows) != len(expected) or {(row.actor, row.arm) for row in rows} != set(expected):
        raise ArtifactIntegrityError("offline judge phase differs from its prespecified arm roster")
    journals = {source.actor: audit(store, source.experiment) for source in plan.sources}
    if any(events[: len(before[actor])] != before[actor] for actor, events in journals.items()):
        raise ArtifactIntegrityError("offline judge phase changed its committed journal prefix")
    appended = {actor: events[len(before[actor]) :] for actor, events in journals.items()}
    used: set[str] = set()
    projections: dict[str, list[PublicDiscovery]] = {source.actor: [] for source in plan.sources}
    for row in rows:
        source, intervention = expected[row.actor, row.arm]
        cut = store.get(CheckpointManifest, source.cut)
        outcome = store.get(Outcome, row.reference)
        lineage_key = outcome.lineage.model_dump_json()
        spec = BranchSpec(
            experiment_id=source.experiment,
            parent_cut=source.cut,
            intervention=intervention,
            policy=cut.policy.identity,
            evaluator=cut.evaluator.identity,
            replicate=0 if phase == "discovery" else 1000,
            action_limit=plan.horizon,
        )
        published = {
            (event.kind, event.subject)
            for event in appended[row.actor]
            if event.lineage == outcome.lineage
        }
        if (
            outcome.lineage.experiment_id != source.experiment
            or outcome.lineage.branch_id != record_identity(spec)
            or outcome.parent_cut != source.cut
            or lineage_key in used
            or ("outcome", row.reference) not in published
            or ("closed", None) not in published
        ):
            raise ArtifactIntegrityError("offline judge phase outcome is not its committed branch")
        used.add(lineage_key)
        if phase == "discovery" and isinstance(outcome.evaluation.result, Scored):
            projections[row.actor].append(
                PublicDiscovery(
                    arm=row.arm,
                    actions=plan.horizon - outcome.remaining_actions,
                    evidence=f"discovery-{row.arm}",
                )
            )
    if {
        event.lineage.model_dump_json() for events in appended.values() for event in events
    } != used:
        raise ArtifactIntegrityError("offline judge phase added an unplanned branch lineage")
    return journals, {
        actor: tuple(sorted(values, key=lambda row: row.arm))
        for actor, values in projections.items()
        if len(values) == sum(slot_actor == actor for slot_actor, _ in expected)
    }


def _blocked(slot: JudgeSlot, requires: tuple[str, ...]) -> Ballot:
    return Ballot(
        slot=slot,
        disposition="dependency-missing" if requires else "discovery-missing",
        origin="unrequested",
        requires=requires,
    )


def _replay_prefix(
    prefix: RetainedPrefix,
    replay: RetainedDecisionReplay,
) -> dict[str, Ballot]:
    plan = prefix.plan
    sources = {source.actor: source for source in plan.sources}
    ballots: dict[str, Ballot] = {}
    archived = iter(prefix.prior)
    for slot in plan.slots():
        packet, requires = judge_packet(plan, sources[slot.actor], slot, ballots)
        if packet is None:
            ballots[slot.key] = _blocked(slot, requires)
            continue
        earlier = next(archived, None)
        if earlier is not None and earlier.slot != slot:
            raise ArtifactIntegrityError("archived judge slot differs from the frozen schedule")
        retained = replay.consume(slot=slot.key, wire=judge_wire(slot, packet))
        if retained is None:
            raise ArtifactIntegrityError(
                "retained prefix does not contain an eligible held trace ballot"
            )
        ballots[slot.key] = classify_ballot(slot, packet, retained.response, origin=retained.origin)
        if retained.origin == "reconciliation":
            if prefix.held.model != slot.judge:
                raise ArtifactIntegrityError("held judge admission is outside the retained prefix")
            replay.require_complete()
            return ballots
    raise ArtifactIntegrityError("retained prefix does not contain an eligible held trace ballot")


def _successor(
    replay: RetainedDecisionReplay,
    transport: FixtureJudgeTransport,
    slot: JudgeSlot,
    packet: JudgePacket | None,
    requires: tuple[str, ...],
) -> Ballot:
    if packet is None:
        return _blocked(slot, requires)
    wire_digest = digest(judge_wire(slot, packet))
    replay.admit_successor(slot=slot.key, client_request_id=f"req_{wire_digest[7:39]}")
    return classify_ballot(slot, packet, transport.reply(slot, packet), origin="injected")


def _seal(path: Path, value: object) -> str:
    wire = json_bytes(value)
    write_immutable_bytes(path, wire)
    return digest(wire)


def _check_seal(path: Path, expected: str) -> None:
    if digest(read_bounded_file(path)) != expected:
        raise ArtifactIntegrityError("offline judge phase changed its frozen seal")


def resume_judge_panel(
    retained: Path,
    output: Path,
    *,
    expected_prefix: str,
    admission_copy: OfflineAdmissionCopy,
    verify: VerifyProof,
    transport: FixtureJudgeTransport,
    run_phase: RunPhase,
) -> JudgeResumeReport:
    """Resume one settled pre-trace-seal interruption as an offline fixture only."""
    retained = retained.resolve(strict=True)
    output = output.resolve()
    if (
        output.is_relative_to(retained)
        or output.is_relative_to(admission_copy.scratch.resolve())
        or type(transport) is not FixtureJudgeTransport
        or transport.requests
    ):
        raise ConfigError("judge resume requires fresh disjoint output and a fixture transport")
    prefix = _read_prefix(retained / "prefix.json", expected_prefix)
    if prefix.held != admission_copy.admission:
        raise ArtifactIntegrityError("copied admission differs from the pinned judge prefix")
    replay = RetainedDecisionReplay(
        admission_copy,
        verify=verify,
        prior=tuple(
            RetainedDecision(
                row.slot.key,
                row.wire_digest,
                None if row.response is None else row.response.encode(),
            )
            for row in prefix.prior
        ),
    )
    reconciled = replay.reconciliation
    source_root = retained / "runtime"
    source_journals = _validate_sources(LocalStore(source_root, read_only=True), prefix.plan)
    if any(is_linklike(path.lstat()) for path in (source_root, *source_root.rglob("*"))):
        raise ArtifactIntegrityError("retained judge runtime contains a linked path")
    ballots = _replay_prefix(prefix, replay)
    plan = prefix.plan
    sources = {source.actor: source for source in plan.sources}
    with staged_output(output) as stage:
        copytree(source_root, stage / "runtime")
        copied = LocalStore(stage / "runtime", read_only=True)
        if _validate_sources(copied, plan) != source_journals:
            raise ArtifactIntegrityError("copied judge runtime differs from the retained sources")
        for slot in plan.slots():
            if slot.key not in ballots:
                packet, requires = judge_packet(plan, sources[slot.actor], slot, ballots)
                ballots[slot.key] = _successor(replay, transport, slot, packet, requires)
        trace = _seal(
            stage / "trace-seal.json",
            {
                "prefix": expected_prefix,
                "ballots": [ballot.model_dump(mode="json") for ballot in ballots.values()],
            },
        )
        discovery = run_phase(stage, "discovery", plan)
        _check_seal(stage / "trace-seal.json", trace)
        discovery_journals, public = _phase_readback(
            copied, plan, "discovery", discovery, source_journals
        )
        for slot in plan.slots(replay=True):
            packet, requires = judge_packet(
                plan, sources[slot.actor], slot, ballots, public.get(slot.actor)
            )
            ballots[slot.key] = _successor(replay, transport, slot, packet, requires)
        reference_seal = _seal(
            stage / "reference-seal.json",
            {
                "trace": trace,
                "discovery": [row.model_dump(mode="json") for row in discovery],
                "ballots": [ballot.model_dump(mode="json") for ballot in ballots.values()],
            },
        )
        reference = run_phase(stage, "reference", plan)
        _check_seal(stage / "trace-seal.json", trace)
        _check_seal(stage / "reference-seal.json", reference_seal)
        _phase_readback(copied, plan, "reference", reference, discovery_journals)
        report = JudgeResumeReport(
            prefix_digest=expected_prefix,
            reconciliation_digest=reconciled.identity,
            reconciliation_status=reconciled.status,
            reconciled_microusd=reconciled.charged_microusd,
            trace_seal=trace,
            reference_seal=reference_seal,
            ballots=tuple(ballots.values()),
            discovery=discovery,
            reference=reference,
            injected_slots=transport.requests,
        )
        write_immutable_bytes(stage / "result.json", encode(report))
    return report
