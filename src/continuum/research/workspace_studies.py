"""Frozen offline workspace continuations across three synthetic repair families."""

from __future__ import annotations

import argparse
from collections import Counter
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from random import Random
from statistics import mean, quantiles
from tempfile import TemporaryDirectory
from typing import Literal, cast

from ..artifacts import ArtifactStore, read_bounded_file, staged_output
from ..core.canonical import decode, digest, encode, json_bytes
from ..core.models import Record, VersionedRecord
from ..execution import (
    ArtifactIntegrityError,
    BranchSpec,
    CheckpointManifest,
    ComponentSlot,
    Deadline,
    Experiment,
    FrozenState,
    Intervention,
    LocalStore,
    Outcome,
    Participant,
    ParticipantFactory,
    PolicyView,
    RuntimeEvent,
    VisibleTurn,
)
from ..execution.audit import audit as audit_journal
from ..v2 import (
    ActionEnvelope,
    BlobRef,
    CodecRegistry,
    DomainPayload,
    EvaluationResult,
    EvaluatorDescriptor,
    ImplementationRef,
    Invalid,
    InvalidReason,
    ObservationStatus,
    Payload,
    PolicyCapability,
    PolicySpec,
    ScalarDescriptor,
    SchemaRef,
    Scored,
    bytes_identity,
)

type Family = Literal["boundary-repair", "data-processing", "configuration-repair"]
type Verb = Literal["preview", "inspect", "quick-fix", "repair"]
type Arm = Literal["recorded-original", "open-policy", "prespecified-inspection", "known-good"]
type Phase = Literal["discovery", "confirmation", "reference"]

FAMILIES: tuple[Family, ...] = ("boundary-repair", "data-processing", "configuration-repair")
ARMS: tuple[Arm, ...] = (
    "recorded-original",
    "open-policy",
    "prespecified-inspection",
    "known-good",
)
_ACTIONS = 2
_TIMEOUT = 20.0
_FILE_LIMIT = 16 * 1024
_WORKSPACE = "research-workspace"
_NAMES = ("task.json", "work.json")
_PHASE_START: dict[Phase, int] = {"discovery": 0, "confirmation": 100, "reference": 200}


class Task(VersionedRecord):
    family: Family
    ordinal: int
    values: tuple[int, ...]
    root: str


class Work(VersionedRecord):
    inspected: bool = False
    writes: int = 0
    result: int | None = None


class Workspace(VersionedRecord):
    task: Task
    work: Work


class Operation(DomainPayload):
    kind: Verb


class Readback(DomainPayload):
    inspected: bool
    result: int | None


def task(family: Family, ordinal: int) -> Task:
    if not 0 <= ordinal < 100:
        raise ValueError("synthetic workspace ordinal is outside the declared range")
    n = ordinal + 3
    match family:
        case "boundary-repair":
            values = (n, n + 3, n - 1, n, n + 1, n + 3, n + 4)
        case "data-processing":
            values = (0, n, 1, n + 1, 0, n + 2, 2, n + 3)
        case "configuration-repair":
            values = (n, 0, n + 4 if ordinal % 2 else 0)
    key = digest(json_bytes(("offline-workspace-continuations-v1", family, ordinal, values)))
    return Task(family=family, ordinal=ordinal, values=values, root=key)


def expected(source: Task) -> int:
    """Independent behavior oracle over the frozen fixture data."""
    match source.family:
        case "boundary-repair":
            lower, upper, *entries = source.values
            accepted = (lower <= value < upper for value in entries)
            return sum(accepted)
        case "data-processing":
            return sum(
                source.values[j + 1]
                for j in range(0, len(source.values), 2)
                if source.values[j] not in source.values[j + 2 :: 2]
            )
        case "configuration-repair":
            fallback, site, local = source.values
            return (fallback, site, local)[2]


def _patch(source: Task, *, calibrated: bool) -> int:
    match source.family:
        case "boundary-repair":
            lower, upper, *entries = source.values
            selected = filter(
                (lambda reading: reading in range(lower, upper))
                if calibrated
                else (lambda reading: reading in range(lower, upper + 1)),
                entries,
            )
            return len(tuple(selected))
        case "data-processing":
            keys = source.values[::2]
            readings = source.values[1::2]
            if calibrated:
                return sum(dict(zip(keys, readings, strict=True)).values())
            return sum(readings)
        case "configuration-repair":
            defaults, site, local = source.values
            config = dict(zip(("defaults", "site", "local"), (defaults, site, local), strict=True))
            return (
                config["local"]
                if calibrated
                else (config["local"] or config["site"] or config["defaults"])
            )


def materialize(root: Path, snapshot: Workspace) -> None:
    root.mkdir()
    (root / _NAMES[0]).write_bytes(encode(snapshot.task))
    (root / _NAMES[1]).write_bytes(encode(snapshot.work))


def read_workspace(root: Path) -> Workspace:
    if tuple(sorted(entry.name for entry in root.iterdir())) != _NAMES:
        raise ArtifactIntegrityError("workspace differs from the declared two-file inventory")
    return Workspace(
        task=decode(Task, read_bounded_file(root / _NAMES[0], limit=_FILE_LIMIT)),
        work=decode(Work, read_bounded_file(root / _NAMES[1], limit=_FILE_LIMIT)),
    )


def transition(root: Path, kind: Verb) -> Work:
    snapshot = read_workspace(root)
    work = snapshot.work
    if kind == "inspect":
        work = Work(inspected=True, writes=work.writes, result=work.result)
    elif kind != "preview":
        work = Work(
            inspected=work.inspected,
            writes=work.writes + 1,
            result=_patch(snapshot.task, calibrated=kind == "repair"),
        )
    (root / _NAMES[1]).write_bytes(encode(work))
    return work


def schema(source: Task, name: str) -> SchemaRef:
    return SchemaRef(namespace=f"continuum.research.{source.family}", name=name, version=1)


class _WorkspaceParticipant:
    def __init__(self, temporary: TemporaryDirectory[str], snapshot: Workspace) -> None:
        self.temporary = temporary
        self.root = Path(temporary.name) / "work"
        try:
            materialize(self.root, snapshot)
        except BaseException:
            self.temporary.cleanup()
            raise
        self.paused = False

    def quiesce(self, deadline: Deadline) -> None:
        deadline.check()
        self.paused = True

    def capture(self, deadline: Deadline) -> bytes:
        deadline.check()
        if not self.paused:
            raise RuntimeError("workspace capture requires a quiescent participant")
        return encode(read_workspace(self.root))

    def resume(self) -> None:
        self.paused = False

    def close(self) -> None:
        self.temporary.cleanup()

    def apply(self, action: Verb) -> Work:
        if self.paused:
            raise RuntimeError("workspace is quiescent")
        return transition(self.root, action)


@dataclass(frozen=True, slots=True)
class _Factory:
    directory: Path
    source: Task

    @property
    def slot(self) -> ComponentSlot:
        return ComponentSlot(
            component_id=_WORKSPACE,
            schema_ref=schema(self.source, "workspace"),
            backend_fingerprint=bytes_identity(b"synthetic-two-file-workspace-v1"),
        )

    def prepare(self, data: bytes | None, deadline: Deadline) -> _WorkspaceParticipant:
        deadline.check()
        snapshot = (
            Workspace(task=self.source, work=Work()) if data is None else decode(Workspace, data)
        )
        if snapshot.task != self.source:
            raise ArtifactIntegrityError("workspace snapshot changes the registered root")
        return _WorkspaceParticipant(TemporaryDirectory(dir=self.directory), snapshot)


class WorkspaceDomain:
    def __init__(self, source: Task, directory: Path) -> None:
        self.identity = ImplementationRef(
            implementation=schema(source, "workspace-transition"),
            configuration_digest=source.root,
        )
        self.participants: tuple[ParticipantFactory, ...] = (_Factory(directory, source),)
        self.registry = CodecRegistry()
        self.actions = self.registry.register("action", schema(source, "operation"), Operation)
        self.observations = self.registry.register(
            "observation", schema(source, "readback"), Readback
        )

    def payload(self, verb: Verb) -> Payload:
        return self.registry.pack(self.actions, Operation(kind=verb))

    def validate_action(self, action: Payload, /) -> None:
        self.registry.unpack(self.actions, action)

    def validate_observation(self, observation: Payload, /) -> None:
        self.registry.unpack(self.observations, observation)

    def apply(
        self, parts: Mapping[str, Participant], action: Payload, deadline: Deadline, /
    ) -> tuple[ObservationStatus, Payload]:
        deadline.check()
        workspace = cast(_WorkspaceParticipant, parts[_WORKSPACE])
        readback = workspace.apply(self.registry.unpack(self.actions, action).kind)
        return (
            "ok",
            self.registry.pack(
                self.observations, Readback(inspected=readback.inspected, result=readback.result)
            ),
        )

    def terminal(self, parts: Mapping[str, Participant], /) -> bool:
        return False

    def probe(self, parts: Mapping[str, Participant], deadline: Deadline, /) -> Mapping[str, bytes]:
        deadline.check()
        workspace = cast(_WorkspaceParticipant, parts[_WORKSPACE])
        state = read_workspace(workspace.root)
        return {"workspace-input": encode(state.task), "workspace-behavior": encode(state.work)}


@dataclass(frozen=True, slots=True)
class _Policy:
    domain: WorkspaceDomain
    draw: int

    def propose(self, view: PolicyView, /) -> Payload:
        if not view.history:
            return self.domain.payload("preview")
        latest = self.domain.registry.unpack(
            self.domain.observations, view.history[-1].observation.payload
        )
        if latest.result is not None:
            return self.domain.payload("preview")
        return self.domain.payload("repair" if latest.inspected or self.draw == 0 else "quick-fix")

    def observe(self, turn: VisibleTurn, /) -> None:
        pass

    def capture_context(self, deadline: Deadline, /) -> bytes:
        raise RuntimeError("the source policy is stateless")

    def close(self) -> None:
        pass


@dataclass(slots=True)
class _PolicyFactory:
    domain: WorkspaceDomain
    spec: PolicySpec
    draw: int = 3

    def create(self, context: bytes | None, deadline: Deadline, /) -> _Policy:
        deadline.check()
        if context is not None:
            raise ArtifactIntegrityError("unexpected context for the stateless fixture policy")
        return _Policy(self.domain, self.draw)


@dataclass(frozen=True, slots=True)
class _Evaluator:
    descriptor: EvaluatorDescriptor
    source: Task

    def score(self, components: Mapping[str, bytes], /) -> EvaluationResult:
        state = decode(Workspace, components[_WORKSPACE])
        if state.task != self.source or state.work.writes > _ACTIONS:
            return Invalid(reason=InvalidReason.INCOMPATIBLE_STATE)
        score = float(state.work.result == expected(self.source))
        return Scored(scalar=score, success=bool(score))


def _adapters(source: Task, directory: Path) -> tuple[WorkspaceDomain, _PolicyFactory, _Evaluator]:
    domain = WorkspaceDomain(source, directory)
    strategy = PolicySpec(
        identity=ImplementationRef(
            implementation=schema(source, "scripted-visible-policy"),
            configuration_digest=bytes_identity(
                b"preview, then inspect-guided repair or quarter draw"
            ),
        ),
        capabilities=PolicyCapability(checkpoint="stateless"),
    )
    evaluator = EvaluatorDescriptor(
        identity=ImplementationRef(
            implementation=schema(source, "frozen-workspace-oracle"),
            configuration_digest=source.root,
        ),
        scalar=ScalarDescriptor(
            name="correctness", unit="binary", direction="maximize", lower=0, upper=1
        ),
    )
    return domain, _PolicyFactory(domain, strategy), _Evaluator(evaluator, source)


def intervention(domain: WorkspaceDomain, arm: Arm) -> Intervention:
    match arm:
        case "recorded-original":
            return Intervention(kind="original")
        case "open-policy":
            return Intervention(kind="open")
        case "prespecified-inspection":
            return Intervention(kind="alternative", payload=domain.payload("inspect"))
        case "known-good":
            return Intervention(kind="alternative", payload=domain.payload("repair"))


def _draw(root: str, cut: int, phase: Phase, repeat: int) -> int:
    return int(digest(json_bytes(("workspace-draw-v1", root, cut, phase, repeat)))[7:9], 16) % 4


class Pilot(VersionedRecord):
    preset: Literal["feasibility", "smoke"] = "feasibility"

    @property
    def roots(self) -> tuple[Task, ...]:
        ordinals = range(60, 64) if self.preset == "feasibility" else range(90, 91)
        return tuple(task(family, i) for family in FAMILIES for i in ordinals)

    def repeats(self, phase: Phase) -> range:
        sizes = (4, 8, 24) if self.preset == "feasibility" else (1, 1, 1)
        return range(sizes[tuple(_PHASE_START).index(phase)])

    def includes(self, source: Task, phase: Phase) -> bool:
        return (
            self.preset == "smoke"
            or phase == "discovery"
            or source.ordinal == 60
            or (phase == "confirmation" and source.ordinal == 62)
        )


class Sample(Record):
    root: str
    cut: int
    phase: Phase
    repeat: int
    arm: Arm
    draw: int
    branch: BlobRef
    outcome: BlobRef
    actions: int
    score: float | None
    invalid: str | None


class RootRun(Record):
    source: Task
    directory: str
    experiment: str
    cuts: tuple[BlobRef, BlobRef]
    historical_outcome: BlobRef
    events: int


class Contrast(Record):
    phase: Phase
    n_roots: int
    n_pairs: int
    n_valid_pairs: int
    root_macro_difference: float | None
    descriptive_cluster_interval: tuple[float, float] | None


class Report(VersionedRecord):
    protocol: Pilot
    roots: tuple[RootRun, ...]
    selections: int
    samples_sha256: str
    outcomes: int
    scored: int
    invalid: int
    action_admissions: int
    phase_counts: dict[str, int]
    contrasts: tuple[Contrast, ...]
    provider_calls: Literal[0] = 0
    provider_units: Literal[0] = 0


def _arm_selection(samples: list[Sample]) -> Arm:
    candidates: tuple[Arm, ...] = ("open-policy", "prespecified-inspection")
    supported = tuple(
        (arm, tuple(s.score for s in samples if s.arm == arm and s.score is not None))
        for arm in candidates
    )
    available = [(mean(values), cast(Arm, arm)) for arm, values in supported if values]
    if not available:
        raise ArtifactIntegrityError("discovery had no eligible scored candidate")
    return cast(Arm, max(available)[1])


def _schedule(
    pilot: Pilot, source: Task, selected: Arm | None, phase: Phase
) -> tuple[tuple[int, Arm], ...]:
    if not pilot.includes(source, phase):
        return ()
    arms: tuple[Arm, ...]
    if phase == "discovery":
        arms = ARMS
    elif selected is not None and selected != "recorded-original":
        arms = ("recorded-original", selected)
    else:
        raise ArtifactIntegrityError("holdout requires a frozen discovery choice")
    return tuple((repeat, arm) for repeat in pilot.repeats(phase) for arm in arms)


def _ref_event(event: RuntimeEvent) -> BlobRef:
    if event.subject is None:
        raise ArtifactIntegrityError("workspace event is missing its required artifact")
    return event.subject


def _expected_admissions(sample: Sample) -> tuple[Verb, ...]:
    proposed: Verb = "repair" if sample.draw == 0 else "quick-fix"
    match (sample.cut, sample.arm):
        case (0, "recorded-original" | "open-policy"):
            return "preview", proposed
        case (0, "prespecified-inspection"):
            return "inspect", "repair"
        case (0, "known-good"):
            return "repair", "preview"
        case (1, "recorded-original"):
            return ("quick-fix",)
        case (1, "open-policy"):
            return (proposed,)
        case (1, "prespecified-inspection"):
            return ("inspect",)
        case (1, "known-good"):
            return ("repair",)
        case _:
            raise ArtifactIntegrityError("workspace sample has an unrecognized cut")


def _sample(
    experiment: Experiment,
    domain: WorkspaceDomain,
    factory: _PolicyFactory,
    source: Task,
    cut: int,
    cut_ref: BlobRef,
    phase: Phase,
    repeat: int,
    arm: Arm,
) -> Sample:
    factory.draw = _draw(source.root, cut, phase, repeat)
    treatment = intervention(domain, arm)
    replicate = _PHASE_START[phase] + repeat
    with experiment.fork(cut_ref, treatment, replicate=replicate, timeout=_TIMEOUT) as session:
        actual = session.rollout(timeout=_TIMEOUT)
        outcome = session.outcome_ref
    if outcome is None:
        raise ArtifactIntegrityError("workspace attempt lost its committed outcome")
    plan = BranchSpec(
        experiment_id=experiment.experiment_id,
        parent_cut=cut_ref,
        intervention=treatment,
        policy=factory.spec.identity,
        evaluator=experiment.evaluator_descriptor.identity,
        replicate=replicate,
    )
    branch = experiment.store.put(plan)
    value = actual.evaluation.result
    return Sample(
        root=source.root,
        cut=cut,
        phase=phase,
        repeat=repeat,
        arm=arm,
        draw=factory.draw,
        branch=branch,
        outcome=outcome,
        actions=_ACTIONS - cut - actual.remaining_actions,
        score=value.scalar if isinstance(value, Scored) else None,
        invalid=value.reason if isinstance(value, Invalid) else None,
    )


def _root_run(
    output: Path, source: Task, directory: str, pilot: Pilot
) -> tuple[RootRun, list[Sample]]:
    named = output / directory
    store = LocalStore(named)
    live = named / "live"
    live.mkdir(parents=True)
    domain, factory, evaluator = _adapters(source, live)
    experiment = Experiment(store, domain, factory, evaluator)
    with experiment.record(_ACTIONS, timeout=_TIMEOUT) as root:
        first = root.propose(timeout=_TIMEOUT)
        first_cut = root.capture(first, timeout=_TIMEOUT)
        root.step(first, timeout=_TIMEOUT)
        second = root.propose(timeout=_TIMEOUT)
        second_cut = root.capture(second, timeout=_TIMEOUT)
        root.rollout(timeout=_TIMEOUT)
        historical = root.outcome_ref
    if historical is None:
        raise ArtifactIntegrityError("source trajectory has no frozen outcome")
    cuts = (first_cut, second_cut)
    rows: list[Sample] = []
    for cut, cut_ref in enumerate(cuts):
        discovery = [
            _sample(experiment, domain, factory, source, cut, cut_ref, "discovery", repeat, arm)
            for repeat, arm in _schedule(pilot, source, None, "discovery")
        ]
        rows.extend(discovery)
        selected = _arm_selection(discovery)
        for phase in ("confirmation", "reference"):
            rows.extend(
                _sample(experiment, domain, factory, source, cut, cut_ref, phase, repeat, arm)
                for repeat, arm in _schedule(pilot, source, selected, phase)
            )
    live.rmdir()
    return (
        RootRun(
            source=source,
            directory=directory,
            experiment=experiment.experiment_id,
            cuts=cuts,
            historical_outcome=historical,
            events=len(experiment.audit()),
        ),
        rows,
    )


def _contrasts(samples: list[Sample]) -> tuple[Contrast, ...]:
    result: list[Contrast] = []
    for phase in ("confirmation", "reference"):
        pairs: dict[tuple[str, int, int], list[Sample]] = {}
        for sample in samples:
            if sample.phase == phase:
                pairs.setdefault((sample.root, sample.cut, sample.repeat), []).append(sample)
        root_differences: dict[str, list[float]] = {}
        valid = 0
        for (root, _, _), pair in pairs.items():
            if len(pair) != 2 or pair[0].arm != "recorded-original":
                raise ArtifactIntegrityError("holdout does not match the planned original pair")
            baseline, alternative = pair
            if baseline.score is not None and alternative.score is not None:
                root_differences.setdefault(root, []).append(alternative.score - baseline.score)
                valid += 1
        root_means = [mean(values) for values in root_differences.values()]
        interval = None
        if len(root_means) >= 3:
            rng = Random(83742)
            reps = sorted(mean(rng.choices(root_means, k=len(root_means))) for _ in range(2_000))
            q = quantiles(reps, n=40, method="inclusive")
            interval = q[0], q[-1]
        result.append(
            Contrast(
                phase=phase,
                n_roots=len(root_means),
                n_pairs=len(pairs),
                n_valid_pairs=valid,
                root_macro_difference=mean(root_means) if root_means else None,
                descriptive_cluster_interval=interval,
            )
        )
    return tuple(result)


def _report(pilot: Pilot, roots: tuple[RootRun, ...], samples: list[Sample], raw: bytes) -> Report:
    return Report(
        protocol=pilot,
        roots=roots,
        selections=len(roots) * 2,
        samples_sha256=digest(raw),
        outcomes=len(samples),
        scored=sum(row.score is not None for row in samples),
        invalid=sum(row.invalid is not None for row in samples),
        action_admissions=sum(row.actions for row in samples),
        phase_counts=dict(Counter(sample.phase for sample in samples)),
        contrasts=_contrasts(samples),
    )


def _frozen(store: LocalStore, outcome: Outcome, source: Task) -> None:
    terminal = outcome.evaluation.terminal
    if not isinstance(outcome.evaluation.result, Scored):
        return
    if terminal is None:
        raise ArtifactIntegrityError("scored workspace outcome omitted frozen state")
    frozen = store.get(FrozenState, terminal.artifact)
    if len(frozen.components) != 1:
        raise ArtifactIntegrityError("workspace outcome changes the component roster")
    state = decode(Workspace, store.get_blob(frozen.components[0].artifact))
    if state.task != source or outcome.evaluation.result.scalar != (
        state.work.result == expected(source)
    ):
        raise ArtifactIntegrityError(
            "workspace outcome diverged from the independent frozen oracle"
        )


def audit(output: Path) -> Report:
    artifacts = ArtifactStore(output)
    report = decode(Report, artifacts.read_named("report.json"))
    raw = artifacts.read_named("samples.jsonl")
    if not raw.endswith(b"\n") or digest(raw) != report.samples_sha256:
        raise ArtifactIntegrityError("workspace sample bytes differ from the published manifest")
    samples = [decode(_SampleRecord, line).sample for line in raw.splitlines()]
    if tuple(row.source for row in report.roots) != report.protocol.roots:
        raise ArtifactIntegrityError("workspace studies do not match the declared root cohort")
    seen: list[Sample] = []
    for index, row in enumerate(report.roots):
        if row.directory != f"root-{index:02d}":
            raise ArtifactIntegrityError("workspace root location differs from the plan")
        store = LocalStore(output / row.directory, read_only=True)
        events = audit_journal(store, row.experiment)
        domain = WorkspaceDomain(row.source, output)
        outcomes = {_ref_event(event).digest for event in events if event.kind == "outcome"}
        branches = {
            _ref_event(event).digest: event.lineage
            for event in events
            if event.kind == "branch_created"
        }
        admissions: dict[str, list[Verb]] = {}
        for event in events:
            if event.kind == "action_admitted":
                action = store.get(ActionEnvelope, _ref_event(event))
                verb = domain.registry.unpack(domain.actions, action.payload).kind
                admissions.setdefault(event.lineage.attempt_id, []).append(verb)
        manifests = tuple(store.get(CheckpointManifest, cut) for cut in row.cuts)
        if (
            row.events != len(events)
            or {_ref_event(event).digest for event in events if event.kind == "checkpoint"}
            != {cut.digest for cut in row.cuts}
            or tuple(manifest.remaining_actions for manifest in manifests) != (2, 1)
        ):
            raise ArtifactIntegrityError("workspace cut list or journal count differs")
        published = [s for s in samples if s.root == row.source.root]
        if len(branches) != len(published) or outcomes != {
            row.historical_outcome.digest,
            *(sample.outcome.digest for sample in published),
        }:
            raise ArtifactIntegrityError("workspace sample roster differs from the journal")
        historical = store.get(Outcome, row.historical_outcome)
        if admissions.get(historical.lineage.attempt_id) != ["preview", "quick-fix"]:
            raise ArtifactIntegrityError("historical workspace inventory has different actions")
        _frozen(store, historical, row.source)
        prior = 0
        for cut, cut_ref in enumerate(row.cuts):
            chosen: Arm | None = None
            for phase in ("discovery", "confirmation", "reference"):
                cohort = _schedule(report.protocol, row.source, chosen, phase)
                measured = published[prior : prior + len(cohort)]
                prior += len(cohort)
                if tuple((item.repeat, item.arm) for item in measured) != cohort:
                    raise ArtifactIntegrityError(
                        "workspace phase order differs from the frozen roster"
                    )
                for sample in measured:
                    plan = store.get(BranchSpec, sample.branch)
                    actual = store.get(Outcome, sample.outcome)
                    result = actual.evaluation.result
                    verbs = tuple(admissions.get(actual.lineage.attempt_id, ()))
                    expected_verbs = _expected_admissions(sample)
                    if (
                        sample.cut != cut
                        or sample.phase != phase
                        or sample.draw != _draw(sample.root, cut, phase, sample.repeat)
                        or plan.parent_cut != cut_ref
                        or plan.intervention != intervention(domain, sample.arm)
                        or plan.replicate != _PHASE_START[phase] + sample.repeat
                        or branches.get(sample.branch.digest) != actual.lineage
                        or sample.actions != len(verbs)
                        or verbs != expected_verbs[: len(verbs)]
                        or (isinstance(result, Scored) and verbs != expected_verbs)
                        or sample.score != (result.scalar if isinstance(result, Scored) else None)
                        or sample.invalid
                        != (result.reason if isinstance(result, Invalid) else None)
                    ):
                        raise ArtifactIntegrityError(
                            "workspace branch receipts violate the protocol"
                        )
                    _frozen(store, actual, row.source)
                if phase == "discovery":
                    chosen = _arm_selection(measured)
        if prior != len(published):
            raise ArtifactIntegrityError("workspace journal has excess results")
        seen.extend(published)
    if seen != samples or _report(report.protocol, report.roots, samples, raw) != report:
        raise ArtifactIntegrityError("workspace summary does not reproduce from audited rows")
    return report


class _SampleRecord(VersionedRecord):
    sample: Sample


def run(output: Path, pilot: Pilot | None = None) -> Report:
    pilot = Pilot() if pilot is None else pilot
    with staged_output(output) as stage:
        roots: list[RootRun] = []
        samples: list[Sample] = []
        for index, source in enumerate(pilot.roots):
            root, rows = _root_run(stage, source, f"root-{index:02d}", pilot)
            roots.append(root)
            samples.extend(rows)
        raw = b"".join(encode(_SampleRecord(sample=sample)) + b"\n" for sample in samples)
        report = _report(pilot, tuple(roots), samples, raw)
        artifacts = ArtifactStore(stage)
        artifacts.write_named("samples.jsonl", data=raw)
        artifacts.write_named("report.json", data=encode(report))
        audit(stage)
    return report


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("operation", choices=("run", "audit"))
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--preset", choices=("smoke", "feasibility"), default="feasibility")
    args = parser.parse_args(argv)
    result = (
        run(args.output, Pilot(preset=args.preset))
        if args.operation == "run"
        else audit(args.output)
    )
    print(f"{result.scored}/{result.outcomes} scored offline workspace continuations")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
