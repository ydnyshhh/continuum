"""Run and audit the offline, exploratory decision diagnostic."""

import argparse
import json
from collections import defaultdict
from collections.abc import Mapping, Sequence
from concurrent.futures import ProcessPoolExecutor
from dataclasses import dataclass
from hashlib import sha256
from pathlib import Path
from random import Random
from statistics import fmean
from time import perf_counter
from typing import Literal

from continuum.execution import (
    BranchSpec,
    CheckpointManifest,
    Deadline,
    ExecutionPhase,
    Experiment,
    FrozenState,
    Intervention,
    LocalStore,
    Outcome,
    RuntimeEvent,
)
from continuum.execution.audit import audit as audit_execution
from continuum.v2 import ActionEnvelope, BlobRef, DomainPayload, Scored
from continuum.viewer.execution import ExecutionArchive, build_execution_archive

from ._decision_diagnostic_fixture import (
    ARMS,
    COMPONENT,
    POSITIONS,
    PUBLIC_BRIEFS,
    Action,
    Arm,
    HiddenEvaluator,
    PolicyFactory,
    Position,
    Root,
    Rule,
    State,
    TaskDomain,
    checks,
    digest,
    expected,
    fallback_draw,
    public_risk,
    roots,
    score,
)

SOURCE_BUDGET = 6
BRANCH_BUDGET = 4
DISCOVERY = 2
REFERENCE = 8
type Phase = Literal["discovery", "reference", "development"]
type StudyPhase = Literal["discovery", "reference"]
type Candidate = Literal["candidate-a", "candidate-b"]
CANDIDATES: tuple[Candidate, ...] = ("candidate-a", "candidate-b")
type Method = Literal[
    "uniform",
    "first",
    "middle",
    "last",
    "state-change",
    "trace-only",
    "trace-semantic",
    "replay",
    "replay-first",
    "no-change",
]
METHODS: tuple[Method, ...] = (
    "uniform",
    "first",
    "middle",
    "last",
    "state-change",
    "trace-only",
    "trace-semantic",
    "replay",
    "replay-first",
    "no-change",
)
THRESHOLD = 0.04
_COMPATIBLE_RUNNER_DIGEST = "a9a3873b275ab9238431b050765692fe2f33d0d3b2d313431e4bb3b664b4d9fa"


class Source(DomainPayload):
    root: str
    experiment: str
    attempt: str
    cuts: tuple[BlobRef, BlobRef, BlobRef]
    score: float


class Slot(DomainPayload):
    root: str
    position: Position
    arm: Arm
    phase: Phase
    repeat: int

    @property
    def attempt(self) -> str:
        key = digest("slot-v2", self.root, self.position, self.arm, self.phase, self.repeat)
        return f"att_{key[:32]}"

    @property
    def physical_repeat(self) -> int:
        if self.phase == "reference":
            return self.repeat + DISCOVERY
        return self.repeat


class ObservationRow(DomainPayload):
    slot: Slot
    attempt: str
    branch: str
    outcome: BlobRef
    score: float | None
    invalid_reason: str | None
    action_count: int


class PhaseRows(DomainPayload):
    rows: tuple[ObservationRow, ...]
    predictions_digest: str | None = None


class Selection(DomainPayload):
    position: Position
    arm: Candidate


class Prediction(DomainPayload):
    root: str
    method: Method
    chosen: Selection | None
    discovery_gain: float | None
    samples: int
    reason: str
    trace_digest: str


class Predictions(DomainPayload):
    discovery_digest: str
    rows: tuple[Prediction, ...]


class PublicEvent(DomainPayload):
    position: Position
    warning: int
    surface: str
    brief: str
    original: str
    candidates: tuple[str, str]
    changed_fields: tuple[int, int]
    original_risk: int
    candidate_risks: tuple[int, int]


@dataclass(frozen=True)
class Control:
    deadline: Deadline

    def check(self) -> None:
        self.deadline.check()

    def phase(self, name: ExecutionPhase) -> None:
        self.check()

    def admit_action(self) -> None:
        self.check()


def _save(path: Path, data: DomainPayload | dict[str, object] | Sequence[object]) -> str:
    value = data.model_dump(mode="json") if isinstance(data, DomainPayload) else data
    wire = (json.dumps(value, sort_keys=True, allow_nan=False, indent=2) + "\n").encode()
    with path.open("xb") as stream:
        stream.write(wire)
    return sha256(wire).hexdigest()


def _read[T: DomainPayload](path: Path, dtype: type[T]) -> T:
    return dtype.model_validate_json(path.read_bytes())


def _file_digest(path: Path) -> str:
    return sha256(path.read_bytes()).hexdigest()


def _portable_source_digest(path: Path) -> str:
    # Canonicalize only source provenance, since Git can check out CRLF on Windows.
    return digest(path.read_text(encoding="utf-8"))


def _experiment(
    path: Path, root: Root, identifier: str | None = None
) -> tuple[Experiment, TaskDomain]:
    domain = TaskDomain(root)
    return (
        Experiment(
            LocalStore(path / "runs" / root.root_id),
            domain,
            PolicyFactory(domain),
            HiddenEvaluator(root),
            experiment_id=identifier,
        ),
        domain,
    )


def _record_source(path: Path, root: Root) -> Source:
    exp, _ = _experiment(path, root)
    cuts: list[BlobRef] = []
    with exp.record(SOURCE_BUDGET) as session:
        for _ in POSITIONS:
            proposal = session.propose()
            cuts.append(session.capture(proposal))
            session.step(proposal)
        observed = session.rollout()
    result = observed.evaluation.result
    if not isinstance(result, Scored):
        raise ValueError("the source control did not reach its terminal result")
    return Source(
        root=root.root_id,
        experiment=exp.experiment_id,
        attempt=observed.lineage.attempt_id,
        cuts=(cuts[0], cuts[1], cuts[2]),
        score=result.scalar,
    )


def _arm(root: Root, position: Position, arm: Arm):
    return root.choices(position)[ARMS.index(arm)]


def _plan_branch(
    exp: Experiment,
    domain: TaskDomain,
    source: Source,
    slot: Slot,
    *,
    no_op: bool = False,
) -> BranchSpec:
    if no_op:
        intervention = Intervention(kind="no_op", visibility="audit_only")
    elif slot.arm == "original":
        intervention = Intervention(kind="original", visibility="audit_only")
    else:
        action = Action(rule=_arm(domain.root, slot.position, slot.arm))
        intervention = Intervention(
            kind="alternative",
            visibility="audit_only",
            payload=domain.registry.pack(domain.actions, action),
        )
    return BranchSpec(
        experiment_id=source.experiment,
        parent_cut=source.cuts[slot.position - 1],
        intervention=intervention,
        policy=exp.policy_spec.identity,
        evaluator=exp.evaluator_descriptor.identity,
        replicate=slot.physical_repeat,
        action_limit=BRANCH_BUDGET,
    )


def _row(slot: Slot, spec: BranchSpec, outcome_ref: BlobRef, outcome: Outcome) -> ObservationRow:
    result = outcome.evaluation.result
    attempt = outcome.lineage.attempt_id
    branch = outcome.lineage.branch_id
    if branch is None or attempt != slot.attempt:
        raise ValueError("outcome does not belong to the declared attempt")
    return ObservationRow(
        slot=slot,
        attempt=attempt,
        branch=branch,
        outcome=outcome_ref,
        score=result.scalar if isinstance(result, Scored) else None,
        invalid_reason=None if isinstance(result, Scored) else result.reason.value,
        action_count=spec.action_budget(SOURCE_BUDGET - slot.position + 1)
        - outcome.remaining_actions,
    )


def _branch(
    exp: Experiment,
    domain: TaskDomain,
    source: Source,
    slot: Slot,
    *,
    no_op: bool = False,
) -> ObservationRow:
    spec = _plan_branch(exp, domain, source, slot, no_op=no_op)
    control = Control(Deadline.after(60))
    with exp.fork_plan(exp.store.put(spec), attempt_id=slot.attempt, control=control) as session:
        outcome = session.rollout()
    return _row(slot, spec, exp.store.put(outcome), outcome)


def slots(root: Root, phase: Literal["discovery", "reference"]) -> tuple[Slot, ...]:
    repeats = DISCOVERY if phase == "discovery" else REFERENCE
    return tuple(
        Slot(root=root.root_id, position=position, arm=arm, phase=phase, repeat=repeat)
        for position in POSITIONS
        for arm in ARMS
        for repeat in range(repeats)
    )


def _phase(
    path: Path,
    root: Root,
    source: Source,
    phase: Literal["discovery", "reference"],
    prediction_digest: str | None,
) -> tuple[ObservationRow, ...]:
    if phase == "reference" and (
        prediction_digest is None or _file_digest(path / "predictions.json") != prediction_digest
    ):
        raise ValueError("reference execution requires the frozen prediction digest")
    exp, domain = _experiment(path, root, source.experiment)
    return tuple(_branch(exp, domain, source, slot) for slot in slots(root, phase))


def _source_rules(path: Path, root: Root, source: Source) -> tuple[Rule, ...]:
    store = LocalStore(path / "runs" / root.root_id, read_only=True)
    domain = TaskDomain(root)
    rules: list[Rule] = []
    for position, ref in zip(POSITIONS, source.cuts, strict=True):
        cut = store.get(CheckpointManifest, ref)
        payload = store.get(ActionEnvelope, cut.proposal).payload
        rule = domain.registry.unpack(domain.actions, payload).rule
        if rule is None or rule != root.original(position):
            raise ValueError("actual trajectory proposal differs from the public menu")
        rules.append(rule)
    return tuple(rules)


def _public_trace(root: Root, observed: tuple[Rule, ...] | None = None) -> tuple[PublicEvent, ...]:
    result: list[PublicEvent] = []
    for position in POSITIONS:
        original, left, right = root.choices(position)
        if observed is not None:
            original = observed[position - 1]
        original_fields = original.model_dump()
        changes = [
            sum(original_fields[field] != value for field, value in rule.model_dump().items())
            for rule in (left, right)
        ]
        result.append(
            PublicEvent(
                position=position,
                warning=root.warning[position - 1],
                surface=root.surface,
                brief=PUBLIC_BRIEFS[root.family],
                original=original.model_dump_json(),
                candidates=(left.model_dump_json(), right.model_dump_json()),
                changed_fields=(changes[0], changes[1]),
                original_risk=public_risk(original),
                candidate_risks=(public_risk(left), public_risk(right)),
            )
        )
    return tuple(result)


def _means(
    observations: Sequence[ObservationRow],
) -> dict[tuple[str, Position, Arm], tuple[float, ...]]:
    result: dict[tuple[str, Position, Arm], list[float]] = defaultdict(list)
    for row in observations:
        slot = row.slot
        if row.score is not None:
            result[slot.root, slot.position, slot.arm].append(row.score)
    return {key: tuple(values) for key, values in result.items()}


def _select(
    root_id: str,
    method: Method,
    trace: tuple[PublicEvent, ...],
    discovery: Mapping[tuple[str, Position, Arm], tuple[float, ...]],
) -> Prediction:
    trace_digest = digest(*(event.model_dump_json() for event in trace))
    position: Position
    if method in ("replay", "replay-first"):
        candidates: list[tuple[float, Selection]] = []
        positions = POSITIONS if method == "replay" else POSITIONS[:1]
        for position in positions:
            original = discovery.get((root_id, position, "original"), ())
            if len(original) != DISCOVERY:
                continue
            for arm in ("candidate-a", "candidate-b"):
                alternative = discovery.get((root_id, position, arm), ())
                if len(alternative) == DISCOVERY:
                    candidates.append(
                        (
                            fmean(alternative) - fmean(original),
                            Selection(position=position, arm=arm),
                        )
                    )
        gain, candidate = max(candidates, key=lambda item: item[0], default=(0.0, None))
        # Both replay methods draw the same complete 18-slot discovery panel.
        samples = sum(len(discovery.get((root_id, p, arm), ())) for p in POSITIONS for arm in ARMS)
        return Prediction(
            root=root_id,
            method=method,
            chosen=candidate if gain >= THRESHOLD else None,
            discovery_gain=gain,
            samples=samples,
            trace_digest=trace_digest,
            reason="above-prespecified-threshold" if gain >= THRESHOLD else "insufficient-gain",
        )
    if method == "no-change":
        return Prediction(
            root=root_id,
            method=method,
            chosen=None,
            discovery_gain=None,
            samples=0,
            reason="retain-original",
            trace_digest=trace_digest,
        )
    if method == "trace-semantic":
        cue = max(trace, key=lambda step: (step.original_risk, step.warning))
        choice = None
        if min(cue.candidate_risks) < cue.original_risk:
            candidate = (
                "candidate-a" if cue.candidate_risks[0] <= cue.candidate_risks[1] else "candidate-b"
            )
            choice = Selection(position=cue.position, arm=candidate)
        return Prediction(
            root=root_id,
            method=method,
            chosen=choice,
            discovery_gain=None,
            samples=0,
            reason="public-brief-violation" if choice is not None else "no-public-violation",
            trace_digest=trace_digest,
        )
    if method == "uniform":
        position = POSITIONS[int(digest("uniform-v1", root_id)[0:8], 16) % 3]
    elif method == "first":
        position = 1
    elif method == "middle":
        position = 2
    elif method == "last":
        position = 3
    elif method == "state-change":
        position = max(trace, key=lambda step: max(step.changed_fields)).position
    else:
        # No hidden state, branch outcome, private ID or evaluator information enters this rule.
        position = max(trace, key=lambda step: (step.original_risk, step.warning)).position
    return Prediction(
        root=root_id,
        method=method,
        chosen=Selection(position=position, arm="candidate-a"),
        discovery_gain=None,
        samples=0,
        reason="public-location-and-frozen-first-candidate",
        trace_digest=trace_digest,
    )


def _predictions(
    path: Path,
    study: tuple[Root, ...],
    sources: tuple[Source, ...],
    discovery: PhaseRows,
    discovery_digest: str,
) -> Predictions:
    if any(row.slot.phase != "discovery" for row in discovery.rows):
        raise ValueError("reference observations cannot be used for selection")
    means = _means(discovery.rows)
    traces = {
        root.root_id: _public_trace(root, _source_rules(path, root, source))
        for root, source in zip(study, sources, strict=True)
    }
    return Predictions(
        discovery_digest=discovery_digest,
        rows=tuple(
            _select(
                root.root_id,
                method,
                traces[root.root_id],
                means if method in ("replay", "replay-first") else {},
            )
            for root in study
            for method in METHODS
        ),
    )


def _exact_gain(root: Root, choice: Selection) -> float:
    position = choice.position
    baseline = expected(root, position, root.original(position))
    return round(expected(root, position, _arm(root, position, choice.arm)) - baseline, 12)


def _calibration(root: Root) -> dict[str, object]:
    gains = [
        [
            _exact_gain(root, Selection(position=position, arm=arm))
            for arm in ("candidate-a", "candidate-b")
        ]
        for position in POSITIONS
    ]
    useful = [
        position for position, values in zip(POSITIONS, gains, strict=True) if max(values) > 0
    ]
    if useful != ([root.useful] if root.useful else []) or any(
        min(values) >= 0 for values in gains
    ):
        raise ValueError(f"helpful and harmful calibration failed for {root.root_id}: {gains}")
    return {
        "root": root.root_id,
        "family": root.family,
        "designated_position": root.useful,
        "exact_candidate_gains": gains,
        "best_exact_gain": max(0.0, *(max(x) for x in gains)),
    }


def _root_results(
    study: tuple[Root, ...],
    predicts: Predictions,
    reference: PhaseRows,
) -> list[dict[str, object]]:
    if any(row.slot.phase != "reference" for row in reference.rows):
        raise ValueError("selected outcomes require the held-out phase")
    by_root = {root.root_id: root for root in study}
    means = _means(reference.rows)
    results: list[dict[str, object]] = []
    for row in predicts.rows:
        root, choice = by_root[row.root], row.chosen
        position = None
        arm = None
        realized: float | None = 0.0
        low, high = 0.0, 0.0
        exact = 0.0
        exact_best = max(
            0.0,
            *(
                _exact_gain(root, Selection(position=p, arm=a))
                for p in POSITIONS
                for a in ("candidate-a", "candidate-b")
            ),
        )
        selected_valid = 0
        if choice is not None:
            position, arm = choice.position, choice.arm
            exact = _exact_gain(root, choice)
            original = means.get((row.root, position, "original"), ())
            alternative = means.get((row.root, position, arm), ())
            selected_valid = len(original) + len(alternative)
            initial = (sum(alternative) - sum(original)) / REFERENCE
            low = initial - (REFERENCE - len(original)) / REFERENCE
            high = initial + (REFERENCE - len(alternative)) / REFERENCE
            realized = initial if selected_valid == 2 * REFERENCE else None
        results.append(
            {
                "root": row.root,
                "family": root.family,
                "designated_position": root.useful,
                "method": row.method,
                "selected_position": position,
                "selected_arm": arm,
                "abstained": choice is None,
                "changed_on_no_benefit": choice is not None and not root.useful,
                "harmful": exact < 0,
                "exact_selected_gain": exact,
                "exact_gain_lost": exact_best - exact,
                "reference_selected_gain": realized,
                "reference_gain_lower": low,
                "reference_gain_upper": high,
                "valid_selected_reference": selected_valid,
                "discovery_gain": row.discovery_gain,
                "discovery_draws": row.samples,
                "selection_reason": row.reason,
            }
        )
    return results


def _bootstrap(gains: Sequence[float]) -> tuple[float, float]:
    random = Random(1962026)
    sampled = sorted(fmean(random.choices(gains, k=len(gains))) for _ in range(1000))
    return sampled[24], sampled[974]


def _report(
    study: tuple[Root, ...],
    results: list[dict[str, object]],
    discovery: PhaseRows,
    reference: PhaseRows,
) -> dict[str, object]:
    methods: dict[str, object] = {}
    strata: dict[str, object] = {}
    for method in METHODS:
        rows = [row for row in results if row["method"] == method]
        count = len(rows)
        realized = [
            value for row in rows if isinstance(value := row["reference_selected_gain"], float)
        ]
        lows = [value for row in rows if isinstance(value := row["reference_gain_lower"], float)]
        highs = [value for row in rows if isinstance(value := row["reference_gain_upper"], float)]
        losses = [value for row in rows if isinstance(value := row["exact_gain_lost"], float)]
        draws = [value for row in rows if isinstance(value := row["discovery_draws"], int)]
        methods[method] = {
            "roots": count,
            "changes": sum(not row["abstained"] for row in rows),
            "abstentions": sum(bool(row["abstained"]) for row in rows),
            "harmful_changes": sum(bool(row["harmful"]) for row in rows),
            "changes_on_no_benefit": sum(bool(row["changed_on_no_benefit"]) for row in rows),
            "mean_realized_gain": fmean(realized) if len(realized) == count else None,
            "root_bootstrap_95_percent": _bootstrap(realized) if len(realized) == count else None,
            "missing_outcome_bounds": (fmean(lows), fmean(highs)),
            "mean_exact_gain_lost": fmean(losses),
            "discovery_draws": sum(draws),
        }
        family_position: dict[str, object] = {}
        for family in ("boundary", "reconciliation", "precedence"):
            for position in (0, *POSITIONS):
                subset = [
                    row
                    for row in rows
                    if row["family"] == family and row["designated_position"] == position
                ]
                gains = [
                    value
                    for row in subset
                    if isinstance(value := row["reference_selected_gain"], float)
                ]
                family_position[f"{family}:{position or 'no-benefit'}"] = {
                    "roots": len(subset),
                    "abstentions": sum(bool(row["abstained"]) for row in subset),
                    "harmful": sum(bool(row["harmful"]) for row in subset),
                    "mean_reference_gain": fmean(gains)
                    if gains and len(gains) == len(subset)
                    else None,
                }
        strata[method] = family_position
    coverage: dict[str, dict[str, int]] = {}
    for phase, data, repeats in (
        ("discovery", discovery, DISCOVERY),
        ("reference", reference, REFERENCE),
    ):
        planned = len(study) * len(POSITIONS) * len(ARMS) * repeats
        valid = sum(row.score is not None for row in data.rows)
        coverage[phase] = {
            "planned": planned,
            "eligible": planned,
            "attempted": len(data.rows),
            "valid": valid,
            "invalid": len(data.rows) - valid,
            "missing": planned - valid,
            "actions_taken": sum(row.action_count for row in data.rows),
        }
    return {
        "roots": len(study),
        "source_budget": SOURCE_BUDGET,
        "branch_budget": BRANCH_BUDGET,
        "coverage": coverage,
        "methods": methods,
        "by_family_and_position": strata,
        "provider_calls": 0,
    }


def _checked_rows(
    path: Path,
    root: Root,
    source: Source,
    manifest: Sequence[ObservationRow],
    development: bool = False,
) -> None:
    store = LocalStore(path / "runs" / root.root_id, read_only=True)
    exp, domain = _experiment(path, root, source.experiment)
    events = audit_execution(store, source.experiment)
    attempts: dict[str, dict[str, RuntimeEvent]] = defaultdict(dict)
    checkpoint_events: list[RuntimeEvent] = []
    for item in events:
        attempts[item.lineage.attempt_id][item.kind] = item
        if item.kind == "checkpoint":
            checkpoint_events.append(item)
    if tuple(item.subject for item in checkpoint_events) != source.cuts:
        raise ValueError("declared source cuts differ from the journal")
    for position, ref in zip(POSITIONS, source.cuts, strict=True):
        cut = store.get(CheckpointManifest, ref)
        if (
            cut.lineage.attempt_id != source.attempt
            or cut.remaining_actions != SOURCE_BUDGET - position + 1
            or domain.registry.unpack(
                domain.actions, store.get(ActionEnvelope, cut.proposal).payload
            )
            != Action(rule=root.original(position))
        ):
            raise ValueError("source cut action or budget differs")
    if set(attempts) != {source.attempt, *(row.attempt for row in manifest)}:
        raise ValueError("execution journal attempts differ from the planned slots")
    discovery_outcomes = [
        attempts[row.attempt]["outcome"].sequence
        for row in manifest
        if row.slot.phase == "discovery"
    ]
    reference_starts = [
        attempts[row.attempt]["branch_created"].sequence
        for row in manifest
        if row.slot.phase == "reference"
    ]
    if discovery_outcomes and reference_starts and max(discovery_outcomes) >= min(reference_starts):
        raise ValueError("reference was started before discovery completed in the journal")
    source_outcome = _audit_terminal(store, root, attempts[source.attempt])
    source_result = source_outcome.evaluation.result
    if not isinstance(source_result, Scored) or source_result.scalar != source.score:
        raise ValueError("source score differs from the journal")
    for row in manifest:
        journal = attempts[row.attempt]
        branch_ref = journal["branch_created"].subject
        if branch_ref is None:
            raise ValueError("branch publication has no reference")
        spec = store.get(BranchSpec, branch_ref)
        want_no_op = development and row.invalid_reason is not None
        if spec != _plan_branch(exp, domain, source, row.slot, no_op=want_no_op):
            raise ValueError("branch record differs from the declared slot")
        observed = _audit_terminal(store, root, journal)
        ref = journal["outcome"].subject
        if ref is None or _row(row.slot, spec, ref, observed) != row:
            raise ValueError("outcome differs from the declared observation")
        if development and want_no_op:
            continue
        frozen_ref = journal["frozen"].subject
        if frozen_ref is None:
            raise ValueError("frozen diagnostic state is missing")
        frozen = _state(store, frozen_ref)
        if frozen.fallback is not fallback_draw(row.attempt):
            raise ValueError("terminal environment differs from the phase-keyed draw")
        for position, rule in zip(POSITIONS, frozen.rules, strict=True):
            wanted = (
                _arm(root, position, row.slot.arm)
                if position == row.slot.position
                else root.original(position)
            )
            if rule != wanted:
                raise ValueError("terminal component contains an unexpected intervention")


def _state(store: LocalStore, ref: BlobRef) -> State:
    frozen = store.get(FrozenState, ref)
    component = next(item for item in frozen.components if item.component_id == COMPONENT)
    return State.model_validate_json(store.get_blob(component.artifact))


def _audit_terminal(
    store: LocalStore,
    root: Root,
    journal: Mapping[str, RuntimeEvent],
) -> Outcome:
    outcome_ref = journal["outcome"].subject
    if outcome_ref is None:
        raise ValueError("journal is missing its terminal outcome")
    outcome = store.get(Outcome, outcome_ref)
    frozen = journal.get("frozen")
    if (
        frozen is not None
        and frozen.subject is not None
        and score(root, _state(store, frozen.subject)) != outcome.evaluation.result
    ):
        raise ValueError("terminal result differs from the independent hidden-case evaluator")
    return outcome


class Sources(DomainPayload):
    rows: tuple[Source, ...]


def _study_plan(study: tuple[Root, ...], runner_digest: str | None = None) -> dict[str, object]:
    current_digest = _portable_source_digest(Path(__file__))
    producer_digest = current_digest if runner_digest is None else runner_digest
    if producer_digest not in (current_digest, _COMPATIBLE_RUNNER_DIGEST):
        raise ValueError("unknown diagnostic producer source digest")
    return {
        "schema": 2,
        "study": "exploratory-decision-diagnostic",
        "policy": "scripted, independent phase-and-slot-keyed fallback p=1/4",
        "dataset": "three-families-four-conditions-two-instances-v2",
        "discovery": DISCOVERY,
        "reference": REFERENCE,
        "abstention_threshold": THRESHOLD,
        "source_actions": SOURCE_BUDGET,
        "branch_cap": BRANCH_BUDGET,
        "methods": METHODS,
        "participant_source_digest": _portable_source_digest(
            Path(__file__).with_name("_decision_diagnostic_fixture.py")
        ),
        "runner_source_digest": producer_digest,
        "calibration": [_calibration(root) for root in study],
        "public_menus": {
            root.root_id: [event.model_dump(mode="json") for event in _public_trace(root)]
            for root in study
        },
        "planned_discovery": [
            slot.model_dump(mode="json") for root in study for slot in slots(root, "discovery")
        ],
        "planned_reference": [
            slot.model_dump(mode="json") for root in study for slot in slots(root, "reference")
        ],
    }


def _equal_json(path: Path, expected_record: object) -> None:
    actual = json.loads(path.read_bytes())
    if actual != json.loads(json.dumps(expected_record, allow_nan=False)):
        raise ValueError(f"reconstructed content differs from {path.name}")


def _by_root(
    rows: Sequence[ObservationRow],
) -> dict[str, list[ObservationRow]]:
    result: dict[str, list[ObservationRow]] = defaultdict(list)
    for row in rows:
        result[row.slot.root].append(row)
    return result


def verify_study(path: Path) -> dict[str, object]:
    study = roots(development=False)
    plan_path = path / "plan.json"
    producer_digest = json.loads(plan_path.read_bytes()).get("runner_source_digest")
    if not isinstance(producer_digest, str):
        raise ValueError("diagnostic plan is missing its producer source digest")
    _equal_json(plan_path, _study_plan(study, producer_digest))
    sources = _read(path / "sources.json", Sources).rows
    if tuple(row.root for row in sources) != tuple(root.root_id for root in study):
        raise ValueError("source manifest differs from the fixed diagnostic cohort")
    discovery = _read(path / "discovery.json", PhaseRows)
    prediction_file = path / "predictions.json"
    predicted = _read(prediction_file, Predictions)
    expected_predictions = _predictions(
        path, study, sources, discovery, _file_digest(path / "discovery.json")
    )
    if predicted != expected_predictions:
        raise ValueError("prediction does not reconstruct from the discovery phase")
    reference = _read(path / "reference.json", PhaseRows)
    if reference.predictions_digest != _file_digest(prediction_file):
        raise ValueError("reference is not bound to the prediction commitment")
    phase_panels: tuple[tuple[StudyPhase, PhaseRows], ...] = (
        ("discovery", discovery),
        ("reference", reference),
    )
    for phase, panel in phase_panels:
        if tuple(row.slot for row in panel.rows) != tuple(
            slot for root in study for slot in slots(root, phase)
        ):
            raise ValueError("observation rows differ from the planned phase slots")
    all_rows = (*discovery.rows, *reference.rows)
    if len({row.attempt for row in all_rows}) != len(all_rows):
        raise ValueError("discovery and reference attempt identities overlap")
    grouped = _by_root(all_rows)
    for root, source in zip(study, sources, strict=True):
        _checked_rows(path, root, source, grouped[root.root_id])
    results = _root_results(study, predicted, reference)
    _equal_json(path / "root-results.json", results)
    summary = _report(study, results, discovery, reference)
    _equal_json(path / "summary.json", summary)
    return summary


def run_study(path: Path, workers: int) -> dict[str, object]:
    began = perf_counter()
    study = roots(development=False)
    path.mkdir(parents=True, exist_ok=False)
    _save(path / "plan.json", _study_plan(study))
    with ProcessPoolExecutor(max_workers=workers) as pool:
        sources = tuple(pool.map(_record_source, (path for _ in study), study))
        _save(path / "sources.json", Sources(rows=sources))
        discovery_jobs = [
            pool.submit(_phase, path, root, source, "discovery", None)
            for root, source in zip(study, sources, strict=True)
        ]
        discovery = PhaseRows(rows=tuple(row for task in discovery_jobs for row in task.result()))
        discovery_digest = _save(path / "discovery.json", discovery)
        predicted = _predictions(path, study, sources, discovery, discovery_digest)
        frozen = _save(path / "predictions.json", predicted)
        reference_jobs = [
            pool.submit(_phase, path, root, source, "reference", frozen)
            for root, source in zip(study, sources, strict=True)
        ]
        reference = PhaseRows(
            rows=tuple(row for task in reference_jobs for row in task.result()),
            predictions_digest=frozen,
        )
        _save(path / "reference.json", reference)
    results = _root_results(study, predicted, reference)
    _save(path / "root-results.json", results)
    _save(path / "summary.json", _report(study, results, discovery, reference))
    before_audit = perf_counter()
    summary = verify_study(path)
    _save(
        path / "timing.json",
        {
            "workers": workers,
            "execution_and_analysis_seconds": before_audit - began,
            "readback_seconds": perf_counter() - before_audit,
        },
    )
    return summary


def _development_slot(root: Root, position: Position, arm: Arm) -> Slot:
    for repeat in range(100):
        slot = Slot(
            root=root.root_id, position=position, arm=arm, phase="development", repeat=repeat
        )
        if not fallback_draw(slot.attempt):
            return slot
    raise ValueError("no deterministic no-fallback development draw")


def _development_rows(
    path: Path,
    root: Root,
    source: Source,
    rows: tuple[ObservationRow, ...],
) -> dict[str, object]:
    exp, domain = _experiment(path, root, source.experiment)
    _checked_rows(path, root, source, rows, development=True)
    position = rows[0].slot.position
    alternatives = [row for row in rows if row.slot.arm != "original" and row.score is not None]
    public = _public_trace(root)[position - 1]
    base_rule = root.original(position)
    original = rows[0].score
    if original is None:
        raise ValueError("original development continuation must score")
    comparisons: list[dict[str, object]] = []
    for row in alternatives:
        proposed = _arm(root, position, row.slot.arm)
        original_fields = base_rule.model_dump(mode="json")
        replacement_fields = proposed.model_dump(mode="json")
        if row.score is None:
            raise ValueError("development comparison was not scored")
        comparisons.append(
            {
                "arm": row.slot.arm,
                "replacement": replacement_fields,
                "changed_fields": {
                    key: {"before": value, "after": replacement_fields[key]}
                    for key, value in original_fields.items()
                    if value != replacement_fields[key]
                },
                "original_terminal_checks": checks(root, position, base_rule),
                "replacement_terminal_checks": checks(root, position, proposed),
                "original_score": original,
                "replacement_score": row.score,
                "gain": row.score - original,
                "actions_taken": row.action_count,
            }
        )
    reason = {
        "boundary": "recommend replacement because it preserves the lower endpoint",
        "reconciliation": "reject replacement because it loses updated or aliased records",
        "precedence": "abstain because both candidates fail hidden checks the original passes",
    }[root.family]
    return {
        "root": root.root_id,
        "family": root.family,
        "experience": reason,
        "position": position,
        "observation": public.model_dump(mode="json"),
        "original_proposal": base_rule.model_dump(mode="json"),
        "source_actions_remaining": exp.validate_checkpoint(
            source.cuts[position - 1]
        ).remaining_actions,
        "declared_branch_cap": BRANCH_BUDGET,
        "effective_branch_horizon": min(BRANCH_BUDGET, SOURCE_BUDGET - position + 1),
        "comparisons": comparisons,
        "invalid_control": next((row.invalid_reason for row in rows if row.invalid_reason), None),
        "policy": domain.root.surface,
    }


def _verify_development(path: Path) -> list[dict[str, object]]:
    study = roots(development=True)
    sources = _read(path / "sources.json", Sources).rows
    if tuple(row.root for row in sources) != tuple(root.root_id for root in study):
        raise ValueError("unexpected development cohort")
    grouped = _by_root(_read(path / "development.json", PhaseRows).rows)
    results = [
        _development_rows(path, root, source, tuple(grouped[root.root_id]))
        for root, source in zip(study, sources, strict=True)
    ]
    _equal_json(path / "examples.json", results)
    archive = ExecutionArchive(path / "viewer")
    if len(archive.catalog.cuts) != 3 or not any(
        archive.cut(cut.cut_id) and cut.n_invalid for cut in archive.catalog.cuts
    ):
        raise ValueError("viewer development example is missing a cut or rejected outcome")
    return results


def run_development(path: Path) -> list[dict[str, object]]:
    started = perf_counter()
    path.mkdir(parents=True, exist_ok=False)
    sources: list[Source] = []
    recorded: list[ObservationRow] = []
    results: list[dict[str, object]] = []
    for root in roots(development=True):
        source = _record_source(path, root)
        sources.append(source)
        exp, domain = _experiment(path, root, source.experiment)
        position: Position = 2 if root.family == "boundary" else 1
        choices: list[Candidate] = [
            candidate
            for candidate in CANDIDATES
            if root.family == "precedence"
            or _exact_gain(root, Selection(position=position, arm=candidate))
            * (1 if root.family == "boundary" else -1)
            > 0
        ]
        rows = [
            _branch(exp, domain, source, _development_slot(root, position, arm))
            for arm in ("original", *choices)
        ]
        if root.family == "boundary":
            rejected = Slot(
                root=root.root_id, position=3, arm="candidate-b", phase="development", repeat=100
            )
            rows.append(_branch(exp, domain, source, rejected, no_op=True))
            build_execution_archive(
                path / "viewer", path / "runs" / root.root_id, source.experiment
            )
        recorded.extend(rows)
        results.append(_development_rows(path, root, source, tuple(rows)))
    _save(path / "sources.json", Sources(rows=tuple(sources)))
    _save(path / "development.json", PhaseRows(rows=tuple(recorded)))
    _save(path / "examples.json", results)
    results = _verify_development(path)
    _save(path / "timing.json", {"elapsed_seconds": perf_counter() - started})
    return results


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=("development", "run", "audit", "audit-development"))
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--workers", type=int, default=4)
    args = parser.parse_args()
    if not 1 <= args.workers <= 24:
        parser.error("--workers must be in 1..24")
    if args.command == "development":
        result = run_development(args.out)
    elif args.command == "run":
        result = run_study(args.out, args.workers)
    elif args.command == "audit-development":
        result = _verify_development(args.out)
    else:
        result = verify_study(args.out)
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
