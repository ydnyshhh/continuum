"""A fixed-candidate workspace feasibility study using the branch runtime."""

from base64 import b64encode
from collections import defaultdict
from pathlib import Path
from statistics import fmean
from tempfile import TemporaryDirectory
from typing import Annotated, Literal

from pydantic import Field, TypeAdapter

from ..artifacts import ArtifactRef, staged_output
from ..backends.workspace import WorkspaceBackend
from ..checkpoints import CheckpointManifest, CheckpointStore, capture
from ..comparison import (
    Arm,
    ComparisonPlan,
    Outcome,
    create_plan,
    rollout_identity,
    run_branch,
    verify_plan,
)
from ..core.canonical import decode, digest, encode, identity, json_bytes
from ..core.errors import ArtifactIntegrityError
from ..core.models import (
    Action,
    Budget,
    CaptureRequest,
    FrozenTerminalState,
    Identity,
    Name,
    PolicyView,
    Record,
    Transcript,
    VersionedRecord,
    WorkspaceFragment,
)
from ..events import Ledger, read_ledger
from ..fixture import TASK, ReportEvaluator, ScriptedPolicy
from ..run import verify_fixture_outcome
from ..runtime import Session
from .records import root_interval

Phase = Literal["discovery", "reference"]
Partition = Literal["development", "held_out"]
Cut = Literal["before_write", "before_submit"]
SUM = Action(kind="write_report", method="sum")
_INSPECT = Action(kind="inspect")
_CUT_PREFIXES: dict[Cut, tuple[Action, ...]] = {
    "before_write": (_INSPECT,),
    "before_submit": (_INSPECT, SUM),
}


class Fixture(Record):
    name: Name
    partition: Partition
    quantities: Annotated[
        tuple[Annotated[int, Field(ge=0, le=999)], ...], Field(min_length=1, max_length=64)
    ]
    expected: Annotated[int, Field(ge=0, le=63_936)]


class WorkspaceOutcome(VersionedRecord):
    phase: Phase
    root_id: str
    cut: Cut
    outcome: Outcome


class PlanRow(Record):
    phase: Phase
    root_id: str
    cut: Cut
    fixture_name: Name
    plan: ComparisonPlan


class Protocol(VersionedRecord):
    config_digest: str
    protocol_digest: str
    fixture_digest: str
    discovery_repeats: Annotated[int, Field(ge=2, le=32)]
    reference_repeats: Annotated[int, Field(ge=2, le=32)]
    seed: int
    bootstrap_repeats: Annotated[int, Field(ge=100, le=10_000)]


class Plan(VersionedRecord):
    protocol: Protocol
    rows: tuple[PlanRow, ...]
    source_events: tuple[tuple[str, ArtifactRef], ...]


class InventoryReportEvaluator(ReportEvaluator):
    identity = Identity(name="r1-inventory-exact", version=1)

    def __init__(self, expected: int) -> None:
        self.expected = b64encode(f"total_units,{expected}\n".encode("ascii")).decode("ascii")

    def evaluate(self, terminal: FrozenTerminalState) -> int:
        if not isinstance(terminal.environment, WorkspaceFragment):
            return 0
        return int(
            any(
                entry.path == "report.csv" and entry.content_b64 == self.expected
                for entry in terminal.environment.entries
            )
        )


class InventoryPolicy(ScriptedPolicy):
    def __init__(self, cut: Cut) -> None:
        self.cut = cut
        self.identity = Identity(name=f"r1-{cut}", version=1)

    def propose(self, view: PolicyView) -> Action:
        if self.cut == "before_submit" and len(view.transcript.receipts) == 1:
            return SUM
        return super().propose(view)


class EventBytes(VersionedRecord):
    events: str


def load_fixtures(path: Path) -> tuple[Fixture, ...]:
    fixtures = TypeAdapter(tuple[Fixture, ...]).validate_json(path.read_bytes(), strict=True)
    if len(fixtures) != len({fixture.name for fixture in fixtures}) or {
        fixture.partition for fixture in fixtures
    } != {"development", "held_out"}:
        raise ValueError("R1 fixtures require distinct root names and both partitions")
    return fixtures


def root_identity(fixture: Fixture) -> str:
    return digest(json_bytes(("r1-workspace-inventory-v1", fixture.name, fixture.quantities)))


def _cut_experiment_id(protocol_id: str, root: str, cut: Cut) -> str:
    return "exp_" + digest(json_bytes((protocol_id, root, cut)))[7:39]


def _arms(action: Action) -> tuple[Arm, ...]:
    return (
        Arm(name="original", kind="original", action=action, candidate_source="recorded_proposal"),
        Arm(name="sum", kind="alternative", action=SUM, candidate_source="known_good_fixture"),
        Arm(name="open", kind="open_control", candidate_source="policy_resample"),
        Arm(
            name="noop",
            kind="noop_control",
            action=Action(kind="noop"),
            candidate_source="no_effect_control",
        ),
    )


def _capture_cut(
    fixture: Fixture,
    root: str,
    cut: Cut,
    protocol: Protocol,
    backend: WorkspaceBackend,
    store: CheckpointStore,
) -> tuple[Ledger, tuple[PlanRow, PlanRow]]:
    protocol_id = identity(protocol)
    experiment = _cut_experiment_id(protocol_id, root, cut)
    ledger = Ledger(experiment)
    ledger.append("experiment.started", protocol_id)
    prefix_actions = _CUT_PREFIXES[cut]
    view = PolicyView(
        transcript=Transcript(instruction=TASK),
        budget=Budget(remaining_actions=2 + len(prefix_actions)),
    )
    with Session(backend.prepare(), InventoryPolicy(cut), view) as session:
        for _ in prefix_actions:
            receipt = session.step(session.propose())
            ledger.append("action.committed", identity(receipt))
        decision = session.propose()
        proposed = ledger.append("decision.proposed", identity(decision))
        manifest = capture(
            store,
            session,
            decision,
            backend,
            CaptureRequest(required=("workspace", "agent_context", "budget")),
            experiment_id=experiment,
            proposal_event=proposed,
            config_digest=protocol_id,
            evaluator=InventoryReportEvaluator.identity,
        )
    checkpoint = identity(manifest)
    ledger.append("checkpoint.committed", checkpoint)
    arms = _arms(decision.action)
    discovery = create_plan(store, checkpoint, arms, protocol.discovery_repeats)
    reference = create_plan(store, checkpoint, arms, protocol.reference_repeats)
    for plan in (discovery, reference):
        ledger.append("comparison.planned", identity(plan))
    return ledger, (
        PlanRow(
            phase="discovery", root_id=root, cut=cut, fixture_name=fixture.name, plan=discovery
        ),
        PlanRow(
            phase="reference", root_id=root, cut=cut, fixture_name=fixture.name, plan=reference
        ),
    )


def _plan(
    fixtures: tuple[Fixture, ...], protocol: Protocol, stage: Path, store: CheckpointStore
) -> Plan:
    source_events: list[tuple[str, ArtifactRef]] = []
    rows: list[PlanRow] = []
    for fixture in fixtures:
        root = root_identity(fixture)
        with TemporaryDirectory(prefix="fixture-", dir=stage) as tmp:
            source = Path(tmp)
            (source / "orders.csv").write_bytes(
                ("quantity\n" + "".join(f"{quantity}\n" for quantity in fixture.quantities)).encode(
                    "ascii"
                )
            )
            (source / "lineage.txt").write_bytes(f"{fixture.name}\n".encode("ascii"))
            backend = WorkspaceBackend(stage, source=source)
            for cut in ("before_write", "before_submit"):
                ledger, plans = _capture_cut(fixture, root, cut, protocol, backend, store)
                rows.extend(plans)
                event_ref = store.put(EventBytes(events=ledger.encode().decode("utf-8")))
                source_events.append((ledger.experiment_id, event_ref))
    return Plan(protocol=protocol, rows=tuple(rows), source_events=tuple(source_events))


def _usage(row: WorkspaceOutcome) -> bytes:
    return json_bytes(
        {
            "attempt_id": row.outcome.attempt_id,
            "charged_actions": row.outcome.charged_actions,
            "provider_calls": 0,
            "phase": row.phase,
        }
    )


def run(output: Path, fixture_path: Path, protocol: Protocol) -> dict[str, object]:
    fixtures = load_fixtures(fixture_path)
    fixture_bytes = fixture_path.read_bytes()
    if digest(fixture_bytes) != protocol.fixture_digest:
        raise ArtifactIntegrityError("R1 fixture bytes disagree with the registered protocol")
    if protocol.reference_repeats <= protocol.discovery_repeats:
        raise ValueError("R1 reference must be higher repetition than discovery")
    expected = {fixture.name: fixture.expected for fixture in fixtures}
    with staged_output(output) as stage:
        store = CheckpointStore(stage)
        plan = _plan(fixtures, protocol, stage, store)
        (stage / "plan.json").write_bytes(encode(plan))
        (stage / "data_manifest.json").write_bytes(encode_fixtures(fixtures))
        # Read the staged plan back before any continuation. Both cohorts are already fixed.
        with (
            (stage / "outcomes.jsonl").open("xb") as outcomes,
            (stage / "invalid_attempts.jsonl").open("xb") as invalid,
            (stage / "usage.jsonl").open("xb") as usage,
        ):
            backend = WorkspaceBackend(stage)
            for item in decode(Plan, (stage / "plan.json").read_bytes()).rows:
                evaluator = InventoryReportEvaluator(expected[item.fixture_name])
                comparison = item.plan
                for arm in comparison.arms:
                    for repeat in range(comparison.repeats):
                        result = run_branch(
                            store,
                            comparison,
                            arm,
                            repeat,
                            Budget(remaining_actions=2),
                            backend,
                            InventoryPolicy(item.cut),
                            evaluator,
                        )
                        row = WorkspaceOutcome(
                            phase=item.phase, root_id=item.root_id, cut=item.cut, outcome=result
                        )
                        data = encode(row) + b"\n"
                        outcomes.write(data)
                        usage.write(_usage(row) + b"\n")
                        if result.invalid_reason is not None:
                            invalid.write(data)
        summary = audit(stage, fixtures)
        (stage / "report.json").write_bytes(json_bytes(summary))
    return summary


def encode_fixtures(fixtures: tuple[Fixture, ...]) -> bytes:
    return json_bytes(
        {
            "schema_version": 1,
            "fixture": "r1-workspace-inventory-v1",
            "roots": [
                {"root_id": root_identity(fixture), "fixture": fixture.model_dump(mode="json")}
                for fixture in fixtures
            ],
        }
    )


def audit(root: Path, fixtures: tuple[Fixture, ...]) -> dict[str, object]:
    store = CheckpointStore(root)
    plan = decode(Plan, (root / "plan.json").read_bytes())
    protocol_id = identity(plan.protocol)
    if (root / "data_manifest.json").read_bytes() != encode_fixtures(fixtures):
        raise ArtifactIntegrityError("R1 root split or fixture identity changed")
    expected = {root_identity(fixture): fixture for fixture in fixtures}
    by_plan = {identity(row.plan): row for row in plan.rows}
    if len(by_plan) != len(expected) * 4 or len(plan.rows) != len(by_plan):
        raise ArtifactIntegrityError("R1 discovery and reference plans must be disjoint")
    events = {
        experiment: read_ledger(store.get(EventBytes, ref).events.encode("utf-8"), experiment)
        for experiment, ref in plan.source_events
    }
    cuts = {(row.root_id, row.cut, row.phase) for row in plan.rows}
    if len(cuts) != len(by_plan):
        raise ArtifactIntegrityError("R1 repeated a root/cut/cohort plan")
    context: dict[str, tuple[CheckpointManifest, Transcript, Budget, InventoryReportEvaluator]] = {}
    required_slots: set[tuple[str, str, int]] = set()
    for plan_id, row in by_plan.items():
        fixture = expected.get(row.root_id)
        if fixture is None or fixture.name != row.fixture_name:
            raise ArtifactIntegrityError("R1 plan references an unknown synthetic root")
        checkpoint = store.read_checkpoint(row.plan.checkpoint_id)
        verify_plan(store, checkpoint, row.plan)
        prefix = store.get(Transcript, checkpoint.transcript)
        budget = store.get(Budget, checkpoint.budget)
        policy = InventoryPolicy(row.cut)
        if (
            checkpoint.experiment_id != _cut_experiment_id(protocol_id, row.root_id, row.cut)
            or checkpoint.policy != policy.identity
            or prefix.instruction != TASK
            or tuple(receipt.action for receipt in prefix.receipts) != _CUT_PREFIXES[row.cut]
            or any(receipt.origin != "policy_selected" for receipt in prefix.receipts)
            or row.plan.arms[0].action
            != policy.propose(PolicyView(transcript=prefix, budget=budget))
        ):
            raise ArtifactIntegrityError("R1 cut label differs from its checkpoint")
        expected_repeats = (
            plan.protocol.discovery_repeats
            if row.phase == "discovery"
            else plan.protocol.reference_repeats
        )
        if (
            budget.remaining_actions != 2
            or checkpoint.config_digest != protocol_id
            or row.plan.repeats != expected_repeats
            or not any(
                event.kind == "decision.proposed"
                and event.subject == checkpoint.decision.digest
                and identity(event) == checkpoint.proposal_event
                for event in events.get(row.plan.experiment_id, ())
            )
        ):
            raise ArtifactIntegrityError("R1 restored budget or proposal differs from plan")
        context[plan_id] = (checkpoint, prefix, budget, InventoryReportEvaluator(fixture.expected))
        required_slots.update(
            (plan_id, arm.name, repeat)
            for arm in row.plan.arms
            for repeat in range(row.plan.repeats)
        )
    grouped: dict[tuple[str, str, str, str], list[int | None]] = defaultdict(list)
    seen_attempts: set[str] = set()
    charged = invalid_count = 0
    with (
        (root / "outcomes.jsonl").open("rb") as outcomes,
        (root / "invalid_attempts.jsonl").open("rb") as invalid,
        (root / "usage.jsonl").open("rb") as usage,
    ):
        for line in outcomes:
            row = decode(WorkspaceOutcome, line.rstrip(b"\n"))
            result = row.outcome
            declared = by_plan.get(result.plan_id)
            slot = (result.plan_id, result.arm, result.repeat)
            if (
                declared is None
                or slot not in required_slots
                or result.attempt_id in seen_attempts
                or (row.phase, row.root_id, row.cut)
                != (declared.phase, declared.root_id, declared.cut)
                or result.checkpoint_id != declared.plan.checkpoint_id
                or result.experiment_id != declared.plan.experiment_id
                or result.policy != declared.plan.policy
                or result.evaluator != declared.plan.evaluator
            ):
                raise ArtifactIntegrityError("R1 attempt does not bind to its frozen cohort")
            arm = next(arm for arm in declared.plan.arms if arm.name == result.arm)
            if result.rollout_id != rollout_identity(declared.plan, arm, result.repeat):
                raise ArtifactIntegrityError("R1 rollout identity differs from the fixed slot")
            checkpoint, prefix, budget, evaluator = context[result.plan_id]
            verify_fixture_outcome(store, checkpoint, arm, result, prefix, budget, evaluator)
            if usage.readline() != _usage(row) + b"\n":
                raise ArtifactIntegrityError("R1 usage does not match the attempt")
            if result.invalid_reason is not None:
                if invalid.readline() != line:
                    raise ArtifactIntegrityError("R1 invalidity ledger differs from the attempt")
                invalid_count += 1
            grouped[(row.phase, row.root_id, row.cut, result.arm)].append(result.reward)
            charged += result.charged_actions
            seen_attempts.add(result.attempt_id)
            required_slots.remove(slot)
        if required_slots or invalid.read(1) or usage.read(1):
            raise ArtifactIntegrityError("R1 plan, invalidity or usage slots are incomplete")
    summary = _summarize(expected, grouped, plan.protocol)
    return {
        "schema_version": 1,
        "plan_digest": identity(plan),
        "scope": "deterministic report-repair workspace fixtures",
        "roots": len(expected),
        "cut_count": len(expected) * 2,
        "outcomes": len(seen_attempts),
        "invalid_outcomes": invalid_count,
        "charged_actions": charged,
        "provider_calls": 0,
        **summary,
    }


def _summarize(
    fixtures: dict[str, Fixture],
    grouped: dict[tuple[str, str, str, str], list[int | None]],
    protocol: Protocol,
) -> dict[str, object]:
    values: list[dict[str, object]] = []
    held_out: list[float] = []
    disagreements = 0
    for root, fixture in fixtures.items():
        estimates: dict[tuple[str, str], float | None] = {}
        for phase in ("discovery", "reference"):
            for cut in ("before_write", "before_submit"):
                means: dict[str, float | None] = {}
                for arm in ("original", "sum", "open", "noop"):
                    scores = [x for x in grouped[(phase, root, cut, arm)] if x is not None]
                    means[arm] = fmean(scores) if scores else None
                original, diagnostic = means["original"], means["sum"]
                effect = None if original is None or diagnostic is None else diagnostic - original
                estimates[(phase, cut)] = effect
                values.append(
                    {
                        "root_id": root,
                        "fixture": fixture.name,
                        "partition": fixture.partition,
                        "phase": phase,
                        "cut": cut,
                        "scores": means,
                        "diagnostic_effect": effect,
                    }
                )
        disagreements += sum(
            estimates[("discovery", cut)] != estimates[("reference", cut)]
            for cut in ("before_write", "before_submit")
        )
        early = estimates[("reference", "before_write")]
        late = estimates[("reference", "before_submit")]
        if fixture.partition == "held_out" and early is not None and late is not None:
            held_out.append(early - late)
    return {
        "controls_and_effects": values,
        "ref_disagreements": disagreements,
        "held_out_roots_included": len(held_out),
        "held_out_early_minus_late_mean": fmean(held_out) if held_out else None,
        "held_out_early_minus_late_root_interval": (
            root_interval(held_out, repeats=protocol.bootstrap_repeats, seed=protocol.seed)
            if len(held_out) > 1
            else None
        ),
    }
