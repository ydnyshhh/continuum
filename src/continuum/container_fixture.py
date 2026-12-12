"""Run or audit the isolated report fixture without changing the default runner."""

import argparse
import sys
from pathlib import Path
from typing import Literal

from pydantic import ValidationError

from .artifacts import ArtifactRef, staged_output
from .backends.container import ContainerProfile, DockerReportBackend, IsolationProbe
from .checkpoints import CheckpointStore, EnvironmentSnapshot
from .comparison import ComparisonPlan, record_outcome_events
from .config import RunConfig
from .core.canonical import decode, digest, encode, identity, json_bytes
from .core.errors import ArtifactIntegrityError, ContinuumError
from .core.models import Digest, FrozenTerminalState, VersionedRecord
from .fixture import ReportEvaluator, ScriptedPolicy
from .report import Report, summarize
from .run import (
    HistoricalResult,
    ResolvedConfig,
    fixture_source_ledger,
    prepare_fixture_comparison,
    verify_fixture_history,
    verify_fixture_outcome,
)
from .validation import execute_validated_plan, plan_for_checkpoint, read_validated_execution
from .validation.models import ProbePlan, TransitionAnchor


class ContainerFixtureRun(VersionedRecord):
    fixture: Literal["report-repair-container-v1"] = "report-repair-container-v1"
    profile: ArtifactRef
    isolation: ArtifactRef
    config: ArtifactRef
    historical: ArtifactRef
    validation_id: Digest
    events_digest: Digest
    report_digest: Digest
    execution_namespace: str


def _anchor(
    store: CheckpointStore, plan: ComparisonPlan, historical_ref: ArtifactRef
) -> TransitionAnchor:
    historical = store.get(HistoricalResult, historical_ref)
    terminal = store.get(FrozenTerminalState, historical.terminal)
    receipts = terminal.transcript.receipts
    if (
        len(receipts) != 3
        or receipts[0].action.kind != "inspect"
        or receipts[1].action.kind != "write_report"
        or receipts[2].action.kind != "submit"
        or plan.experiment_id != historical.experiment_id
    ):
        raise ArtifactIntegrityError(
            "container history does not anchor the report-write transition"
        )
    return TransitionAnchor(
        action=receipts[1].action,
        observation=receipts[1].observation,
        environment_after=identity(EnvironmentSnapshot(fragment=terminal.environment)),
    )


def audit_container_fixture(root: Path) -> Report:
    """Verify stored outcomes and proof references using the trusted host evaluator."""
    store = CheckpointStore(root)
    inventory = decode(ContainerFixtureRun, store.read_named("container-run.json"))
    profile = store.get(ContainerProfile, inventory.profile)
    isolation = store.get(IsolationProbe, inventory.isolation)
    config = store.get(ResolvedConfig, inventory.config)
    validation = read_validated_execution(store, inventory.validation_id)
    plan = store.get(ComparisonPlan, validation.comparison_plan)
    checkpoint = store.read_checkpoint(plan.checkpoint_id)
    if checkpoint.backend.backend != profile.backend_identity or not isolation.verified:
        raise ArtifactIntegrityError("container profile or isolation evidence differs from the cut")
    decision, prefix, budget, historical, suffix = verify_fixture_history(
        store, config, checkpoint, plan, inventory.historical
    )
    expected_probes = plan_for_checkpoint(
        store, plan.checkpoint_id, transition=_anchor(store, plan, inventory.historical)
    )
    if store.get(ProbePlan, validation.probe_plan) != expected_probes:
        raise ArtifactIntegrityError("container probe plan differs from the recorded transition")
    ledger = fixture_source_ledger(
        checkpoint, prefix, suffix, decision, plan, historical.terminal, inventory.historical
    )
    evaluator = ReportEvaluator()
    outcomes = tuple(item.outcome for item in validation.outcomes)
    for index, outcome in enumerate(outcomes):
        verify_fixture_outcome(
            store, checkpoint, plan.arms[index // plan.repeats], outcome, prefix, budget, evaluator
        )
        record_outcome_events(ledger, outcome)
    events = store.read_named("events.jsonl")
    if events != ledger.encode() or digest(events) != inventory.events_digest:
        raise ArtifactIntegrityError("container event ledger differs from verified outcomes")
    report = summarize(plan, outcomes, historical.reward)
    if (
        encode(report) != store.read_named("report.json")
        or identity(report) != inventory.report_digest
    ):
        raise ArtifactIntegrityError("container report differs from audited outcomes")
    return report


def run_container_fixture(output: Path, *, namespace: str | None = None) -> Report:
    """Run real isolated original, alternative, and control branches of the report fixture."""
    with staged_output(output) as stage, DockerReportBackend(namespace=namespace) as backend:
        store = CheckpointStore(stage)
        config, plan, historical, ledger = prepare_fixture_comparison(
            store, RunConfig(backend="workspace"), backend
        )
        probe = plan_for_checkpoint(
            store, plan.checkpoint_id, transition=_anchor(store, plan, historical)
        )
        execution = execute_validated_plan(
            store, plan, probe, backend, ScriptedPolicy(), ReportEvaluator(), ledger
        )
        observed = store.get(HistoricalResult, historical)
        report = summarize(
            plan, tuple(item.outcome for item in execution.outcomes), observed.reward
        )
        inventory = ContainerFixtureRun(
            profile=store.put(backend.profile),
            isolation=store.put(backend.isolation_evidence),
            config=store.put(config),
            historical=historical,
            validation_id=identity(execution),
            events_digest=digest(ledger.encode()),
            report_digest=identity(report),
            execution_namespace=backend.namespace,
        )
        store.write_named("events.jsonl", data=ledger.encode())
        store.write_named("report.json", data=encode(report))
        store.write_named("container-run.json", data=encode(inventory))
        audit_container_fixture(stage)
    return report


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m continuum.container_fixture")
    commands = parser.add_subparsers(dest="command", required=True)
    run = commands.add_parser("run", help="execute an offline Linux container comparison")
    run.add_argument("--output", type=Path, required=True)
    run.add_argument("--namespace", help="32 lowercase hex digits for recovery scope")
    audit = commands.add_parser("audit", help="audit a completed fixture without Docker")
    audit.add_argument("--run", type=Path, required=True)
    commands.add_parser("probe", help="verify the cached Linux container runtime and quotas")
    reclaim = commands.add_parser("reclaim", help="remove expired containers in a known run scope")
    reclaim.add_argument("--namespace", required=True)
    args = parser.parse_args(argv)
    try:
        if args.command == "run":
            report = run_container_fixture(args.output, namespace=args.namespace)
        elif args.command == "audit":
            report = audit_container_fixture(args.run)
        else:
            with DockerReportBackend(namespace=getattr(args, "namespace", None)) as backend:
                if args.command == "probe":
                    output = {
                        "profile": backend.profile.model_dump(mode="json"),
                        "isolation": backend.isolation_evidence.model_dump(mode="json"),
                    }
                else:
                    output = {"removed": backend.reclaim_expired()}
                print(json_bytes(output).decode("utf-8"))
                return 0
        print(encode(report).decode("utf-8"))
        return 0 if report.n_invalid == 0 else 3
    except (ContinuumError, OSError, ValidationError, ValueError) as error:
        print(f"container fixture failed: {error}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
