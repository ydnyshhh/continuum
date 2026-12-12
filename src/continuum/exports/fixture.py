"""Build and optionally evaluate all supported M15 output formats offline."""

import asyncio
from pathlib import Path

from ..analysis.r0 import R0Protocol, run_r0
from ..artifacts import ArtifactStore, staged_output
from ..backends.logical import LogicalBackend
from ..checkpoints import CheckpointStore
from ..comparison import ComparisonPlan
from ..config import RunConfig
from ..core.canonical import decode, encode, identity
from ..core.errors import ArtifactIntegrityError
from ..core.models import Digest, VersionedRecord
from ..events import Ledger
from ..fixture import ReportEvaluator, ScriptedPolicy
from ..integrations.verifiers_adapter import VerifiersReport, evaluate_verifiers
from ..run import run_demo
from ..validation import execute_validated_plan
from ..validation.history import fixture_probe_plan, load_fixture_history
from .r0 import export_r0
from .report import export_report_raw, export_validated_open_state, read_open_state


class FixtureReport(VersionedRecord):
    r0_export_id: Digest
    validated_execution_id: Digest
    raw_export_id: Digest
    open_state_export_id: Digest
    verifiers: VerifiersReport | None


def run_fixture(output: Path, *, verifiers: bool = False) -> FixtureReport:
    with staged_output(output) as stage:
        r0_source = stage / "r0-source"
        if not run_r0(r0_source, R0Protocol(roots=4)).gate_passed:
            raise ArtifactIntegrityError("R0 synthetic source did not pass its analysis gate")
        r0 = export_r0(r0_source, stage / "r0-export")
        if any(dataset.records == 0 for dataset in r0.datasets):
            raise ArtifactIntegrityError("expected nonempty raw, preference and critic evidence")
        report_source = stage / "logical-source"
        run_demo(report_source, RunConfig(backend="logical", max_actions=2))
        store = CheckpointStore(report_source)
        history = load_fixture_history(report_source)
        plan = decode(ComparisonPlan, store.read_named("plans", "comparison.json"))
        execution = execute_validated_plan(
            store,
            plan,
            fixture_probe_plan(store, history),
            LogicalBackend(),
            ScriptedPolicy(),
            ReportEvaluator(),
            Ledger(plan.experiment_id),
        )
        execution_id = identity(execution)
        raw = export_report_raw(report_source, execution_id, stage / "raw-report")
        open_state = export_validated_open_state(report_source, execution_id, stage / "evaluation")
        tasks = read_open_state(stage / "evaluation", expected_id=identity(open_state))
        verification = None
        if verifiers:
            task = tasks.tasks[0]
            verification = asyncio.run(
                evaluate_verifiers(
                    tasks,
                    dataset=task.dataset,
                    sample_id=task.sample_id,
                    method="sum",
                )
            )
            if verification.native_reward != 1:
                raise ArtifactIntegrityError(
                    "Verifiers failed the expected frozen-state evaluation"
                )
        report = FixtureReport(
            r0_export_id=identity(r0),
            validated_execution_id=execution_id,
            raw_export_id=identity(raw),
            open_state_export_id=identity(open_state),
            verifiers=verification,
        )
        ArtifactStore(stage).write_named("report.json", data=encode(report))
    return report
