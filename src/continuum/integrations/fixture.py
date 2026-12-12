"""Build and evaluate the synthetic M6 acceptance fixture."""

import asyncio
from pathlib import Path

from ..artifacts import ArtifactStore, staged_output
from ..checkpoints import CheckpointStore
from ..config import RunConfig
from ..core.canonical import encode, identity
from ..core.models import Digest, VersionedRecord
from ..run import run_demo
from .inspect_adapter import InspectReport, evaluate_inspect
from .open_state import Method, OpenStateTask, export_open_state, read_taskset, write_taskset
from .verifiers_adapter import VerifiersReport, evaluate_verifiers


class M6FixtureReport(VersionedRecord):
    taskset_id: Digest
    inspect: InspectReport
    verifiers: VerifiersReport


def capture_fixture(path: Path) -> OpenStateTask:
    historical = run_demo(path, RunConfig(backend="logical", repeats=2, max_actions=2))
    return export_open_state(
        CheckpointStore(path),
        historical.checkpoint_id,
        dataset="report-repair",
        sample_id="report-cut",
        split="eval",
    )


async def _evaluate(stage: Path, method: Method) -> M6FixtureReport:
    taskset = read_taskset(stage / "open-state")
    task = taskset.tasks[0]
    inspected = await evaluate_inspect(task, method, log_dir=stage / "inspect-logs")
    verified = await evaluate_verifiers(
        taskset,
        dataset=task.dataset,
        sample_id=task.sample_id,
        method=method,
    )
    return M6FixtureReport(taskset_id=identity(taskset), inspect=inspected, verifiers=verified)


def run_fixture(output: Path, method: Method = "sum") -> M6FixtureReport:
    with staged_output(output) as stage:
        task = capture_fixture(stage / "source")
        write_taskset(stage / "open-state", (task,))
        report = asyncio.run(_evaluate(stage, method))
        ArtifactStore(stage).write_named("report.json", data=encode(report))
    return report
