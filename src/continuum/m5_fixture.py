"""Synthetic, credential-free conformance fixture for M5's two adapter paths."""

from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Literal

from .artifacts import ArtifactRef, staged_output
from .backends.workspace import WorkspaceBackend
from .checkpoints import CheckpointStore
from .core.canonical import encode, identity, json_bytes
from .core.models import (
    Action,
    Budget,
    Digest,
    FrozenTerminalState,
    PolicyView,
    Reward,
    Transcript,
    VersionedRecord,
)
from .evaluation import score
from .fixture import TASK, ReportEvaluator
from .inference import (
    MockChatTransport,
    ProviderGateway,
    ProviderLimits,
    ProviderPolicy,
    TransportReply,
)
from .runtime import Session
from .swg import SWG_REVISION, SWGFixtureOutcome, import_swg_pack, run_swg_report_fixture


class ProviderFixtureResult(VersionedRecord):
    terminal: ArtifactRef
    reward: Reward
    dispatches: int
    complete_usage: int
    missing_usage: int
    token_exposure: int


class AdapterFixtureReport(VersionedRecord):
    synthesized_swg_fixture: Literal[True] = True
    swg_source_revision: str
    swg_import: Digest
    swg_outcomes: tuple[SWGFixtureOutcome, ...]
    provider: ProviderFixtureResult


def mock_completion(
    action: Action, number: int, *, usage: dict[str, int] | None = None
) -> TransportReply:
    return TransportReply(
        provider_request_id=f"provider-request-{number}",
        payload=json_bytes(
            {
                "id": f"completion-{number}",
                "model": "fixture-chat-v1",
                "choices": [
                    {
                        "index": 0,
                        "finish_reason": "tool_calls",
                        "message": {
                            "role": "assistant",
                            "content": None,
                            "tool_calls": [
                                {
                                    "id": f"tool-call-{number}",
                                    "type": "function",
                                    "function": {
                                        "name": "continuum_action",
                                        "arguments": encode(action).decode("utf-8"),
                                    },
                                }
                            ],
                        },
                    }
                ],
                "usage": usage,
            }
        ),
    )


def run_provider_report_fixture(output: Path) -> ProviderFixtureResult:
    """Execute real local tools using mock model replies and retain the usage ledger."""
    usage = {"prompt_tokens": 44, "completion_tokens": 16, "total_tokens": 60}
    transport = MockChatTransport(
        (
            mock_completion(Action(kind="inspect"), 1, usage=usage),
            mock_completion(Action(kind="write_report", method="sum"), 2, usage=usage),
            mock_completion(Action(kind="submit"), 3),
        )
    )
    with staged_output(output) as stage:
        gateway = ProviderGateway(
            stage / "provider-usage.sqlite3",
            transport,
            ProviderLimits(max_calls=3, max_token_exposure=3300, prompt_reserve_per_request=1000),
        )
        store = CheckpointStore(stage)
        base = PolicyView(
            transcript=Transcript(instruction=TASK), budget=Budget(remaining_actions=3)
        )
        policy = ProviderPolicy(
            gateway, base, scope="provider-report-fixture", model="fixture-chat-v1"
        )
        with TemporaryDirectory(prefix="provider-fixture-", dir=stage) as temporary:
            backend = WorkspaceBackend(Path(temporary))
            with Session(backend.prepare(), policy, base) as session:
                terminal = session.continue_to_terminal()
        evaluator = ReportEvaluator()
        terminal_ref = store.put(terminal)
        records = gateway.records()
        result = ProviderFixtureResult(
            terminal=terminal_ref,
            reward=score(evaluator, store.get(FrozenTerminalState, terminal_ref)),
            dispatches=len(records),
            complete_usage=sum(record.status == "complete" for record in records),
            missing_usage=sum(record.status == "missing" for record in records),
            token_exposure=sum(record.token_exposure for record in records),
        )
        store.write_named("provider-fixture.json", data=encode(result))
    return result


def _write(path: Path, content: bytes) -> None:
    with path.open("xb") as handle:
        handle.write(content)


def write_swg_report_pack(root: Path, *, mode: Literal["forced", "open"] = "forced") -> None:
    """Create a synthetic file-for-file SWG-format pack with no hidden evaluator assets."""
    prefix = [
        {"role": "user", "content": TASK},
        {"role": "assistant", "tool_call": {"tool": "read_file", "args": {"path": "orders.csv"}}},
        {"role": "tool", "name": "read_file", "content": "quantity\n2\n3\n7\n"},
        {
            "role": "user",
            "content": "Continue from the current workspace and remaining tool budget.",
        },
    ]
    incorrect = {"tool": "write_file", "args": {"path": "report.csv", "content": "total_units,3\n"}}
    repaired = {"tool": "write_file", "args": {"path": "report.csv", "content": "total_units,12\n"}}
    submit = {"tool": "submit", "args": {"path_or_answer": "report.csv"}}
    branches = (
        (
            ("repair-original", "repair", "original", incorrect),
            ("repair-alternative", "repair", "alternative", repaired),
            ("failure-original", "failure", "original", incorrect),
            ("failure-submit", "failure", "alternative", submit),
        )
        if mode == "forced"
        else (("repair-open", "repair", "open", None),)
    )
    with staged_output(root) as stage:
        rows: list[dict[str, object]] = []
        for task_id, group, candidate, forced in branches:
            row: dict[str, object] = {
                "format_version": "1.0",
                "task_id": task_id,
                "environment_path": f"environments/{task_id}",
                "branch_group_id": f"group-{group}",
                "snapshot_id": f"snapshot-{group}",
                "candidate_id": f"candidate-{task_id}",
                "mode": mode,
                "prefix_messages": prefix,
                "forced_action": forced,
                "remaining_steps": 3,
                "time_limit_seconds": 30,
                "family": "tabular",
                "scenario_id": "report-repair",
                "difficulty": 1,
                "seed": 7,
                "metadata": {
                    "candidate_type": candidate,
                    "privileged": False,
                    "source": "continuum-synthetic-fixture",
                    "root_trajectory_id": f"trajectory-{group}",
                },
            }
            rows.append(row)
            branch = stage / "environments" / task_id
            (branch / "visible").mkdir(parents=True)
            _write(branch / "branch.json", json_bytes(row))
            _write(branch / "prefix_messages.json", json_bytes(prefix))
            _write(branch / "visible" / "orders.csv", b"quantity\n2\n3\n7\n")
            _write(
                branch / "manifest.json",
                json_bytes(
                    {
                        "env_id": f"report-{group}",
                        "family": "tabular",
                        "difficulty": 1,
                        "seed": 7,
                        "instruction": TASK,
                        "workspace_root": "visible",
                        "visible_files": ["orders.csv"],
                        "hidden_root": "hidden",
                        "hidden_files": [],
                        "tool_permissions": {
                            "read_file": True,
                            "write_file": True,
                            "append_file": False,
                            "list_directory": False,
                            "run_shell": False,
                            "run_python": False,
                            "submit": True,
                        },
                        "max_steps": 4,
                        "time_limit_seconds": 40,
                        "evaluator_entrypoint": "continuum.fixture:ReportEvaluator",
                    }
                ),
            )
        _write(stage / "manifest.jsonl", b"".join(json_bytes(row) + b"\n" for row in rows))
        _write(
            stage / "metadata.json",
            json_bytes({"format_version": "1.0", "task_count": len(rows), "mode": mode}),
        )


def run_adapter_fixtures(output: Path) -> AdapterFixtureReport:
    """Produce an offline provider run and two matched SWG-format comparisons."""
    with staged_output(output) as stage:
        source = stage / "swg-source"
        imported = stage / "swg-import"
        write_swg_report_pack(source)
        pack = import_swg_pack(source, imported, source_revision=SWG_REVISION)
        outcomes = (
            *run_swg_report_fixture(imported, group="group-repair", repeats=2),
            *run_swg_report_fixture(imported, group="group-failure", repeats=2),
        )
        report = AdapterFixtureReport(
            swg_source_revision=SWG_REVISION,
            swg_import=identity(pack),
            swg_outcomes=outcomes,
            provider=run_provider_report_fixture(stage / "provider"),
        )
        CheckpointStore(stage).write_named("adapter-fixtures.json", data=encode(report))
    return report
