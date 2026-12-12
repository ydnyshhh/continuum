"""A reproducible R2 pilot for the two trusted local fixture backends."""

import os
import platform
import shutil
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path
from tempfile import TemporaryDirectory
from time import perf_counter_ns
from typing import Annotated, Literal

from pydantic import Field

from ..artifacts import ArtifactStore, digest_leaf, staged_output
from ..backends.logical import LogicalBackend
from ..backends.workspace import WorkspaceBackend
from ..checkpoints import CheckpointStore, EnvironmentSnapshot, restore
from ..config import RunConfig
from ..core.canonical import digest, encode, identity, json_bytes
from ..core.errors import CapabilityError
from ..core.models import Action, Capabilities, Component, Digest, StateFragment, VersionedRecord
from ..core.protocols import Environment, StateBackend
from ..fixture import ScriptedPolicy
from ..run import run_demo
from .history import fixture_probe_plan, load_fixture_history
from .models import ProbeEvidence, ProbePlan
from .probes import probe_restore
from .replay import ReplayDivergence, replay_logical

BackendKind = Literal["logical", "workspace"]
NegativeKind = Literal[
    "altered_environment",
    "altered_context",
    "altered_budget",
    "wrong_transition",
    "missing_artifact",
    "unsupported_component",
]


class R2Protocol(VersionedRecord):
    trials: Annotated[int, Field(ge=1, le=100)] = 30
    control_repeats: Annotated[int, Field(ge=1, le=30)] = 3
    fixture: Literal["report-repair-v1"] = "report-repair-v1"


class Latency(VersionedRecord):
    p50_ns: int
    p95_ns: int
    p99_ns: int


class R2Trial(VersionedRecord):
    backend: BackendKind
    index: int
    restore_ns: int
    probe_ns: int
    sibling_unchanged: bool
    evidence: ProbeEvidence


class R2Control(VersionedRecord):
    backend: BackendKind
    kind: NegativeKind
    index: int
    detected: bool
    evidence: ProbeEvidence | None = None


class BackendPilot(VersionedRecord):
    backend: BackendKind
    declared_components: tuple[Component, ...]
    positive_trials: int
    false_rejections: int
    negative_trials: int
    false_acceptances: int
    sibling_mismatches: int
    reference_setup_ns: int
    reference_file_bytes: int
    restore_latency: Latency
    probe_latency: Latency
    first_replay_divergence: ReplayDivergence | None = None
    replay_ns: int | None = None
    replay_matched_actions: int | None = None


class R2Report(VersionedRecord):
    protocol_id: Digest
    platform: str
    python: str
    logical_cpus: int | None
    pilots: tuple[BackendPilot, ...]
    gate_passed: bool
    provider_calls: Literal[0] = 0


@dataclass(frozen=True, slots=True)
class _DriftingBackend:
    delegate: StateBackend

    @property
    def capabilities(self) -> Capabilities:
        return self.delegate.capabilities

    def prepare(self) -> Environment:
        return self.delegate.prepare()

    def restore(self, fragment: StateFragment) -> Environment:
        return _DriftingEnvironment(self.delegate.restore(fragment))


@dataclass(frozen=True, slots=True)
class _DriftingEnvironment:
    delegate: Environment

    def apply(self, action: Action) -> str:
        if action.kind == "write_report":
            method = "sum" if action.method == "count" else "count"
            action = Action(kind="write_report", method=method)
        return self.delegate.apply(action)

    def snapshot(self) -> StateFragment:
        return self.delegate.snapshot()

    def close(self) -> None:
        self.delegate.close()


def _backend(kind: BackendKind, scratch: Path) -> StateBackend:
    return LogicalBackend() if kind == "logical" else WorkspaceBackend(scratch)


def _latency(values: Sequence[int]) -> Latency:
    ordered = sorted(values)
    n = len(ordered)
    return Latency(
        p50_ns=ordered[(n * 50 + 99) // 100 - 1],
        p95_ns=ordered[(n * 95 + 99) // 100 - 1],
        p99_ns=ordered[(n * 99 + 99) // 100 - 1],
    )


def _positive_trial(
    kind: BackendKind, index: int, store: CheckpointStore, plan: ProbePlan, backend: StateBackend
) -> R2Trial:
    policy = ScriptedPolicy()
    start = perf_counter_ns()
    with restore(store, plan.checkpoint_id, backend, policy):
        pass
    restore_ns = perf_counter_ns() - start
    with restore(store, plan.checkpoint_id, backend, policy) as sibling:
        original_view = sibling.session.view
        start = perf_counter_ns()
        evidence = probe_restore(store, plan, backend, policy)
        probe_ns = perf_counter_ns() - start
        same_view = sibling.session.view == original_view
        sibling.session.force(Action(kind="submit"), "forced_original")
        final_snapshot = EnvironmentSnapshot(fragment=sibling.session.freeze().environment)
    return R2Trial(
        backend=kind,
        index=index,
        restore_ns=restore_ns,
        probe_ns=probe_ns,
        sibling_unchanged=same_view and identity(final_snapshot) == plan.environment,
        evidence=evidence,
    )


def _negative_controls(
    kind: BackendKind,
    index: int,
    root: Path,
    plan: ProbePlan,
    backend: StateBackend,
    scratch: Path,
) -> tuple[R2Control, ...]:
    store = CheckpointStore(root)
    policy = ScriptedPolicy()
    changes: tuple[tuple[NegativeKind, str, str], ...] = (
        ("altered_environment", "environment", "environment"),
        ("altered_context", "transcript", "agent_context"),
        ("altered_budget", "budget", "budget"),
    )
    results: list[R2Control] = []
    for label, field, layer in changes:
        changed = ProbePlan.model_validate(
            {
                **plan.model_dump(),
                field: digest(json_bytes(("injected_declared_change", field))),
            }
        )
        result = probe_restore(store, changed, backend, policy)
        results.append(
            R2Control(
                backend=kind,
                kind=label,
                index=index,
                evidence=result,
                detected=result.first_failure == layer and not result.passed,
            )
        )
    result = probe_restore(store, plan, _DriftingBackend(backend), policy)
    results.append(
        R2Control(
            backend=kind,
            kind="wrong_transition",
            index=index,
            evidence=result,
            detected=result.first_failure == "transition" and result.failure == "declared_mismatch",
        )
    )
    with TemporaryDirectory(prefix="r2-damaged-", dir=scratch) as temporary:
        damaged = Path(temporary) / "source"
        shutil.copytree(root, damaged)
        budget = store.read_checkpoint(plan.checkpoint_id).budget
        leaf = digest_leaf(budget.digest)
        (damaged / "artifacts" / "sha256" / leaf[:2] / leaf).unlink()
        result = probe_restore(CheckpointStore(damaged), plan, backend, policy)
    results.append(
        R2Control(
            backend=kind,
            kind="missing_artifact",
            index=index,
            evidence=result,
            detected=result.first_failure == "integrity" and result.failure == "artifact_integrity",
        )
    )
    unsupported = ProbePlan.model_validate(
        {
            **plan.model_dump(),
            "required": (*plan.required, "process_memory"),
        }
    )
    try:
        probe_restore(store, unsupported, backend, policy)
    except CapabilityError:
        rejected = True
    else:
        rejected = False
    results.append(
        R2Control(
            backend=kind,
            kind="unsupported_component",
            index=index,
            detected=rejected,
        )
    )
    return tuple(results)


def _measure(
    stage: Path, kind: BackendKind, protocol: R2Protocol
) -> tuple[BackendPilot, tuple[R2Trial, ...], tuple[R2Control, ...], ProbePlan]:
    root = stage / kind
    start = perf_counter_ns()
    run_demo(root, RunConfig(backend=kind))
    setup = perf_counter_ns() - start
    store = CheckpointStore(root)
    history = load_fixture_history(root)
    plan = fixture_probe_plan(store, history)
    with TemporaryDirectory(prefix="r2-scratch-", dir=stage) as temporary:
        scratch = Path(temporary)
        backend = _backend(kind, scratch)
        trials = tuple(
            _positive_trial(kind, index, store, plan, backend) for index in range(protocol.trials)
        )
        controls = tuple(
            control
            for index in range(protocol.control_repeats)
            for control in _negative_controls(kind, index, root, plan, backend, scratch)
        )
    divergence = None
    replay_ns = matched = None
    if kind == "logical":
        start = perf_counter_ns()
        replay = replay_logical(root)
        replay_ns = perf_counter_ns() - start
        matched = replay.matched_actions if replay.verified else None
        divergence = replay_logical(
            root, requests=(Action(kind="write_report", method="sum"),)
        ).first_divergence
    pilot = BackendPilot(
        backend=kind,
        declared_components=plan.required,
        positive_trials=len(trials),
        false_rejections=sum(not trial.evidence.passed for trial in trials),
        negative_trials=len(controls),
        false_acceptances=sum(not control.detected for control in controls),
        sibling_mismatches=sum(not trial.sibling_unchanged for trial in trials),
        reference_setup_ns=setup,
        reference_file_bytes=sum(path.stat().st_size for path in root.rglob("*") if path.is_file()),
        restore_latency=_latency(tuple(trial.restore_ns for trial in trials)),
        probe_latency=_latency(tuple(trial.probe_ns for trial in trials)),
        first_replay_divergence=divergence,
        replay_ns=replay_ns,
        replay_matched_actions=matched,
    )
    return pilot, trials, controls, plan


def run_r2(output: Path, protocol: R2Protocol) -> R2Report:
    """Measure two controlled restore paths and retain individual probe observations."""
    with staged_output(output) as stage:
        store = ArtifactStore(stage)
        logical, logical_trials, logical_controls, logical_plan = _measure(
            stage, "logical", protocol
        )
        workspace, workspace_trials, workspace_controls, workspace_plan = _measure(
            stage, "workspace", protocol
        )
        pilots = (logical, workspace)
        divergence = logical.first_replay_divergence
        report = R2Report(
            protocol_id=identity(protocol),
            platform=platform.platform(),
            python=platform.python_version(),
            logical_cpus=os.cpu_count(),
            pilots=pilots,
            gate_passed=(
                all(
                    not (p.false_rejections or p.false_acceptances or p.sibling_mismatches)
                    for p in pilots
                )
                and logical.replay_matched_actions == 2
                and divergence is not None
                and divergence.layer == "request"
                and divergence.sequence == 4
            ),
        )
        store.write_named("protocol.json", data=encode(protocol))
        store.write_named("logical-plan.json", data=encode(logical_plan))
        store.write_named("workspace-plan.json", data=encode(workspace_plan))
        store.write_named(
            "trials.jsonl",
            data=b"".join(encode(row) + b"\n" for row in (*logical_trials, *workspace_trials)),
        )
        store.write_named(
            "negative-controls.jsonl",
            data=b"".join(encode(row) + b"\n" for row in (*logical_controls, *workspace_controls)),
        )
        store.write_named("report.json", data=encode(report))
    return report
