"""Audit retained fidelity, allocation, and systems studies before synthesis."""

from collections import Counter, defaultdict
from pathlib import Path
from typing import Annotated, Literal

from pydantic import BaseModel, ConfigDict, Field

from ..analysis.allocation import POLICIES, Candidate, PolicyName
from ..analysis.r3 import (
    Phase,
    PolicyResult,
    R3Protocol,
    R3Report,
    Reference,
    RootResult,
    TrialCost,
    TrialPair,
    summarize_policy,
)
from ..artifacts import ArtifactStore
from ..container_fixture import audit_container_fixture
from ..core.canonical import decode, encode, identity
from ..core.errors import ArtifactIntegrityError
from ..core.models import AttemptId, Digest, Record
from ..integrations._sdk import require_sdk
from ..run import Experiment, verify_run
from ..validation.pilot import R2Control, R2Protocol, R2Report, R2Trial
from ..vm_fixture import audit as audit_vm
from .records import file_sha, rows


def audit_fidelity(
    m9: Path, containers: tuple[Path, ...], browser: Path, vm: Path, *, minimum: int
) -> dict[str, object]:
    logical = decode(R2Report, (m9 / "report.json").read_bytes())
    protocol = decode(R2Protocol, (m9 / "protocol.json").read_bytes())
    positives = tuple(rows(m9 / "trials.jsonl", R2Trial))
    controls = tuple(rows(m9 / "negative-controls.jsonl", R2Control))
    pilot_names = {row.backend for row in logical.pilots}
    if (
        not logical.gate_passed
        or logical.protocol_id != identity(protocol)
        or pilot_names != {"logical", "workspace"}
        or len(logical.pilots) != 2
        or protocol.trials < minimum
        or len(positives) != 2 * protocol.trials
        or len(controls) != 2 * protocol.control_repeats * 6
    ):
        raise ArtifactIntegrityError("R2 logical and workspace pilot denominator or gate failed")
    for pilot in logical.pilots:
        reference = m9 / pilot.backend
        experiment = decode(Experiment, (reference / "experiment.json").read_bytes())
        verify_run(reference, experiment.experiment_id)
        admitted = [item for item in positives if item.backend == pilot.backend]
        rejected = [item for item in controls if item.backend == pilot.backend]
        if (
            len(admitted) != pilot.positive_trials
            or len(rejected) != pilot.negative_trials
            or len({item.index for item in admitted}) != len(admitted)
            or len({(item.kind, item.index) for item in rejected}) != len(rejected)
            or not all(item.evidence.passed and item.sibling_unchanged for item in admitted)
            or not all(
                item.detected and (item.evidence is None or not item.evidence.passed)
                for item in rejected
            )
            or pilot.false_rejections
            or pilot.false_acceptances
            or pilot.sibling_mismatches
        ):
            raise ArtifactIntegrityError("R2 raw probe decisions differ from their pilot")
    container_reports = [audit_container_fixture(root) for root in containers]
    if (
        not container_reports
        or len({report.experiment_id for report in container_reports}) != len(container_reports)
        or any((report.n_valid, report.n_invalid) != (8, 0) for report in container_reports)
    ):
        raise ArtifactIntegrityError("R2 container comparisons are invalid or duplicated")
    valid_continuations = sum(report.n_valid for report in container_reports)
    browser_metrics = _audit_browser(browser, minimum)
    vm_report = audit_vm(vm)
    if len(vm_report.trials) < minimum:
        raise ArtifactIntegrityError("R2 native VM pilot is under the registered denominator")
    return {
        "logical_workspace": logical.model_dump(mode="json"),
        "container": {
            "valid_continuations": valid_continuations,
            "invalid_continuations": sum(report.n_invalid for report in container_reports),
            "experiment_ids": [report.experiment_id for report in container_reports],
            "meets_declared_positive_denominator": valid_continuations >= minimum,
        },
        "browser": browser_metrics,
        "vm": {
            "platform": vm_report.platform,
            "matched_native_snapshots": len(vm_report.trials),
            "disk_only_divergences": len(vm_report.trials),
            "first_divergence": "initial_serial_state",
            "artifact_bytes": vm_report.artifact_bytes,
        },
        "report_digests": {
            label: file_sha(path / "report.json")
            for label, path in (
                ("m9", m9),
                ("browser", browser),
                ("vm", vm),
                *((f"container_{index}", path) for index, path in enumerate(containers, 1)),
            )
        },
    }


def _audit_browser(root: Path, minimum: int) -> dict[str, object]:
    from ..browser_fixture.records import PLAYWRIGHT_VERSION

    require_sdk("playwright", PLAYWRIGHT_VERSION, "browser")
    from ..browser_fixture.cut import load_cut
    from ..browser_fixture.pilot import PilotReport, StateObservation

    report = decode(PilotReport, (root / "report.json").read_bytes())
    store = ArtifactStore(root)
    if (
        len(report.trials) < minimum
        or len({trial.trial for trial in report.trials}) != len(report.trials)
        or not report.missing_participant_rejected
        or not report.stale_participant_rejected
        or report.composite_passed != len(report.trials)
        or report.storage_only_detected != len(report.trials)
        or report.siblings_unchanged != len(report.trials)
    ):
        raise ArtifactIntegrityError("R2 composite pilot denominator or reported gate failed")
    for trial in report.trials:
        cut = load_cut(store, trial.cut)
        expected = StateObservation(
            generation=cut.manifest.epoch.generation,
            database=cut.database.state,
            queue=cut.queue.state,
            browser=cut.browser.state,
        )
        saved_queue = expected.queue.pending
        transition = trial.post_transition
        if (
            expected != trial.expected
            or expected != trial.composite
            or cut.manifest.build != report.build
            or trial.expected_digest != identity(expected)
            or trial.composite_digest != identity(trial.composite)
            or trial.storage_only_digest != identity(trial.storage_only)
            or trial.storage_only.browser.profile != expected.browser.profile
            or trial.storage_only.browser.app != expected.browser.app
            or trial.storage_only.queue != expected.queue
            or trial.storage_only.database.title == expected.database.title
            or not trial.sibling_unchanged
            or not saved_queue
            or transition.queue.pending != saved_queue[1:]
            or transition.generation != expected.generation + 1
            or transition.database.reserved != expected.database.reserved + saved_queue[0].quantity
        ):
            raise ArtifactIntegrityError(
                "R2 composite or negative/probe observation does not match"
            )
    for store_, ref in (
        (ArtifactStore(root / "missing-database"), report.missing_cut),
        (store, report.stale_cut),
    ):
        try:
            load_cut(store_, ref)
        except ArtifactIntegrityError:
            pass
        else:
            raise ArtifactIntegrityError("R2 composite negative manifest unexpectedly loaded")
    return {
        "host": report.host,
        "build": report.build.model_dump(mode="json"),
        "composite_restores": report.composite_passed,
        "storage_only_divergences": report.storage_only_detected,
        "first_divergence": "database",
        "sibling_checks": report.siblings_unchanged,
        "capture": report.capture_timing.model_dump(mode="json"),
        "composite_restore": report.composite_restore_timing.model_dump(mode="json"),
        "probe": report.probe_timing.model_dump(mode="json"),
    }


def _rebuild_policy_summaries(
    root: Path,
    protocol: R3Protocol,
    costs: tuple[TrialCost, ...],
    root_state_counts: Counter[str],
) -> tuple[PolicyResult, ...]:
    expected = {
        (cost.phase, cost.policy, cost.seed, root_id)
        for cost in costs
        for root_id in root_state_counts
    }
    root_groups: dict[tuple[Phase, PolicyName], list[RootResult]] = defaultdict(list)
    for record in rows(root / "roots.jsonl", RootResult):
        key = (record.phase, record.policy, record.seed, record.root_id)
        if key not in expected or record.states != root_state_counts[record.root_id]:
            raise ArtifactIntegrityError("R3 root result differs from the registered root roster")
        expected.remove(key)
        root_groups[(record.phase, record.policy)].append(record)
    if expected:
        raise ArtifactIntegrityError("R3 root result roster is incomplete")

    cost_groups: dict[tuple[Phase, PolicyName], list[TrialCost]] = defaultdict(list)
    for cost in costs:
        cost_groups[(cost.phase, cost.policy)].append(cost)
    phases: tuple[Phase, ...] = ("offline", "fresh")
    return tuple(
        summarize_policy(
            root_groups[(phase, policy)],
            cost_groups[(phase, policy)],
            root_groups[(phase, "uniform")],
            protocol,
        )
        for phase in phases
        for policy in POLICIES
    )


def audit_allocation(root: Path, protocol_id: str, reference_id: str) -> dict[str, object]:
    report = decode(R3Report, (root / "report.json").read_bytes())
    protocol = decode(R3Protocol, (root / "protocol.json").read_bytes())
    names = {
        "candidates.jsonl",
        "confirmations.jsonl",
        "costs.jsonl",
        "cuts.jsonl",
        "designs.jsonl",
        "pairs.jsonl",
        "protocol.json",
        "reference.jsonl",
        "roots.jsonl",
        "selections.jsonl",
    }
    if (
        not report.complete_protocol
        or report.reference_id != reference_id
        or report.protocol_id != protocol_id
        or identity(protocol) != protocol_id
        or report.evidence.get("reference.jsonl") != reference_id
        or set(report.evidence) != names
        or any(report.evidence[name] != file_sha(root / name) for name in names)
    ):
        raise ArtifactIntegrityError("R3 protocol, frozen reference or evidence digest changed")
    reference = tuple(rows(root / "reference.jsonl", Reference))
    reference_roots = {row.state_id: row.root_id for row in reference}
    root_state_counts = Counter(reference_roots.values())
    if (
        len(reference_roots) != len(reference)
        or len(reference_roots) != report.states
        or len(root_state_counts) != report.roots
        or report.roots != protocol.roots
    ):
        raise ArtifactIntegrityError("R3 reference census differs from the report or protocol")
    candidate_cost: dict[str, int] = {}
    for candidate in rows(root / "candidates.jsonl", Candidate):
        if (
            candidate.state_id in candidate_cost
            or reference_roots.get(candidate.state_id) != candidate.root_id
        ):
            raise ArtifactIntegrityError("R3 candidate differs from the frozen reference roster")
        candidate_cost[candidate.state_id] = candidate.pair_cost
    if candidate_cost.keys() != reference_roots.keys():
        raise ArtifactIntegrityError("R3 candidate roster is incomplete")
    observed: Counter[tuple[str, str, int, str, str]] = Counter()
    for pair in rows(root / "pairs.jsonl", TrialPair):
        cohort = "reference" if pair.decision.reason == "fixed_confirmation" else "discovery"
        if (
            pair.original.design_id != pair.design_id
            or pair.alternative.design_id != pair.design_id
            or pair.original.arm != "original"
            or pair.alternative.arm != "alternative"
            or pair.original.repeat != pair.decision.repeat
            or pair.alternative.repeat != pair.decision.repeat
            or pair.original.charged_actions != 2
            or pair.alternative.charged_actions != 2
            or candidate_cost.get(pair.decision.state_id) != pair.decision.cost
        ):
            raise ArtifactIntegrityError("R3 raw arm charge differs from its recorded decision")
        key = (pair.phase, pair.policy, pair.seed, cohort)
        observed[(*key, "attempts")] += 2
        observed[(*key, "invalid")] += sum(
            item.invalid_reason is not None for item in (pair.original, pair.alternative)
        )
        observed[(*key, "charged")] += pair.decision.cost
    costs = tuple(rows(root / "costs.jsonl", TrialCost))
    registered_trials = {
        (phase, policy, seed)
        for phase, n in (("offline", protocol.allocation_seeds), ("fresh", protocol.fresh_seeds))
        for policy in POLICIES
        for seed in range(n)
    }
    if len(costs) != len(registered_trials):
        raise ArtifactIntegrityError("R3 cost ledger is incomplete")
    for record in costs:
        key = (record.phase, record.policy, record.seed)
        if key not in registered_trials:
            raise ArtifactIntegrityError("R3 cost record is duplicated or unregistered")
        registered_trials.remove(key)
        for cohort, expected in (
            (
                "discovery",
                (
                    record.discovery_attempts,
                    record.discovery_invalid,
                    record.discovery_rollout_units,
                ),
            ),
            (
                "reference",
                (
                    record.confirmation_attempts,
                    record.confirmation_invalid,
                    record.confirmation_rollout_units,
                ),
            ),
        ):
            active = tuple(
                observed.pop((*key, cohort, kind), 0) for kind in ("attempts", "invalid", "charged")
            )
            if active != expected:
                raise ArtifactIntegrityError("R3 raw slot cost disagrees with the trial ledger")
        if (
            record.discovery_budget != protocol.roots * protocol.discovery_budget_per_root
            or record.candidate_units + record.discovery_rollout_units != record.discovery_budget
            or record.confirmation_rollout_units > record.confirmation_budget
        ):
            raise ArtifactIntegrityError("R3 trial did not meet its fixed budget or cap")
    if observed:
        raise ArtifactIntegrityError("R3 unregistered raw trial slots")
    summaries = _rebuild_policy_summaries(root, protocol, costs, root_state_counts)
    if summaries != report.report:
        raise ArtifactIntegrityError("R3 policy summaries differ from verified evidence")
    return {
        "source_report": file_sha(root / "report.json"),
        "protocol": protocol.model_dump(mode="json"),
        "reference_id": report.reference_id,
        "discovery_slots": sum(row.discovery_attempts for row in costs),
        "discovery_invalid": sum(row.discovery_invalid for row in costs),
        "confirmation_slots": sum(row.confirmation_attempts for row in costs),
        "confirmation_invalid": sum(row.confirmation_invalid for row in costs),
        "candidate_units": sum(row.candidate_units for row in costs),
        "discovery_rollout_units": sum(row.discovery_rollout_units for row in costs),
        "confirmation_rollout_units": sum(row.confirmation_rollout_units for row in costs),
        "provider_calls": report.provider_calls,
        "comparisons": [item.model_dump(mode="json") for item in summaries],
    }


class WorkspaceTrial(BaseModel):
    model_config = ConfigDict(strict=True)
    workers: int
    valid: int
    invalid: int
    attempts: int
    failed: int
    duplicate_commits: int
    spent_actions: int
    provider_calls: int
    unresolved_actions: int
    raw_jobs_digest: Digest
    claim_to_commit_ms: dict[str, float]
    gate_passed: bool


class WorkspaceSweep(BaseModel):
    model_config = ConfigDict(strict=True)
    worker_counts: tuple[int, ...]
    protocol_digest: Digest
    trials: tuple[WorkspaceTrial, ...]
    gate_passed: bool


class WorkspaceJob(Record):
    attempt_id: AttemptId
    rollout_id: Digest
    result_digest: Digest
    charged_actions: Annotated[int, Field(ge=0)]
    claim_to_commit_ms: Annotated[float, Field(ge=0, allow_inf_nan=False)]
    status: Literal["completed", "invalid"]


def audit_workspace(root: Path, workers: tuple[int, ...], jobs: int) -> dict[str, object]:
    report = WorkspaceSweep.model_validate_json((root / "report.json").read_bytes())
    if (
        not report.gate_passed
        or report.worker_counts != workers
        or tuple(row.workers for row in report.trials) != workers
        or report.protocol_digest != file_sha(root / "protocol.json")
    ):
        raise ArtifactIntegrityError("R6 workspace trials differ from the frozen sweep")
    seen: set[str] = set()
    for trial in report.trials:
        path = root / f"workers-{trial.workers}.jsonl"
        if file_sha(path) != trial.raw_jobs_digest:
            raise ArtifactIntegrityError("R6 workspace job stream digest changed")
        times: list[float] = []
        spent = 0
        with path.open("rb") as stream:
            for line in stream:
                row = WorkspaceJob.model_validate_json(line)
                if (
                    line != encode(row) + b"\n"
                    or row.status != "completed"
                    or {row.attempt_id, row.rollout_id, row.result_digest} & seen
                ):
                    raise ArtifactIntegrityError("R6 workspace job stream is invalid or duplicated")
                seen.update((row.attempt_id, row.rollout_id, row.result_digest))
                times.append(row.claim_to_commit_ms)
                spent += row.charged_actions
        times.sort()
        if (
            not trial.gate_passed
            or len(times) != jobs
            or trial.valid != jobs
            or trial.attempts != jobs
            or trial.spent_actions != spent
            or trial.invalid
            or trial.failed
            or trial.duplicate_commits
            or trial.provider_calls
            or trial.unresolved_actions
        ):
            raise ArtifactIntegrityError("R6 workspace jobs or durable charges differ from report")
        if trial.claim_to_commit_ms != {
            f"p{point}": round(times[int((len(times) - 1) * point / 100)], 3)
            for point in (50, 95, 99)
        }:
            raise ArtifactIntegrityError("R6 workspace latency percentiles differ from raw jobs")
    return {
        "workers": list(workers),
        "jobs_per_trial": jobs,
        "source_report": file_sha(root / "report.json"),
        "source_protocol": report.protocol_digest,
        "audited_raw_jobs": jobs * len(workers),
        "provider_calls": 0,
    }
