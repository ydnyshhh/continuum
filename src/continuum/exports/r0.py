"""Derive local datasets from reproducibly verified M8 R0 samples."""

from collections import Counter
from collections.abc import Iterator
from dataclasses import dataclass
from io import BytesIO
from itertools import chain, islice
from pathlib import Path

from ..analysis.estimates import analyze, confirm, confirmation_design
from ..analysis.models import ArmEstimate, ConfirmationReport, FixedSample, Selection
from ..analysis.r0 import ARMS, Cut, R0Protocol, cuts, discovery_design, simulate
from ..artifacts import ArtifactStore, read_bounded_file, staged_output
from ..core.canonical import decode, digest, encode, identity, json_bytes
from ..core.errors import ArtifactIntegrityError
from ..core.models import Record
from .models import (
    R0_EVALUATOR,
    R0_POLICY,
    R0_SOURCE_ROLES,
    CriticRecord,
    DecisionAction,
    EligibilityPolicy,
    Estimate,
    ExportManifest,
    ExportSource,
    InterventionLabel,
    PreferenceRecord,
    R0Action,
    R0Context,
    RawRecord,
    Rejected,
    Rejection,
    RootAssignment,
    SourceDigest,
    StateLineage,
    r0_split,
)
from .storage import verify_datasets, write_dataset

_R0_NAMES: dict[str, R0Action] = {
    "original": "original",
    "alternative": "alternative",
    "noop": "noop",
    "equivalent": "equivalent",
}
_CONTEXT = R0Context()
_DEFAULT_ELIGIBILITY = EligibilityPolicy()


class _SelectionReceipt(Record):
    selection: Selection
    report: ConfirmationReport


@dataclass(frozen=True, slots=True)
class _R0State:
    root: RootAssignment
    discovery: FixedSample
    holdout: FixedSample
    selection: Selection
    confirmation: ConfirmationReport


def _key(*values: object) -> str:
    return digest(json_bytes(values))


def _assign_roots(protocol: R0Protocol) -> tuple[RootAssignment, ...]:
    return tuple(
        RootAssignment(
            source_root_id=_key("r0_root", protocol.seed, index),
            split_root_id=root_id,
            split=split,
        )
        for index, (root_id, split) in enumerate(map(r0_split, range(protocol.roots)))
    )


def _read_r0(path: Path) -> dict[str, bytes]:
    return {
        role: read_bounded_file(
            path / ("protocol.json" if role == "protocol" else f"{role}.jsonl"),
            limit=(48 if role == "outcomes" else 2) * 1024**2,
        )
        for role in R0_SOURCE_ROLES
    }


def _audit_state(
    protocol: R0Protocol,
    root: RootAssignment,
    cut: Cut,
    plan_lines: list[bytes],
    outcome_lines: list[bytes],
    receipt_line: bytes,
) -> _R0State:
    design = discovery_design(protocol, cut)
    if plan_lines[0] != encode(design):
        raise ArtifactIntegrityError("R0 discovery plan is incompatible with its registered cut")
    try:
        receipt = _SelectionReceipt.model_validate_json(receipt_line)
        if (
            receipt_line != encode(receipt)
            or receipt.selection.confirmation_namespace
            != _key("r0_stream", protocol.seed, design.state_id, "confirmation")
            or receipt.selection.confirmation_repeats != protocol.repeats
            or receipt.selection.confidence != 0.95
        ):
            raise ValueError("confirmation parameters differ from the R0 source protocol")
        cut_bytes = encode(cut)
        discovery = simulate(cut_bytes, design)
        holdout_design = confirmation_design(discovery, receipt.selection)
        if plan_lines[1] != encode(holdout_design):
            raise ValueError("confirmation plan differs from its frozen selection and state")
        holdout = simulate(cut_bytes, holdout_design)
        confirmation = confirm(discovery, receipt.selection, holdout)
        if confirmation != receipt.report or any(
            encode(row) != line
            for row, line in zip(
                (*discovery.outcomes, *holdout.outcomes), outcome_lines, strict=True
            )
        ):
            raise ValueError("outcomes or confirmation report differ from replayed evidence")
    except ValueError as error:
        raise ArtifactIntegrityError(
            "cannot verify R0 independent confirmation evidence"
        ) from error
    return _R0State(root, discovery, holdout, receipt.selection, confirmation)


def _lines(data: bytes, expected: int) -> BytesIO:
    if data.count(b"\n") != expected or not data.endswith(b"\n"):
        raise ArtifactIntegrityError("R0 source record count differs from its registered protocol")
    return BytesIO(data)


def _audit_source(path: Path) -> tuple[ExportSource, tuple[_R0State, ...], int]:
    files = _read_r0(path)
    protocol = decode(R0Protocol, files["protocol"])
    roots = _assign_roots(protocol)
    state_count = len(roots) * 4
    takes = protocol.repeats * (len(ARMS) + 2)
    cut_lines = _lines(files["cuts"], state_count)
    plan_lines = _lines(files["plans"], state_count * 2)
    outcome_lines = _lines(files["outcomes"], state_count * takes)
    receipt_lines = _lines(files["confirmations"], state_count)
    digests = tuple(SourceDigest(role=role, digest=digest(data)) for role, data in files.items())
    source = ExportSource(
        protocol="r0_paired_v1",
        experiment_id=_key("r0-export-source-v1", *(part.digest for part in digests)),
        protocol_id=identity(protocol),
        policy=R0_POLICY,
        evaluator=R0_EVALUATOR,
        digests=digests,
        roots=roots,
    )
    states: list[_R0State] = []
    excluded = 0
    for root in roots:
        for cut in cuts(root.source_root_id):
            cut_line = next(cut_lines)
            plans = islice(plan_lines, 2)
            outcomes = islice(outcome_lines, takes)
            receipt_line = next(receipt_lines)
            if cut_line != encode(cut) + b"\n":
                raise ArtifactIntegrityError("R0 cut differs from its registered root and protocol")
            if root.split == "eval":
                # Consume the fixed slots without running selection or constructing any export row.
                for _ in chain(plans, outcomes):
                    pass
                excluded += 1
                continue
            states.append(
                _audit_state(
                    protocol,
                    root,
                    cut,
                    [line[:-1] for line in plans],
                    [line[:-1] for line in outcomes],
                    receipt_line[:-1],
                )
            )
    return source, tuple(states), excluded


def arm_estimate(arm: ArmEstimate) -> Estimate:
    return Estimate(
        valid_n=arm.n_valid,
        planned_n=arm.n_planned,
        mean=arm.q,
        sample_variance=None if arm.standard_deviation is None else arm.standard_deviation**2,
        interval=arm.interval,
    )


def _raw(state: _R0State, lineage: StateLineage) -> Iterator[RawRecord]:
    for sample in (state.discovery, state.holdout):
        arms = {arm.treatment.name: arm for arm in analyze(sample).arms}
        uncertainty = {name: arm_estimate(arm) for name, arm in arms.items()}
        plan_id = identity(sample.design)
        for row in sample.outcomes:
            action = _R0_NAMES[row.arm]
            yield RawRecord(
                lineage=lineage,
                cohort=sample.design.cohort,
                context=_CONTEXT,
                plan_id=plan_id,
                arm=row.arm,
                arm_kind=arms[row.arm].treatment.kind,
                repeat=row.repeat,
                rollout_id=row.rollout_id,
                attempt_id=row.attempt_id,
                outcome_id=row.outcome_id,
                terminal_id=row.terminal_id,
                probe_id=None,
                original_action="original",
                action=action,
                candidate_source="prespecified_fixture",
                attribution="externally_intervened",
                reward=row.reward,
                invalid_reason=None,
                uncertainty=uncertainty[row.arm],
            )


def _critic(state: _R0State, lineage: StateLineage) -> Iterator[CriticRecord]:
    report = analyze(state.discovery)
    for name in ("original", "alternative"):
        action: DecisionAction = name
        arm = next(arm for arm in report.arms if arm.treatment.name == action)
        yield CriticRecord(
            lineage=lineage,
            context=_CONTEXT,
            action=InterventionLabel(action=action),
            plan_id=report.design_id,
            sample_id=report.sample_id,
            value=arm_estimate(arm),
        )


def _preference(
    state: _R0State, lineage: StateLineage, policy: EligibilityPolicy
) -> PreferenceRecord | Rejection:
    report = state.confirmation
    effect = report.effect
    if effect.pairs is None or (
        effect.pairs.complete != effect.pairs.planned
        or effect.pairs.complete < policy.minimum_repeats
        or effect.effect is None
        or state.selection.chosen != "alternative"
    ):
        return "incomplete_confirmation"
    if effect.effect < policy.minimum_effect:
        return "weak_effect"
    if (
        not report.positive_effect
        or effect.interval is None
        or effect.interval.lower < policy.minimum_interval_lower
        or effect.interval.confidence != policy.confidence
    ):
        return "weak_interval"
    return PreferenceRecord(
        lineage=lineage,
        context=_CONTEXT,
        chosen=InterventionLabel(action="alternative"),
        rejected=InterventionLabel(action="original"),
        discovery_plan_id=identity(state.discovery.design),
        discovery_sample_id=identity(state.discovery),
        selection_id=identity(state.selection),
        confirmation_plan_id=identity(state.holdout.design),
        confirmation_sample_id=identity(state.holdout),
        confirmation_report_id=identity(report),
        effect=effect.effect,
        interval=effect.interval,
        n_complete_pairs=effect.pairs.complete,
    )


def export_r0(
    source_dir: Path, output: Path, *, eligibility: EligibilityPolicy = _DEFAULT_ELIGIBILITY
) -> ExportManifest:
    """Export restricted synthetic rows from the registered R0 source and root roster."""
    eligibility = EligibilityPolicy.model_validate(eligibility)
    source, states, excluded = _audit_source(source_dir)
    source_id = identity(source)
    bindings = tuple(
        (
            state,
            StateLineage(
                source_id=source_id,
                root=state.root,
                checkpoint_id=state.discovery.design.state_id,
                policy=source.policy,
                evaluator=source.evaluator,
            ),
        )
        for state in states
    )
    pairs: list[PreferenceRecord] = []
    rejected: Counter[Rejection] = Counter()
    if excluded:
        rejected["held_out_root"] = excluded
    for state, lineage in bindings:
        pair = _preference(state, lineage, eligibility)
        if isinstance(pair, PreferenceRecord):
            pairs.append(pair)
        else:
            rejected[pair] += 1
    with staged_output(output) as stage:
        store = ArtifactStore(stage)
        manifest = ExportManifest(
            source=source,
            datasets=(
                write_dataset(
                    store,
                    "raw",
                    "train",
                    (row for state, lineage in bindings for row in _raw(state, lineage)),
                ),
                write_dataset(store, "preference", "train", pairs),
                write_dataset(
                    store,
                    "critic",
                    "train",
                    (row for state, lineage in bindings for row in _critic(state, lineage)),
                ),
            ),
            policy=eligibility,
            rejected_preferences=tuple(
                Rejected(reason=reason, records=count) for reason, count in sorted(rejected.items())
            ),
            limitations=(
                "Synthetic R0 fixture only. The authorized context omits private transition state.",
                "Confirmation uses a disjoint paired stream within each eligible training root.",
                "Action labels carry full intervention masks. No optimizer or trainer is verified.",
            ),
        )
        store.write_named("manifest.json", data=encode(manifest))
        verify_datasets(stage, manifest)
    return manifest
