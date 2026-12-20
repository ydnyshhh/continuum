"""Prepare and rehearse a fully synthetic interruption in separate processes."""

import argparse
import json
from pathlib import Path
from typing import Literal, cast

from continuum.artifacts import read_bounded_file, staged_output, write_immutable_bytes
from continuum.campaign.offline_reconciliation import (
    RetainedAdmission,
    VerifiedDisposition,
    bind_offline_copy,
    reconcile_offline_admission,
)
from continuum.core.canonical import digest, encode, json_bytes
from continuum.core.errors import ArtifactIntegrityError, ConfigError
from continuum.core.models import Record
from continuum.execution import BranchSpec, Deadline, Experiment, Intervention, LocalStore
from continuum.v2 import encode_record, record_identity

from ._decision_diagnostic_fixture import (
    Action,
    HiddenEvaluator,
    PolicyFactory,
    Root,
    TaskDomain,
    roots,
)
from .decision_diagnostic import Control
from .judge_resume import (
    ArchivedBallot,
    Estimate,
    FixtureJudgeTransport,
    JudgePlan,
    JudgeResumeReport,
    Option,
    Phase,
    PhaseOutcome,
    RetainedPrefix,
    Source,
    Vote,
    judge_packet,
    judge_wire,
    resume_judge_panel,
)

type Scenario = Literal["held", "billing-only", "recovered", "invalid"]
_ACTORS = ("fixture-a", "fixture-b")


def _profiles() -> dict[str, Root]:
    return dict(zip(_ACTORS, roots(development=True)[:2], strict=True))


def _experiment(store: LocalStore, root: Root, identifier: str | None = None) -> Experiment:
    domain = TaskDomain(root)
    return Experiment(
        store, domain, PolicyFactory(domain), HiddenEvaluator(root), experiment_id=identifier
    )


def _record_source(store: LocalStore, actor: str, root: Root) -> Source:
    experiment = _experiment(store, root)
    with experiment.record(4) as source:
        proposal = source.propose()
        cut = source.capture(proposal)
        source.step(proposal)
        outcome = source.rollout()
        reference = source.outcome_ref
    if reference is None:
        raise ArtifactIntegrityError("synthetic source did not publish its outcome")
    domain = TaskDomain(root)
    options = tuple(
        Option(
            label=f"candidate-{index}",
            intervention=Intervention(
                kind="alternative",
                visibility="audit_only",
                payload=domain.registry.pack(domain.actions, Action(rule=rule)),
            ),
        )
        for index, rule in enumerate(root.choices(1)[1:], 1)
    )
    return Source(
        actor=actor,
        experiment=experiment.experiment_id,
        attempt=outcome.lineage.attempt_id,
        outcome=reference,
        cut=cut,
        options=options,
    )


def _vote(source: Source, *, invalid: bool = False) -> Vote:
    return Vote(
        pick="keep",
        values=tuple(
            Estimate(
                candidate=option.label,
                base=500,
                alternative=500,
                evidence=("absent-evidence" if invalid else "source-trace",),
            )
            for option in source.options
        ),
    )


def prepare_fixture(retained: Path) -> str:
    """Publish the frozen sources, original ballot, and consumed synthetic admission."""
    with staged_output(retained) as stage:
        store = LocalStore(stage / "runtime")
        profiles = _profiles()
        left = _record_source(store, _ACTORS[0], profiles[_ACTORS[0]])
        right = _record_source(store, _ACTORS[1], profiles[_ACTORS[1]])
        plan = JudgePlan(seed="synthetic-judge-panel", sources=(left, right), horizon=4)
        first, held, *_ = plan.slots()
        first_packet, _ = judge_packet(plan, right, first, {})
        held_packet, _ = judge_packet(plan, right, held, {})
        assert first_packet is not None and held_packet is not None
        wire_digest = digest(judge_wire(held, held_packet))
        admission = RetainedAdmission(
            ledger_digest=digest(b"synthetic judge ledger"),
            admission_digest=digest(json_bytes([held.key, wire_digest])),
            slot=held.key,
            client_request_id=f"req_{wire_digest[7:39]}",
            model=held.judge,
            wire_digest=wire_digest,
            reserved_microusd=1_000,
        )
        prefix = RetainedPrefix(
            plan=plan,
            prior=(
                ArchivedBallot(
                    slot=first,
                    wire_digest=digest(judge_wire(first, first_packet)),
                    response=encode(_vote(right)).decode(),
                ),
            ),
            held=admission,
        )
        wire = encode(prefix)
        write_immutable_bytes(stage / "prefix.json", wire)
        write_immutable_bytes(stage / "admission.json", encode_record(admission))
    return digest(wire)


def _phase(workspace: Path, phase: Phase, plan: JudgePlan) -> tuple[PhaseOutcome, ...]:
    # The controller publishes the stage seal before invoking either native phase.
    seal = workspace / ("trace-seal.json" if phase == "discovery" else "reference-seal.json")
    read_bounded_file(seal)
    store = LocalStore(workspace / "runtime")
    profiles = _profiles()
    results: list[PhaseOutcome] = []
    for source in plan.sources:
        experiment = _experiment(store, profiles[source.actor], source.experiment)
        arms = (
            ("original", Intervention(kind="original", visibility="audit_only")),
            *((option.label, option.intervention) for option in source.options),
        )
        for arm, intervention in arms:
            spec = BranchSpec(
                experiment_id=source.experiment,
                parent_cut=source.cut,
                intervention=intervention,
                policy=experiment.policy_spec.identity,
                evaluator=experiment.evaluator_descriptor.identity,
                replicate=0 if phase == "discovery" else 1000,
                action_limit=plan.horizon,
            )
            attempt = f"att_{record_identity(spec)[7:39]}"
            with experiment.fork_plan(
                store.put(spec), attempt_id=attempt, control=Control(Deadline.after(30))
            ) as branch:
                branch.rollout()
                outcome = branch.outcome_ref
            if outcome is None:
                raise ArtifactIntegrityError("synthetic branch did not publish an outcome")
            results.append(PhaseOutcome(actor=source.actor, arm=arm, reference=outcome))
    return tuple(results)


class _FixtureProof(Record):
    scenario: Literal["billing-only", "recovered", "invalid"]
    admission: RetainedAdmission
    ballot: str | None


def _proof(
    prefix: RetainedPrefix, scenario: Literal["billing-only", "recovered", "invalid"]
) -> bytes:
    return encode(
        _FixtureProof(
            scenario=scenario,
            admission=prefix.held,
            ballot=None
            if scenario == "billing-only"
            else encode(_vote(prefix.plan.sources[1], invalid=scenario == "invalid")).decode(),
        )
    )


def _verify_fixture(
    prefix: RetainedPrefix, admission: RetainedAdmission, raw: bytes
) -> VerifiedDisposition:
    proof = _FixtureProof.model_validate_json(raw)
    if proof.admission != admission or raw != _proof(prefix, proof.scenario):
        raise ConfigError("synthetic proof differs from its exact fixture admission")
    return VerifiedDisposition(
        admission=admission,
        status="final-charge",
        charged_microusd=118,
        completion=None if proof.ballot is None else proof.ballot.encode(),
    )


def rehearse_fixture(
    retained: Path, scratch: Path, output: Path, *, expected_prefix: str, scenario: Scenario
) -> JudgeResumeReport:
    """Attach a test-only disposition and replay as an independent offline run."""
    if scratch.resolve().is_relative_to(retained.resolve()):
        raise ConfigError("synthetic reconciliation scratch must exclude the retained fixture")
    wire = read_bounded_file(retained / "prefix.json")
    if digest(wire) != expected_prefix:
        raise ArtifactIntegrityError("synthetic prefix differs from its expected digest")
    prefix = RetainedPrefix.model_validate_json(wire)
    if encode(prefix) != wire:
        raise ArtifactIntegrityError("synthetic prefix is not canonical")
    copy = bind_offline_copy(retained / "admission.json", scratch, expected=prefix.held)

    def verify(admission: RetainedAdmission, proof: bytes) -> VerifiedDisposition:
        if scenario == "held":
            raise ConfigError("held scenario requires an unresolved synthetic copy")
        return _verify_fixture(prefix, admission, proof)

    if scenario != "held":
        reconcile_offline_admission(copy, _proof(prefix, scenario), verify=verify)
    sources = {source.actor: source for source in prefix.plan.sources}
    transport = FixtureJudgeTransport(
        {
            slot.key: encode(_vote(sources[slot.actor]))
            for slot in (*prefix.plan.slots(), *prefix.plan.slots(replay=True))
        }
    )
    return resume_judge_panel(
        retained,
        output,
        expected_prefix=expected_prefix,
        admission_copy=copy,
        verify=verify,
        transport=transport,
        run_phase=_phase,
    )


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    prepare = commands.add_parser("prepare", help="freeze a synthetic interrupted judge panel")
    prepare.add_argument("retained", type=Path)
    resume = commands.add_parser("resume", help="rehearse an independent offline continuation")
    resume.add_argument("retained", type=Path)
    resume.add_argument("scratch", type=Path)
    resume.add_argument("output", type=Path)
    resume.add_argument("--expected-prefix", required=True)
    resume.add_argument(
        "--scenario", choices=("held", "billing-only", "recovered", "invalid"), required=True
    )
    args = parser.parse_args()
    try:
        if args.command == "prepare":
            print(prepare_fixture(args.retained))
        else:
            report = rehearse_fixture(
                args.retained,
                args.scratch,
                args.output,
                expected_prefix=args.expected_prefix,
                scenario=cast(Scenario, args.scenario),
            )
            print(
                json.dumps(
                    {
                        "mode": report.mode,
                        "paid_dispatch_authorized": report.paid_dispatch_authorized,
                        "result": str(args.output / "result.json"),
                    }
                )
            )
    except (ArtifactIntegrityError, ConfigError) as error:
        print(f"Offline judge rehearsal refused. {error}")
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
