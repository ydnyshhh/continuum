"""Offline finite-state decision-credit fixture with a separate exact-value oracle."""

from fractions import Fraction
from hashlib import sha256
from math import fsum, sqrt
from pathlib import Path
from typing import Annotated, Literal

from pydantic import Field

from ..artifacts import staged_output
from ..core.canonical import decode, digest, encode, identity, json_bytes
from ..core.errors import ArtifactIntegrityError
from ..core.models import Digest, Reward, VersionedRecord
from .estimates import analyze, cluster_effect, confirm, confirmation_design, freeze_selection
from .models import (
    ClusterReport,
    FixedDesign,
    FixedSample,
    RawOutcome,
    Treatment,
)

Family = Literal["harmless", "delayed", "noise", "equivalent"]
Probability = Annotated[int, Field(ge=0, le=32)]
ARMS = (
    Treatment(name="original", kind="original", intervention_id=digest(b"r0/v1/original")),
    Treatment(name="alternative", kind="alternative", intervention_id=digest(b"r0/v1/alternate")),
    Treatment(name="noop", kind="noop_control", intervention_id=digest(b"r0/v1/noop")),
    Treatment(name="equivalent", kind="noop_control", intervention_id=digest(b"r0/v1/equivalent")),
)


class R0Protocol(VersionedRecord):
    roots: Annotated[int, Field(ge=1, le=50)] = 12
    repeats: Annotated[int, Field(ge=16, le=64)] = 64
    seed: int = 8279
    primary_max_q_mae: Annotated[float, Field(ge=0.10, le=0.10)] = 0.10

    def passes_gate(
        self,
        *,
        q_mae: float,
        negative_control_effect: float,
        invalid_outcomes: int,
        zero_effect_confirmations: int,
    ) -> bool:
        return (
            q_mae <= self.primary_max_q_mae
            and negative_control_effect == 0.0
            and invalid_outcomes == 0
            and zero_effect_confirmations == 0
        )


class Cut(VersionedRecord):
    root_id: Digest
    family: Family
    original_progress: Probability
    alternate_progress: Probability
    reward_after_progress: Probability
    reward_without_progress: Probability


class Terminal(VersionedRecord):
    rollout_id: Digest
    cut_id: Digest
    progressed: bool
    reward: Reward


class R0Report(VersionedRecord):
    protocol_id: Digest
    roots: int
    states: int
    observed_outcomes: int
    invalid_outcomes: int
    exact_q_mae: float
    exact_q_rmse: float
    exact_effect_mae: float
    maximum_negative_control_effect: float
    scored_holdouts: int
    confirmed_positive: int
    zero_effect_confirmations: int
    aggregate_effect: ClusterReport
    gate_passed: bool
    provider_calls: Literal[0] = 0


def _key(*values: object) -> str:
    return digest(json_bytes(values))


def cuts(root_id: str) -> tuple[Cut, ...]:
    return (
        Cut(
            root_id=root_id,
            family="harmless",
            original_progress=4,
            alternate_progress=28,
            reward_after_progress=20,
            reward_without_progress=20,
        ),
        Cut(
            root_id=root_id,
            family="delayed",
            original_progress=8,
            alternate_progress=24,
            reward_after_progress=32,
            reward_without_progress=0,
        ),
        Cut(
            root_id=root_id,
            family="noise",
            original_progress=16,
            alternate_progress=20,
            reward_after_progress=18,
            reward_without_progress=14,
        ),
        Cut(
            root_id=root_id,
            family="equivalent",
            original_progress=32,
            alternate_progress=32,
            reward_after_progress=32,
            reward_without_progress=0,
        ),
    )


def exact_q(cut: Cut, treatment: Treatment) -> Fraction:
    """Enumerate reward-producing paths through the two transition stages."""
    if treatment not in ARMS:
        raise ValueError("unknown R0 treatment")
    progress = cut.alternate_progress if treatment == ARMS[1] else cut.original_progress
    successful_paths = (
        (progress, cut.reward_after_progress),
        (32 - progress, cut.reward_without_progress),
    )
    return sum(
        (Fraction(first * second, 32 * 32) for first, second in successful_paths), Fraction()
    )


def simulate_rollout(
    cut_bytes: bytes, design: FixedDesign, arm: Treatment, repeat: int
) -> RawOutcome:
    """Restore one cut and advance a single registered arm and repeat slot."""
    restored = decode(Cut, cut_bytes)
    if (
        digest(cut_bytes) != design.state_id
        or restored.root_id != design.root_id
        or design.sampling != "paired"
        or arm not in ARMS
        or arm not in design.arms
        or not 0 <= repeat < design.repeats
    ):
        raise ArtifactIntegrityError("R0 restore or treatment differs from the frozen plan")
    plan_id = identity(design)
    rollout_id = _key("r0_rollout", plan_id, arm.name, repeat)
    # Two common random draws per matched slot, with distinct stage thresholds.
    draws = sha256(json_bytes(("r0_draws", design.sample_namespace, repeat))).digest()
    first_threshold = restored.alternate_progress if arm == ARMS[1] else restored.original_progress
    progressed = (draws[0] & 31) < first_threshold
    second_threshold = (
        restored.reward_after_progress if progressed else restored.reward_without_progress
    )
    terminal = Terminal(
        rollout_id=rollout_id,
        cut_id=design.state_id,
        progressed=progressed,
        reward=1 if (draws[1] & 31) < second_threshold else 0,
    )
    return RawOutcome(
        design_id=plan_id,
        arm=arm.name,
        repeat=repeat,
        rollout_id=rollout_id,
        attempt_id="att_" + _key("r0_attempt", rollout_id).split(":")[1][:32],
        outcome_id=_key("r0_outcome", identity(terminal)),
        reward=terminal.reward,
        terminal_id=identity(terminal),
        charged_actions=2,
    )


def simulate(cut_bytes: bytes, design: FixedDesign) -> FixedSample:
    if design.sampling != "paired":
        raise ValueError("R0 uses prespecified common exogenous draws")
    return FixedSample(
        design=design,
        outcomes=tuple(
            simulate_rollout(cut_bytes, design, arm, repeat)
            for arm in design.arms
            for repeat in range(design.repeats)
        ),
    )


def discovery_design(protocol: R0Protocol, cut: Cut) -> FixedDesign:
    cut_id = identity(cut)
    return FixedDesign(
        root_id=cut.root_id,
        state_id=cut_id,
        protocol_id=identity(protocol),
        source_plan_id=_key("r0_discovery", identity(protocol), cut_id),
        sample_namespace=_key("r0_stream", protocol.seed, cut_id, "discovery"),
        cohort="discovery",
        sampling="paired",
        evidence_scope="synthetic_fixture",
        arms=ARMS,
        repeats=protocol.repeats,
    )


def run_r0(output: Path, protocol: R0Protocol) -> R0Report:
    """Execute the deterministic R0 milestone fixture and preserve its raw evidence."""
    samples: list[FixedSample] = []
    q_errors: list[float] = []
    effect_errors: list[float] = []
    control_errors: list[float] = []
    n_holdout = n_confirmed = n_false_positive = n_outcomes = n_invalid = 0
    with staged_output(output) as stage:
        (stage / "protocol.json").write_bytes(encode(protocol))
        with (
            (stage / "plans.jsonl").open("xb") as plans,
            (stage / "cuts.jsonl").open("xb") as snapshots,
            (stage / "outcomes.jsonl").open("xb") as outcomes,
            (stage / "exact.jsonl").open("xb") as exact_results,
            (stage / "confirmations.jsonl").open("xb") as confirmations,
        ):
            for root in range(protocol.roots):
                for cut in cuts(_key("r0_root", protocol.seed, root)):
                    cut_bytes = encode(cut)
                    snapshots.write(cut_bytes + b"\n")
                    design = discovery_design(protocol, cut)
                    plans.write(encode(design) + b"\n")
                    discovery = simulate(cut_bytes, design)
                    samples.append(discovery)
                    estimated = analyze(discovery)
                    truth = {arm.name: exact_q(cut, arm) for arm in design.arms}
                    exact_results.write(
                        json_bytes(
                            {
                                "design_id": identity(design),
                                "q": {arm: str(value) for arm, value in truth.items()},
                            }
                        )
                        + b"\n"
                    )
                    for arm in estimated.arms:
                        if arm.q is None:
                            raise RuntimeError("R0 unexpectedly produced no valid arm data")
                        q_errors.append(arm.q - float(truth[arm.treatment.name]))
                    effect_truth = truth["alternative"] - truth["original"]
                    for effect in estimated.effects:
                        if effect.effect is None:
                            raise RuntimeError("R0 unexpectedly produced no complete pairs")
                        if effect.alternative == "alternative":
                            effect_errors.append(effect.effect - float(effect_truth))
                        else:
                            control_errors.append(abs(effect.effect))
                    selection = freeze_selection(
                        discovery,
                        confirmation_namespace=_key(
                            "r0_stream", protocol.seed, design.state_id, "confirmation"
                        ),
                        confirmation_repeats=protocol.repeats,
                    )
                    holdout_design = confirmation_design(discovery, selection)
                    plans.write(encode(holdout_design) + b"\n")
                    holdout = simulate(cut_bytes, holdout_design)
                    confirmation = confirm(discovery, selection, holdout)
                    confirmations.write(
                        json_bytes(
                            {
                                "selection": selection.model_dump(mode="json"),
                                "report": confirmation.model_dump(mode="json"),
                            }
                        )
                        + b"\n"
                    )
                    n_holdout += 1
                    n_confirmed += confirmation.positive_effect and effect_truth > 0
                    n_false_positive += confirmation.positive_effect and effect_truth == 0
                    for row in (*discovery.outcomes, *holdout.outcomes):
                        outcomes.write(encode(row) + b"\n")
                        n_outcomes += 1
                        n_invalid += row.invalid_reason is not None
        q_mae = fsum(map(abs, q_errors)) / len(q_errors)
        control = max(control_errors)
        result = R0Report(
            protocol_id=identity(protocol),
            roots=protocol.roots,
            states=len(samples),
            observed_outcomes=n_outcomes,
            invalid_outcomes=n_invalid,
            exact_q_mae=q_mae,
            exact_q_rmse=sqrt(fsum(x**2 for x in q_errors) / len(q_errors)),
            exact_effect_mae=fsum(map(abs, effect_errors)) / len(effect_errors),
            maximum_negative_control_effect=control,
            scored_holdouts=n_holdout,
            confirmed_positive=n_confirmed,
            zero_effect_confirmations=n_false_positive,
            aggregate_effect=cluster_effect(tuple(samples), "alternative", seed=protocol.seed),
            gate_passed=protocol.passes_gate(
                q_mae=q_mae,
                negative_control_effect=control,
                invalid_outcomes=n_invalid,
                zero_effect_confirmations=n_false_positive,
            ),
        )
        (stage / "report.json").write_bytes(encode(result))
    return result
