"""Freeze and independently reopen an offline, zero-authorization research plan."""

import argparse
import platform
import sys
import tomllib
from datetime import datetime
from decimal import Decimal
from pathlib import Path
from typing import Annotated, Literal, Self

from pydantic import Field, StringConstraints, ValidationError, model_validator

from ..artifacts import ArtifactStore, read_bounded_file, staged_output
from ..campaign.monetary import Tariff
from ..core.canonical import decode, digest, encode, identity, json_bytes
from ..core.errors import ArtifactIntegrityError, ContinuumError
from ..core.models import Digest, Name, Record, VersionedRecord
from ..v2._json import read_json_object
from .records import file_sha

type ModelId = Literal["moonshotai/kimi-k3", "z-ai/glm-5.4", "deepseek/deepseek-v4.1-flash-1017"]
type CanaryVariant = Literal["glm-deepseek-canary"]
type Stage = Literal["canary", "exploratory"]
type Phase = Literal["source", "restore-control", "discovery", "reference", "judge"]
type Arm = Literal["original", "alternative-a", "alternative-b"]
type Family = Literal["calculator", "record-lookup", "boundary-repair", "data-processing"]
type Blocker = Literal[
    "kimi-hosted-route-unverified",
    "glm-hosted-route-unverified",
    "hosted-capabilities-incomplete",
    "tariff-above-planning-rate",
    "account-inference-entitlement-unverified",
    "billed-token-bound-unverified",
    "provider-tool-continuation-unverified",
    "source-cut-campaign-binding-unverified",
    "owner-approval-required",
]
type Commit = Annotated[str, StringConstraints(pattern=r"^[0-9a-f]{40}$")]
type ShortText = Annotated[str, Field(min_length=1, max_length=240)]

MODELS: tuple[ModelId, ModelId] = ("moonshotai/kimi-k3", "z-ai/glm-5.4")
CANARY_MODELS: tuple[ModelId, ModelId] = ("z-ai/glm-5.4", "deepseek/deepseek-v4.1-flash-1017")
CANARY_VARIANT: CanaryVariant = "glm-deepseek-canary"
CANARY_ROOT_IDENTITIES = (
    "sha256:f59d3f08e60d26315279c7edc4cc78a3d6377b0fba2d3a22c671715090f0e93e",
    "sha256:89784e580013a0ab1c4407cf50c6af74422145f982aa82618436cc5a1ae1304d",
)
ARMS: tuple[Arm, Arm, Arm] = ("original", "alternative-a", "alternative-b")
STAGES: tuple[Stage, Stage] = ("canary", "exploratory")
SOURCE_CALLS = 6
BRANCH_CALLS = 3
INPUT_MAX = 6_000
OUTPUT_MAX = 2_000
MICRO = 1_000_000
INPUT_LIMIT = 64 * 1024
SLOT_LIMIT = 512 * 1024
REQUIRED_PARAMETERS = frozenset({"max_tokens", "tools", "tool_choice"})
MEMBERS = {"plan.json", "slots.jsonl", "design.toml", "catalog.json"}


class Root(Record):
    name: Name
    stage: Stage
    family: Family
    generator: Name
    seed: Annotated[int, Field(ge=0, le=2**32 - 1)]
    public_inputs: Annotated[tuple[ShortText, ...], Field(min_length=1, max_length=8)]
    tool_contract: Annotated[tuple[ShortText, ...], Field(min_length=1, max_length=8)]
    evaluator: ShortText
    candidate_rule: ShortText

    def root_identity(self) -> str:
        return digest(json_bytes((self.generator, self.seed, self.public_inputs)))


class _Design(VersionedRecord):
    study: Literal["r1b-live"]
    provider: Literal["prime-hosted"]
    paid_requests_authorized: Literal[False]
    approved_microusd: Annotated[int, Field(ge=0, le=0)]
    ordering_seed: Annotated[int, Field(ge=0, le=2**32 - 1)]
    models: tuple[ModelId, ModelId]


class Design(_Design):
    roots: Annotated[tuple[Root, ...], Field(min_length=4, max_length=4)]

    @model_validator(mode="after")
    def check_registered_roster(self) -> Self:
        if self.models != MODELS:
            raise ValueError("only the exact registered pair is eligible")
        if (
            len({root.name for root in self.roots}) != 4
            or len({root.root_identity() for root in self.roots}) != 4
        ):
            raise ValueError("root identities and aliases must be unique across stages")
        expected = {
            ("canary", "calculator"),
            ("canary", "record-lookup"),
            ("exploratory", "boundary-repair"),
            ("exploratory", "data-processing"),
        }
        if {(root.stage, root.family) for root in self.roots} != expected:
            raise ValueError("root roster differs from the registered stages")
        return self


class CanaryDesign(_Design):
    variant: CanaryVariant
    roots: tuple[Root, Root]

    @model_validator(mode="after")
    def check_registered_canary(self) -> Self:
        if self.models != CANARY_MODELS:
            raise ValueError("only the exact amended canary pair is eligible")
        if tuple(identity(root) for root in self.roots) != CANARY_ROOT_IDENTITIES:
            raise ValueError("amended canary requires the two unchanged development fixtures")
        return self


class Source(Record):
    revision: Commit
    lock_sha256: Digest
    wheel_sha256: Digest
    specification_sha256: Digest
    python_implementation: ShortText
    python_version: ShortText


class ObservedTariff(Record):
    input_usd_per_mtok: Annotated[Decimal, Field(ge=0, max_digits=16, decimal_places=6)]
    output_usd_per_mtok: Annotated[Decimal, Field(ge=0, max_digits=16, decimal_places=6)]
    cache_read_usd_per_mtok: Annotated[Decimal, Field(ge=0)] | None
    cache_write_usd_per_mtok: Annotated[Decimal, Field(ge=0)] | None


class ObservedModel(Record):
    id: ModelId
    serving: Literal["gateway", "hosted"]
    pricing: ObservedTariff | None
    context_window: Annotated[int, Field(gt=0)] | None
    max_output_tokens: Annotated[int, Field(gt=0)] | None
    tool_and_sampling_parameters: Annotated[tuple[Name, ...], Field(max_length=64)] | None
    reasoning_efforts: Annotated[tuple[Name, ...], Field(max_length=16)] | None
    default_reasoning_effort: Name | None
    tier: None
    revision: None


class Catalog(VersionedRecord):
    published_endpoint: Literal["https://api.pinference.ai/api/v1/models"]
    observed_at_ist: Annotated[
        str, StringConstraints(pattern=r"^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\.\d{7}\+05:30$")
    ]
    direct_and_cli_agree: Literal[True]
    authenticated_catalog_http_status: Literal[200]
    catalog_row_count: Annotated[int, Field(ge=2, le=20_000)]
    direct_readback_sha256: Digest
    agreeing_recheck_sha256: Digest
    agreeing_recheck_at_ist: Annotated[
        str, StringConstraints(pattern=r"^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\.\d{7}\+05:30$")
    ]
    targets: Annotated[tuple[ObservedModel, ...], Field(max_length=2)]

    @model_validator(mode="after")
    def unique_ids(self) -> Self:
        if len({entry.id for entry in self.targets}) != len(self.targets):
            raise ValueError("catalog model identity is ambiguous")
        if datetime.fromisoformat(self.agreeing_recheck_at_ist) <= datetime.fromisoformat(
            self.observed_at_ist
        ):
            raise ValueError("catalog recheck must follow the initial observation")
        return self


class _StageSummary(Record):
    stage: Stage
    proposed_cap_microusd: int
    approved_cap_microusd: Literal[0] = 0
    request_admissions_per_model: int
    request_admissions: int
    source_traces: int
    cut_slots: int
    continuations: int
    judge_requests: int
    maximum_input_tokens: int
    maximum_billed_output_tokens: int
    verified_dual_hosted_exposure_microusd: None = None
    proposed_concurrency_per_model: Literal[1] = 1
    proposed_wall_seconds: int


class StageSummary(_StageSummary):
    illustrative_kimi_microusd: int
    illustrative_glm_microusd: int
    illustrative_total_microusd: int


class CanaryQuote(Record):
    model: ModelId
    conservative_input_microusd_per_million: int
    catalog_output_microusd_per_million: int
    conditional_token_only_microusd_per_request: int
    conditional_token_only_microusd: int


class CanaryStageSummary(_StageSummary):
    quotes: tuple[CanaryQuote, CanaryQuote]
    conditional_token_only_total_microusd: int


class _ContinuationProtocol(Record):
    source_actions: Literal[6] = 6
    continuation_actions_including_forced: Literal[4] = 4
    input_admission_tokens: Literal[6000] = INPUT_MAX
    output_admission_tokens_including_reasoning: Literal[2000] = OUTPUT_MAX
    canary_cuts_per_trace: Literal[1] = 1
    response_choices: Literal[1] = 1
    maximum_tool_calls_per_response: Literal[1] = 1
    streaming: Literal[False] = False
    mode: Literal["independent-arm-draws"] = "independent-arm-draws"
    intervention: str = (
        "Both original and alternative are controller-forced after fresh restore. "
        "Use the lesser of four actions and the remaining source budget. Count the first "
        "action and exclude its rejected proposal from accepted prefix."
    )


class Protocol(_ContinuationProtocol):
    exploratory_cuts_per_trace: Literal[2] = 2
    exploratory_discovery_repeats: Literal[2] = 2
    exploratory_reference_repeats: Literal[4] = 4
    exploratory_valid_slots_target_percent: Literal[90] = 90
    near_tie_thousandths: Literal[100] = 100
    sampling_settings: Literal["awaiting-model-specific-canary"] = "awaiting-model-specific-canary"
    primary: Literal["equal-root-weighted-top-one-fractional-credit"] = (
        "equal-root-weighted-top-one-fractional-credit"
    )
    calibration: str = (
        "Descriptive exploratory pilot. Preserve all planned/eligible/valid denominators. "
        "Propagate tie and reference uncertainty. No significance or causal superiority claim."
    )
    tie_rule: str = (
        "Weight roots equally after averaging their source traces. Predicted maxima tie on exact "
        "equality. Reference maxima admit effects within 0.10 of best. Score the fraction of "
        "predicted maxima in that reference set and report interval-overlap sensitivity."
    )
    cut_selector: str = (
        "First eligible mutation or decision, then last distinct eligible pre-submit or action "
        "for exploratory. Unavailable slots remain missing. Selection uses no future score."
    )
    judge: str = (
        "Independent stateless trace-only judgment by both exact models on every exploratory "
        "source trace. No evaluator, counterfactual outcomes, replay ranks, or reference labels."
    )


class CanaryProtocol(_ContinuationProtocol):
    reasoning_effort: Literal["low"] = "low"
    tool_choice: Literal["auto"] = "auto"
    include_usage: Literal[True] = True
    deepseek_required_continuation_field: Literal["reasoning_content"] = "reasoning_content"
    cut_selector: str = (
        "Select the first eligible before-action mutation or decision using public facts only. "
        "Use the original and first legal alternative. Retain missing planned slots."
    )
    acceptance: str = (
        "Require a genuine accepted two-turn tool continuation and at least one verified "
        "original/alternative pair per model, exact frozen score and action receipt parity, "
        "zero historical requests during restore, and reconciled exposure."
    )


class Slot(VersionedRecord):
    stage: Stage
    root: Digest
    source_model: ModelId
    model: ModelId
    phase: Phase
    sample: Digest
    source: Digest
    cut: int | None
    arm: Arm | None
    repeat: int
    request_admissions: tuple[Digest, ...]


class _Plan(VersionedRecord):
    status: Literal["blocked"] = "blocked"
    effective_dispatch_authorized: Literal[False] = False
    effective_concurrency: Literal[0] = 0
    design_sha256: Digest
    catalog_sha256: Digest
    slots_sha256: Digest
    source: Source
    roots: tuple[Root, ...]
    catalog: Catalog
    blockers: tuple[Blocker, ...]


class Plan(_Plan):
    protocol: Protocol
    stages: tuple[StageSummary, StageSummary]


class CanaryPlan(_Plan):
    variant: CanaryVariant
    protocol: CanaryProtocol
    stages: tuple[CanaryStageSummary]


# These are assumptions from the design, independent of the observed provider tariff.
PLANNING_RATES: dict[ModelId, tuple[int, int]] = {
    "moonshotai/kimi-k3": (600_000, 2_500_000),
    "z-ai/glm-5.4": (2_000_000, 6_000_000),
}


def _design(data: bytes) -> Design | CanaryDesign:
    parsed = tomllib.loads(data.decode("utf-8"))
    model = CanaryDesign if "variant" in parsed else Design
    return model.model_validate_json(json_bytes(parsed))


def _catalog(data: bytes) -> Catalog:
    return Catalog.model_validate_json(json_bytes(read_json_object(data, max_bytes=INPUT_LIMIT)))


def _blockers(catalog: Catalog) -> tuple[Blocker, ...]:
    results: list[Blocker] = []
    hosted = {row.id: row for row in catalog.targets if row.serving == "hosted"}
    if MODELS[0] not in hosted:
        results.append("kimi-hosted-route-unverified")
    if MODELS[1] not in hosted:
        results.append("glm-hosted-route-unverified")
    for row in hosted.values():
        if (
            row.pricing is None
            or row.context_window is None
            or row.context_window < INPUT_MAX + OUTPUT_MAX
            or row.max_output_tokens is None
            or row.max_output_tokens < OUTPUT_MAX
            or not REQUIRED_PARAMETERS.issubset(row.tool_and_sampling_parameters or ())
        ):
            if "hosted-capabilities-incomplete" not in results:
                results.append("hosted-capabilities-incomplete")
        if row.pricing and "tariff-above-planning-rate" not in results:
            input_rate, output_rate = PLANNING_RATES[row.id]
            if (
                max(row.pricing.input_usd_per_mtok, row.pricing.cache_write_usd_per_mtok or 0)
                * MICRO
                > input_rate
                or row.pricing.output_usd_per_mtok * MICRO > output_rate
            ):
                results.append("tariff-above-planning-rate")
    results.extend(
        (
            "account-inference-entitlement-unverified",
            "billed-token-bound-unverified",
            "owner-approval-required",
        )
    )
    return tuple(results)


def _amended_catalog_rows(catalog: Catalog) -> tuple[ObservedModel, ObservedModel]:
    by_id = {row.id: row for row in catalog.targets}
    if by_id.keys() != set(CANARY_MODELS):
        raise ValueError("amended canary requires both exact catalog model IDs")
    glm, deepseek = (by_id[model] for model in CANARY_MODELS)
    for row in (glm, deepseek):
        if (
            row.serving != "hosted"
            or row.pricing is None
            or (row.context_window or 0) < INPUT_MAX + OUTPUT_MAX
            or (row.max_output_tokens or 0) < OUTPUT_MAX
            or not (REQUIRED_PARAMETERS | {"reasoning_effort"}).issubset(
                row.tool_and_sampling_parameters or ()
            )
            or "low" not in (row.reasoning_efforts or ())
        ):
            raise ValueError("amended canary requires Hosted routing and the frozen parameters")
    return glm, deepseek


def _slot(
    root: Root,
    source_model: ModelId,
    phase: Phase,
    calls: int,
    *,
    source_namespace: str,
    judge_model: ModelId | None = None,
    cut: int | None = None,
    arm: Arm | None = None,
    repeat: int = 0,
) -> Slot:
    root_id = root.root_identity()
    source = digest(json_bytes((source_namespace, root.stage, root_id, source_model)))
    actor = judge_model or source_model
    sample = digest(
        json_bytes(("prime-sample-v1", root.stage, phase, source, actor, cut, arm, repeat))
    )
    return Slot(
        stage=root.stage,
        root=root_id,
        source_model=source_model,
        model=actor,
        phase=phase,
        sample=sample,
        source=source,
        cut=cut,
        arm=arm,
        repeat=repeat,
        request_admissions=tuple(
            digest(json_bytes(("prime-request-slot-v1", sample, sequence)))
            for sequence in range(calls)
        ),
    )


def _slots(design: Design | CanaryDesign, protocol: Protocol | CanaryProtocol) -> tuple[Slot, ...]:
    source_namespace = "prime-source-v1"
    if isinstance(design, CanaryDesign):
        source_namespace = f"{source_namespace}/{design.variant}"
    slots: list[Slot] = []
    for root in design.roots:
        canary = root.stage == "canary"
        phases: tuple[tuple[Phase, int], ...]
        if canary:
            phases = (("restore-control", 1),)
            cuts = protocol.canary_cuts_per_trace
        elif isinstance(protocol, Protocol):
            phases = (
                ("discovery", protocol.exploratory_discovery_repeats),
                ("reference", protocol.exploratory_reference_repeats),
            )
            cuts = protocol.exploratory_cuts_per_trace
        else:
            raise ArtifactIntegrityError("amended canary cannot compile exploratory slots")
        for model in design.models:
            slots.append(
                _slot(root, model, "source", SOURCE_CALLS, source_namespace=source_namespace)
            )
            for cut in range(cuts):
                for arm in ARMS[:2] if canary else ARMS:
                    for phase, repeats in phases:
                        slots.extend(
                            _slot(
                                root,
                                model,
                                phase,
                                BRANCH_CALLS,
                                source_namespace=source_namespace,
                                cut=cut,
                                arm=arm,
                                repeat=repeat,
                            )
                            for repeat in range(repeats)
                        )
            if not canary:
                slots.extend(
                    _slot(
                        root,
                        model,
                        "judge",
                        1,
                        source_namespace=source_namespace,
                        judge_model=judge,
                    )
                    for judge in design.models
                )
    phase_order = {"source": 0, "restore-control": 1, "discovery": 1, "reference": 2, "judge": 3}
    return tuple(
        sorted(
            slots,
            key=lambda slot: (
                STAGES.index(slot.stage),
                phase_order[slot.phase],
                digest(json_bytes((design.ordering_seed, slot.sample))),
            ),
        )
    )


def _price(model: ModelId, admissions: int) -> int:
    input_rate, output_rate = PLANNING_RATES[model]
    return admissions * ((INPUT_MAX * input_rate + OUTPUT_MAX * output_rate + MICRO - 1) // MICRO)


def _summarize(slots: tuple[Slot, ...], stage: Stage) -> StageSummary:
    selected = tuple(slot for slot in slots if slot.stage == stage)
    admissions = [
        sum(len(slot.request_admissions) for slot in selected if slot.model == model)
        for model in MODELS
    ]
    canary = stage == "canary"
    maximum = 24 if canary else 232
    if admissions != [maximum] * 2:
        raise ArtifactIntegrityError("research request ceilings do not reconcile")
    branches = tuple(slot for slot in selected if slot.cut is not None)
    kimi, glm = (_price(model, maximum) for model in MODELS)
    total = sum(admissions)
    return StageSummary(
        stage=stage,
        proposed_cap_microusd=5 * MICRO if canary else 20 * MICRO,
        request_admissions_per_model=maximum,
        request_admissions=total,
        source_traces=sum(slot.phase == "source" for slot in selected),
        cut_slots=len({(slot.source, slot.cut) for slot in branches}),
        continuations=len(branches),
        judge_requests=sum(slot.phase == "judge" for slot in selected),
        maximum_input_tokens=total * INPUT_MAX,
        maximum_billed_output_tokens=total * OUTPUT_MAX,
        illustrative_kimi_microusd=kimi,
        illustrative_glm_microusd=glm,
        illustrative_total_microusd=kimi + glm,
        proposed_wall_seconds=1800 if canary else 14_400,
    )


def _model_quote(row: ObservedModel, catalog_sha256: str, admissions: int) -> CanaryQuote:
    rates = row.pricing
    if rates is None:
        raise ArtifactIntegrityError("canary quote requires an observed tariff")

    def rate(value: Decimal) -> int:
        exponent = value.as_tuple().exponent
        if not isinstance(exponent, int) or abs(exponent) > 24 or value > MICRO:
            raise ValueError("catalog rate exceeds the campaign tariff bounds")
        numerator, denominator = value.as_integer_ratio()
        amount, remainder = divmod(numerator * MICRO, denominator)
        if remainder:
            raise ValueError("catalog rate is finer than one USD microunit per million tokens")
        return amount

    tariff = Tariff(
        evidence_digest=catalog_sha256,
        input_microusd_per_million=rate(rates.input_usd_per_mtok),
        output_microusd_per_million=rate(rates.output_usd_per_mtok),
        cache_read_microusd_per_million=(
            None if rates.cache_read_usd_per_mtok is None else rate(rates.cache_read_usd_per_mtok)
        ),
        cache_write_microusd_per_million=(
            None if rates.cache_write_usd_per_mtok is None else rate(rates.cache_write_usd_per_mtok)
        ),
    )
    quote = tariff.quote(INPUT_MAX, OUTPUT_MAX)
    return CanaryQuote(
        model=row.id,
        conservative_input_microusd_per_million=tariff.maximum_input_rate,
        catalog_output_microusd_per_million=tariff.output_microusd_per_million,
        conditional_token_only_microusd_per_request=quote,
        conditional_token_only_microusd=admissions * quote,
    )


def _summarize_amended_canary(
    slots: tuple[Slot, ...], rows: tuple[ObservedModel, ObservedModel], catalog_sha256: str
) -> CanaryStageSummary:
    admissions = [
        sum(len(slot.request_admissions) for slot in slots if slot.model == row.id) for row in rows
    ]
    if admissions != [24, 24]:
        raise ArtifactIntegrityError("amended canary request ceilings do not reconcile")
    glm, deepseek = (_model_quote(row, catalog_sha256, 24) for row in rows)
    estimate = glm.conditional_token_only_microusd + deepseek.conditional_token_only_microusd
    cap = 5 * MICRO
    if estimate > cap:
        raise ValueError("catalog token quote already exceeds the proposed canary cap")
    total_requests = sum(admissions)
    branches = tuple(slot for slot in slots if slot.cut is not None)
    return CanaryStageSummary(
        stage="canary",
        proposed_cap_microusd=cap,
        request_admissions_per_model=24,
        request_admissions=total_requests,
        source_traces=sum(slot.phase == "source" for slot in slots),
        cut_slots=len({(slot.source, slot.cut) for slot in branches}),
        continuations=len(branches),
        judge_requests=0,
        maximum_input_tokens=total_requests * INPUT_MAX,
        maximum_billed_output_tokens=total_requests * OUTPUT_MAX,
        quotes=(glm, deepseek),
        conditional_token_only_total_microusd=estimate,
        proposed_wall_seconds=1800,
    )


def _compile(
    design: Design | CanaryDesign, design_data: bytes, catalog_data: bytes, source: Source
) -> tuple[Plan | CanaryPlan, bytes]:
    catalog = _catalog(catalog_data)
    if any(row.id not in design.models for row in catalog.targets):
        raise ValueError("catalog evidence includes a model outside the design")
    design_sha256 = digest(design_data)
    catalog_sha256 = digest(catalog_data)
    protocol = CanaryProtocol() if isinstance(design, CanaryDesign) else Protocol()
    slots = _slots(design, protocol)
    slot_bytes = b"".join(encode(slot) + b"\n" for slot in slots)
    if isinstance(protocol, CanaryProtocol):
        rows = _amended_catalog_rows(catalog)
        return (
            CanaryPlan(
                variant=CANARY_VARIANT,
                design_sha256=design_sha256,
                catalog_sha256=catalog_sha256,
                slots_sha256=digest(slot_bytes),
                source=source,
                protocol=protocol,
                roots=design.roots,
                catalog=catalog,
                blockers=(
                    "account-inference-entitlement-unverified",
                    "billed-token-bound-unverified",
                    "provider-tool-continuation-unverified",
                    "source-cut-campaign-binding-unverified",
                    "owner-approval-required",
                ),
                stages=(_summarize_amended_canary(slots, rows, catalog_sha256),),
            ),
            slot_bytes,
        )
    plan = Plan(
        design_sha256=design_sha256,
        catalog_sha256=catalog_sha256,
        slots_sha256=digest(slot_bytes),
        source=source,
        protocol=protocol,
        roots=design.roots,
        catalog=catalog,
        blockers=_blockers(catalog),
        stages=(_summarize(slots, "canary"), _summarize(slots, "exploratory")),
    )
    return plan, slot_bytes


def publish(output: Path, design: Path, catalog: Path, source: Source) -> Plan | CanaryPlan:
    """Atomically publish the declared design and its deterministic request roster."""
    design_data = read_bounded_file(design, limit=INPUT_LIMIT)
    catalog_data = read_bounded_file(catalog, limit=INPUT_LIMIT)
    plan, slots = _compile(_design(design_data), design_data, catalog_data, source)
    with staged_output(output) as stage:
        store = ArtifactStore(stage)
        store.write_named("plan.json", data=encode(plan))
        store.write_named("slots.jsonl", data=slots)
        store.write_named("design.toml", data=design_data)
        store.write_named("catalog.json", data=catalog_data)
    return plan


def verify(root: Path, expected: str) -> Plan | CanaryPlan:
    """Verify the external plan pin and rebuild exact bytes using only the retained bundle."""
    store = ArtifactStore(root)
    if {path.name for path in root.iterdir()} != MEMBERS:
        raise ArtifactIntegrityError("unexpected research plan inventory")
    plan_data = store.read_named("plan.json", limit=INPUT_LIMIT)
    if digest(plan_data) != expected:
        raise ArtifactIntegrityError("plan differs from its external digest")
    design_data = store.read_named("design.toml", limit=INPUT_LIMIT)
    design = _design(design_data)
    if isinstance(design, CanaryDesign):
        plan = decode(CanaryPlan, plan_data)
    else:
        plan = decode(Plan, plan_data)
    rebuilt, slots = _compile(
        design,
        design_data,
        store.read_named("catalog.json", limit=INPUT_LIMIT),
        plan.source,
    )
    if encode(rebuilt) != plan_data or store.read_named("slots.jsonl", limit=SLOT_LIMIT) != slots:
        raise ArtifactIntegrityError("retained design, catalog, or slots differ from the plan")
    return plan


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="action", required=True)
    builder = commands.add_parser("plan", help="freeze a registered offline design")
    for option in ("config", "catalog", "lock", "wheel", "output"):
        builder.add_argument(f"--{option}", type=Path, required=True)
    builder.add_argument("--revision", required=True)
    builder.add_argument("--specification-sha256", required=True)
    reader = commands.add_parser("verify-plan", help="verify a pinned plan and its immutable slots")
    reader.add_argument("--plan", type=Path, required=True)
    reader.add_argument("--expected", required=True)
    args = parser.parse_args()
    try:
        if args.action == "plan":
            plan = publish(
                args.output,
                args.config,
                args.catalog,
                Source(
                    revision=args.revision,
                    lock_sha256=file_sha(args.lock),
                    wheel_sha256=file_sha(args.wheel),
                    specification_sha256=args.specification_sha256,
                    python_implementation=platform.python_implementation(),
                    python_version=platform.python_version(),
                ),
            )
        else:
            plan = verify(args.plan, args.expected)
    except (ValidationError, ValueError, RecursionError):
        print("invalid frozen research plan input", file=sys.stderr)
        return 2
    except (ContinuumError, OSError) as error:
        print(str(error), file=sys.stderr)
        return 2
    print(
        json_bytes(
            {
                "plan": digest(encode(plan)),
                "status": plan.status,
                "effective_dispatch_authorized": plan.effective_dispatch_authorized,
                "blockers": plan.blockers,
                "stages": [stage.model_dump(mode="json") for stage in plan.stages],
            }
        ).decode("utf-8")
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
