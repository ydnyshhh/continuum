import json
import subprocess
import sys
from collections import Counter
from pathlib import Path

import pytest
from pydantic import ValidationError

from continuum.core.canonical import digest, encode
from continuum.core.errors import ArtifactIntegrityError, CapabilityError
from continuum.integrations.prime_inference import profile_from_catalog
from continuum.research.live_plan import (
    CANARY_MODELS,
    MODELS,
    CanaryPlan,
    Plan,
    Source,
    publish,
    verify,
)

REPO = Path(__file__).resolve().parents[1]
PROTOCOL = REPO / "docs" / "research" / "experiments" / "live-credit-assignment"
DESIGN = PROTOCOL / "design.toml"
CATALOG = PROTOCOL / "catalog-evidence.json"
RECHECK = PROTOCOL / "catalog-recheck.json"
AMENDMENT = PROTOCOL / "deepseek-canary"
AMENDED_DESIGN = AMENDMENT / "design.toml"
AMENDED_CATALOG = AMENDMENT / "catalog-evidence.json"
AMENDED_RECHECK = AMENDMENT / "catalog-recheck.json"
LEGACY_PIN = "sha256:78d1bc3e342a2e3262f6f936e98e8a9f16db08de3de9af90d2eb8958fa35125b"
SOURCE = Source(
    revision="a" * 40,
    lock_sha256=digest(b"lock"),
    wheel_sha256=digest(b"wheel"),
    specification_sha256=digest(b"spec"),
    python_implementation="CPython",
    python_version="3.12.11",
)


def test_frozen_dual_model_plan_binds_exact_slots_cost_and_route(tmp_path):
    path = tmp_path / "a"
    plan = publish(path, DESIGN, CATALOG, SOURCE)
    other = publish(tmp_path / "b", DESIGN, CATALOG, SOURCE)
    identity = digest(encode(plan))
    assert plan == other == verify(path, identity)
    assert (path / "slots.jsonl").read_bytes() == (tmp_path / "b" / "slots.jsonl").read_bytes()
    rows = [json.loads(line) for line in (path / "slots.jsonl").read_bytes().splitlines()]
    roots = {
        stage: {row["root"] for row in rows if row["stage"] == stage}
        for stage in ("canary", "exploratory")
    }
    assert len(roots["canary"]) == len(roots["exploratory"]) == 2
    assert roots["canary"].isdisjoint(roots["exploratory"])
    assert {row["model"] for row in rows} == set(MODELS)
    assert Counter((r["stage"], r["phase"]) for r in rows) == {
        ("canary", "source"): 4,
        ("canary", "restore-control"): 8,
        ("exploratory", "source"): 4,
        ("exploratory", "discovery"): 48,
        ("exploratory", "reference"): 96,
        ("exploratory", "judge"): 8,
    }
    requests = [request for row in rows for request in row["request_admissions"]]
    assert len(requests) == len(set(requests)) == 512
    for stage, total in (("canary", 24), ("exploratory", 232)):
        assert {
            model: sum(
                len(row["request_admissions"])
                for row in rows
                if row["stage"] == stage and row["model"] == model
            )
            for model in MODELS
        } == dict.fromkeys(MODELS, total)
    discovery = {r["sample"] for r in rows if r["phase"] == "discovery"}
    reference = {r["sample"] for r in rows if r["phase"] == "reference"}
    assert discovery.isdisjoint(reference)
    assert plan.protocol.exploratory_valid_slots_target_percent == 90
    assert plan.protocol.near_tie_thousandths == 100
    assert plan.blockers == (
        "kimi-hosted-route-unverified",
        "account-inference-entitlement-unverified",
        "billed-token-bound-unverified",
        "owner-approval-required",
    )
    assert plan.effective_concurrency == 0
    assert not plan.effective_dispatch_authorized
    canary, exploratory = plan.stages
    assert canary.proposed_cap_microusd == 5_000_000
    assert exploratory.proposed_cap_microusd == 20_000_000
    assert canary.approved_cap_microusd == exploratory.approved_cap_microusd == 0
    assert canary.illustrative_total_microusd == 782_400
    assert exploratory.illustrative_total_microusd == 7_563_200
    assert exploratory.maximum_input_tokens == 2_784_000
    assert exploratory.maximum_billed_output_tokens == 928_000
    assert canary.verified_dual_hosted_exposure_microusd is None
    assert exploratory.verified_dual_hosted_exposure_microusd is None


def test_existing_kimi_bundle_still_verifies_at_original_external_pin():
    assert isinstance(verify(PROTOCOL / "frozen-plan", LEGACY_PIN), Plan)


def test_amended_canary_freezes_only_the_exact_scoped_pair(tmp_path):
    first = tmp_path / "first"
    second = tmp_path / "second"
    plan = publish(first, AMENDED_DESIGN, AMENDED_CATALOG, SOURCE)
    assert isinstance(plan, CanaryPlan)
    assert plan == publish(second, AMENDED_DESIGN, AMENDED_CATALOG, SOURCE)
    for path in first.iterdir():
        assert path.read_bytes() == (second / path.name).read_bytes()
    assert verify(first, digest(encode(plan))) == plan
    with pytest.raises(ArtifactIntegrityError, match="external digest"):
        verify(first, LEGACY_PIN)

    original = verify(PROTOCOL / "frozen-plan", LEGACY_PIN)
    assert plan.roots == tuple(root for root in original.roots if root.stage == "canary")
    legacy = [
        json.loads(line)
        for line in (PROTOCOL / "frozen-plan" / "slots.jsonl").read_bytes().splitlines()
    ]
    slots = [json.loads(line) for line in (first / "slots.jsonl").read_bytes().splitlines()]
    assert {row["stage"] for row in slots} == {"canary"}
    assert Counter(row["phase"] for row in slots) == {"source": 4, "restore-control": 8}
    assert Counter(row["arm"] for row in slots) == {None: 4, "original": 4, "alternative-a": 4}
    assert {row["model"] for row in slots} == set(CANARY_MODELS)
    assert {row["source"] for row in slots}.isdisjoint(row["source"] for row in legacy)
    assert {row["sample"] for row in slots}.isdisjoint(row["sample"] for row in legacy)
    admissions = [request for row in slots for request in row["request_admissions"]]
    assert len(admissions) == len(set(admissions)) == 48
    assert set(admissions).isdisjoint(
        request for row in legacy for request in row["request_admissions"]
    )
    assert {
        model: sum(len(row["request_admissions"]) for row in slots if row["model"] == model)
        for model in CANARY_MODELS
    } == dict.fromkeys(CANARY_MODELS, 24)
    assert not plan.effective_dispatch_authorized and plan.effective_concurrency == 0
    assert plan.protocol.reasoning_effort == "low" and plan.protocol.tool_choice == "auto"
    assert plan.protocol.deepseek_required_continuation_field == "reasoning_content"
    assert plan.protocol.include_usage and not plan.protocol.streaming
    assert plan.protocol.maximum_tool_calls_per_response == plan.protocol.response_choices == 1
    assert plan.blockers == (
        "account-inference-entitlement-unverified",
        "billed-token-bound-unverified",
        "provider-tool-continuation-unverified",
        "source-cut-campaign-binding-unverified",
        "owner-approval-required",
    )
    (stage,) = plan.stages
    assert stage.proposed_cap_microusd == 5_000_000 and stage.approved_cap_microusd == 0
    assert (stage.maximum_input_tokens, stage.maximum_billed_output_tokens) == (288_000, 96_000)
    assert stage.verified_dual_hosted_exposure_microusd is None
    assert stage.proposed_wall_seconds == 1_800 and stage.proposed_concurrency_per_model == 1
    assert [quote.conditional_token_only_microusd_per_request for quote in stage.quotes] == [
        15_200,
        1_663,
    ]
    assert stage.conditional_token_only_total_microusd == 404_712


def test_amended_catalog_can_form_metadata_profiles_without_a_live_contract(tmp_path):
    evidence = json.loads(AMENDED_CATALOG.read_bytes())
    recheck = json.loads(AMENDED_RECHECK.read_bytes())
    assert evidence["agreeing_recheck_sha256"] == digest(AMENDED_RECHECK.read_bytes())
    assert evidence["agreeing_recheck_at_ist"] == recheck["observed_at_ist"]
    assert evidence["targets"] == recheck["selected"]
    assert recheck["exact_selected_fields_match_initial_readback"]
    assert recheck["inference_requests"] == 0
    raw = json.dumps(recheck["runtime_catalog_projection"]).encode("utf-8")
    plan = publish(tmp_path / "amendment", AMENDED_DESIGN, AMENDED_CATALOG, SOURCE)
    assert isinstance(plan, CanaryPlan)
    for quote, row, observed in zip(
        plan.stages[0].quotes,
        recheck["runtime_catalog_projection"]["data"],
        evidence["targets"],
        strict=True,
    ):
        profile = profile_from_catalog(
            raw,
            quote.model,
            observed_at_utc=evidence["observed_at_ist"],
            billing_alias="personal",
        )
        assert profile.model == row["id"] == observed["id"]
        assert profile.serving == row["serving"] == observed["serving"]
        assert profile.context_window == observed["context_window"]
        assert profile.max_output_tokens == observed["max_output_tokens"]
        tariff = profile.tariff
        assert (
            max(
                tariff.input_microusd_per_million,
                tariff.cache_read_microusd_per_million,
                tariff.cache_write_microusd_per_million,
            )
            == quote.conservative_input_microusd_per_million
        )
        assert tariff.output_microusd_per_million == quote.catalog_output_microusd_per_million
        assert "low" in profile.reasoning_efforts
        assert profile.protocol is None and profile.inference_write_evidence is None
        with pytest.raises(CapabilityError, match="unverified"):
            profile.require_live_contract()


@pytest.mark.parametrize(
    ("field", "value"),
    (
        ("id", "moonshotai/kimi-k3"),
        ("serving", "gateway"),
        ("pricing", None),
        ("tool_and_sampling_parameters", ["max_tokens", "tools", "tool_choice"]),
        ("reasoning_efforts", ["high", "max"]),
    ),
)
def test_amended_canary_refuses_incompatible_catalog(tmp_path, field, value):
    evidence = json.loads(AMENDED_CATALOG.read_bytes())
    evidence["targets"][1][field] = value
    altered = tmp_path / "bad-catalog.json"
    altered.write_text(json.dumps(evidence), "utf-8")
    with pytest.raises(ValueError, match="catalog|Hosted"):
        publish(tmp_path / "not-published", AMENDED_DESIGN, altered, SOURCE)
    assert not (tmp_path / "not-published").exists()


def test_amended_quote_uses_most_expensive_cache_category_and_refuses_invalid_rates(tmp_path):
    evidence = json.loads(AMENDED_CATALOG.read_bytes())
    pricing = evidence["targets"][1]["pricing"]
    evidence_path = tmp_path / "alternate-pricing.json"
    pricing["cache_read_usd_per_mtok"] = 2
    evidence_path.write_text(json.dumps(evidence), "utf-8")
    plan = publish(tmp_path / "higher-cache-price", AMENDED_DESIGN, evidence_path, SOURCE)
    assert isinstance(plan, CanaryPlan)
    quote = plan.stages[0].quotes[1]
    assert quote.conservative_input_microusd_per_million == 2_000_000
    assert quote.conditional_token_only_microusd_per_request == 13_400
    for bad_rate in (0.0000001, 100):
        pricing["cache_read_usd_per_mtok"] = bad_rate
        evidence_path.write_text(json.dumps(evidence), "utf-8")
        with pytest.raises(ValueError, match="microunit|exceeds"):
            publish(tmp_path / "refused-rate", AMENDED_DESIGN, evidence_path, SOURCE)
        assert not (tmp_path / "refused-rate").exists()


@pytest.mark.parametrize(
    ("name", "replacement"),
    (
        ("deepseek/deepseek-v4.1-flash-1017", "deepseek/deepseek-v4.1-flash"),
        ("approved_microusd = 0", "approved_microusd = 5000000"),
        ('stage = "canary"', 'stage = "exploratory"'),
        ("a=17, b=8, c=3", "a=18, b=8, c=3"),
    ),
)
def test_amended_design_refuses_model_alias_authority_or_fixture_changes(
    tmp_path, name, replacement
):
    design = tmp_path / "bad-design.toml"
    text = AMENDED_DESIGN.read_text(encoding="utf-8")
    design.write_text(text.replace(name, replacement), "utf-8")
    with pytest.raises(ValidationError):
        publish(tmp_path / "not-published", design, AMENDED_CATALOG, SOURCE)
    assert not (tmp_path / "not-published").exists()


def test_catalog_and_authenticated_recheck_agree():
    initial = json.loads(CATALOG.read_bytes())
    recheck = json.loads(RECHECK.read_bytes())
    assert initial["agreeing_recheck_sha256"] == digest(RECHECK.read_bytes())
    assert initial["agreeing_recheck_at_ist"] == recheck["observed_at_ist"]
    assert recheck["exact_selected_fields_match_initial_readback"]
    assert recheck["inference_requests"] == recheck["related_hosted_k3_variant_count"] == 0
    common_pricing = ("input_usd_per_mtok", "output_usd_per_mtok", "cache_read_usd_per_mtok")
    for observed, repeated in zip(initial["targets"], recheck["selected"], strict=True):
        assert (observed["id"], observed["serving"]) == (repeated["id"], repeated["serving"])
        for field in common_pricing:
            assert observed["pricing"][field] == repeated["pricing"][field]


@pytest.mark.parametrize("member", ("plan.json", "slots.jsonl", "design.toml", "catalog.json"))
def test_changed_member_refused(tmp_path, member):
    path = tmp_path / "plan"
    plan = publish(path, DESIGN, CATALOG, SOURCE)
    target = path / member
    target.write_bytes(target.read_bytes() + b"\n")
    with pytest.raises(ArtifactIntegrityError):
        verify(path, digest(encode(plan)))


@pytest.mark.parametrize(
    ("source", "replacement"),
    (
        ("paid_requests_authorized = false", "paid_requests_authorized = true"),
        ("approved_microusd = 0", "approved_microusd = 5000000"),
        ("z-ai/glm-5.4", "z-ai/glm-5.3"),
        ('stage = "exploratory"', 'stage = "canary"'),
    ),
)
def test_rejects_changed_authority_models_or_split(tmp_path, source, replacement):
    design = tmp_path / "tampered.toml"
    design.write_text(DESIGN.read_text(encoding="utf-8").replace(source, replacement), "utf-8")
    with pytest.raises(ValidationError):
        publish(tmp_path / "not-published", design, CATALOG, SOURCE)
    assert not (tmp_path / "not-published").exists()


def test_cli_has_no_dispatch_and_requires_external_digest(tmp_path, monkeypatch):
    monkeypatch.delenv("PRIME_API_KEY", raising=False)
    monkeypatch.delenv("PRIME_TEAM_ID", raising=False)
    wheel = tmp_path / "artifact.whl"
    wheel.write_bytes(b"source-binding test artifact")
    bundle = tmp_path / "plan"
    cli = [sys.executable, "-m", "continuum.research.live_plan"]
    planned = subprocess.run(
        [
            *cli,
            "plan",
            "--config",
            str(DESIGN),
            "--catalog",
            str(CATALOG),
            "--revision",
            SOURCE.revision,
            "--lock",
            str(REPO / "uv.lock"),
            "--wheel",
            str(wheel),
            "--specification-sha256",
            SOURCE.specification_sha256,
            "--output",
            str(bundle),
        ],
        check=True,
        capture_output=True,
        text=True,
        timeout=30,
    )
    expected = json.loads(planned.stdout)["plan"]
    verified = subprocess.run(
        [*cli, "verify-plan", "--plan", str(bundle), "--expected", expected],
        check=True,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert planned.stdout == verified.stdout
    for args in (("run", "--plan", str(bundle)), ("verify-plan", "--plan", str(bundle))):
        refused = subprocess.run(
            [*cli, *args],
            check=False,
            capture_output=True,
            text=True,
            timeout=30,
        )
        assert refused.returncode == 2
