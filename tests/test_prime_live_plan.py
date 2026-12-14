import json
import subprocess
import sys
from collections import Counter
from pathlib import Path

import pytest
from pydantic import ValidationError

from continuum.core.canonical import digest, encode
from continuum.core.errors import ArtifactIntegrityError
from continuum.research.live_plan import MODELS, Source, publish, verify

REPO = Path(__file__).resolve().parents[1]
PROTOCOL = REPO / "docs" / "research" / "experiments" / "live-credit-assignment"
DESIGN = PROTOCOL / "design.toml"
CATALOG = PROTOCOL / "catalog-evidence.json"
RECHECK = PROTOCOL / "catalog-recheck.json"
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
