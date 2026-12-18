"""The reviewed live preflight reads frozen evidence and always denies dispatch."""

import os
import shutil
import socket
from pathlib import Path

import pytest
from pydantic import ValidationError

from continuum.core.canonical import decode, digest, encode, identity
from continuum.core.errors import ArtifactIntegrityError
from continuum.research import canary_preflight
from continuum.research.canary_preflight import (
    CanaryBindingInputs,
    CanaryPreflight,
    main,
    preflight_live_canary,
)
from continuum.research.live_plan import CANARY_MODELS

_PROTOCOL = (
    Path(__file__).resolve().parents[1]
    / "docs"
    / "research"
    / "experiments"
    / "live-credit-assignment"
)
_BUNDLE = _PROTOCOL / "deepseek-canary" / "frozen-plan"
_PLAN_PIN = "sha256:23e93f0f5c442af33cc925b24b35cd0e6958a86382fc2ada325452924090a726"
_ORIGINAL_REPORT_PIN = "sha256:cc80994d7572f5a5853cbd326d230c42f3218ad4f61427c0cedae99505d7691c"


def _deny_external_access(*_args, **_kwargs):
    pytest.fail("live preflight attempted credential or network access")


def test_reviewed_preflight_binds_evidence_and_denies_access(monkeypatch):
    with monkeypatch.context() as patched:
        patched.setattr(os, "getenv", _deny_external_access)
        patched.setattr(type(os.environ), "__getitem__", _deny_external_access)
        patched.setattr(socket, "socket", _deny_external_access)
        patched.setattr(socket, "getaddrinfo", _deny_external_access)
        report = preflight_live_canary(_BUNDLE)
    assert report == preflight_live_canary(_BUNDLE) == decode(CanaryPreflight, encode(report))
    assert report.offline_build_binding is None
    assert identity(report) == _ORIGINAL_REPORT_PIN
    assert report.plan_sha256 == digest((_BUNDLE / "plan.json").read_bytes()) == _PLAN_PIN
    assert report.design_sha256 == digest((_BUNDLE / "design.toml").read_bytes())
    assert report.slots_sha256 == digest((_BUNDLE / "slots.jsonl").read_bytes())
    assert report.catalog_sha256 == digest((_BUNDLE / "catalog.json").read_bytes())
    assert report.models == CANARY_MODELS
    assert report.decision == "denied" and not report.effective_dispatch_authorized
    assert report.effective_concurrency == report.stage.approved_cap_microusd == 0
    assert report.stage.stage == "canary" and report.stage.proposed_cap_microusd == 5_000_000
    assert report.stage.request_admissions == 48
    assert report.stage.verified_dual_hosted_exposure_microusd is None
    assert report.plan_blockers == (
        "account-inference-entitlement-unverified",
        "billed-token-bound-unverified",
        "provider-tool-continuation-unverified",
        "source-cut-campaign-binding-unverified",
        "owner-approval-required",
    )
    assert {gate.code for gate in report.live_requirements} == {
        "reviewed-executable-binding",
        "hosted-catalog-and-inference-write",
        "provider-tool-continuation",
        "verified-billing-envelope",
        "reconciled-prior-exposure",
        "authenticated-owner-approval",
    }
    altered = report.model_dump() | {"effective_dispatch_authorized": True}
    with pytest.raises(ValidationError):
        CanaryPreflight.model_validate(altered)


@pytest.mark.parametrize("member", ("plan.json", "design.toml", "catalog.json", "slots.jsonl"))
def test_live_preflight_rejects_modified_frozen_members(tmp_path, member):
    bundle = shutil.copytree(_BUNDLE, tmp_path / "reviewed-plan")
    target = bundle / member
    target.write_bytes(target.read_bytes() + b"\n")
    with pytest.raises(ArtifactIntegrityError):
        preflight_live_canary(bundle)


def test_live_preflight_rejects_network_path_before_filesystem_reads(monkeypatch):
    monkeypatch.setattr(canary_preflight, "check_directory", _deny_external_access)
    with pytest.raises(ArtifactIntegrityError, match="local bundle path"):
        preflight_live_canary(Path("//offline.invalid/share/canary"))


def test_cli_exit_distinguishes_denial_from_invalid_input(capsys, tmp_path):
    assert main(["--plan", str(_BUNDLE)]) == 1
    denied = capsys.readouterr()
    assert not denied.err
    assert decode(CanaryPreflight, denied.out.strip().encode()).decision == "denied"

    for bundle in (_PROTOCOL / "frozen-plan", tmp_path / "private-bundle-path"):
        assert main(["--plan", str(bundle)]) == 2
        invalid = capsys.readouterr()
        assert not invalid.out
        assert invalid.err == "Unable to verify the exact reviewed canary bundle.\n"

    with pytest.raises(SystemExit) as invalid_option:
        main(["--plan", str(_BUNDLE), "--credential", "private-argument"])
    assert invalid_option.value.code == 2
    assert "private-argument" not in capsys.readouterr().err


@pytest.mark.parametrize(
    "option",
    (
        "--binding",
        "--binding-sha256",
        "--build-verification",
        "--wheel",
        "--lockfile",
        "--swg-directory",
    ),
)
def test_cli_refuses_partial_offline_binding_inputs(monkeypatch, capsys, option):
    monkeypatch.setattr(canary_preflight, "preflight_live_canary", _deny_external_access)
    with pytest.raises(SystemExit) as incomplete:
        main(["--plan", str(_BUNDLE), option, "private-argument"])
    assert incomplete.value.code == 2
    result = capsys.readouterr()
    assert not result.out
    assert "supply all offline build binding inputs together" in result.err
    assert "private-argument" not in result.err


def test_bound_preflight_fails_closed_on_invalid_binding(monkeypatch, tmp_path, capsys):
    inputs = CanaryBindingInputs(
        manifest=tmp_path / "offline-binding.json",
        expected_digest="sha256:" + "1" * 64,
        build_verification=tmp_path / "build-verification.json",
        wheel=tmp_path / "controller.whl",
        lockfile=tmp_path / "uv.lock",
        swg_directory=tmp_path / "swg",
    )
    calls = []

    def reject(manifest, expected_digest, **kwargs):
        calls.append((manifest, expected_digest, kwargs))
        raise ArtifactIntegrityError("verification failed reading a private artifact")

    monkeypatch.setattr(canary_preflight, "verify_canary_build", reject)
    with monkeypatch.context() as patched:
        patched.setattr(os, "getenv", _deny_external_access)
        patched.setattr(type(os.environ), "__getitem__", _deny_external_access)
        patched.setattr(socket, "socket", _deny_external_access)
        patched.setattr(socket, "getaddrinfo", _deny_external_access)
        with pytest.raises(ArtifactIntegrityError):
            preflight_live_canary(_BUNDLE, binding=inputs)
    assert (
        main(
            [
                "--plan",
                str(_BUNDLE),
                "--binding",
                str(inputs.manifest),
                "--binding-sha256",
                inputs.expected_digest,
                "--build-verification",
                str(inputs.build_verification),
                "--wheel",
                str(inputs.wheel),
                "--lockfile",
                str(inputs.lockfile),
                "--swg-directory",
                str(inputs.swg_directory),
            ]
        )
        == 2
    )
    result = capsys.readouterr()
    assert not result.out
    assert result.err == "Unable to verify the reviewed canary bundle and offline build binding.\n"
    assert (
        calls
        == [
            (
                inputs.manifest,
                inputs.expected_digest,
                {
                    "plan_root": _BUNDLE,
                    "build_verification": inputs.build_verification,
                    "wheel": inputs.wheel,
                    "lockfile": inputs.lockfile,
                    "swg_directory": inputs.swg_directory,
                },
            ),
        ]
        * 2
    )
