"""Conformance of the frozen canary's offline build and task evidence."""

import json
from pathlib import Path
from shutil import copytree
from zipfile import ZipFile

import pytest

from continuum.core.canonical import decode, digest, encode
from continuum.core.errors import ArtifactIntegrityError
from continuum.research import canary_build_binding as binding
from continuum.research.canary_preflight import main

_ROOT = Path(__file__).resolve().parents[1]
_CANARY = _ROOT / "docs/research/experiments/live-credit-assignment/deepseek-canary"
_EVIDENCE = _CANARY / "evidence"
_REPORT = _EVIDENCE / "offline-controller-build-verification.json"
_TABULAR = _ROOT / "tests/fixtures/swg_visible/tabular"
_PUBLISHED_PIN = "sha256:586da8d46125bc8abfd8df808198d96cdb94d236bc02ee8e4bcc8441390efafc"


def _pin_synthetic_wheel(artifacts, monkeypatch, replacements=None):
    """Keep data-plane checks real while substituting the prior verified wheel anchor in CI."""
    wheel = artifacts["wheel"]
    lock = artifacts["lockfile"].read_bytes()
    payloads = {"continuum/_uv.lock": lock}
    for name in (*binding._TASK_READERS, *binding._CONTROLLER_MODULES):
        payloads[f"continuum/{name}"] = (
            (binding._PACKAGE / name).read_bytes().replace(b"\r\n", b"\n")
        )
    payloads.update(replacements or {})
    with ZipFile(wheel, "w") as output:
        for name, data in payloads.items():
            output.writestr(name, data)
    wheel_digest = digest(wheel.read_bytes())
    report = json.loads(_REPORT.read_bytes())
    report["files"][wheel.name] = wheel_digest.removeprefix("sha256:")
    wire = json.dumps(report, sort_keys=True).encode()
    artifacts["build_verification"].write_bytes(wire)
    monkeypatch.setattr(binding, "_REVIEWED_WHEEL", wheel_digest)
    monkeypatch.setattr(binding, "_REVIEWED_REPORT", digest(wire))


@pytest.fixture
def artifacts(tmp_path, monkeypatch):
    inputs = {
        "plan_root": copytree(_CANARY / "frozen-plan", tmp_path / "plan"),
        "build_verification": tmp_path / "build.json",
        "wheel": tmp_path / binding._WHEEL_NAME,
        "lockfile": tmp_path / "uv.lock",
        "swg_directory": copytree(_TABULAR, tmp_path / "tabular"),
    }
    inputs["lockfile"].write_bytes((_ROOT / "uv.lock").read_bytes())
    _pin_synthetic_wheel(inputs, monkeypatch)
    return inputs


def _retain(path, artifacts):
    value = binding.bind_canary_build(**artifacts)
    wire = encode(value)
    path.write_bytes(wire)
    return value, digest(wire)


def _preflight_arguments(path, pin, artifacts):
    return [
        "--plan",
        str(artifacts["plan_root"]),
        "--binding",
        str(path),
        "--binding-sha256",
        pin,
        "--build-verification",
        str(artifacts["build_verification"]),
        "--wheel",
        str(artifacts["wheel"]),
        "--lockfile",
        str(artifacts["lockfile"]),
        "--swg-directory",
        str(artifacts["swg_directory"]),
    ]


def test_published_binding_and_build_report_retain_exact_evidence():
    wire = (_EVIDENCE / "offline-controller-build-binding.json").read_bytes()
    assert digest(wire) == _PUBLISHED_PIN
    retained = decode(binding.CanaryBuildBinding, wire)
    assert encode(retained) == wire
    assert retained.controller.build_verification_sha256 == digest(_REPORT.read_bytes())
    assert retained.controller.wheel_sha256 == binding._REVIEWED_WHEEL
    assert retained.controller.lock_sha256 == digest((_ROOT / "uv.lock").read_bytes())
    assert not retained.effective_dispatch_authorized


def test_binding_round_trip_checks_tasks_and_still_denies_preflight(artifacts, tmp_path, capsys):
    path = tmp_path / "binding.json"
    manifest, pin = _retain(path, artifacts)
    assert binding.verify_canary_build(path, pin, **artifacts) == manifest
    assert not manifest.effective_dispatch_authorized
    assert manifest.controller.revision != manifest.planning_source.revision
    assert len(manifest.controller.modules) >= 3
    calculator, record_lookup = manifest.tasks
    assert (
        calculator.root == "development-calculator" and calculator.fixture_manifest_sha256 is None
    )
    assert [
        json.loads(action.json_text)["register"] for action in calculator.ordered_alternatives
    ] == ["a", "b", "c"]
    assert record_lookup.root == "development-record-lookup"
    assert record_lookup.fixture_manifest_sha256 == digest(
        (artifacts["swg_directory"] / "manifest.json").read_bytes()
    )
    assert len(record_lookup.fixture_assets) == 3
    for asset in record_lookup.fixture_assets:
        assert asset.sha256 == digest(
            (artifacts["swg_directory"] / "visible" / asset.path).read_bytes()
        )

    assert main(_preflight_arguments(path, pin, artifacts)) == 1
    output = capsys.readouterr()
    report = json.loads(output.out)
    assert not output.err
    assert report["offline_build_binding"]["sha256"] == pin
    assert report["decision"] == "denied"
    assert report["effective_dispatch_authorized"] is False and report["effective_concurrency"] == 0
    assert report["stage"]["approved_cap_microusd"] == 0
    assert report["stage"]["proposed_cap_microusd"] == 5_000_000
    assert {item["code"] for item in report["live_requirements"]} >= {
        "authenticated-owner-approval",
        "verified-billing-envelope",
        "reviewed-executable-binding",
    }


@pytest.mark.parametrize(
    "target", ["build_verification", "wheel", "lockfile", "fixture", "roster", "manifest"]
)
def test_tampered_file_denies_without_emitting_an_evidence_report(
    target, artifacts, tmp_path, capsys
):
    path = tmp_path / "binding.json"
    _, pin = _retain(path, artifacts)
    target_path = {
        "manifest": path,
        "fixture": artifacts["swg_directory"] / "visible/data/inventory.csv",
        "roster": artifacts["plan_root"] / "slots.jsonl",
        **artifacts,
    }[target]
    target_path.write_bytes(target_path.read_bytes() + b"\n")
    assert main(_preflight_arguments(path, pin, artifacts)) == 2
    output = capsys.readouterr()
    assert not output.out
    assert output.err == "Unable to verify the reviewed canary bundle and offline build binding.\n"


def test_recomputed_outer_pin_cannot_change_task_configuration(artifacts, tmp_path):
    path = tmp_path / "binding.json"
    manifest, _ = _retain(path, artifacts)
    data = json.loads(encode(manifest))
    choices = data["tasks"][0]["ordered_alternatives"]
    choices.reverse()
    modified = binding.CanaryBuildBinding.model_validate_json(json.dumps(data))
    wire = encode(modified)
    path.write_bytes(wire)
    with pytest.raises(ArtifactIntegrityError, match="verified inputs"):
        binding.verify_canary_build(path, digest(wire), **artifacts)


@pytest.mark.parametrize(
    ("member", "expected_error"),
    [
        ("continuum/_uv.lock", "different lock"),
        ("continuum/research/canary_tasks.py", "verification reader"),
    ],
)
def test_even_a_locally_repinned_wheel_must_match_the_lock_and_task_reader(
    artifacts,
    monkeypatch,
    member,
    expected_error,
):
    _pin_synthetic_wheel(artifacts, monkeypatch, {member: b"# changed\n"})
    with pytest.raises(ArtifactIntegrityError, match=expected_error):
        binding.bind_canary_build(**artifacts)


def test_even_a_locally_repinned_report_needs_archive_backed_provenance(artifacts, monkeypatch):
    path = artifacts["build_verification"]
    report = json.loads(path.read_bytes())
    report["source"]["kind"] = "working_tree"
    wire = json.dumps(report).encode()
    path.write_bytes(wire)
    monkeypatch.setattr(binding, "_REVIEWED_REPORT", digest(wire))
    with pytest.raises(ArtifactIntegrityError, match="invalid controller build verification"):
        binding.bind_canary_build(**artifacts)
