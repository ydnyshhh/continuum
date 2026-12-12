"""Discoverable offline CLI and stable local compatibility routing."""

import json
import sys
from pathlib import Path

import pytest

from continuum.cli import main

_CONFIG = Path(__file__).resolve().parents[1] / "examples" / "quickstart" / "allocation.toml"


def test_experiment_help_lists_available_commands(capsys):
    with pytest.raises(SystemExit) as result:
        main(["experiment", "--help"])
    assert result.value.code == 0
    help_text = capsys.readouterr().out
    for command in ("doctor", "config", "plan", "run", "audit", "checkpoints"):
        assert command in help_text


def test_doctor_validate_and_preview_do_not_construct_a_profile_or_participant(
    tmp_path, monkeypatch, capsys
):
    from continuum import sdk_example

    def unexpected(*args, **kwargs):
        pytest.fail("metadata-only commands must not run registered construction code")

    monkeypatch.setattr(sdk_example, "_build", unexpected)
    monkeypatch.setattr(sdk_example._AllocationFactory, "prepare", unexpected)
    monkeypatch.chdir(tmp_path)
    assert main(["experiment", "doctor", "--profile", "allocation"]) == 0
    doctor = json.loads(capsys.readouterr().out)
    assert doctor["record_kind"] == "execution-doctor"
    assert doctor["participants_prepared"] is False
    assert doctor["provider_calls"] == 0
    assert [profile["name"] for profile in doctor["profiles"]] == ["allocation"]
    assert doctor["profiles"][0]["policy"]["capabilities"]["checkpoint"] == "stateless"

    assert (
        main(["experiment", "config", "validate", "--config", str(_CONFIG), "--actions", "4"]) == 0
    )
    resolved = json.loads(capsys.readouterr().out)
    assert resolved["config"]["actions"] == 4
    assert resolved["config"]["profile"] == "allocation"
    assert resolved["override_fields"] == ["actions"]
    assert "actions" in resolved["file_fields"]
    assert main(["experiment", "plan", "--config", str(_CONFIG), "--dry-run"]) == 0
    preview = json.loads(capsys.readouterr().out)
    assert preview["planned_branches"] == 8
    assert preview["max_action_admissions"] == 27
    assert preview["provider_calls"] == 0
    assert main(["experiment", "plan", "--config", str(_CONFIG)]) == 0
    assert json.loads(capsys.readouterr().out) == preview
    assert not list(tmp_path.iterdir())


def test_experiment_cli_runs_and_audits_typed_allocation(tmp_path, monkeypatch, capsys):
    from continuum import sdk_example

    output = tmp_path / "allocation"
    assert main(["experiment", "run", "--config", str(_CONFIG), "--output", str(output)]) == 0
    report = json.loads(capsys.readouterr().out)
    assert report["historical"]["scalar"] == 0
    assert report["n_valid"] == 8
    assert report["n_invalid"] == 0
    assert [(row["arm"], row["replicate"], row["scalar"]) for row in report["outcomes"]] == [
        (arm, replicate, score)
        for arm, score in (("original", 0), ("fulfill_request", 1), ("open", 0), ("no_op", 0))
        for replicate in range(2)
    ]

    def unexpected(*args, **kwargs):
        pytest.fail("auditing a persisted run must not load registered profile code")

    monkeypatch.setattr(sdk_example, "builtin_registry", unexpected)
    assert main(["experiment", "audit", "--run", str(output)]) == 0
    assert json.loads(capsys.readouterr().out) == report
    assert main(["experiment", "checkpoints", "--run", str(output)]) == 0
    checkpoints = json.loads(capsys.readouterr().out)
    assert checkpoints == {
        "record_kind": "execution-checkpoint-list",
        "schema_version": 2,
        "checkpoints": report["checkpoints"],
        "experiment_id": report["experiment_id"],
    }


@pytest.mark.parametrize(
    "settings",
    [
        'schema_version = 2\nprofile = "allocation"\napi_key = "do-not-print-this-value"\n',
        'schema_version = 2\nprofile = "do-not-print-this-value"\n',
        'schema_version = 2\nprofile = "allocation"\n'
        'arms = ["original", "do-not-print-this-value"]\n',
    ],
)
def test_untrusted_config_errors_are_redacted(tmp_path, capsys, settings):
    config = tmp_path / "untrusted.toml"
    config.write_text(settings, encoding="utf-8")
    assert main(["experiment", "plan", "--config", str(config), "--dry-run"]) == 2
    result = capsys.readouterr()
    assert not result.out
    assert json.loads(result.err)["error"] == "invalid_configuration_or_capability"
    assert "do-not-print-this-value" not in result.err


@pytest.mark.parametrize(
    "arguments",
    (
        ["plan", "--actions", "SYNTHETIC-SENSITIVE-ARGUMENT"],
        ["plan", "--SYNTHETIC-SENSITIVE-ARGUMENT"],
        ["SYNTHETIC-SENSITIVE-ARGUMENT"],
    ),
)
def test_untrusted_experiment_arguments_are_redacted(capsys, arguments):
    assert main(["experiment", *arguments]) == 2
    result = capsys.readouterr()
    assert not result.out
    assert json.loads(result.err)["error"] == "invalid_configuration_or_capability"
    assert "SYNTHETIC-SENSITIVE-ARGUMENT" not in result.err


def test_legacy_argparse_keeps_its_existing_error_behavior(capsys):
    with pytest.raises(SystemExit) as result:
        main(["demo", "--offline", "--repeats", "legacy-invalid"])
    assert result.value.code == 2
    assert "--repeats: invalid int value: 'legacy-invalid'" in capsys.readouterr().err


def test_missing_run_is_an_invalid_experiment(tmp_path, capsys):
    assert main(["experiment", "audit", "--run", str(tmp_path / "missing")]) == 3
    result = capsys.readouterr()
    assert not result.out
    assert json.loads(result.err)["error"] == "invalid_experiment"


def test_invalid_scores_are_distinct_from_valid_zero(tmp_path, monkeypatch, capsys):
    from continuum import sdk_example

    def broken_evaluator(self, components):
        raise RuntimeError("unpublished evaluator details")

    monkeypatch.setattr(sdk_example._AllocationEvaluator, "score", broken_evaluator)
    output = tmp_path / "invalid"
    assert main(["experiment", "run", "--repeats", "1", "--output", str(output)]) == 3
    result = capsys.readouterr()
    assert "unpublished evaluator details" not in result.out + result.err
    invalid = json.loads(result.out)
    assert invalid["n_invalid"] == 3
    assert invalid["historical"]["scalar"] is None
    assert {item["reason"] for item in invalid["outcomes"]} == {"evaluator_error"}
    assert main(["experiment", "audit", "--run", str(output)]) == 3
    assert json.loads(capsys.readouterr().out) == invalid


def test_legacy_cli_help_does_not_import_the_example(monkeypatch, capsys):
    monkeypatch.delitem(sys.modules, "continuum.sdk_example", raising=False)
    with pytest.raises(SystemExit) as result:
        main(["demo", "--help"])
    assert result.value.code == 0
    assert "--offline" in capsys.readouterr().out
    assert "continuum.sdk_example" not in sys.modules
