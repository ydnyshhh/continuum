"""Verify SDK discovery from a fresh interpreter outside the checkout."""

import json
import subprocess
import sys
from pathlib import Path
from textwrap import dedent


def test_experiment_doctor_keeps_optional_packages_and_live_resources_unloaded(
    tmp_path: Path,
) -> None:
    script = dedent(
        """
        import sys

        from continuum.cli import main
        from continuum.execution import ProfileRegistry

        optional = {"datasets", "inspect_ai", "openai", "playwright", "torch", "verifiers"}
        assert not (optional & {name.split(".", 1)[0] for name in sys.modules})
        assert "continuum.sdk_example" not in sys.modules
        assert isinstance(ProfileRegistry(), ProfileRegistry)

        from continuum import sdk_example

        def unexpected(*args, **kwargs):
            raise AssertionError("doctor must not construct the profile or open participants")

        sdk_example._build = unexpected
        sdk_example._AllocationFactory.prepare = unexpected
        assert main(["experiment", "doctor", "--profile", "allocation"]) == 0
        assert not (optional & {name.split(".", 1)[0] for name in sys.modules})
        """
    )
    process = subprocess.run(
        [sys.executable, "-I", "-c", script],
        cwd=tmp_path,
        capture_output=True,
        text=True,
        check=False,
    )
    assert process.returncode == 0, process.stderr
    assert not process.stderr
    result = json.loads(process.stdout)
    assert result["record_kind"] == "execution-doctor"
    assert result["participants_prepared"] is False
    assert result["provider_calls"] == 0
    assert not tuple(tmp_path.iterdir())
