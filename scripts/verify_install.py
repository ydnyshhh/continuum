"""Build from source and exercise the installed entry point without network access."""

import hashlib
import json
import os
import subprocess
import sys
from pathlib import Path
from tempfile import TemporaryDirectory

ROOT = Path(__file__).resolve().parents[1]


def run(
    *command: str, cwd: Path = ROOT, capture: bool = False, project_env: Path | None = None
) -> str:
    environment = os.environ.copy()
    environment.pop("PYTHONPATH", None)
    environment.pop("PYTHONHOME", None)
    environment["UV_OFFLINE"] = "1"
    environment["UV_PYTHON_DOWNLOADS"] = "never"
    environment["UV_LINK_MODE"] = "copy"
    if project_env is not None:
        environment.pop("VIRTUAL_ENV", None)
        environment["UV_PROJECT_ENVIRONMENT"] = str(project_env)
    result = subprocess.run(
        command,
        cwd=cwd,
        env=environment,
        check=True,
        stdout=subprocess.PIPE if capture else None,
        encoding="utf-8",
    )
    return result.stdout or ""


def checksum(path: Path) -> str:
    with path.open("rb") as source:
        return hashlib.file_digest(source, "sha256").hexdigest()


def build(output: Path) -> dict[str, str]:
    run("uv", "build", "--no-build-isolation", "--python", sys.executable, "--out-dir", str(output))
    return {file.name: checksum(file) for file in output.iterdir()}


def verify_fixture_report(report: dict[str, object]) -> None:
    if (
        report["historical_original_score"],
        report["original_continuation_mean"],
        report["tested_regret"],
        report["n_valid"],
        report["n_invalid"],
    ) != (0, 0, 1, 8, 0):
        raise RuntimeError("the installed CLI did not reproduce the fixture's golden outcomes")
    arms = report["arms"]
    if not isinstance(arms, list) or any(not isinstance(arm, dict) for arm in arms):
        raise RuntimeError("the installed CLI did not return comparison arms")
    arm_scores = {arm["kind"]: (arm["mean_reward"], arm["n_valid"]) for arm in arms}
    if arm_scores != {
        "original": (0, 2),
        "alternative": (1, 2),
        "open_control": (0, 2),
        "noop_control": (0, 2),
    }:
        raise RuntimeError("the installed CLI did not reproduce the controls and decision arms")


def verify_installed_commands(cli: Path, work: Path) -> None:
    doctor = json.loads(run(str(cli), "doctor", "--json", cwd=work, capture=True))
    if (
        not doctor["fixture_only"]
        or doctor["provider_calls"] != 0
        or {item["capture_method"] for item in doctor["backends"]}
        != {"logical_serialized", "filesystem"}
    ):
        raise RuntimeError("the installed CLI did not confirm offline fixture prerequisites")
    demo = json.loads(
        run(str(cli), "demo", "--offline", "--output", "demo", cwd=work, capture=True)
    )
    experiment = json.loads((work / "demo" / "experiment.json").read_bytes())
    report = json.loads((work / "demo" / "report.json").read_bytes())
    audit = json.loads(
        run(
            str(cli),
            "compare",
            "--experiment",
            experiment["experiment_id"],
            "--run",
            "demo",
            "--format",
            "json",
            cwd=work,
            capture=True,
        )
    )
    if report != audit or demo != audit:
        raise RuntimeError("the installed CLI did not reproduce the committed report")
    verify_fixture_report(report)


def verify_installed_queue(cli: Path, work: Path) -> None:
    queued = json.loads(
        run(
            str(cli),
            "jobs",
            "schedule",
            "--run",
            "scheduled",
            "--backend",
            "logical",
            "--workers",
            "2",
            cwd=work,
            capture=True,
        )
    )
    if (queued["queued"], queued["attempts"], queued["spent_actions"]) != (8, 0, 0):
        raise RuntimeError("the installed scheduler did not admit the frozen fixture plan")
    completed = json.loads(
        run(str(cli), "jobs", "resume", "--run", "scheduled", cwd=work, capture=True)
    )
    if (
        completed["completed"],
        completed["attempts"],
        completed["spent_actions"],
        completed["reserved_actions"],
        completed["unresolved_actions"],
        completed["model_calls"],
    ) != (8, 8, 16, 0, 0, 0):
        raise RuntimeError("the installed scheduler did not settle the fixture plan exactly once")
    status = json.loads(
        run(str(cli), "jobs", "status", "--run", "scheduled", cwd=work, capture=True)
    )
    if status != completed:
        raise RuntimeError("the installed scheduler status differed from the completed campaign")
    report = json.loads(
        run(str(cli), "jobs", "report", "--run", "scheduled", cwd=work, capture=True)
    )
    verify_fixture_report(report)


def verify_installed_research(python: str, work: Path) -> None:
    adapters = json.loads(
        run(
            python,
            "-I",
            "-c",
            (
                "from pathlib import Path;"
                "from continuum.core.canonical import encode;"
                "from continuum.m5_fixture import run_adapter_fixtures;"
                "print(encode(run_adapter_fixtures(Path('adapters'))).decode())"
            ),
            cwd=work,
            capture=True,
        )
    )
    provider = adapters["provider"]
    if (
        provider["reward"],
        provider["dispatches"],
        provider["complete_usage"],
        provider["missing_usage"],
        provider["token_exposure"],
    ) != (1, 3, 2, 1, 1220):
        raise RuntimeError("the installed provider fixture did not reproduce score and usage")
    scores = [outcome["reward"] for outcome in adapters["swg_outcomes"]]
    if not adapters["synthesized_swg_fixture"] or scores != [0, 0, 1, 1, 0, 0, 0, 0]:
        raise RuntimeError("the installed SWG fixture did not reproduce the matched outcomes")
    r0 = json.loads(
        run(
            python,
            "-I",
            "-m",
            "continuum.analysis",
            "r0",
            "--roots",
            "2",
            "--repeats",
            "16",
            "--output",
            "r0",
            cwd=work,
            capture=True,
        )
    )
    if not r0["gate_passed"] or r0["observed_outcomes"] != 768 or r0["provider_calls"] != 0:
        raise RuntimeError("the installed exact-value analysis fixture failed")


def main() -> None:
    with (
        TemporaryDirectory(prefix=".continuum-install-", dir=ROOT) as scratch,
        TemporaryDirectory(prefix="continuum-smoke-") as external,
    ):
        work = Path(scratch)
        run_cwd = Path(external)
        dist = work / "dist"
        first_build = build(dist)
        if first_build != build(work / "rebuilt"):
            raise RuntimeError("two builds from the same source produced different bytes")
        (wheel,) = dist.glob("*.whl")
        (sdist,) = dist.glob("*.tar.gz")
        venv = work / "venv"
        run(
            "uv",
            "sync",
            "--locked",
            "--no-dev",
            "--no-install-project",
            "--python",
            sys.executable,
            project_env=venv,
        )
        bin_dir = venv / ("Scripts" if os.name == "nt" else "bin")
        suffix = ".exe" if os.name == "nt" else ""
        python = str(bin_dir / f"python{suffix}")
        run("uv", "pip", "install", "--no-deps", "--python", python, str(wheel))
        run("uv", "pip", "check", "--python", python)
        run(
            python,
            "-I",
            "-c",
            (
                "import hashlib, sys, continuum;"
                "from importlib.resources import files;"
                "from pathlib import Path;"
                "assert Path(continuum.__file__).is_relative_to(Path(sys.prefix));"
                "lock = files(continuum).joinpath('_uv.lock').read_bytes();"
                "assert hashlib.sha256(lock).hexdigest() == sys.argv[1]"
            ),
            checksum(ROOT / "uv.lock"),
            cwd=run_cwd,
        )
        cli = bin_dir / f"continuum{suffix}"
        verify_installed_commands(cli, run_cwd)
        verify_installed_queue(cli, run_cwd)
        verify_installed_research(python, run_cwd)
        print(f"Reproducible source distribution {sdist.name} {first_build[sdist.name]}")
        print(f"Reproducible wheel {wheel.name} {first_build[wheel.name]}")
        print("Fresh offline installation reproduced the committed fixture reports.")


if __name__ == "__main__":
    main()
