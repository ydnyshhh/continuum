"""Build from source and exercise the installed entry point without network access."""

import argparse
import csv
import gzip
import hashlib
import io
import json
import os
import re
import shlex
import subprocess
import sys
import tarfile
import tomllib
from base64 import urlsafe_b64encode
from configparser import ConfigParser
from email.parser import BytesParser
from pathlib import Path
from shutil import copyfile, copytree, ignore_patterns
from tempfile import TemporaryDirectory
from textwrap import dedent
from time import monotonic
from zipfile import ZipFile

from hatchling.metadata.core import ProjectMetadata
from packaging.requirements import Requirement

ROOT = Path(__file__).resolve().parents[1]
ARCHITECTURE_EVIDENCE = Path("docs/architecture/evidence")
RESEARCH_EVIDENCE = Path("docs/research/experiments/m16")
LOCAL_VM_EVIDENCE = ARCHITECTURE_EVIDENCE / "m13/native-sample.tar.gz"
TYPING_MARKERS = (
    Path("continuum/v2/py.typed"),
    Path("continuum/execution/py.typed"),
    Path("continuum/campaign/py.typed"),
    Path("continuum/remote_campaign/py.typed"),
)
DOWNSTREAM_CONSUMER = Path("tests/fixtures/m19_consumer")
REQUIRED_SOURCE_EVIDENCE = (
    ARCHITECTURE_EVIDENCE / "m7/codex-report.json",
    ARCHITECTURE_EVIDENCE / "m7/claude-report.json",
    ARCHITECTURE_EVIDENCE / "m10/r2-container-repeat-ubuntu.json",
    ARCHITECTURE_EVIDENCE / "m11/loopback-scale-ubuntu.json",
    ARCHITECTURE_EVIDENCE / "m12/windows-native/report.json",
    ARCHITECTURE_EVIDENCE / "m13/qemu-package-lock.tsv",
    ARCHITECTURE_EVIDENCE / "m13/ubuntu-wsl-qemu-report.json",
    ARCHITECTURE_EVIDENCE / "m13/ubuntu-wsl-qemu-summary.json",
    ARCHITECTURE_EVIDENCE / "m14/r3-protocol.json",
    ARCHITECTURE_EVIDENCE / "m14/r3-report.json",
    RESEARCH_EVIDENCE / "config.toml",
    RESEARCH_EVIDENCE / "protocol.md",
    RESEARCH_EVIDENCE / "r1-fixtures.json",
    RESEARCH_EVIDENCE / "report.md",
    RESEARCH_EVIDENCE / "analysis.py",
    RESEARCH_EVIDENCE / "evidence/run_manifest.json",
    RESEARCH_EVIDENCE / "evidence/publication_manifest.json",
)
RELEASE_EXAMPLE = Path("examples/quickstart/nested-scheduling.py")
NATIVE_SAMPLE_MEMBER_BYTES = 2_000_000
NATIVE_SAMPLE_TAR_BYTES = 8_100_000


def run(
    *command: str,
    cwd: Path = ROOT,
    capture: bool = False,
    project_env: Path | None = None,
    expected_exit: int = 0,
) -> str:
    environment = os.environ.copy()
    environment.pop("PYTHONPATH", None)
    environment.pop("PYTHONHOME", None)
    for name in ("PRIME_API_KEY", "OPENAI_API_KEY", "ANTHROPIC_API_KEY", "PRIME_TEAM_ID"):
        environment.pop(name, None)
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
        stdout=subprocess.PIPE if capture else None,
        encoding="utf-8",
    )
    if result.returncode != expected_exit:
        raise RuntimeError(
            f"expected exit {expected_exit}, got {result.returncode} from {command}: "
            f"{result.stdout or ''}"
        )
    return result.stdout or ""


def checksum(path: Path) -> str:
    with path.open("rb") as source:
        return hashlib.file_digest(source, "sha256").hexdigest()


def build_source(
    checkout: Path, work: Path, *, working_tree: bool = False
) -> tuple[Path, dict[str, str]]:
    """Select one source directory and describe the provenance the verifier can prove."""
    if working_tree:
        return checkout, {"kind": "working_tree"}
    if not (checkout / ".git").exists():
        return checkout, {"kind": "source_directory"}

    commit, tree = run(
        "git", "log", "-1", "--format=%H %T", "HEAD", cwd=checkout, capture=True
    ).split()
    archive = work / "source.tar"
    run("git", "archive", "--format=tar", f"--output={archive}", commit, cwd=checkout)
    source = work / "source"
    source.mkdir()
    with tarfile.open(archive, "r:") as contents:
        contents.extractall(source, filter="data")
    return source, {
        "kind": "git_archive",
        "commit": commit,
        "tree": tree,
        "archive_sha256": checksum(archive),
    }


def build(output: Path, source_root: Path) -> dict[str, str]:
    run(
        "uv",
        "build",
        "--no-build-isolation",
        "--python",
        sys.executable,
        "--out-dir",
        str(output),
        cwd=source_root,
    )
    return {file.name: checksum(file) for file in output.iterdir()}


def verify_source_evidence(sdist: Path, source_root: Path = ROOT) -> None:
    for path in REQUIRED_SOURCE_EVIDENCE:
        if not (source_root / path).is_file():
            raise RuntimeError(f"verification evidence missing in source: {path}")

    top = sdist.name.removesuffix(".tar.gz")
    roots = (ARCHITECTURE_EVIDENCE, RESEARCH_EVIDENCE)
    prefixes = tuple(f"{top}/{directory.as_posix()}/" for directory in roots)
    expected = {
        f"{top}/{path.relative_to(source_root).as_posix()}": path
        for directory in roots
        for path in (source_root / directory).rglob("*")
        if path.is_file() and path.suffix != ".pyc" and path != source_root / LOCAL_VM_EVIDENCE
    }
    with tarfile.open(sdist, "r:gz") as archive:
        members = [item for item in archive if item.name.startswith(prefixes) and not item.isdir()]
        names = {item.name for item in members}
        if names != expected.keys() or len(members) != len(expected):
            raise RuntimeError("sdist evidence membership differs from the source inventory")
        for member in members:
            path = expected[member.name]
            relative = path.relative_to(source_root).as_posix()
            source = archive.extractfile(member) if member.isfile() else None
            if source is None:
                raise RuntimeError(f"verification evidence is not an archive file: {relative}")
            with source:
                if hashlib.file_digest(source, "sha256").hexdigest() != checksum(path):
                    raise RuntimeError(f"sdist changed verification evidence: {relative}")


def verify_wheel_payload(wheel: Path, source_root: Path = ROOT) -> None:
    """Check this project's pure-Python wheel, not arbitrary wheel layouts."""
    project = tomllib.loads((source_root / "pyproject.toml").read_text(encoding="utf-8"))["project"]
    distribution = f"{project['name'].replace('-', '_')}-{project['version']}"
    if wheel.name != f"{distribution}-py3-none-any.whl":
        raise RuntimeError("wheel filename does not match the local development build")

    source = source_root / "src"
    required = {
        path.relative_to(source).as_posix(): path
        for path in (source / "continuum").rglob("*")
        if path.is_file() and path.suffix in {".py", ".S"}
    }
    if "continuum/backends/_vm_guest.S" not in required:
        raise RuntimeError("repository-owned VM guest source is required for the native fixture")
    for marker in TYPING_MARKERS:
        if not (source / marker).is_file():
            raise RuntimeError(f"scoped typing marker is missing from source: {marker.as_posix()}")
        required[marker.as_posix()] = source / marker
    required["continuum/_uv.lock"] = source_root / "uv.lock"
    metadata = f"{distribution}.dist-info"
    licenses = ProjectMetadata(str(source_root), None).core.license_files
    for name in licenses:
        path = source_root / name
        if not path.resolve().is_relative_to(source_root.resolve()):
            raise RuntimeError(f"wheel license source is outside the approved source: {name}")
        required[f"{metadata}/licenses/{name}"] = path
    record = f"{metadata}/RECORD"
    expected = set(required) | {
        f"{metadata}/{name}" for name in ("METADATA", "WHEEL", "entry_points.txt", "RECORD")
    }
    with ZipFile(wheel) as archive:
        names = archive.namelist()
        if len(names) != len(expected) or set(names) != expected:
            raise RuntimeError(
                "wheel payload differs from the approved source and metadata inventory"
            )
        rows = list(csv.reader(io.StringIO(archive.read(record).decode("utf-8"))))
        if len(rows) != len(expected) or any(len(row) != 3 for row in rows):
            raise RuntimeError("wheel RECORD has invalid rows")
        if {row[0] for row in rows} != expected or [record, "", ""] not in rows:
            raise RuntimeError("wheel RECORD membership differs from the wheel payload")
        for name, recorded_hash, size in rows:
            if name == record:
                continue
            data = archive.read(name)
            digest = hashlib.sha256(data).digest()
            encoded = urlsafe_b64encode(digest).rstrip(b"=").decode("ascii")
            if recorded_hash != f"sha256={encoded}" or size != str(len(data)):
                raise RuntimeError(f"wheel RECORD mismatch for {name}")
            if name in required and digest.hex() != checksum(required[name]):
                raise RuntimeError(f"wheel content differs from source: {name}")

        details = BytesParser().parsebytes(archive.read(f"{metadata}/METADATA"))
        if (
            details["Name"] != project["name"]
            or details["Version"] != project["version"]
            or set(details.get("Requires-Python", "").split(","))
            != set(project["requires-python"].split(","))
            or sorted(details.get_all("License-File", ())) != licenses
        ):
            raise RuntimeError("wheel metadata does not match pyproject.toml")
        extras = project.get("optional-dependencies", {})
        expected_requirements = {Requirement(item) for item in project.get("dependencies", ())} | {
            Requirement(f'{item}; extra == "{extra}"')
            for extra, items in extras.items()
            for item in items
        }
        if (
            set(details.get_all("Provides-Extra", ())) != extras.keys()
            or {Requirement(item) for item in details.get_all("Requires-Dist", ())}
            != expected_requirements
        ):
            raise RuntimeError("wheel dependency metadata differs from pyproject.toml")

        entry_points = ConfigParser(interpolation=None)
        entry_points.read_string(archive.read(f"{metadata}/entry_points.txt").decode("utf-8"))
        if (
            entry_points.sections() != ["console_scripts"]
            or dict(entry_points["console_scripts"]) != project["scripts"]
        ):
            raise RuntimeError("wheel entry points differ from pyproject.toml")


def prepare_native_sample(archive_path: Path, destination: Path) -> None:
    """Materialize the four known types of fixture evidence for the installed audit."""
    if archive_path.stat().st_size > NATIVE_SAMPLE_MEMBER_BYTES:
        raise RuntimeError("compressed native sample exceeds its size limit")
    with gzip.open(archive_path, "rb") as compressed:
        payload = compressed.read(NATIVE_SAMPLE_TAR_BYTES + 1)
    if len(payload) > NATIVE_SAMPLE_TAR_BYTES:
        raise RuntimeError("expanded native sample exceeds its size limit")
    cut_pattern = re.compile(r"artifacts/sha256/[0-9a-f]{2}/[0-9a-f]{64}")
    image_pattern = re.compile(r"vm-images/[0-9a-f]{64}")
    with tarfile.open(fileobj=io.BytesIO(payload), mode="r:") as archive:
        members = archive.getmembers()
        names = {item.name for item in members}
        if (
            len(members) != 4
            or len(names) != 4
            or "report.json" not in names
            or sum(cut_pattern.fullmatch(name) is not None for name in names) != 1
            or sum(image_pattern.fullmatch(name) is not None for name in names) != 2
            or any(
                not item.isfile() or not 0 < item.size <= NATIVE_SAMPLE_MEMBER_BYTES
                for item in members
            )
        ):
            raise RuntimeError("unexpected native sample archive members")
        for item in members:
            source = archive.extractfile(item)
            if source is None:
                raise RuntimeError("native sample archive member is unreadable")
            path = destination / item.name
            path.parent.mkdir(parents=True, exist_ok=True)
            with source, path.open("xb") as output:
                output.write(source.read())


def verify_installed_native_sample(
    python: str, work: Path, archive: Path, source_root: Path = ROOT
) -> None:
    if not archive.is_file() or archive.stat().st_size > NATIVE_SAMPLE_MEMBER_BYTES:
        raise RuntimeError("local native sample must be a regular file within the size limit")
    evidence = source_root / LOCAL_VM_EVIDENCE.parent
    source = evidence / "ubuntu-wsl-qemu-report.json"
    summary = json.loads((evidence / "ubuntu-wsl-qemu-summary.json").read_bytes())
    if (f"sha256:{checksum(archive)}", f"sha256:{checksum(source)}") != (
        summary["native_sample_digest"],
        summary["report_digest"],
    ):
        raise RuntimeError("native sample or trial report differs from the measured summary")
    prepare_native_sample(archive, work / "native-sample")
    measured = json.loads(source.read_bytes())
    audited = json.loads(
        run(
            python,
            "-I",
            "-m",
            "continuum.vm_fixture",
            "audit",
            "--run",
            "native-sample",
            cwd=work,
            capture=True,
        )
    )
    expected = {
        **measured,
        "trials": measured["trials"][:1],
        "artifact_bytes": audited["artifact_bytes"],
    }
    if audited != expected:
        raise RuntimeError("installed native sample audit differs from the first retained trial")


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


def verify_installed_experiment(cli: Path, work: Path, source_root: Path) -> None:
    config = work / "allocation-quickstart.toml"
    config.write_bytes((source_root / "examples/quickstart/allocation.toml").read_bytes())
    entry = (str(cli), "experiment")
    started = monotonic()
    capability = json.loads(run(*entry, "doctor", cwd=work, capture=True))
    preview = json.loads(
        run(*entry, "plan", "--dry-run", "--config", str(config), cwd=work, capture=True)
    )
    if (
        capability["participants_prepared"]
        or capability["provider_calls"] != 0
        or preview["provider_calls"] != 0
        or preview["planned_branches"] != 8
        or preview["max_action_admissions"] != 27
    ):
        raise RuntimeError("the installed SDK CLI did not produce the offline quickstart plan")
    run_report = run(
        *entry, "run", "--config", str(config), "--output", "allocation", cwd=work, capture=True
    )
    audited = run(*entry, "audit", "--run", "allocation", cwd=work, capture=True)
    verify_allocation_report(run_report, audited)
    print(f"Installed SDK CLI quickstart reached an audited score in {monotonic() - started:.2f}s.")


def verify_allocation_report(run_output: str, audit_output: str) -> None:
    run_report = json.loads(run_output)
    audited = json.loads(audit_output)
    if (
        audited != run_report
        or audited["historical"]["scalar"] != 0
        or audited["n_valid"] != 8
        or audited["n_invalid"] != 0
        or [row["scalar"] for row in audited["outcomes"] if row["arm"] == "fulfill_request"]
        != [1, 1]
    ):
        raise RuntimeError(
            "the installed SDK CLI did not reproduce the audited allocation experiment"
        )


def verify_readme_quickstart(sdist: Path, work: Path) -> None:
    """Exercise the documented commands in a fresh offline no-dev source install."""
    checkout = work / "doc"
    checkout.mkdir()
    with tarfile.open(sdist, "r:gz") as archive:
        archive.extractall(checkout, filter="data")
    (project,) = checkout.iterdir()
    readme = (project / "README.md").read_text(encoding="utf-8")
    _, start, quickstart = readme.partition("## Quickstart\n\n~~~sh\n")
    snippet, end, _ = quickstart.partition("\n~~~")
    commands = tuple(tuple(shlex.split(line)) for line in snippet.splitlines())
    prefix = ("uv", "run", "--offline", "--no-sync", "continuum", "experiment")
    if (
        not start
        or not end
        or commands
        != (
            ("uv", "sync", "--locked", "--python", "3.12.11", "--no-dev"),
            (
                *prefix,
                "run",
                "--config",
                "examples/quickstart/allocation.toml",
                "--output",
                "runs/first-replay",
            ),
            (*prefix, "audit", "--run", "runs/first-replay"),
        )
    ):
        raise RuntimeError(
            "README quickstart commands diverged from the offline allocation example"
        )
    started = monotonic()
    setup, execute, audit = commands
    environment = work / "doc-env"
    run(*setup, cwd=project, project_env=environment)
    run_report = run(*execute, cwd=project, project_env=environment, capture=True)
    audited = run(*audit, cwd=project, project_env=environment, capture=True)
    verify_allocation_report(run_report, audited)
    print(
        f"README quickstart commands reproduced the audited score in {monotonic() - started:.2f}s."
    )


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


def verify_installed_campaign(python: str, work: Path) -> None:
    source = dedent("""\
        import sys
        from importlib.resources import files
        from pathlib import Path

        import continuum.campaign
        from continuum.campaign import (
            PHASES,
            Attempt,
            AttemptResult,
            Campaign,
            CampaignJob,
            CampaignPolicy,
            Usage,
            WorkerProfile,
        )
        from continuum.v2 import ImplementationRef, SchemaRef, bytes_identity

        assert Path(continuum.campaign.__file__).is_relative_to(Path(sys.prefix))
        assert files(continuum.campaign).joinpath("py.typed").is_file()
        root = Path("installed-campaign")
        artifact_store = Campaign(root).store
        plan = artifact_store.put_blob(b"offline campaign installation plan")
        evidence = artifact_store.put_blob(b"verified detached completion")
        implementation = ImplementationRef(
            implementation=SchemaRef(
                namespace="continuum.install", name="local-campaign", version=1,
            ),
            configuration_digest=bytes_identity(b"installed-campaign-smoke-v1"),
        )
        consumption = Usage(actions=1)
        job = CampaignJob(
            slot="control", plan=plan, implementation=implementation, allowance=consumption,
        )
        campaign = Campaign.create(
            root,
            CampaignPolicy(budget=consumption),
            (job,),
        )

        def execute(attempt: Attempt) -> AttemptResult:
            for phase in PHASES:
                attempt.phase(phase)
                if phase == "running":
                    attempt.admit_action()
            return AttemptResult(status="succeeded", artifact=evidence)

        status = campaign.run(WorkerProfile(implementations=(implementation,)), execute)
        assert status.succeeded == status.attempts == 1
        assert status.spent == consumption and status.reserved == status.unresolved == Usage()
        reopened = Campaign(root)
        assert reopened.status() == status
        assert reopened.audit()[-1].kind == "succeeded"
        (committed,) = reopened.results()
        assert committed.result.artifact == evidence
        print("Installed campaign scheduled, committed, reopened and audited one offline attempt.")
    """)
    run(python, "-I", "-c", source, cwd=work)


def verify_installed_remote_campaign(python: str, work: Path) -> None:
    """Check the detached base wheel's typed remote surface without starting services."""
    source = dedent("""\
        import sys
        from importlib.resources import files
        from importlib.util import find_spec
        from pathlib import Path
        from typing import assert_type

        import continuum.remote_campaign as remote
        from continuum.remote_campaign import Coordinator, Grant, Transport, Worker, WorkerExecution
        from continuum.remote_campaign.transport import RemoteClient

        def client_surface(client: RemoteClient) -> Transport:
            return client

        def worker_surface(worker: Worker, grant: Grant) -> None:
            assert_type(worker.claim("synthetic"), Grant | None)
            assert_type(worker.execute(grant, "synthetic"), WorkerExecution)

        def coordinator_surface(coordinator: Coordinator) -> None:
            assert_type(coordinator.dispatch("worker", "check", b""), bytes)

        origin = remote.__file__
        assert origin is not None and Path(origin).is_relative_to(Path(sys.prefix))
        assert files(remote).joinpath("py.typed").is_file()
        assert find_spec("prime_sandboxes") is None
        print("Installed remote campaign exposes its typed surface from the offline base wheel.")
    """)
    run(python, "-I", "-c", source, cwd=work)
    smoke = work / "remote_surface.py"
    smoke.write_text(source, encoding="utf-8")
    configuration = work / "remote-pyright.json"
    configuration.write_text(
        json.dumps({"include": [smoke.name], "typeCheckingMode": "strict"}), encoding="utf-8"
    )
    run(
        sys.executable,
        "-m",
        "pyright",
        "--project",
        str(configuration),
        "--pythonpath",
        python,
        cwd=work,
    )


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


def verify_installed_downstream(python: str, work: Path, dist: Path, source_root: Path) -> None:
    """Build, install and type-check a downstream consumer apart from the source checkout."""
    consumer = work / "m19-consumer"
    copytree(source_root / DOWNSTREAM_CONSUMER, consumer, ignore=ignore_patterns("__pycache__"))
    run(
        "uv",
        "build",
        "--wheel",
        "--no-build-isolation",
        "--python",
        sys.executable,
        "--out-dir",
        str(dist),
        cwd=consumer,
    )
    (wheel,) = dist.glob("continuum_m19_consumer-*.whl")
    run("uv", "pip", "install", "--no-deps", "--python", python, str(wheel), cwd=work)
    run("uv", "pip", "check", "--python", python, cwd=work)
    run(python, "-I", "-m", "m19_consumer.conformance", cwd=work)
    run(python, "-I", "-m", "m19_consumer.runtime_conformance", cwd=work)
    started = monotonic()
    run(python, "-I", "-m", "m19_consumer.managed", cwd=work)
    print(f"Installed managed extension reached an audited score in {monotonic() - started:.2f}s.")

    pyright = (sys.executable, "-m", "pyright", "--project", str(consumer), "--pythonpath", python)
    run(*pyright, cwd=work)
    control = consumer / "typing_controls" / "wrong_domain.py"
    output = run(*pyright, "--outputjson", str(control), cwd=work, capture=True, expected_exit=1)
    diagnostics = json.loads(output)["generalDiagnostics"]
    if len(diagnostics) != 1 or (
        Path(diagnostics[0].get("file", "")) != control
        or diagnostics[0].get("rule") != "reportArgumentType"
        or "WriteReport" not in diagnostics[0].get("message", "")
        or "ScheduleAction" not in diagnostics[0].get("message", "")
    ):
        raise RuntimeError(f"unexpected downstream typing control diagnostics: {diagnostics}")
    print("Detached package passed runtime and strict typing checks and rejected the wrong type.")


def retain_release(
    output: Path,
    wheel: Path,
    sdist: Path,
    inventory: Path,
    lock_hash: str,
    source_identity: dict[str, str],
) -> None:
    """Retain an exact verified build, with a manifest written after all payloads."""
    rows = json.loads(inventory.read_bytes())
    components = [
        {
            "type": "library",
            "name": row["name"],
            "version": row["version"],
            "purl": f"pkg:pypi/{row['name']}@{row['version']}",
            "bom-ref": row["name"],
        }
        for row in rows
    ]
    (project,) = [
        component for component in components if component["name"] == "continuum-counterfactual"
    ]
    by_name = {str(component["name"]): component for component in components}
    dependencies = []
    for row in rows:
        names = set()
        for raw in row["requirements"]:
            requirement = Requirement(raw)
            if requirement.marker is None or requirement.marker.evaluate({"extra": ""}):
                key = re.sub(r"[-_.]+", "-", requirement.name).lower()
                if key not in by_name:
                    raise RuntimeError(f"base installation lacks dependency {key}")
                names.add(key)
        dependencies.append({"ref": row["name"], "dependsOn": sorted(names)})
    sbom = {
        "$schema": "http://cyclonedx.org/schema/bom-1.6.schema.json",
        "bomFormat": "CycloneDX",
        "specVersion": "1.6",
        "version": 1,
        "metadata": {"component": project},
        "components": [component for component in components if component != project],
        "dependencies": dependencies,
    }
    output.mkdir(parents=True, exist_ok=False)
    for artifact in (wheel, sdist):
        copyfile(artifact, output / artifact.name)
    copyfile(inventory, output / "dependency-notice-inventory.json")
    with (output / "sbom.cdx.json").open("x", encoding="utf-8", newline="\n") as handle:
        json.dump(sbom, handle, indent=2, sort_keys=True)
        handle.write("\n")
    manifest = {
        "schema_version": 2,
        "profile": "locked-offline-base-install",
        "source": source_identity,
        "lock_sha256": lock_hash,
        "files": {file.name: checksum(file) for file in sorted(output.iterdir())},
    }
    with (output / "build-verification.json").open("x", encoding="utf-8", newline="\n") as handle:
        json.dump(manifest, handle, indent=2, sort_keys=True)
        handle.write("\n")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--retain-to", type=Path, help="write verified files to a new directory")
    parser.add_argument(
        "--working-tree", action="store_true", help="verify local edits without Git provenance"
    )
    args = parser.parse_args()
    retain_to = args.retain_to
    if retain_to is not None and retain_to.exists():
        parser.error("--retain-to must name a new directory")
    with (
        TemporaryDirectory(prefix=".continuum-install-", dir=ROOT) as scratch,
        TemporaryDirectory(prefix="continuum-smoke-") as external,
    ):
        work = Path(scratch)
        run_cwd = Path(external)
        source_root, source_identity = build_source(ROOT, work, working_tree=args.working_tree)
        print(f"Verifying source {json.dumps(source_identity, sort_keys=True)}", flush=True)
        lock_hash = checksum(source_root / "uv.lock")
        dist = work / "dist"
        first_build = build(dist, source_root)
        if first_build != build(work / "rebuilt", source_root):
            raise RuntimeError("two builds from the same source produced different bytes")
        (wheel,) = dist.glob("*.whl")
        (sdist,) = dist.glob("*.tar.gz")
        verify_source_evidence(sdist, source_root)
        verify_wheel_payload(wheel, source_root)
        verify_readme_quickstart(sdist, work)
        venv = work / "venv"
        run(
            "uv",
            "sync",
            "--locked",
            "--no-dev",
            "--no-install-project",
            "--python",
            sys.executable,
            cwd=source_root,
            project_env=venv,
        )
        bin_dir = venv / ("Scripts" if os.name == "nt" else "bin")
        suffix = ".exe" if os.name == "nt" else ""
        python = str(bin_dir / f"python{suffix}")
        run("uv", "pip", "install", "--no-deps", "--python", python, str(wheel))
        run("uv", "pip", "check", "--python", python)
        inventory = work / "installed-base.json"
        if retain_to is not None:
            run(
                python,
                "-I",
                str(source_root / "scripts/release_inventory.py"),
                str(inventory),
                cwd=run_cwd,
            )
        run(
            python,
            "-I",
            "-c",
            (
                "import hashlib, sys, continuum, continuum.cli, continuum.execution;"
                "from importlib.resources import files;"
                "from importlib.util import find_spec;"
                "from pathlib import Path;"
                "assert Path(continuum.__file__).is_relative_to(Path(sys.prefix));"
                "assert all(find_spec(name) is None for name in "
                "('playwright', 'inspect_ai', 'verifiers', 'datasets', 'openai'));"
                "lock = files(continuum).joinpath('_uv.lock').read_bytes();"
                "assert hashlib.sha256(lock).hexdigest() == sys.argv[1]"
            ),
            lock_hash,
            cwd=run_cwd,
        )
        cli = bin_dir / f"continuum{suffix}"
        verify_installed_downstream(python, run_cwd, work / "m19-dist", source_root)
        example = run_cwd / RELEASE_EXAMPLE.name
        copyfile(source_root / RELEASE_EXAMPLE, example)
        branch = json.loads(
            run(python, "-I", str(example), "nested-scheduling", cwd=run_cwd, capture=True)
        )
        if branch["root_cuts"] != 2 or branch["nested_score"] != 0.5 or branch["events"] < 1:
            raise RuntimeError("installed multi-cut scheduling example diverged")
        print("Installed scheduling example audited two source cuts and a nested scored branch.")
        verify_installed_commands(cli, run_cwd)
        verify_installed_experiment(cli, run_cwd, source_root)
        verify_installed_queue(cli, run_cwd)
        verify_installed_campaign(python, run_cwd)
        verify_installed_remote_campaign(python, run_cwd)
        verify_installed_research(python, run_cwd)
        run(python, "-I", "-m", "continuum.research", "audit-r0", "--help", cwd=run_cwd)
        run(python, "-I", "-m", "continuum.vm_fixture", "audit", "--help", cwd=run_cwd)
        if native_sample := os.environ.get("CONTINUUM_VM_EVIDENCE_ARCHIVE"):
            verify_installed_native_sample(python, run_cwd, Path(native_sample), source_root)
            print("Installed auditor verified the explicitly supplied local native sample.")
        if retain_to is not None:
            retain_release(retain_to, wheel, sdist, inventory, lock_hash, source_identity)
        print(f"Reproducible source distribution {sdist.name} {first_build[sdist.name]}")
        print(f"Reproducible wheel {wheel.name} {first_build[wheel.name]}")
        print("Fresh offline installation reproduced the fixtures.")


if __name__ == "__main__":
    main()
