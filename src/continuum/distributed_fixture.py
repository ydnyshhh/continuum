"""Launch disposable TLS fixture processes and measure audited logical comparisons."""

import argparse
import json
import os
import platform
import re
import secrets
import shutil
import sqlite3
import ssl
import subprocess
import sys
import time
from collections.abc import Iterator
from contextlib import ExitStack, contextmanager
from pathlib import Path
from tempfile import TemporaryDirectory

from .artifacts import read_bounded_file, write_immutable_bytes
from .config import RunConfig
from .core.canonical import decode, encode
from .core.errors import ArtifactIntegrityError, ConfigError
from .distributed import DispatchReceipt, WorkerSummary
from .jobs import JobRegistry
from .orchestration import QueueOptions, audit, schedule
from .remote_protocol import PORT_MAX, Principal, ServerSecrets, WorkerSettings


def generate_certificate(directory: Path) -> tuple[Path, Path, str]:
    """Create a new self-signed leaf with an IPv4 loopback SAN and no network calls."""
    executable = shutil.which("openssl")
    if executable is None:
        raise ConfigError("the disposable TLS fixture requires the OpenSSL command on PATH")
    cert, key = directory / "fixture-cert.pem", directory / "fixture-key.pem"
    command = (
        executable,
        "req",
        "-x509",
        "-newkey",
        "rsa:2048",
        "-nodes",
        "-days",
        "2",
        "-subj",
        "/CN=Continuum-M11-Local-Fixture",
        "-addext",
        "subjectAltName=IP:127.0.0.1",
        "-addext",
        "basicConstraints=critical,CA:FALSE",
        "-keyout",
        str(key),
        "-out",
        str(cert),
    )
    try:
        subprocess.run(command, capture_output=True, check=True, timeout=15)
        version = subprocess.check_output((executable, "version"), timeout=15, text=True).strip()
    except (OSError, subprocess.SubprocessError) as error:
        raise ConfigError("OpenSSL could not generate the disposable fixture identity") from error
    return cert, key, version


def terminate(process: subprocess.Popen[str]) -> None:
    if process.poll() is not None:
        return
    process.terminate()
    try:
        process.wait(timeout=5)
    except subprocess.TimeoutExpired:
        process.kill()
        process.wait(timeout=5)


def await_file(path: Path, process: subprocess.Popen[str], timeout: float = 30.0) -> bytes:
    deadline = time.monotonic() + timeout
    while not path.exists():
        if process.poll() is not None:
            raise RuntimeError(f"fixture process exited {process.returncode} before readiness")
        if time.monotonic() >= deadline:
            raise RuntimeError("fixture process did not become ready")
        time.sleep(0.025)
    return read_bounded_file(path, limit=32 * 1024)


class FixtureProcesses:
    """Own two service processes, separate worker roots and short-lived fixture credentials."""

    def __init__(self, run: Path, directory: Path, workers: int, stack: ExitStack) -> None:
        if not 1 <= workers <= 32:
            raise ConfigError("choose 1–32 fixture worker identities")
        self.run = run.absolute().resolve()
        self.directory = directory.absolute().resolve()
        self.cert, self.key, self.openssl = generate_certificate(self.directory)
        self.principals = tuple(
            Principal(worker=f"worker-{index}", token=secrets.token_hex(32))
            for index in range(workers)
        )
        self.credentials = self.directory / "private.json"
        write_immutable_bytes(
            self.credentials,
            encode(ServerSecrets(signing_key=secrets.token_hex(32), principals=self.principals)),
        )
        self._stack = stack
        self._launches = 0
        self.coordinator, self.coordinator_port = self.launch_service("coordinator")
        self.artifacts, self.artifact_port = self.launch_service("artifacts")

    def launch(self, arguments: tuple[str, ...]) -> subprocess.Popen[str]:
        log = self.directory / f"child-{self._launches}.stderr"
        self._launches += 1
        executable = sys.executable
        environment: dict[str, str] | None = None
        if sys.platform == "win32" and sys.prefix != sys.base_prefix:
            # Keep the venv configuration while tracking the interpreter directly.
            # Terminating the Windows redirector can leave the child holding fixture files.
            base_executable = getattr(sys, "_base_executable", None)
            if not isinstance(base_executable, str) or not base_executable:
                raise ConfigError("the Windows fixture requires its base CPython executable")
            environment = {**os.environ, "__PYVENV_LAUNCHER__": executable}
            executable = base_executable
        with log.open("x", encoding="utf-8") as stderr:
            process = subprocess.Popen(
                (executable, "-I", *arguments),
                cwd=self.directory,
                stdin=subprocess.DEVNULL,
                stdout=subprocess.PIPE,
                stderr=stderr,
                text=True,
                encoding="utf-8",
                env=environment,
            )
        self._stack.callback(self._reap, process)
        return process

    @staticmethod
    def _reap(process: subprocess.Popen[str]) -> None:
        try:
            terminate(process)
        finally:
            if process.stdout is not None:
                process.stdout.close()

    def launch_service(self, name: str, *, port: int = 0) -> tuple[subprocess.Popen[str], int]:
        ready = self.directory / f"{name}-{self._launches}.port"
        process = self.launch(
            (
                "-m",
                "continuum.distributed",
                name,
                "--run",
                str(self.run),
                "--cert",
                str(self.cert),
                "--key",
                str(self.key),
                "--credentials",
                str(self.credentials),
                "--ready",
                str(ready),
                "--port",
                str(port),
            )
        )
        data = await_file(ready, process)
        if re.fullmatch(rb"[0-9]{1,5}", data) is None or not 1 <= int(data) <= PORT_MAX:
            raise RuntimeError("fixture process published an invalid port")
        return process, int(data)

    def settings(self, index: int) -> Path:
        settings = self.directory / f"worker-{index}.json"
        write_immutable_bytes(
            settings,
            encode(
                WorkerSettings(
                    principal=self.principals[index],
                    coordinator_port=self.coordinator_port,
                    artifact_port=self.artifact_port,
                )
            ),
        )
        return settings

    def launch_worker(self, index: int) -> subprocess.Popen[str]:
        scratch = self.directory / f"scratch-{self._launches}"
        scratch.mkdir(mode=0o700)
        return self.launch(
            (
                "-m",
                "continuum.distributed",
                "worker",
                "--settings",
                str(self.settings(index)),
                "--cert",
                str(self.cert),
                "--scratch-parent",
                str(scratch),
            )
        )


@contextmanager
def fixture_processes(run: Path, workers: int) -> Iterator[FixtureProcesses]:
    # ExitStack reaps every subprocess before the private launch files are deleted.
    with TemporaryDirectory(prefix="continuum-tls-fixture-") as temporary, ExitStack() as stack:
        yield FixtureProcesses(run, Path(temporary), workers, stack)


def worker_summary(process: subprocess.Popen[str], timeout: float) -> WorkerSummary:
    stdout, _ = process.communicate(timeout=timeout)
    if process.returncode != 0:
        raise RuntimeError(f"fixture worker {process.pid} exited {process.returncode}")
    return decode(WorkerSummary, stdout.strip().encode("utf-8"))


def _percentiles_ms(seconds: list[float]) -> dict[str, float]:
    ordered = sorted(seconds)
    return {
        f"p{point}": round(1000 * ordered[(len(ordered) - 1) * point // 100], 3)
        for point in (50, 95, 99)
    }


def run_fixture(run: Path, repeats: int, workers: int, timeout: float) -> dict[str, object]:
    started = time.perf_counter()
    admitted = schedule(
        run, RunConfig(backend="logical", repeats=repeats), QueueOptions(workers=workers)
    )
    planned = time.perf_counter()
    with fixture_processes(run, workers) as services:
        launching = time.perf_counter()
        processes = [services.launch_worker(index) for index in range(workers)]
        deadline = time.monotonic() + timeout
        summaries = [
            worker_summary(process, max(0.01, deadline - time.monotonic())) for process in processes
        ]
        finished = time.perf_counter()
        launch_metadata = {
            "openssl_cli": services.openssl,
            "coordinator_pid": services.coordinator.pid,
            "artifact_service_pid": services.artifacts.pid,
            "worker_pids": [process.pid for process in processes],
        }
    report = audit(run)
    registry = JobRegistry(run)
    state = registry.status()
    events = registry.verify_events()
    commits = [event for event in events if event.kind == "completed"]
    entries = registry.committed()
    if (
        state.completed != admitted.total
        or state.spent_actions != admitted.total * 2
        or state.attempts != admitted.total
        or state.unresolved_actions != 0
        or any(summary.interrupted for summary in summaries)
        or sum(summary.completed for summary in summaries) != admitted.total
        or len({event.rollout_id for event in commits}) != len(commits)
        or len(commits) != admitted.total
    ):
        raise ArtifactIntegrityError(
            "distributed fixture did not produce one audited job per rollout"
        )
    stopwatch: dict[str, int] = {}
    queue_age: list[float] = []
    for event in events:
        if event.rollout_id is None:
            continue
        if event.kind == "queued":
            stopwatch[event.rollout_id] = event.at_ns
        elif event.kind == "leased":
            queue_age.append((event.at_ns - stopwatch.pop(event.rollout_id)) / 1_000_000_000)
    cache_hits = 0
    for entry in entries:
        receipt = decode(
            DispatchReceipt,
            read_bounded_file(
                run.absolute().resolve() / "remote-dispatch" / f"{entry.attempt_id}.json",
            ),
        )
        if (
            receipt.grant.job != entry.job
            or receipt.grant.attempt_id != entry.attempt_id
            or receipt.grant.campaign != admitted.campaign
        ):
            raise ArtifactIntegrityError("durable dispatch differs from its committed rollout")
        cache_hits += receipt.locality_hit
    byte_totals = {
        "downloaded_payload_bytes": sum(summary.downloaded_bytes for summary in summaries),
        "uploaded_payload_bytes": sum(summary.uploaded_bytes for summary in summaries),
        "retained_file_bytes": sum(
            path.stat().st_size for path in run.rglob("*") if path.is_file()
        ),
    }
    return {
        "workload": "logical report fixture, two actions per rollout, four balanced arms",
        "platform": platform.platform(),
        "architecture": platform.machine(),
        "python": platform.python_version(),
        "python_tls": ssl.OPENSSL_VERSION,
        "sqlite": sqlite3.sqlite_version,
        "logical_cpus": os.cpu_count(),
        "network": "IPv4 loopback TLS, separate worker, coordinator and artifact processes",
        "filesystem": str(run.absolute().anchor),
        "cache": "fresh worker cache, uncontrolled OS page cache",
        "planned_jobs": admitted.total,
        "workers": workers,
        "committed_jobs": state.completed,
        "duplicates": len(commits) - len({event.rollout_id for event in commits}),
        "invalid_jobs": state.invalid,
        "failed_jobs": state.failed,
        "provider_calls": state.model_calls,
        "known_action_charges": state.spent_actions,
        "unresolved_actions": state.unresolved_actions,
        "latency_ms_from_worker_claim_to_ack": _percentiles_ms(
            [latency for batch in summaries for latency in batch.job_seconds]
        ),
        "queue_age_ms_from_admission_to_lease": _percentiles_ms(queue_age),
        "admission_seconds": round(planned - started, 3),
        "services_start_seconds": round(launching - planned, 3),
        "execution_seconds": round(finished - launching, 3),
        "audit_and_teardown_seconds": round(time.perf_counter() - finished, 3),
        "jobs_per_second": round(state.completed / (finished - launching), 3),
        "cache_hits": cache_hits,
        "worker_cache_hits": sum(summary.locality_hits for summary in summaries),
        "workers_with_jobs": sum(summary.completed > 0 for summary in summaries),
        "byte_totals": byte_totals,
        "launch_metadata": launch_metadata,
        "audit_report": report.model_dump(mode="json"),
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--output", type=Path, required=True, help="fresh directory for the audited run"
    )
    parser.add_argument("--repeats", type=int, choices=range(2, 33), default=2)
    parser.add_argument("--workers", type=int, choices=range(1, 33), default=4)
    parser.add_argument(
        "--timeout", type=float, default=180.0, help="maximum seconds for fixture workers"
    )
    args = parser.parse_args()
    if not 1 <= args.timeout <= 3600:
        parser.error("choose a fixture worker timeout between 1 and 3600 seconds")
    print(
        json.dumps(
            run_fixture(args.output, args.repeats, args.workers, args.timeout),
            indent=2,
            sort_keys=True,
        )
    )


if __name__ == "__main__":
    main()
