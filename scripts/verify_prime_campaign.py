"""Drive installed Continuum fixtures inside an approved Prime experiment."""

import argparse
import hashlib
import json
import math
import os
import re
import shlex
import subprocess
import tarfile
import time
import tomllib
from contextlib import suppress
from dataclasses import asdict, dataclass
from pathlib import Path, PurePosixPath
from uuid import uuid4

from prime_sandboxes import APITimeoutError, CommandTimeoutError, LanRule, UploadTimeoutError
from run_prime_sandboxes import LIFETIME_MINUTES, RUNTIME_ENV, PrimeCloud, RunState, replace_worker

ROOT = PurePosixPath("/tmp/continuum-private-campaign")
FILES = ROOT / "assets"
PYTHON = ROOT / "venv/bin/python"
GUEST_SCRIPT = FILES / "guest.py"

BASIC_JOBS = 16
SCALE_JOBS = 128
SCALE_WORKERS = (1, 4, 8)
SCALE_ROUNDS = 3
CAPACITY_JOBS = 1024
MAX_WORKER_WAIT_SECONDS = 3600
CLEANUP_RESERVE_SECONDS = 180
LAUNCHER_MAX_RUNTIME_SECONDS = 60 * (LIFETIME_MINUTES - 10)
LAUNCHER_HANDOFF_RESERVE_SECONDS = 30
LEGACY_DRIVER_RUNTIME_SECONDS = 10_500
TRIAL_CONTROL_RESERVE_SECONDS = 90
FAULT_FIXED_RESERVE_SECONDS = 1200
PARTIAL_WORKER_DOWNLOAD_SECONDS = 15
PARTIAL_WORKER_STDOUT_CHARS = 4096
ASSET_UPLOAD_ATTEMPTS = 3
ASSET_VERIFY_MISS = 66
BOOTSTRAP_ASSETS = frozenset(
    ("assets.tar.gz", "server.crt", "worker.crt", "server.key", "worker.key", "grant.key")
)
BASE_PACKAGES = {
    "annotated-types",
    "pydantic",
    "pydantic-core",
    "typing-extensions",
    "typing-inspection",
}
PID_CHECK = """
import os, signal, sys
from pathlib import Path
pid = int(Path(sys.argv[1]).read_text())
argv = Path(f'/proc/{pid}/cmdline').read_bytes().split(b'\\0')
if sys.argv[2].encode() not in argv or sys.argv[3].encode() not in argv:
    raise SystemExit('fixture process does not own this pid')
os.kill(pid, signal.SIGKILL)
"""


VERIFY_INSTALL_ASSET = r"""
import hashlib, os, stat, sys, tempfile
from pathlib import Path

staged, destination = map(Path, sys.argv[1:3])
expected_size, expected_hash = int(sys.argv[3]), sys.argv[4]
missing_status = int(sys.argv[5])

def verify(source, copy=None):
    try:
        info = source.lstat()
    except FileNotFoundError:
        return False
    if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
        raise RuntimeError("bootstrap asset path must refer to a private regular file")
    if info.st_size != expected_size:
        return False
    count, digest = 0, hashlib.sha256()
    with source.open("rb") as payload:
        while block := payload.read(min(65_536, expected_size - count + 1)):
            count += len(block)
            if count > expected_size:
                return False
            digest.update(block)
            if copy is not None:
                copy.write(block)
    return count == expected_size and digest.hexdigest() == expected_hash

if not verify(destination):
    sealed = None
    try:
        with tempfile.NamedTemporaryFile(
            dir=staged.parent, prefix="verified-", delete=False
        ) as output:
            sealed = Path(output.name)
            if not verify(staged, output):
                raise SystemExit(missing_status)
            output.flush()
            os.fsync(output.fileno())
        os.replace(sealed, destination)
    finally:
        if sealed is not None:
            sealed.unlink(missing_ok=True)
"""

REMOVE_ASSET_STAGE = r"""
import sys
from pathlib import Path
stage = Path(sys.argv[1])
if stage.is_dir() and not stage.is_symlink():
    for item in stage.iterdir():
        if item.name == "incoming" or item.name.startswith("verified-"):
            item.unlink()
    stage.rmdir()
"""


@dataclass(frozen=True, slots=True)
class RuntimeWindow:
    source: str
    launcher_seconds: int | None
    driver_seconds: int
    handoff_reserve_seconds: int


def runtime_window(value: str | None) -> RuntimeWindow:
    """Use the launcher deadline with headroom for subprocess startup and evidence writes."""
    if value is None:
        return RuntimeWindow("legacy_fallback", None, LEGACY_DRIVER_RUNTIME_SECONDS, 0)
    if re.fullmatch(r"[1-9][0-9]{0,4}", value) is None:
        raise ValueError("launcher runtime must be a positive whole number of seconds")
    remaining = int(value)
    if remaining > LAUNCHER_MAX_RUNTIME_SECONDS:
        raise ValueError("launcher runtime exceeds the approved VM window")
    driver = remaining - LAUNCHER_HANDOFF_RESERVE_SECONDS
    if driver <= CLEANUP_RESERVE_SECONDS:
        raise TimeoutError("launcher runtime leaves no time before the driver cleanup reserve")
    return RuntimeWindow("launcher", remaining, driver, LAUNCHER_HANDOFF_RESERVE_SECONDS)


@dataclass(frozen=True, slots=True)
class TrialTiming:
    jobs: int
    prepare_seconds: float
    worker_seconds: float
    audit_seconds: float

    @property
    def worker_seconds_per_job(self) -> float:
        return self.worker_seconds / self.jobs


@dataclass(frozen=True, slots=True)
class TrialEstimate:
    prepare_seconds: int
    worker_seconds: int
    audit_seconds: int

    @property
    def total_seconds(self) -> int:
        return (
            self.prepare_seconds
            + self.worker_seconds
            + self.audit_seconds
            + TRIAL_CONTROL_RESERVE_SECONDS
        )

    @property
    def worker_limit_allows(self) -> bool:
        return self.worker_seconds <= MAX_WORKER_WAIT_SECONDS


@dataclass(frozen=True, slots=True)
class StagePlan:
    usable_seconds: int
    full_scale_seconds: int
    paired_round_seconds: int
    fault_reserve_seconds: int
    worker_wait_seconds: int
    worker_limit_allows_scale: bool
    faults_first: bool


def estimate_trial(
    jobs: int, basic: TrialTiming, observed: TrialTiming | None = None
) -> TrialEstimate:
    """Budget setup, execution, and audit from measured wall phases with headroom."""
    samples = (basic,) if observed is None else (basic, observed)
    if jobs < 1 or any(
        sample.jobs < 1
        or any(
            not math.isfinite(seconds) or seconds < 0
            for seconds in (sample.prepare_seconds, sample.worker_seconds, sample.audit_seconds)
        )
        for sample in samples
    ):
        raise ValueError("experiment timing needs finite phase samples and positive job counts")
    setup = max(sample.prepare_seconds / sample.jobs for sample in samples)
    audit = max(sample.audit_seconds / sample.jobs for sample in samples)
    worker = (observed if observed is not None else basic).worker_seconds_per_job
    # A first estimate uses the serialized basic rate for every worker count.
    return TrialEstimate(
        prepare_seconds=math.ceil(max(90, setup * jobs * 1.25 + 30)),
        worker_seconds=math.ceil(max(120, worker * jobs * 1.25 + 45)),
        audit_seconds=math.ceil(max(90, audit * jobs * 1.25 + 30)),
    )


def _pair_seconds(estimate: TrialEstimate) -> int:
    # Cold and warm share an immutable, quiescent preparation. Both use a fresh ledger.
    return 2 * estimate.total_seconds - estimate.prepare_seconds


def plan_stages(
    stages: str, basic: TrialTiming, remaining_seconds: float, *, faults_first: bool = False
) -> StagePlan:
    """Plan with elapsed-time evidence. Forecasts are never used as reported throughput."""
    if stages not in ("basic", "scaling", "faults", "all") or not math.isfinite(remaining_seconds):
        raise ValueError("invalid stage selection or experiment time limit")
    scale = estimate_trial(SCALE_JOBS, basic)
    usable = max(0, math.floor(remaining_seconds) - CLEANUP_RESERVE_SECONDS)
    paired_round = len(SCALE_WORKERS) * _pair_seconds(scale)
    full_scale = SCALE_ROUNDS * paired_round
    fault_reserve = FAULT_FIXED_RESERVE_SECONDS + math.ceil(
        18 * basic.worker_seconds_per_job * 1.25
    )
    return StagePlan(
        usable_seconds=usable,
        full_scale_seconds=full_scale,
        paired_round_seconds=paired_round,
        fault_reserve_seconds=fault_reserve,
        worker_wait_seconds=scale.worker_seconds,
        worker_limit_allows_scale=scale.worker_limit_allows,
        faults_first=stages == "faults"
        or (
            stages == "all"
            and (
                faults_first or not scale.worker_limit_allows or full_scale + fault_reserve > usable
            )
        ),
    )


def digest(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def _asset_command(sdk, guest, usable_seconds, *argv):
    timeout = min(25, usable_seconds())
    if timeout < 1:
        raise TimeoutError("asset staging exceeded the experiment runtime window")
    return sdk.execute_command(guest, shlex.join(map(str, argv)), timeout=timeout).exit_code


def _verify_asset(sdk, guest, usable_seconds, staged, remote, size, expected):
    command = (
        "python",
        "-I",
        "-c",
        VERIFY_INSTALL_ASSET,
        staged,
        remote,
        size,
        expected,
        ASSET_VERIFY_MISS,
    )
    try:
        return _asset_command(sdk, guest, usable_seconds, *command)
    except (CommandTimeoutError, APITimeoutError):
        # A replay reads any committed exact destination before trying to publish.
        return _asset_command(sdk, guest, usable_seconds, *command)


def stage_asset(sdk, guest, local: Path, remote: PurePosixPath, usable_seconds) -> None:
    """Stage only declared bootstrap assets, with no replay of experiment work."""
    if remote.parent != ROOT or remote.name not in BOOTSTRAP_ASSETS:
        raise ValueError("upload destination is outside the bootstrap asset inventory")
    size, expected = local.stat().st_size, digest(local)
    latest_timeout = None
    for _ in range(ASSET_UPLOAD_ATTEMPTS):
        if usable_seconds() < 7:
            raise TimeoutError("asset upload would consume the verification runtime reserve")
        stage = remote.with_name(".upload-" + uuid4().hex)
        incoming = stage / "incoming"
        try:
            try:
                if _asset_command(sdk, guest, usable_seconds, "mkdir", "-m", "700", stage) != 0:
                    raise RuntimeError("could not create a private bootstrap staging directory")
            except (CommandTimeoutError, APITimeoutError) as error:
                latest_timeout = error
                continue
            upload_wait = min(45, usable_seconds() - 5)
            if upload_wait < 1:
                raise TimeoutError("asset upload would consume the verification runtime reserve")
            transient = None
            try:
                sdk.upload_file(guest, str(incoming), str(local), timeout=upload_wait)
            except (UploadTimeoutError, APITimeoutError) as error:
                transient = error
            result = _verify_asset(sdk, guest, usable_seconds, incoming, remote, size, expected)
            if result == 0:
                return
            if result != ASSET_VERIFY_MISS or transient is None:
                raise RuntimeError("bootstrap asset failed exact length or SHA-256 verification")
            latest_timeout = transient
        finally:
            if usable_seconds() > 0:
                try:
                    _asset_command(
                        sdk, guest, usable_seconds, "python", "-I", "-c", REMOVE_ASSET_STAGE, stage
                    )
                except Exception:
                    # Final sandbox teardown owns any unreachable private bootstrap files.
                    pass
    raise TimeoutError("bootstrap upload exceeded its retry limit") from latest_timeout


def record(path, data):
    with path.open("x", encoding="utf-8", newline="\n") as output:
        json.dump(data, output, sort_keys=True, indent=2)
        output.write("\n")


def package_assets(args):
    locked = tomllib.loads(args.lock.read_text(encoding="utf-8"))["package"]
    wanted = {item["name"]: item for item in locked if item["name"] in BASE_PACKAGES}
    if wanted.keys() != BASE_PACKAGES:
        raise RuntimeError("offline asset lock lacks a required base dependency")
    files = {
        args.wheel.name: args.wheel,
        args.fixture_wheel.name: args.fixture_wheel,
        "guest.py": args.guest,
    }
    for item in wanted.values():
        (entry,) = [
            wheel
            for wheel in item["wheels"]
            if wheel["url"].endswith(
                ("-py3-none-any.whl", "-cp312-cp312-manylinux_2_17_x86_64.manylinux2014_x86_64.whl")
            )
        ]
        name = entry["url"].rsplit("/", 1)[-1]
        path = args.wheelhouse / name
        if path.stat().st_size != entry["size"] or "sha256:" + digest(path) != entry["hash"]:
            raise RuntimeError("a supplied Linux dependency differs from the lockfile")
        files[name] = path
    if any(re.fullmatch(r"[a-zA-Z0-9_.-]+", name) is None for name in files):
        raise RuntimeError("asset basenames must be portable")
    hashes = {name: digest(path) for name, path in sorted(files.items())}
    record(
        args.output / "asset-digests.json",
        {
            "assets": hashes,
            "lock": digest(args.lock),
            "revision": args.revision,
        },
    )
    checks = args.output / "ASSETS.sha256"
    checks.write_text(
        "".join(f"{value}  {name}\n" for name, value in hashes.items()), encoding="ascii"
    )
    archive = args.output / "assets.tar.gz"
    with tarfile.open(archive, "x:gz") as bundle:
        for name, path in sorted(files.items()):
            bundle.add(path, arcname=name, recursive=False)
        bundle.add(checks, arcname=checks.name, recursive=False)
    return archive


def certificate(root, name, *extensions):
    public, key = root / f"{name}.crt", root / f"{name}.key"
    command = [
        "openssl",
        "req",
        "-x509",
        "-newkey",
        "rsa:2048",
        "-nodes",
        "-days",
        "1",
        "-subj",
        f"/CN={name}",
        "-out",
        str(public),
        "-keyout",
        str(key),
    ]
    for extension in extensions:
        command.extend(("-addext", extension))
    subprocess.run(command, check=True, capture_output=True, timeout=30)
    return public, key


class Experiment:
    def __init__(self, args, state_file, sdk):
        self.args, self.state_file, self.sdk = args, state_file, sdk
        started = time.monotonic()
        window = runtime_window(os.environ.get(RUNTIME_ENV))
        state = RunState.model_validate_json(state_file.read_bytes())
        if not state.lane_verified or len(state.guests) != 2 or state.network is None:
            raise RuntimeError("provisioning must verify two private guests first")
        coordinator, worker = state.guests
        if coordinator.role != "coordinator" or worker.role != "worker":
            raise RuntimeError("unexpected Prime experiment roles")
        if not coordinator.id or not worker.id or not state.network.id:
            raise RuntimeError("Prime experiment identities are missing")
        if coordinator.id == worker.id or coordinator.boot_id == worker.boot_id:
            raise RuntimeError("the selected guests do not have independent boots")
        self.coordinator, self.worker, self.lan = coordinator.id, worker.id, state.network.id
        self.dns = coordinator.id + ".sandbox.internal"
        self.deadline = started + window.driver_seconds
        self.recorded = [
            {
                "stage": "runtime_window",
                **asdict(window),
                "cleanup_reserve_seconds": CLEANUP_RESERVE_SECONDS,
            }
        ]
        self._preparations = {}
        self.assets = package_assets(args)
        private = args.output / "private"
        private.mkdir(mode=0o700)
        self.server_cert, self.server_key = certificate(
            private,
            "coordinator",
            f"subjectAltName=DNS:{self.dns}",
            "extendedKeyUsage=serverAuth",
        )
        self.worker_cert, self.worker_key = certificate(
            private, "worker", "extendedKeyUsage=clientAuth"
        )
        self.grant_key = private / "grant.key"
        self.grant_key.write_bytes(os.urandom(32))

    def short(self, guest, *argv, check=True):
        result = self.sdk.execute_command(guest, shlex.join(map(str, argv)), timeout=25)
        if check and result.exit_code != 0:
            raise RuntimeError(f"guest management command exited {result.exit_code}")
        return result

    def observe(self, guest, argv, *, timeout=420):
        timeout = min(timeout, self._usable_seconds())
        if timeout < 1:
            raise TimeoutError("management operation no longer fits the experiment deadline")
        result = self.sdk.run_background_job(
            guest, shlex.join(argv), timeout=timeout, poll_interval=1
        )
        if result.exit_code != 0:
            tail = (result.stderr or result.stdout or "")[-1600:]
            raise RuntimeError(f"guest fixture command exited {result.exit_code}\n{tail}")
        return result

    def upload(self, guest, local, remote):
        stage_asset(self.sdk, guest, local, remote, self._usable_seconds)

    def download(self, guest, remote, name, *, timeout=45):
        path = self.args.output / name
        self.sdk.download_file(guest, str(remote), str(path), timeout=timeout)
        return path

    def install(self, guest, *, coordinator=False):
        self.short(guest, "mkdir", "-m", "700", "-p", ROOT)
        self.short(guest, "mkdir", "-m", "700", "-p", FILES)
        self.upload(guest, self.assets, ROOT / "assets.tar.gz")
        keys = ((self.server_cert, "server.crt"), (self.worker_cert, "worker.crt"))
        if coordinator:
            keys += ((self.server_key, "server.key"), (self.grant_key, "grant.key"))
        else:
            keys += ((self.worker_key, "worker.key"),)
        for local, name in keys:
            self.upload(guest, local, ROOT / name)
            self.short(guest, "chmod", "600", ROOT / name)
        commands = [
            shlex.join(map(str, ("tar", "-xzf", ROOT / "assets.tar.gz", "-C", FILES))),
            f"cd {FILES} && sha256sum --check ASSETS.sha256",
            f"python -m venv {ROOT / 'venv'}",
            f"{PYTHON} -m pip install --disable-pip-version-check --no-index --no-deps ./*.whl",
            f"{PYTHON} -m pip check",
            shlex.join(
                (
                    str(PYTHON),
                    "-I",
                    "-c",
                    "import continuum, m19_consumer, sys; "
                    "assert sys.version_info[:3] == (3, 12, 11); "
                    "assert continuum.__file__.startswith(sys.prefix)",
                )
            ),
        ]
        self.observe(guest, ("sh", "-c", " && ".join(commands)), timeout=180)

    def cli(self, mode, *arguments):
        return str(PYTHON), "-I", str(GUEST_SCRIPT), mode, *tuple(map(str, arguments))

    def build_flags(self):
        return (
            "--wheel",
            FILES / self.args.wheel.name,
            "--fixture-wheel",
            FILES / self.args.fixture_wheel.name,
            "--revision",
            self.args.revision,
        )

    def spawn(self, guest, argv, pid):
        command = (
            f"umask 077; printf '%s\\n' \"$$\" > {shlex.quote(str(pid))}; exec {shlex.join(argv)}"
        )
        return self.sdk.start_background_job(guest, "sh -c " + shlex.quote(command))

    def wait(self, guest, job, *, timeout=900):
        until = min(self.deadline, time.monotonic() + timeout)
        last_timeout = None
        # The SDK reads status first and can then spend a separate timeout on output.
        while (read_budget := math.floor((until - time.monotonic()) / 2)) > 0:
            try:
                result = self.sdk.get_background_job(guest, job, timeout=min(15, read_budget))
            except (CommandTimeoutError, APITimeoutError) as error:
                # Retry observation of this handle, never start the fixture again.
                last_timeout = error
            else:
                if result.completed and time.monotonic() <= until:
                    return result
                last_timeout = None
            delay = min(1, until - time.monotonic())
            if delay > 0:
                time.sleep(delay)
        raise TimeoutError("fixture job exceeded its bounded runtime") from last_timeout

    def wait_file(self, guest, path):
        until = time.monotonic() + 60
        while time.monotonic() < until:
            if self.short(guest, "test", "-s", path, check=False).exit_code == 0:
                return
            time.sleep(0.5)
        raise TimeoutError("fixture did not reach its expected process boundary")

    def kill(self, guest, pid, owner):
        self.short(guest, PYTHON, "-I", "-c", PID_CHECK, pid, GUEST_SCRIPT, owner)

    def prepare(self, name, jobs, workers, *, lease_ms=30_000, timeout=420):
        root = ROOT / name
        started = time.monotonic()
        result = self.observe(
            self.coordinator,
            self.cli(
                "prepare",
                "--root",
                root,
                *self.build_flags(),
                "--jobs",
                jobs,
                "--workers",
                workers,
                "--lease-ms",
                lease_ms,
                "--namespace",
                name,
            ),
            timeout=timeout,
        )
        elapsed = time.monotonic() - started
        self._preparations[root] = elapsed
        data = json.loads(result.stdout)
        record(self.args.output / f"{name}-setup.json", {**data, "driver_seconds": elapsed})
        return root

    def grant(self, root):
        return root / "grant.key"

    def start_server(self, root, generation=0):
        ready = root / f"ready-{generation}"
        self.short(
            self.coordinator,
            PYTHON,
            "-I",
            "-c",
            "import hmac, sys; from pathlib import Path; root=Path(sys.argv[2]); "
            "key=hmac.digest(Path(sys.argv[1]).read_bytes(), str(root).encode(), 'sha256'); "
            "(root/'grant.key').write_bytes(key)",
            ROOT / "grant.key",
            root,
        )
        self.short(self.coordinator, "chmod", "600", self.grant(root))
        args = self.cli(
            "serve",
            "--root",
            root,
            "--bind",
            "0.0.0.0",
            "--port",
            8443,
            "--server-cert",
            ROOT / "server.crt",
            "--server-key",
            ROOT / "server.key",
            "--client-ca",
            ROOT / "worker.crt",
            "--worker-cert",
            ROOT / "worker.crt",
            "--grant-key",
            self.grant(root),
            "--ready-file",
            ready,
            "--timings",
            root / f"timings-{generation}.jsonl",
        )
        if root.name == "fault-private-network":
            args += ("--listener-diagnostics", str(root / f"listener-{generation}.jsonl"))
        self.spawn(self.coordinator, args, root / f"server-{generation}.pid")
        self.wait_file(self.coordinator, ready)

    def stop_server(self, root, generation=0):
        self.kill(self.coordinator, root / f"server-{generation}.pid", root)

    def start_worker(
        self,
        name,
        target,
        workers,
        cache,
        *,
        barrier=None,
        duplicate=False,
        cache_mode="reuse",
        wait_seconds=None,
    ):
        remaining = math.floor(self.deadline - time.monotonic()) - CLEANUP_RESERVE_SECONDS
        requested = max(480, target) if wait_seconds is None else wait_seconds
        guest_wait = min(requested, MAX_WORKER_WAIT_SECONDS, remaining)
        if guest_wait < 1 or (wait_seconds is not None and guest_wait != requested):
            raise TimeoutError("worker run no longer fits the experiment deadline")
        scratch = ROOT / (name + "-worker")
        self.short(self.worker, "mkdir", "-m", "700", "-p", scratch)
        args = self.cli(
            "worker",
            "--host",
            self.dns,
            "--port",
            8443,
            *self.build_flags(),
            "--server-ca",
            ROOT / "server.crt",
            "--client-cert",
            ROOT / "worker.crt",
            "--client-key",
            ROOT / "worker.key",
            "--cache",
            ROOT / cache,
            "--scratch",
            scratch,
            "--workers",
            workers,
            "--target",
            target,
            "--output",
            scratch / "worker.jsonl",
            "--max-wait",
            guest_wait,
            "--cache-mode",
            cache_mode,
        )
        if barrier:
            args += ("--barrier", barrier, "--barrier-file", str(scratch / "barrier"))
        if duplicate:
            args += ("--duplicate-complete",)
        return self.spawn(self.worker, args, scratch / "worker.pid"), scratch

    def audit(self, root, expected, *, complete=True, timeout=420):
        target = root / "audit.json"
        args = self.cli(
            "audit", "--root", root, "--grant-key", self.grant(root), "--output", target
        )
        if complete:
            args += ("--require-complete",)
        self.observe(self.coordinator, args, timeout=timeout)
        local = self.download(self.coordinator, target, f"{root.name}-audit.json")
        result = json.loads(local.read_bytes())
        if result["status"]["succeeded"] != expected or result["duplicate_results"] != 0:
            raise RuntimeError("accepted campaign cardinality differs from the experiment plan")
        return result

    def keep_worker(self, scratch, name):
        return self.download(self.worker, scratch / "worker.jsonl", f"{name}-worker.jsonl")

    def keep_failed_worker(self, scratch, name, result):
        diagnostics = {"exit_code": result.exit_code}
        if result.stdout:
            stdout = self.args.output / f"{name}-worker-partial.stdout"
            try:
                stdout.write_text(result.stdout[-PARTIAL_WORKER_STDOUT_CHARS:], encoding="utf-8")
            except (OSError, UnicodeError) as error:
                diagnostics["stdout_error_type"] = type(error).__name__
            else:
                diagnostics["stdout_tail"] = stdout.name

        timeout = min(PARTIAL_WORKER_DOWNLOAD_SECONDS, self._usable_seconds())
        if timeout < 1:
            diagnostics["trace_status"] = "insufficient_runtime_reserve"
            return diagnostics

        trace = self.args.output / f"{name}-worker-partial.jsonl"
        temporary = trace.with_suffix(".download")
        try:
            self.download(self.worker, scratch / "worker.jsonl", temporary.name, timeout=timeout)
            temporary.replace(trace)
        except Exception as error:
            diagnostics["trace_status"] = "download_failed"
            diagnostics["trace_error_type"] = type(error).__name__
            with suppress(OSError):
                temporary.unlink(missing_ok=True)
        else:
            diagnostics["trace_status"] = "retained"
            diagnostics["trace"] = trace.name
        return diagnostics

    def keep_timings(self, root, generation=0):
        name = f"timings-{generation}.jsonl"
        self.download(self.coordinator, root / name, f"{root.name}-{name}")

    def keep_listener_diagnostics(self, root, phase, *, generation=0):
        source = root / f"listener-{generation}.jsonl"
        return self.download(self.coordinator, source, f"{root.name}-listener-{phase}.jsonl")

    def trial(
        self,
        name,
        jobs,
        workers,
        cache,
        *,
        duplicate=False,
        cache_mode="reuse",
        prepared=None,
        estimate=None,
    ):
        prepare_wait = estimate.prepare_seconds if estimate is not None else 420
        worker_wait = estimate.worker_seconds if estimate is not None else 750
        audit_wait = estimate.audit_seconds if estimate is not None else 420
        root = prepared or self.prepare(name, jobs, workers, lease_ms=60_000, timeout=prepare_wait)
        self.start_server(root)
        failure = None
        partial_worker = None
        try:
            started = time.monotonic()
            job, scratch = self.start_worker(
                name,
                jobs,
                workers,
                cache,
                duplicate=duplicate,
                cache_mode=cache_mode,
                wait_seconds=worker_wait,
            )
            result = self.wait(
                self.worker, job, timeout=worker_wait + TRIAL_CONTROL_RESERVE_SECONDS
            )
            if result.exit_code != 0:
                partial_worker = self.keep_failed_worker(scratch, name, result)
                raise RuntimeError(
                    f"worker rollout failed in {name}\\n{(result.stderr or '')[-1600:]}"
                )
            elapsed = time.monotonic() - started
            self.keep_worker(scratch, name)
            audit_started = time.monotonic()
            report = self.audit(root, jobs, timeout=audit_wait)
            audit_elapsed = time.monotonic() - audit_started
            self.keep_timings(root)
            timing = TrialTiming(jobs, self._preparations.get(root, 0.0), elapsed, audit_elapsed)
            self.recorded.append(
                {
                    "trial": name,
                    "jobs": jobs,
                    "workers": workers,
                    "driver_seconds": elapsed,
                    "duration_seconds": asdict(timing),
                    "worker_wait_seconds": worker_wait,
                    "status": report["status"],
                }
            )
            print(f"Validated {name}: {jobs} accepted jobs", flush=True)
            return timing
        except BaseException as error:
            failure = error
            if isinstance(error, Exception):
                entry = {"trial": name, "status": "failed", "error_type": type(error).__name__}
                if partial_worker is not None:
                    entry["partial_worker"] = partial_worker
                self.recorded.append(entry)
            raise
        finally:
            try:
                self.stop_server(root)
            except Exception as error:
                if failure is None:
                    raise
                failure.add_note(f"coordinator stop failed: {type(error).__name__}")

    def replace_worker(self):
        cloud = PrimeCloud()
        try:
            replace_worker(cloud, self.state_file)
        finally:
            cloud.close()
        state = RunState.model_validate_json(self.state_file.read_bytes())
        replacement = state.guests[-1]
        if replacement.role != "replacement" or not replacement.id or replacement.id == self.worker:
            raise RuntimeError("replacement guest is missing from the approved experiment")
        self.worker = replacement.id
        self.install(self.worker)

    def allow_worker(self, allowed):
        rules = [LanRule(from_="tag:worker", to="tag:coordinator", ports=[8443])] if allowed else []
        self.sdk.set_lan_rules(self.lan, rules)

    def _usable_seconds(self):
        return max(0, math.floor(self.deadline - time.monotonic()) - CLEANUP_RESERVE_SECONDS)

    def _run_faults(self, reserve, *, network_first=False):
        if self._usable_seconds() < reserve:
            self.recorded.append(
                {
                    "stage": "faults",
                    "status": "insufficient_runtime_reserve",
                    "remaining_seconds": self._usable_seconds(),
                    "reserved_seconds": reserve,
                }
            )
            return False
        from prime_campaign_faults import verify_faults

        matrix = verify_faults(self, network_first=network_first)
        self.recorded.append(
            {"stage": "faults", "status": "completed", "verified": matrix["verified"]}
        )
        return True

    def _run_scaling(self, basic, reserved):
        measured = {}
        cold_capacity = None
        completed = 0
        for round_number in range(1, SCALE_ROUNDS + 1):
            forecasts = {
                workers: estimate_trial(SCALE_JOBS, basic, measured.get(workers))
                for workers in SCALE_WORKERS
            }
            required = sum(_pair_seconds(estimate) for estimate in forecasts.values())
            remaining = self._usable_seconds() - reserved
            if not all(estimate.worker_limit_allows for estimate in forecasts.values()):
                reason = "worker_runtime_limit"
            elif required > remaining:
                reason = "insufficient_runtime_reserve"
            else:
                reason = "scheduled"
            self.recorded.append(
                {
                    "stage": "scaling",
                    "round": round_number,
                    "status": reason,
                    "completed_rounds": completed,
                    "available_seconds": max(0, remaining),
                    "estimated_round_seconds": required,
                    "worker_wait_seconds": {
                        workers: estimate.worker_seconds for workers, estimate in forecasts.items()
                    },
                }
            )
            if reason != "scheduled":
                break
            for workers, estimate in forecasts.items():
                available = self._usable_seconds() - reserved
                if _pair_seconds(estimate) > available:
                    self.recorded.append(
                        {
                            "stage": "scaling_pair",
                            "round": round_number,
                            "workers": workers,
                            "status": "insufficient_runtime_reserve",
                            "available_seconds": max(0, available),
                            "estimated_pair_seconds": _pair_seconds(estimate),
                        }
                    )
                    break
                cache = f"cache-{round_number}-{workers}"
                cold_name = f"scale-{round_number}-{workers}-cold"
                warm_name = f"scale-{round_number}-{workers}-warm"
                cold = self.prepare(
                    cold_name,
                    SCALE_JOBS,
                    workers,
                    lease_ms=60_000,
                    timeout=estimate.prepare_seconds,
                )
                warm = ROOT / warm_name
                self.short(self.coordinator, "cp", "-a", cold, warm)
                cold_timing = self.trial(
                    cold_name,
                    SCALE_JOBS,
                    workers,
                    cache,
                    cache_mode="cold",
                    prepared=cold,
                    estimate=estimate,
                )
                warm_timing = self.trial(
                    warm_name,
                    SCALE_JOBS,
                    workers,
                    cache,
                    cache_mode="warm",
                    prepared=warm,
                    estimate=estimate,
                )
                prior = measured.get(workers, cold_timing)
                measured[workers] = max(
                    (prior, cold_timing, warm_timing),
                    key=lambda timing: timing.worker_seconds_per_job,
                )
                if workers == max(SCALE_WORKERS):
                    cold_capacity = max(
                        (cold_capacity or cold_timing, cold_timing),
                        key=lambda timing: timing.worker_seconds_per_job,
                    )
            else:
                completed += 1
                continue
            break
        self.recorded.append(
            {
                "stage": "scaling",
                "status": "completed" if completed == SCALE_ROUNDS else "incomplete",
                "completed_rounds": completed,
                "required_rounds": SCALE_ROUNDS,
            }
        )
        return completed, cold_capacity

    def _run_capacity(self, basic, observed, rounds, faults):
        if rounds != SCALE_ROUNDS or not faults or observed is None:
            self.recorded.append({"trial": "capacity", "status": "prior_gates_unverified"})
            return
        estimate = estimate_trial(CAPACITY_JOBS, basic, observed)
        remaining = self._usable_seconds()
        if not estimate.worker_limit_allows:
            reason = "worker_runtime_limit"
        elif estimate.total_seconds > remaining:
            reason = "insufficient_runtime_reserve"
        else:
            reason = "scheduled"
        self.recorded.append(
            {
                "stage": "capacity",
                "status": reason,
                "available_seconds": remaining,
                "estimated_total_seconds": estimate.total_seconds,
                "worker_wait_seconds": estimate.worker_seconds,
                "observed_workers": max(SCALE_WORKERS),
                "observed_jobs": observed.jobs,
                "observed_worker_seconds": observed.worker_seconds,
            }
        )
        if reason == "scheduled":
            self.trial(
                "capacity",
                CAPACITY_JOBS,
                max(SCALE_WORKERS),
                "capacity-cache",
                cache_mode="cold",
                estimate=estimate,
            )

    def run(self, stages, *, faults_first: bool = False):
        self.install(self.coordinator, coordinator=True)
        self.install(self.worker)
        basic = self.trial("basic", BASIC_JOBS, 1, "basic-cache", duplicate=True, cache_mode="cold")
        plan = plan_stages(
            stages, basic, self.deadline - time.monotonic(), faults_first=faults_first
        )
        self.recorded.append(
            {
                "stage": "timing_calibration",
                "requested": stages,
                "faults_first_requested": faults_first,
                "basic_duration_seconds": asdict(basic),
                "estimate": asdict(plan),
            }
        )
        if stages == "basic":
            return
        if stages == "faults":
            self._run_faults(plan.fault_reserve_seconds)
            return
        faults = False
        scale_baseline = basic
        if plan.faults_first:
            original_worker = self.worker
            faults = self._run_faults(plan.fault_reserve_seconds, network_first=faults_first)
            if faults_first and not faults:
                raise TimeoutError("faults-first requires enough runtime for the full fault matrix")
            if faults and self.worker != original_worker:
                # Use the same worker bound as Basic, with independent setup and audit reserves.
                estimate = TrialEstimate(prepare_seconds=90, worker_seconds=750, audit_seconds=90)
                remaining = self._usable_seconds()
                fits = remaining >= estimate.total_seconds
                calibration = {
                    "stage": "replacement_calibration",
                    "status": "scheduled" if fits else "insufficient_runtime_reserve",
                    "available_seconds": remaining,
                    "estimated_total_seconds": estimate.total_seconds,
                    "worker_wait_seconds": estimate.worker_seconds,
                }
                self.recorded.append(calibration)
                if not fits:
                    raise TimeoutError("insufficient runtime reserve for replacement calibration")
                try:
                    scale_baseline = self.trial(
                        "replacement-calibration",
                        BASIC_JOBS,
                        1,
                        "replacement-calibration-cache",
                        cache_mode="cold",
                        estimate=estimate,
                    )
                except Exception:
                    calibration["status"] = "failed"
                    raise
                calibration.update(status="completed", duration_seconds=asdict(scale_baseline))
        reserved = plan.fault_reserve_seconds if stages == "all" and not plan.faults_first else 0
        rounds, capacity = self._run_scaling(scale_baseline, reserved)
        if stages == "all":
            if not plan.faults_first:
                faults = self._run_faults(plan.fault_reserve_seconds)
            self._run_capacity(scale_baseline, capacity, rounds, faults)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for path in ("output", "wheel", "fixture-wheel", "wheelhouse", "lock", "guest"):
        parser.add_argument(f"--{path}", type=Path, required=True)
    parser.add_argument("--revision", required=True)
    parser.add_argument("--stages", choices=("basic", "scaling", "faults", "all"), default="all")
    parser.add_argument(
        "--faults-first",
        action="store_true",
        help="require network recovery first, then the other faults before scaling (--stages all)",
    )
    args = parser.parse_args()
    if args.faults_first and args.stages != "all":
        parser.error("--faults-first requires --stages all")
    if re.fullmatch(r"[0-9a-f]{40}", args.revision) is None:
        parser.error("the experiment requires a full Git revision")
    state_file = Path(os.environ["CONTINUUM_PRIME_STATE"])
    args.output.mkdir(parents=True, mode=0o700)
    cloud = PrimeCloud()
    try:
        experiment = Experiment(args, state_file, cloud.client)
        try:
            experiment.run(args.stages, faults_first=args.faults_first)
        finally:
            record(args.output / "trial-summary.json", experiment.recorded)
    finally:
        cloud.close()


if __name__ == "__main__":
    main()
