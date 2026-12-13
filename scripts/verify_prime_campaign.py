"""Drive installed Continuum fixtures inside an approved Prime experiment."""

import argparse
import hashlib
import json
import os
import re
import shlex
import subprocess
import tarfile
import time
import tomllib
from pathlib import Path, PurePosixPath

from prime_sandboxes import LanRule
from run_prime_sandboxes import PrimeCloud, RunState, replace_worker

ROOT = PurePosixPath("/tmp/continuum-private-campaign")
FILES = ROOT / "assets"
PYTHON = ROOT / "venv/bin/python"
GUEST_SCRIPT = FILES / "guest.py"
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


def digest(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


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
        self.deadline = time.monotonic() + 10_500
        self.recorded = []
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
        result = self.sdk.run_background_job(
            guest, shlex.join(argv), timeout=timeout, poll_interval=1
        )
        if result.exit_code != 0:
            tail = (result.stderr or result.stdout or "")[-1600:]
            raise RuntimeError(f"guest fixture command exited {result.exit_code}\n{tail}")
        return result

    def upload(self, guest, local, remote):
        self.sdk.upload_file(guest, str(remote), str(local), timeout=45)

    def download(self, guest, remote, name):
        path = self.args.output / name
        self.sdk.download_file(guest, str(remote), str(path), timeout=45)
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
        while time.monotonic() < until:
            status = self.sdk.get_background_job_status(guest, job, timeout=15)
            if status.completed:
                return self.sdk.get_background_job(guest, job, timeout=15)
            time.sleep(1)
        raise TimeoutError("fixture job exceeded its bounded runtime")

    def wait_file(self, guest, path):
        until = time.monotonic() + 60
        while time.monotonic() < until:
            if self.short(guest, "test", "-s", path, check=False).exit_code == 0:
                return
            time.sleep(0.5)
        raise TimeoutError("fixture did not reach its expected process boundary")

    def kill(self, guest, pid, owner):
        self.short(guest, PYTHON, "-I", "-c", PID_CHECK, pid, GUEST_SCRIPT, owner)

    def prepare(self, name, jobs, workers, *, lease_ms=30_000):
        root = ROOT / name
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
        )
        record(self.args.output / f"{name}-setup.json", json.loads(result.stdout))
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
        self.spawn(self.coordinator, args, root / f"server-{generation}.pid")
        self.wait_file(self.coordinator, ready)

    def stop_server(self, root, generation=0):
        self.kill(self.coordinator, root / f"server-{generation}.pid", root)

    def start_worker(
        self, name, target, workers, cache, *, barrier=None, duplicate=False, cache_mode="reuse"
    ):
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
            max(480, target),
            "--cache-mode",
            cache_mode,
        )
        if barrier:
            args += ("--barrier", barrier, "--barrier-file", str(scratch / "barrier"))
        if duplicate:
            args += ("--duplicate-complete",)
        return self.spawn(self.worker, args, scratch / "worker.pid"), scratch

    def audit(self, root, expected, *, complete=True):
        target = root / "audit.json"
        args = self.cli(
            "audit", "--root", root, "--grant-key", self.grant(root), "--output", target
        )
        if complete:
            args += ("--require-complete",)
        self.observe(self.coordinator, args)
        local = self.download(self.coordinator, target, f"{root.name}-audit.json")
        result = json.loads(local.read_bytes())
        if result["status"]["succeeded"] != expected or result["duplicate_results"] != 0:
            raise RuntimeError("accepted campaign cardinality differs from the experiment plan")
        return result

    def keep_worker(self, scratch, name):
        return self.download(self.worker, scratch / "worker.jsonl", f"{name}-worker.jsonl")

    def keep_timings(self, root, generation=0):
        name = f"timings-{generation}.jsonl"
        self.download(self.coordinator, root / name, f"{root.name}-{name}")

    def trial(
        self, name, jobs, workers, cache, *, duplicate=False, cache_mode="reuse", prepared=None
    ):
        root = prepared or self.prepare(name, jobs, workers, lease_ms=60_000)
        self.start_server(root)
        try:
            started = time.monotonic()
            job, scratch = self.start_worker(
                name, jobs, workers, cache, duplicate=duplicate, cache_mode=cache_mode
            )
            result = self.wait(self.worker, job, timeout=max(900, jobs * 2))
            if result.exit_code != 0:
                raise RuntimeError(
                    f"worker rollout failed in {name}\n{(result.stderr or '')[-1600:]}"
                )
            elapsed = time.monotonic() - started
            self.keep_worker(scratch, name)
            report = self.audit(root, jobs)
            self.keep_timings(root)
            self.recorded.append(
                {
                    "trial": name,
                    "jobs": jobs,
                    "workers": workers,
                    "driver_seconds": elapsed,
                    "status": report["status"],
                }
            )
            print(f"Validated {name}: {jobs} accepted jobs", flush=True)
        finally:
            self.stop_server(root)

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

    def run(self, stages):
        self.install(self.coordinator, coordinator=True)
        self.install(self.worker)
        self.trial("basic", 16, 1, "basic-cache", duplicate=True, cache_mode="cold")
        if stages == "basic":
            return
        for round_number in range(1, 4):
            for workers in (1, 4, 8):
                cache = f"cache-{round_number}-{workers}"
                cold_name = f"scale-{round_number}-{workers}-cold"
                warm_name = f"scale-{round_number}-{workers}-warm"
                cold = self.prepare(cold_name, 128, workers, lease_ms=60_000)
                warm = ROOT / warm_name
                self.short(self.coordinator, "cp", "-a", cold, warm)
                for mode, name, root in (("cold", cold_name, cold), ("warm", warm_name, warm)):
                    self.trial(name, 128, workers, cache, cache_mode=mode, prepared=root)
        if stages == "scaling":
            return
        from prime_campaign_faults import verify_faults

        verify_faults(self)
        if stages == "all":
            if self.deadline - time.monotonic() >= 3600:
                self.trial("capacity", 1024, 8, "capacity-cache", cache_mode="cold")
            else:
                self.recorded.append(
                    {"trial": "capacity", "status": "insufficient_runtime_reserve"}
                )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for path in ("output", "wheel", "fixture-wheel", "wheelhouse", "lock", "guest"):
        parser.add_argument(f"--{path}", type=Path, required=True)
    parser.add_argument("--revision", required=True)
    parser.add_argument("--stages", choices=("basic", "scaling", "faults", "all"), default="all")
    args = parser.parse_args()
    if re.fullmatch(r"[0-9a-f]{40}", args.revision) is None:
        parser.error("the experiment requires a full Git revision")
    state_file = Path(os.environ["CONTINUUM_PRIME_STATE"])
    args.output.mkdir(parents=True, mode=0o700)
    cloud = PrimeCloud()
    try:
        experiment = Experiment(args, state_file, cloud.client)
        try:
            experiment.run(args.stages)
        finally:
            record(args.output / "trial-summary.json", experiment.recorded)
    finally:
        cloud.close()


if __name__ == "__main__":
    main()
