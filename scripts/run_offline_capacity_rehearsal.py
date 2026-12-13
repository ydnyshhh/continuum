"""Exercise the archived Continuum capacity workload on isolated IPv4 loopback."""

import argparse
import hashlib
import importlib.util
import json
import os
import platform
import select
import shutil
import signal
import socket
import socketserver
import ssl
import subprocess
import sys
import sysconfig
import threading
import time
import venv
import zipfile
from collections import Counter, defaultdict, deque
from contextlib import contextmanager, suppress
from pathlib import Path

REVISION = "0026e9cb7635829198bdfcfb6818fbcc0a845f19"
TREE = "ee1e1e335d567f6070fc8af782c7d76044f4a9e4"
WHEEL = "continuum_counterfactual-0.1.0.dev0-py3-none-any.whl"
FIXTURE = "continuum_m19_consumer-0.1.0-py3-none-any.whl"
GUEST = "run_remote_campaign.py"
DELAY_NS = 65_000_000
JOBS, WORKERS, LEASE_MS, ATTEMPT_MS, RUN_LIMIT = 1024, 8, 60_000, 60_000, 3600
EXPECTED = {
    WHEEL: "9852216c15c2fd91aad67a37a5ed760a819764c63b160c4b3eabf309a92969ff",
    FIXTURE: "d6cfee7f34e176a09e825c0953e52f4bf87da0d737c092b60896c6025ce11c4d",
    GUEST: "9aa78cecaa46289fa77a1ce2d55fd711ae86f31acf296b703eee8a63dbcc6b08",
    "uv.lock": "e89f3b6293b7f9fbde7f72a23dd20a35ce436dec521c624ba44b1983fff349df",
}
EXPORT = (
    "phase.json",
    "setup.json",
    "worker.jsonl",
    "worker.stdout",
    "worker.stderr",
    "audit.json",
    "audit.stdout",
    "audit.stderr",
    "timings.jsonl",
    "resources.jsonl",
    "worker-rpc-summary.json",
    "relay-summary.json",
    "run-summary.json",
)


def digest(path):
    with path.open("rb") as file:
        return hashlib.file_digest(file, "sha256").hexdigest()


def record(path, data):
    temp = path.with_suffix(path.suffix + ".tmp")
    temp.write_text(json.dumps(data, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    temp.replace(path)


def worker_cli(source, output, argv):
    spec = importlib.util.spec_from_file_location("archived_capacity_guest", source)
    guest = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = guest
    spec.loader.exec_module(guest)
    lock = threading.Lock()
    buckets = (5, 25, 50, 75, 100, 125, 150, 175, 200, 250, 500, 1000, 5000)
    routes = defaultdict(Counter)
    predecessors = defaultdict(Counter)
    errors = defaultdict(Counter)

    class Observed(guest._ObservedClient):
        previous = "start"

        @contextmanager
        def observe(self, name):
            started = time.perf_counter_ns()
            previous, self.previous = self.previous, name
            error = None
            try:
                yield
            except BaseException as caught:
                error = type(caught).__name__
                raise
            finally:
                ns = time.perf_counter_ns() - started
                bucket = next((str(ms) for ms in buckets if ns <= ms * 1_000_000), "above")
                with lock:
                    routes[name]["calls"] += 1
                    routes[name]["duration_ns"] += ns
                    routes[name]["max_ns"] = max(routes[name]["max_ns"], ns)
                    routes[name][f"bucket_ms_{bucket}"] += 1
                    if name in ("download", "upload"):
                        predecessors[name][previous] += 1
                    if error:
                        errors[name][error] += 1

        def request(self, name, body):
            with self.observe(name):
                return super().request(name, body)

        @contextmanager
        def download(self, token, reference):
            with self.observe("download"), super().download(token, reference) as stream:
                yield stream

        def upload(self, token, reference, source):
            with self.observe("upload"):
                return super().upload(token, reference, source)

    guest._ObservedClient = Observed
    sys.argv = [source, *argv]
    try:
        guest.main()
    finally:
        record(
            output,
            {
                "routes": routes,
                "fixed_bucket_upper_ms": buckets,
                "artifact_route_predecessors": predecessors,
                "observed_errors": errors,
            },
        )


class Relay(socketserver.ThreadingTCPServer):
    request_queue_size = 64

    def __init__(self, port):
        self.destination = ("127.0.0.1", port)
        self.stop = threading.Event()
        self.lock = threading.Lock()
        self.sessions = []
        self.active = self.peak_active = 0
        super().__init__(("127.0.0.1", 0), Forward)

    def summary(self):
        return {
            "fixed_one_way_delay_ns": DELAY_NS,
            "accepted": len(self.sessions),
            "peak_active": self.peak_active,
            "active": self.active,
            "sessions": self.sessions,
            "destination": "127.0.0.1",
            "ciphertext_forwarded_without_tls_termination": True,
        }


class Forward(socketserver.BaseRequestHandler):
    def handle(self):
        relay = self.server
        with relay.lock:
            row = {"connection": len(relay.sessions) + 1, "connect_error": None}
            relay.sessions.append(row)
            relay.active += 1
            relay.peak_active = max(relay.peak_active, relay.active)
        try:
            with socket.create_connection(relay.destination, timeout=5) as back:
                front = self.request
                for stream in (front, back):
                    stream.settimeout(5)
                    stream.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
                upstream = threading.Thread(
                    target=self.pump, args=(front, back, row, "to_coordinator")
                )
                upstream.start()
                self.pump(back, front, row, "to_worker")
                upstream.join()
        except OSError as error:
            row["connect_error"] = type(error).__name__
        finally:
            with relay.lock:
                relay.active -= 1

    def pump(self, source, destination, row, direction):
        stop = self.server.stop
        pending = deque()
        queued = received = sent = chunks = shortest = longest = 0
        eof, terminal = False, "eof"
        try:
            while (not eof or pending) and not stop.is_set():
                now = time.monotonic_ns()
                while pending and pending[0][0] + DELAY_NS <= now:
                    accepted, data = pending.popleft()
                    observed = time.monotonic_ns() - accepted
                    destination.sendall(data)
                    shortest = min(shortest, observed) if chunks else observed
                    longest = max(longest, observed)
                    queued -= len(data)
                    sent += len(data)
                    chunks += 1
                wait = (
                    min(0.025, max(0, (pending[0][0] + DELAY_NS - time.monotonic_ns()) / 1e9))
                    if pending
                    else 0.025
                )
                if eof or queued >= 8 << 20:
                    stop.wait(wait)
                elif select.select([source], [], [], wait)[0]:
                    if block := source.recv(65536):
                        pending.append((time.monotonic_ns(), block))
                        queued += len(block)
                        received += len(block)
                    else:
                        eof = True
            if stop.is_set():
                terminal = "relay_stop"
        except OSError as error:
            terminal = type(error).__name__
        finally:
            with suppress(OSError):
                destination.shutdown(socket.SHUT_WR)
            row[direction] = {
                "received_bytes": received,
                "forwarded_bytes": sent,
                "forwarded_chunks": chunks,
                "min_observed_delay_ns": shortest,
                "max_observed_delay_ns": longest,
                "terminal_observation": terminal,
            }


def install(release, root):
    target = root / "venv"
    venv.EnvBuilder(with_pip=False).create(target)
    python = target / "bin/python"
    package_dir = Path(
        subprocess.check_output(
            [str(python), "-I", "-c", "import sysconfig; print(sysconfig.get_paths()['purelib'])"],
            text=True,
        ).strip()
    )
    for package in (WHEEL, FIXTURE):
        with zipfile.ZipFile(release / package) as archive:
            archive.extractall(package_dir)
    dependencies = Path(sysconfig.get_paths()["purelib"]).resolve()
    (package_dir / "locked-dependencies.pth").write_text(f"{dependencies}\n", encoding="utf-8")
    check = """import importlib.metadata as md, pathlib, sys, continuum, m19_consumer
prefix = pathlib.Path(sys.prefix).resolve()
for module in (continuum, m19_consumer):
    assert pathlib.Path(module.__file__).resolve().is_relative_to(prefix)
deps = ('pydantic', 'pydantic-core', 'typing-extensions', 'typing-inspection', 'annotated-types')
print({name: md.version(name) for name in deps})"""
    versions = subprocess.check_output([str(python), "-I", "-c", check], text=True).strip()
    return python, versions


def certificate(root, name, extension):
    cert, key = root / f"{name}.crt", root / f"{name}.key"
    subprocess.run(
        [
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
            "-addext",
            extension,
            "-out",
            str(cert),
            "-keyout",
            str(key),
        ],
        capture_output=True,
        check=True,
        timeout=15,
    )
    return cert, key


def launch(args, root, name):
    suffix = "json" if name == "setup" else "stdout"
    with (root / f"{name}.{suffix}").open("wb") as out, (root / f"{name}.stderr").open("wb") as err:
        return subprocess.Popen(tuple(map(str, args)), stdout=out, stderr=err)


def require_exit(process, seconds, purpose):
    if code := process.wait(timeout=seconds):
        raise RuntimeError(f"{purpose} exited {code}; see ext4 logs")


def terminate(process):
    if process is not None and process.poll() is None:
        process.terminate()
        try:
            process.wait(timeout=8)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait(timeout=8)


def resources(process):
    with suppress(OSError, ValueError):
        rows = Path(f"/proc/{process.pid}/status").read_text().splitlines()
        return {
            key: int(body.split()[0])
            for key, _, body in (r.partition(":") for r in rows)
            if key in ("VmHWM", "VmRSS", "Threads")
        }
    return {}


def verify(root, jobs):
    audit = json.loads((root / "audit.json").read_bytes())
    records = [json.loads(r) for r in (root / "worker.jsonl").read_bytes().splitlines()]
    (worker,) = [r for r in records if r["kind"] == "worker_summary"]
    outcomes = [r for r in records if r["kind"] == "attempt"]
    accepted, status = audit["verified_results"], audit["status"]

    def identity(row):
        return tuple(row[k] for k in ("slot", "attempt", "generation", "profile"))

    assert len(outcomes) == len(accepted) == jobs
    assert {identity(r) for r in outcomes} == {identity(r) for r in accepted}
    assert len({r["slot"] for r in accepted}) == len({r["attempt"] for r in accepted}) == jobs
    assert all(r["result"]["status"] == "succeeded" for r in outcomes)
    assert audit["duplicate_results"] == 0
    assert status["planned"] == status["succeeded"] == status["attempts"] == jobs
    assert status["active"] == status["queued"] == status["failed"] == status["cancelled"] == 0
    assert all(not x for k in ("reserved", "unresolved", "occupied") for x in status[k].values())
    assert status["spent"]["actions"] == sum(r["action_admissions"] for r in accepted) == jobs
    assert all(not x for k, x in status["spent"].items() if k != "actions")
    assert status["provider_overage"] is False and status["unattributed_tokens"] == 0
    assert worker["target"] == jobs and worker["workers"] == WORKERS and worker["unmet"] == 0
    assert worker["cache_mode"] == "cold" and not worker["cache_present_at_start"]
    return {
        "accepted": jobs,
        "unique_slots": jobs,
        "unique_attempts": jobs,
        "duplicates": 0,
        "profile_counts": Counter(r["profile"] for r in accepted),
        "action_charges": jobs,
        "reference_parity_verified": True,
        "worker_summary": worker,
        "journal_events": audit["journal_events"],
        "lease_to_commit_ns": audit["lease_to_commit_ns"],
    }


def run(args):
    release, root, output = (path.resolve() for path in (args.release, args.ext4_root, args.output))
    assert root.is_relative_to(Path("/tmp"))
    signatures = {name: digest(release / name) for name in EXPECTED}
    assert signatures == EXPECTED, signatures
    versions = (release.parent / "versions.txt").read_text()
    assert f"source commit {REVISION}" in versions and f"source tree {TREE}" in versions
    links = json.loads(subprocess.check_output(["ip", "-j", "link", "show"]))
    routes = {
        family: json.loads(subprocess.check_output(["ip", "-j", family, "route", "show"]))
        for family in ("-4", "-6")
    }
    assert [link["ifname"] for link in links] == ["lo"] and not any(routes.values())
    root.mkdir(mode=0o700)
    output.mkdir(parents=True, exist_ok=False)
    jobs = 16 if args.smoke else JOBS
    started = time.monotonic()
    state = {
        "revision": REVISION,
        "tree": TREE,
        "status": "started",
        "jobs": jobs,
        "workers": WORKERS,
        "one_way_delay_ms": 65,
        "lease_ms": LEASE_MS,
        "attempt_timeout_ms": ATTEMPT_MS,
        "worker_limit_seconds": RUN_LIMIT,
        "phase_seconds": {},
        "packaged_sha256": signatures,
        "harness_sha256": digest(Path(__file__)),
        "platform": platform.platform(),
        "python": platform.python_version(),
        "openssl": ssl.OPENSSL_VERSION,
        "namespace_interfaces": ["lo"],
        "namespace_routes": routes,
    }

    def phase(name):
        value = {
            "phase": name,
            "jobs": jobs,
            "workers": WORKERS,
            "elapsed_seconds": round(time.monotonic() - started, 3),
        }
        record(root / "phase.json", value)
        record(output / "phase.json", value)
        print(json.dumps(value), flush=True)
        return time.monotonic()

    def measure(name, began):
        state["phase_seconds"][name] = round(time.monotonic() - began, 3)

    server = worker = command = relay = relay_thread = None
    try:
        began = phase("install")
        python, state["dependency_versions"] = install(release, root)
        measure("install", began)
        private = root / "private"
        private.mkdir(mode=0o700)
        server_cert, server_key = certificate(private, "coordinator", "subjectAltName=IP:127.0.0.1")
        worker_cert, worker_key = certificate(private, "worker", "extendedKeyUsage=clientAuth")
        grant = private / "grant.key"
        grant.write_bytes(os.urandom(32))
        campaign = root / "campaign"
        guest = (python, "-I", release / GUEST)
        wheels = (
            "--wheel",
            release / WHEEL,
            "--fixture-wheel",
            release / FIXTURE,
            "--revision",
            REVISION,
        )
        began = phase("prepare")
        command = launch(
            (
                *guest,
                "prepare",
                "--root",
                campaign,
                *wheels,
                "--jobs",
                jobs,
                "--workers",
                WORKERS,
                "--namespace",
                "offline-capacity",
                "--lease-ms",
                LEASE_MS,
                "--timeout-ms",
                ATTEMPT_MS,
            ),
            root,
            "setup",
        )
        require_exit(command, RUN_LIMIT, "prepare")
        measure("prepare", began)
        began = phase("start_listener")
        with socket.socket() as port_choice:
            port_choice.bind(("127.0.0.1", 0))
            port = port_choice.getsockname()[1]
        ready = root / "ready.json"
        server = launch(
            (
                *guest,
                "serve",
                "--root",
                campaign,
                "--bind",
                "127.0.0.1",
                "--port",
                port,
                "--server-cert",
                server_cert,
                "--server-key",
                server_key,
                "--client-ca",
                worker_cert,
                "--worker-cert",
                worker_cert,
                "--grant-key",
                grant,
                "--ready-file",
                ready,
                "--timings",
                root / "timings.jsonl",
            ),
            root,
            "serve",
        )
        until = time.monotonic() + 30
        while (
            (not ready.is_file() or not ready.stat().st_size)
            and server.poll() is None
            and time.monotonic() < until
        ):
            time.sleep(0.05)
        if not ready.is_file() or not ready.stat().st_size or server.poll() is not None:
            raise RuntimeError("guest did not report a ready listener")
        relay = Relay(port)
        relay_thread = threading.Thread(target=relay.serve_forever, kwargs={"poll_interval": 0.05})
        relay_thread.start()
        relay_port = relay.server_address[1]
        assert relay_port != port
        state["worker_targeted_relay_only"] = True
        measure("start_listener", began)
        began = phase("worker")
        worker = launch(
            (
                python,
                "-I",
                Path(__file__).resolve(),
                "--instrument-worker",
                release / GUEST,
                root / "worker-rpc-summary.json",
                "worker",
                *wheels,
                "--host",
                "127.0.0.1",
                "--port",
                relay_port,
                "--server-ca",
                server_cert,
                "--client-cert",
                worker_cert,
                "--client-key",
                worker_key,
                "--cache",
                root / "worker-cache",
                "--cache-mode",
                "cold",
                "--scratch",
                root / "worker-scratch",
                "--output",
                root / "worker.jsonl",
                "--workers",
                WORKERS,
                "--target",
                jobs,
                "--max-wait",
                RUN_LIMIT,
            ),
            root,
            "worker",
        )
        until = time.monotonic() + RUN_LIMIT + 90
        with (root / "resources.jsonl").open("x", encoding="utf-8", buffering=1) as log:
            while worker.poll() is None and time.monotonic() < until:
                log.write(
                    json.dumps(
                        {
                            "elapsed_seconds": round(time.monotonic() - began, 3),
                            "worker": resources(worker),
                            "coordinator": resources(server),
                        }
                    )
                    + "\n"
                )
                with suppress(subprocess.TimeoutExpired):
                    worker.wait(timeout=5)
        require_exit(worker, 0.01, "worker")
        measure("worker", began)
        began = phase("audit")
        command = launch(
            (
                *guest,
                "audit",
                "--root",
                campaign,
                "--grant-key",
                grant,
                "--output",
                root / "audit.json",
                "--require-complete",
            ),
            root,
            "audit",
        )
        require_exit(command, RUN_LIMIT, "reference audit")
        measure("audit", began)
        state["verification"] = verify(root, jobs)
    except BaseException as error:
        state.update(status="failed", failure_type=type(error).__name__)
        raise
    finally:
        phase("teardown")
        for child in (command, worker, server):
            terminate(child)
        if relay is not None:
            relay.shutdown()
            relay.stop.set()
            relay.server_close()
            relay_thread.join(5)
            record(root / "relay-summary.json", relay.summary())
        state["children_terminal"] = all(
            p is None or p.poll() is not None for p in (server, worker, command)
        )
        state["relay_closed"] = relay is None or (
            not relay_thread.is_alive() and relay.fileno() == -1 and relay.active == 0
        )
        if state["status"] == "started":
            assert state["children_terminal"] and state["relay_closed"]
            assert (
                len(relay.sessions)
                == state["verification"]["worker_summary"]["tls_connections_opened"]
            )
            assert relay.peak_active >= WORKERS
            for session in relay.sessions:
                assert session["connect_error"] is None
                for direction in ("to_coordinator", "to_worker"):
                    transfer = session[direction]
                    assert (
                        transfer["forwarded_bytes"] > 0
                        and transfer["min_observed_delay_ns"] >= DELAY_NS
                    )
            state["status"] = "verified"
        state["elapsed_seconds"] = round(time.monotonic() - started, 3)
        state["artifact_sha256"] = {
            name: digest(root / name)
            for name in EXPORT
            if name not in ("phase.json", "run-summary.json") and (root / name).is_file()
        }
        record(root / "run-summary.json", state)
        phase(state["status"])
        for name in EXPORT:
            if (root / name).is_file():
                temporary = output / f"{name}.tmp"
                shutil.copyfile(root / name, temporary)
                temporary.replace(output / name)


if __name__ == "__main__":
    if sys.argv[1:2] == ["--instrument-worker"]:
        worker_cli(sys.argv[2], Path(sys.argv[3]), sys.argv[4:])
    else:
        parser = argparse.ArgumentParser(description=__doc__)
        parser.add_argument("release", type=Path)
        parser.add_argument("ext4_root", type=Path)
        parser.add_argument("output", type=Path)
        parser.add_argument("--smoke", action="store_true")
        signal.signal(signal.SIGTERM, lambda *ignored: sys.exit(143))
        run(parser.parse_args())
