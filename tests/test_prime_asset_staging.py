"""Offline checks for bounded management operations in the optional Prime driver."""

import importlib.util
import json
import shlex
import subprocess
import sys
from collections import deque
from pathlib import Path, PurePosixPath
from types import ModuleType, SimpleNamespace

import pytest


class UploadTimeoutError(Exception):
    pass


class CommandTimeoutError(Exception):
    pass


class APITimeoutError(Exception):
    pass


class UnauthorizedError(Exception):
    pass


@pytest.fixture
def driver(monkeypatch):
    prime = ModuleType("prime_sandboxes")
    for item in (UploadTimeoutError, CommandTimeoutError, APITimeoutError):
        setattr(prime, item.__name__, item)
    prime.LanRule = object
    provision = ModuleType("run_prime_sandboxes")
    provision.LIFETIME_MINUTES = 240
    provision.RUNTIME_ENV = "CONTINUUM_PRIME_RUNTIME_SECONDS"
    provision.PrimeCloud = provision.RunState = provision.replace_worker = None
    monkeypatch.setitem(sys.modules, "prime_sandboxes", prime)
    monkeypatch.setitem(sys.modules, "run_prime_sandboxes", provision)
    source = Path(__file__).parents[1] / "scripts" / "verify_prime_campaign.py"
    spec = importlib.util.spec_from_file_location("offline_prime_asset_driver", source)
    module = importlib.util.module_from_spec(spec)
    monkeypatch.setitem(sys.modules, spec.name, module)
    spec.loader.exec_module(module)
    return module


@pytest.mark.parametrize("name", ["basic", "fault-private-network"])
def test_coordinator_launch_passes_diagnostic_path_through_real_spawn(driver, name):
    commands = []

    def start_job(guest, command):
        assert guest == "synthetic-coordinator"
        shell, option, script = shlex.split(command)
        assert (shell, option) == ("sh", "-c")
        commands.append(shlex.split(script.partition("; exec ")[2]))

    experiment = driver.Experiment.__new__(driver.Experiment)
    experiment.coordinator = "synthetic-coordinator"
    experiment.sdk = SimpleNamespace(start_background_job=start_job)
    experiment.short = lambda *args: None
    ready = []
    experiment.wait_file = lambda guest, path: ready.append((guest, path))
    root = driver.ROOT / name

    experiment.start_server(root, generation=2)

    (command,) = commands
    assert command[:4] == [str(driver.PYTHON), "-I", str(driver.GUEST_SCRIPT), "serve"]
    assert ready == [(experiment.coordinator, root / "ready-2")]
    if name == "fault-private-network":
        assert command[-2:] == ["--listener-diagnostics", str(root / "listener-2.jsonl")]
    else:
        assert "--listener-diagnostics" not in command


class FakeGuest:
    def __init__(self, driver, root, uploads, *, lost_verification=False):
        self.driver = driver
        self.root = root
        self.root.mkdir()
        self.uploads = deque(uploads)
        self.lost_verification = lost_verification
        self.upload_paths = []
        self.command_timeouts = []
        self.upload_timeouts = []
        self.verify_count = 0
        self.snapshot_before_each_upload = []

    def map_path(self, name):
        return self.root / PurePosixPath(name).relative_to(self.driver.ROOT)

    @property
    def destination(self):
        return self.root / "worker.crt"

    def execute_command(self, guest, command, *, timeout):
        assert guest == "offline-guest"
        self.command_timeouts.append(timeout)
        argv = shlex.split(command)
        if argv[0] == "mkdir":
            assert argv[1:3] == ["-m", "700"]
            self.map_path(argv[3]).mkdir(mode=0o700)
            return SimpleNamespace(exit_code=0)
        assert argv[:3] == ["python", "-I", "-c"]
        program = argv[3]
        if program == self.driver.VERIFY_INSTALL_ASSET:
            self.verify_count += 1
            paths = [str(self.map_path(item)) for item in argv[4:6]]
            args = [*paths, *argv[6:]]
        else:
            assert program == self.driver.REMOVE_ASSET_STAGE
            args = [str(self.map_path(argv[4]))]
        result = subprocess.run(
            [sys.executable, "-I", "-c", program, *args],
            capture_output=True,
            timeout=10,
            check=False,
        )
        if self.lost_verification and self.verify_count == 1 and result.returncode == 0:
            self.lost_verification = False
            assert self.destination.is_file()
            raise CommandTimeoutError("publication response lost after atomic replace")
        return SimpleNamespace(exit_code=result.returncode)

    def upload_file(self, guest, remote, local, *, timeout):
        assert guest == "offline-guest"
        self.upload_timeouts.append(timeout)
        self.snapshot_before_each_upload.append(
            self.destination.read_bytes() if self.destination.exists() else None
        )
        target = self.map_path(remote)
        assert target.parent.is_dir()
        self.upload_paths.append(target)
        data = Path(local).read_bytes()
        match self.uploads.popleft():
            case "partial":
                target.write_bytes(data[: len(data) // 2])
                raise UploadTimeoutError("partial upload")
            case "lost":
                target.write_bytes(data)
                raise UploadTimeoutError("full upload response lost")
            case "gateway-timeout":
                raise APITimeoutError("upload gateway timed out")
            case "unauthorized":
                raise UnauthorizedError("authorization failure")
            case "corrupt":
                target.write_bytes(b"X" + data[1:])
            case "ok":
                target.write_bytes(data)
            case mode:
                raise AssertionError(f"unexpected test mode {mode}")


@pytest.fixture
def asset(tmp_path):
    path = tmp_path / "worker.crt"
    path.write_bytes(b"synthetic public certificate contents")
    return path


def stage(driver, guest, asset, seconds=lambda: 100):
    driver.stage_asset(guest, "offline-guest", asset, driver.ROOT / "worker.crt", seconds)


def test_partial_timeout_retries_in_a_fresh_private_stage_before_replacing(driver, tmp_path, asset):
    guest = FakeGuest(driver, tmp_path / "guest", ["partial", "ok"])
    guest.destination.write_bytes(b"prior committed data")
    stage(driver, guest, asset)
    assert len(guest.upload_paths) == len(set(p.parent for p in guest.upload_paths)) == 2
    assert guest.snapshot_before_each_upload == [b"prior committed data"] * 2
    assert guest.destination.read_bytes() == asset.read_bytes()
    assert list(guest.root.iterdir()) == [guest.destination]


def test_lost_upload_ack_recovers_exact_bytes_without_reupload(driver, tmp_path, asset):
    guest = FakeGuest(driver, tmp_path / "guest", ["lost"])
    stage(driver, guest, asset)
    assert len(guest.upload_paths) == guest.verify_count == 1
    assert guest.destination.read_bytes() == asset.read_bytes()
    assert list(guest.root.iterdir()) == [guest.destination]


def test_lost_atomic_publish_ack_verifies_existing_receipt(driver, tmp_path, asset):
    guest = FakeGuest(driver, tmp_path / "guest", ["ok"], lost_verification=True)
    stage(driver, guest, asset)
    assert len(guest.upload_paths) == 1 and guest.verify_count == 2
    assert guest.destination.read_bytes() == asset.read_bytes()
    assert list(guest.root.iterdir()) == [guest.destination]


def test_nontransient_error_is_not_retried_and_prior_bytes_survive(driver, tmp_path, asset):
    guest = FakeGuest(driver, tmp_path / "guest", ["unauthorized"])
    guest.destination.write_bytes(b"prior committed data")
    with pytest.raises(UnauthorizedError):
        stage(driver, guest, asset)
    assert len(guest.upload_paths) == 1 and guest.verify_count == 0
    assert guest.destination.read_bytes() == b"prior committed data"
    assert list(guest.root.iterdir()) == [guest.destination]


def test_wrong_digest_with_successful_upload_is_rejected_without_retry(driver, tmp_path, asset):
    guest = FakeGuest(driver, tmp_path / "guest", ["corrupt"])
    with pytest.raises(RuntimeError, match="SHA-256"):
        stage(driver, guest, asset)
    assert len(guest.upload_paths) == 1
    assert list(guest.root.iterdir()) == []


def test_documented_timeouts_exhaust_the_bounded_limit(driver, tmp_path, asset):
    guest = FakeGuest(driver, tmp_path / "guest", ["partial", "gateway-timeout", "partial"])
    with pytest.raises(TimeoutError, match="retry limit") as received:
        stage(driver, guest, asset)
    assert isinstance(received.value.__cause__, UploadTimeoutError)
    assert len(guest.upload_paths) == len({item.parent for item in guest.upload_paths}) == 3
    assert list(guest.root.iterdir()) == []


def test_every_operation_respects_the_runtime_reserve(driver, tmp_path, asset):
    guest = FakeGuest(driver, tmp_path / "guest", ["ok"])
    with pytest.raises(TimeoutError, match="verification runtime reserve"):
        stage(driver, guest, asset, seconds=lambda: 6)
    assert guest.command_timeouts == guest.upload_timeouts == []
    stage(driver, guest, asset, seconds=lambda: 9)
    assert guest.upload_timeouts == [4]
    assert all(0 < timeout <= 9 for timeout in guest.command_timeouts)


@pytest.fixture
def poll_job(driver, monkeypatch):
    def run(outcomes, *, lifecycle=60, timeout=60, observation_seconds=0):
        remaining = deque(outcomes)
        clock = SimpleNamespace(seconds=0)
        job = object()
        requested = []

        def sleep(seconds):
            clock.seconds += seconds

        def get_background_job(guest, handle, *, timeout):
            assert guest == "offline-guest" and handle is job
            requested.append(timeout)
            clock.seconds += observation_seconds
            outcome = remaining.popleft()
            if isinstance(outcome, Exception):
                raise outcome
            return outcome

        monkeypatch.setattr(
            driver, "time", SimpleNamespace(monotonic=lambda: clock.seconds, sleep=sleep)
        )
        experiment = SimpleNamespace(
            deadline=lifecycle, sdk=SimpleNamespace(get_background_job=get_background_job)
        )
        return (
            lambda: driver.Experiment.wait(experiment, "offline-guest", job, timeout=timeout),
            requested,
            clock,
        )

    return run


def test_background_job_timeout_retries_the_same_handle_and_preserves_its_outcome(poll_job):
    final = SimpleNamespace(completed=True, exit_code=23, stdout="observed worker result")
    wait, requested, _ = poll_job(
        [
            CommandTimeoutError("status subprocess timed out"),
            SimpleNamespace(completed=False),
            APITimeoutError("status gateway timed out"),
            final,
        ]
    )
    assert wait() is final
    assert requested == [15, 15, 15, 15]


@pytest.mark.parametrize(("lifecycle", "operation"), [(4, 120), (120, 4)])
def test_background_job_observations_respect_both_deadlines(poll_job, lifecycle, operation):
    last = CommandTimeoutError("last observation timed out")
    wait, requested, clock = poll_job(
        [CommandTimeoutError("first"), APITimeoutError("second"), last],
        lifecycle=lifecycle,
        timeout=operation,
    )
    with pytest.raises(TimeoutError, match="bounded runtime") as received:
        wait()
    assert received.value.__cause__ is last
    assert requested == [2, 1, 1]
    assert clock.seconds <= min(lifecycle, operation)


def test_background_job_completion_returned_after_deadline_is_rejected(poll_job):
    final = SimpleNamespace(completed=True, exit_code=0)
    wait, requested, clock = poll_job([final], timeout=4, observation_seconds=5)
    with pytest.raises(TimeoutError, match="bounded runtime"):
        wait()
    assert requested == [2]
    assert clock.seconds == 5


@pytest.mark.parametrize(
    "error", [UnauthorizedError("scope changed"), RuntimeError("worker is terminal")]
)
def test_background_job_stops_on_nontransient_failure(poll_job, error):
    wait, requested, _ = poll_job([error])
    with pytest.raises(type(error)) as received:
        wait()
    assert received.value is error
    assert requested == [15]


@pytest.mark.parametrize(
    ("faults_first", "fault_outcome", "expected_order"),
    [
        (False, True, ["basic", "scaling", "faults", "capacity"]),
        (True, True, ["basic", "faults", "scaling", "capacity"]),
        (True, False, ["basic", "faults"]),
        (True, RuntimeError("failed fault control"), ["basic", "faults"]),
    ],
    ids=("automatic", "opt-in", "insufficient-runtime", "failed-control"),
)
def test_faults_first_gates_scaling_and_preserves_automatic_order(
    driver, monkeypatch, faults_first, fault_outcome, expected_order
):
    order = []
    basic = driver.TrialTiming(16, 1, 6, 1)
    observed = driver.TrialTiming(128, 2, 16, 2)
    monkeypatch.setattr(driver, "time", SimpleNamespace(monotonic=lambda: 0))

    def trial(name, *_args, **_kwargs):
        order.append(name)
        return basic

    def faults(reserve, *, network_first=False):
        assert reserve > 0 and network_first is faults_first
        order.append("faults")
        if isinstance(fault_outcome, RuntimeError):
            raise fault_outcome
        return fault_outcome

    def scaling(timing, reserved):
        assert timing is basic and (reserved == 0) is faults_first
        order.append("scaling")
        return driver.SCALE_ROUNDS, observed

    def capacity(timing, estimate, rounds, verified_faults):
        assert timing is basic and estimate is observed
        assert rounds == driver.SCALE_ROUNDS and verified_faults is True
        order.append("capacity")

    experiment = SimpleNamespace(
        coordinator="offline-coordinator",
        worker="offline-worker",
        deadline=10_000,
        install=lambda *_args, **_kwargs: None,
        recorded=[],
        trial=trial,
        _run_faults=faults,
        _run_scaling=scaling,
        _run_capacity=capacity,
    )
    if isinstance(fault_outcome, RuntimeError):
        with pytest.raises(RuntimeError) as received:
            driver.Experiment.run(experiment, "all", faults_first=faults_first)
        assert received.value is fault_outcome
    elif not fault_outcome:
        with pytest.raises(TimeoutError, match="full fault matrix"):
            driver.Experiment.run(experiment, "all", faults_first=faults_first)
    else:
        driver.Experiment.run(experiment, "all", faults_first=faults_first)
    assert order == expected_order
    assert experiment.recorded[0]["faults_first_requested"] is faults_first


@pytest.mark.parametrize(
    ("faults_first", "remaining", "fail_calibration"),
    [(True, 1020, False), (False, 1100, False), (True, 1019, False), (True, 1020, True)],
    ids=("opt-in-boundary", "automatic", "insufficient-reserve", "failed-calibration"),
)
def test_faults_first_recalibrates_only_after_replacement_before_scaling(
    driver, monkeypatch, faults_first, remaining, fail_calibration
):
    order = []
    basic = driver.TrialTiming(16, 1, 26, 1)
    replacement = driver.TrialTiming(16, 5, 256, 4)
    observed = driver.TrialTiming(128, 20, 48, 16)
    calibration_error = RuntimeError("replacement did not finish calibration")
    monkeypatch.setattr(driver, "time", SimpleNamespace(monotonic=lambda: 0))
    experiment = SimpleNamespace(
        coordinator="offline-coordinator",
        worker="offline-worker",
        deadline=2000,
        install=lambda *args, **kwargs: None,
        recorded=[],
        _usable_seconds=lambda: remaining,
    )

    def trial(name, jobs, workers, cache, **options):
        order.append(name)
        assert (jobs, workers, options["cache_mode"]) == (16, 1, "cold")
        if name == "basic":
            assert experiment.worker == "offline-worker" and options["duplicate"] is True
            return basic
        assert name == "replacement-calibration"
        assert experiment.worker == "offline-replacement"
        assert cache != "basic-cache" and not options.get("duplicate")
        assert options["estimate"] == driver.TrialEstimate(90, 750, 90)
        if fail_calibration:
            raise calibration_error
        return replacement

    def faults(reserve, *, network_first):
        assert reserve > 0 and network_first is faults_first
        order.append("faults")
        experiment.worker = "offline-replacement"
        return True

    def scaling(timing, reserved):
        assert timing is replacement and reserved == 0
        assert driver.estimate_trial(128, timing).worker_seconds == 2605
        order.append("scaling")
        return driver.SCALE_ROUNDS, observed

    def capacity(timing, scale_observation, rounds, verified_faults):
        assert timing is replacement and scale_observation is observed
        assert rounds == driver.SCALE_ROUNDS and verified_faults is True
        order.append("capacity")

    experiment.trial = trial
    experiment._run_faults = faults
    experiment._run_scaling = scaling
    experiment._run_capacity = capacity

    if fail_calibration:
        with pytest.raises(RuntimeError) as received:
            driver.Experiment.run(experiment, "all", faults_first=faults_first)
        assert received.value is calibration_error
        expected = ["basic", "faults", "replacement-calibration"]
        status = "failed"
    elif remaining < 1020:
        with pytest.raises(TimeoutError, match="insufficient runtime reserve for replacement"):
            driver.Experiment.run(experiment, "all", faults_first=faults_first)
        expected = ["basic", "faults"]
        status = "insufficient_runtime_reserve"
    else:
        driver.Experiment.run(experiment, "all", faults_first=faults_first)
        expected = ["basic", "faults", "replacement-calibration", "scaling", "capacity"]
        status = "completed"
        assert experiment.recorded[-1]["duration_seconds"]["worker_seconds"] == 256

    assert order == expected
    assert experiment.recorded[-1]["stage"] == "replacement_calibration"
    assert experiment.recorded[-1]["status"] == status


@pytest.mark.parametrize(
    ("remaining", "trace_status"),
    [(60, "retained"), (7, "download_failed"), (0, "insufficient_runtime_reserve")],
)
def test_failed_terminal_worker_keeps_bounded_partial_output_without_promoting_it(
    driver, tmp_path, remaining, trace_status
):
    name = "scale-1-1-cold"
    root = driver.ROOT / name
    scratch = root / "offline-scratch"
    seen_downloads = []
    seen_stops = []
    final_line = '{"kind":"worker_summary","target":128,"unmet":8}\n'

    def download_file(guest, remote, local, *, timeout):
        assert guest == "offline-worker"
        assert remote == str(scratch / "worker.jsonl")
        seen_downloads.append(timeout)
        Path(local).write_text(final_line, encoding="utf-8")
        if trace_status == "download_failed":
            raise APITimeoutError("private management detail")

    def stop_server(stopped):
        seen_stops.append(stopped)
        if trace_status == "download_failed":
            raise APITimeoutError("private cleanup detail")

    def unreachable(*args, **kwargs):
        pytest.fail("failed trial must not run its success evidence path")

    result = SimpleNamespace(exit_code=1, stdout="o" * 5000 + final_line, stderr="worker failure")
    experiment = driver.Experiment.__new__(driver.Experiment)
    experiment.args = SimpleNamespace(output=tmp_path)
    experiment.worker = "offline-worker"
    experiment.recorded = []
    experiment.sdk = SimpleNamespace(download_file=download_file)
    experiment._usable_seconds = lambda: remaining
    experiment.start_server = lambda started: None
    experiment.stop_server = stop_server
    experiment.start_worker = lambda *args, **kwargs: (object(), scratch)
    experiment.wait = lambda *args, **kwargs: result
    experiment.keep_worker = experiment.keep_timings = experiment.audit = unreachable

    with pytest.raises(RuntimeError, match="worker rollout failed in scale-1-1-cold") as error:
        experiment.trial(name, 128, 1, "offline-cache", prepared=root)

    assert str(error.value).endswith("worker failure")
    assert seen_stops == [root]
    assert seen_downloads == ([min(15, remaining)] if remaining else [])
    (recorded,) = experiment.recorded
    assert recorded["status"] == "failed" and recorded["error_type"] == "RuntimeError"
    partial = recorded["partial_worker"]
    assert partial["exit_code"] == 1 and partial["trace_status"] == trace_status
    assert partial["stdout_tail"] == f"{name}-worker-partial.stdout"
    stdout = (tmp_path / partial["stdout_tail"]).read_text(encoding="utf-8")
    assert len(stdout) == 4096 and stdout.endswith(final_line)
    trace = tmp_path / f"{name}-worker-partial.jsonl"
    assert trace.exists() is (trace_status == "retained")
    if trace_status == "retained":
        assert partial["trace"] == trace.name
        assert trace.read_text(encoding="utf-8") == final_line
    if trace_status == "download_failed":
        assert partial["trace_error_type"] == "APITimeoutError"
        assert error.value.__notes__ == ["coordinator stop failed: APITimeoutError"]
    assert not list(tmp_path.glob("*.download"))
    assert not (tmp_path / f"{name}-worker.jsonl").exists()
    assert not (tmp_path / f"{name}-audit.json").exists()


@pytest.mark.parametrize("stages", ("basic", "scaling", "faults"))
def test_faults_first_requires_all_stages(driver, monkeypatch, tmp_path, capsys, stages):
    argv = ["verify_prime_campaign.py", "--revision", "0" * 40, "--faults-first"]
    argv.extend(("--stages", stages))
    for name in ("output", "wheel", "fixture-wheel", "wheelhouse", "lock", "guest"):
        argv.extend((f"--{name}", str(tmp_path / name)))
    monkeypatch.setattr(sys, "argv", argv)
    monkeypatch.delenv("CONTINUUM_PRIME_STATE", raising=False)

    with pytest.raises(SystemExit) as received:
        driver.main()

    assert received.value.code == 2
    assert "--faults-first requires --stages all" in capsys.readouterr().err
    assert not (tmp_path / "output").exists()


@pytest.fixture
def capacity_runner():
    source = Path(__file__).parents[1] / "scripts" / "verify_prime_capacity.py"
    spec = importlib.util.spec_from_file_location("offline_prime_capacity_driver", source)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.mark.parametrize(
    "failure",
    [
        None,
        "basic",
        "network",
        "stale_verdict",
        "calibration",
        "capacity",
        "reserve",
        "slow",
        "third",
    ],
)
def test_exact_stage_order_and_capacity_guards(capacity_runner, driver, tmp_path, failure):
    runner = capacity_runner
    invoked = []
    estimates = {}
    checks = []
    original = driver.TrialTiming(16, 8, 26.4, 8)
    observed = driver.TrialTiming(128, 27, 410 if failure == "slow" else 160, 27)
    stop = RuntimeError("fixture failure")

    def require_lane():
        checks.append(len(invoked))
        if len(checks) == 3 and failure == "third":
            raise stop

    def trial(name, jobs, workers, cache, **options):
        invoked.append(name)
        assert options["cache_mode"] == "cold"
        estimates[name] = options.get("estimate")
        if name == "basic":
            assert (jobs, workers, cache, options["duplicate"]) == (16, 1, "basic-cache", True)
            if failure == "basic":
                raise stop
            return original
        if name == "capacity-calibration-8-cold":
            assert (jobs, workers, cache) == (128, 8, "capacity-calibration-cache")
            if failure == "calibration":
                raise stop
            return observed
        assert (jobs, workers, cache) == (1024, 8, "capacity-cache")
        if failure == "capacity":
            raise stop
        return driver.TrialTiming(1024, 110, 1350, 340)

    def network(exp, results):
        assert exp is experiment
        invoked.append("fault-private-network")
        if failure == "network":
            raise stop
        results.append(
            {
                "trial": "fault-private-network",
                "authenticated_probe_before_during_after": [True, False, True],
                "stale_completion_refused": failure != "stale_verdict",
                "retry_generation": 2,
            }
        )

    def usable():
        return 2900 if (failure == "reserve" and len(invoked) == 3) else 10000

    experiment = SimpleNamespace(
        coordinator="offline-coordinator",
        worker="offline-worker",
        args=SimpleNamespace(output=tmp_path),
        recorded=[],
        install=lambda *args, **kwargs: None,
        trial=trial,
        _usable_seconds=usable,
    )
    faults = SimpleNamespace(_network_interruption=network)
    if failure in ("reserve", "slow"):
        with pytest.raises(TimeoutError):
            runner.run_capacity_path(experiment, driver, faults, require_lane)
    elif failure == "stale_verdict":
        with pytest.raises(RuntimeError, match="stale completion rejection were not verified"):
            runner.run_capacity_path(experiment, driver, faults, require_lane)
        assert invoked == ["basic", "fault-private-network"]
    elif failure:
        with pytest.raises(RuntimeError) as captured:
            runner.run_capacity_path(experiment, driver, faults, require_lane)
        assert captured.value is stop
    else:
        runner.run_capacity_path(experiment, driver, faults, require_lane)
    terminal = [
        json.loads(line)
        for line in (tmp_path / runner.STAGE_EVIDENCE).read_text().splitlines()
        if '"status": "started"' not in line
    ]
    assert [row["stage"] for row in terminal] == list(runner.STAGES)
    failing_index = {
        "basic": 0,
        "network": 1,
        "stale_verdict": 1,
        "calibration": 2,
        "capacity": 3,
        "reserve": 3,
        "slow": 3,
        "third": 1,
    }.get(failure)
    expected = (
        ["verified"] * 4
        if failing_index is None
        else [
            "verified"
            if index < failing_index
            else ("failed" if index == failing_index else "skipped")
            for index in range(4)
        ]
    )
    assert [row["status"] for row in terminal] == expected
    if not failure:
        assert invoked == list(runner.STAGES) and len(checks) == 8
        assert estimates["capacity-calibration-8-cold"] == driver.estimate_trial(128, original)
        assert estimates["capacity"] == driver.estimate_trial(1024, original, observed)
    if failure in ("reserve", "slow"):
        expected_decision = (
            "worker_runtime_limit" if failure == "slow" else "insufficient_runtime_reserve"
        )
        assert terminal[-1]["decision"] == expected_decision
        assert "capacity" not in invoked
        assert terminal[-1]["calibration_timing"]["worker_seconds"] == observed.worker_seconds


@pytest.mark.parametrize(
    "change", [None, "third", "worker", "boot", "lan", "cleanup", "unverified"]
)
def test_state_accepts_only_original_owned_pair(capacity_runner, tmp_path, change):
    runner = capacity_runner
    co = SimpleNamespace(role="coordinator", id="c", boot_id="a")
    worker = SimpleNamespace(role="worker", id="w", boot_id="b")
    state = SimpleNamespace(
        lane_verified=change != "unverified",
        cleanup_verified=change == "cleanup",
        guests=[co, worker],
        network=SimpleNamespace(id="lan"),
    )
    if change == "third":
        state.guests.append(SimpleNamespace(role="replacement"))
    if change == "worker":
        worker.id = "different"
    if change == "boot":
        worker.boot_id = co.boot_id
    if change == "lan":
        state.network.id = "different"
    manifest = tmp_path / "state.json"
    manifest.write_text("{}", encoding="utf-8")
    state_type = SimpleNamespace(model_validate_json=lambda raw: state)
    experiment = SimpleNamespace(state_file=manifest, coordinator="c", worker="w", lan="lan")
    if change:
        with pytest.raises(RuntimeError):
            runner.require_original_pair(experiment, state_type)
    else:
        runner.require_original_pair(experiment, state_type)
