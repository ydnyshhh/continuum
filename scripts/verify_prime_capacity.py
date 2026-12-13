"""Use an exact archived Continuum release in the authorized two-VM capacity lane."""

import argparse
import hashlib
import importlib
import json
import os
import re
import subprocess
import sys
from contextlib import contextmanager
from dataclasses import asdict
from pathlib import Path

STAGES = ("basic", "fault-private-network", "capacity-calibration-8-cold", "capacity")
STAGE_EVIDENCE = "capacity-focused-stages.jsonl"
SOURCES = (
    "verify_prime_campaign",
    "prime_campaign_faults",
    "prime_network_trace",
    "run_prime_sandboxes",
)
RELEASE_SOURCE = {"guest": "scripts/run_remote_campaign.py", "lock": "uv.lock"}


def digest(path):
    with path.open("rb") as source:
        return hashlib.file_digest(source, "sha256").hexdigest()


def validate_inputs(args):
    """Check the exact checkout and bound archive payload before connecting to Prime."""
    if not all(
        re.fullmatch(r"[a-f0-9]{40}", field) for field in (args.revision, args.expected_tree)
    ):
        raise ValueError("a full expected revision and tree are required")
    checkout = args.checkout.resolve(strict=True)
    git = ("git", "--no-optional-locks", "-C", str(checkout))
    observed = subprocess.check_output(
        [*git, "rev-parse", "HEAD", "HEAD^{tree}"], text=True
    ).splitlines()
    if observed != [args.revision, args.expected_tree]:
        raise ValueError("checkout does not match the approved revision and tree")
    paths = [f"scripts/{name}.py" for name in SOURCES]
    subprocess.run([*git, "diff", "--quiet", "HEAD", "--", *paths], check=True)
    builder = args.release_manifest.resolve(strict=True)
    build_lines = (builder.parent / "versions.txt").read_text(encoding="utf-8").splitlines()
    if not {f"source commit {args.revision}", f"source tree {args.expected_tree}"}.issubset(
        build_lines
    ):
        raise ValueError("release build provenance differs from the approved source")
    expected = {}
    for line in builder.read_text(encoding="utf-8").splitlines():
        sha, separator, filename = line.partition("  ")
        if not separator or not re.fullmatch(r"[a-f0-9]{64}", sha) or filename in expected:
            raise ValueError("release digest manifest is malformed")
        expected[filename] = sha
    hashes = {}
    for key in ("wheel", "fixture_wheel", "lock", "guest"):
        path = getattr(args, key).resolve(strict=True)
        actual = digest(path)
        if actual != expected.get(path.name):
            raise ValueError(f"release {key} failed its exact digest check")
        if key in RELEASE_SOURCE:
            source = subprocess.check_output([*git, "show", f"HEAD:{RELEASE_SOURCE[key]}"])
            if hashlib.sha256(source).hexdigest() != actual:
                raise ValueError(f"release {key} does not match the exact Git source")
        hashes[key] = actual
        setattr(args, key, path)
    args.wheelhouse = args.wheelhouse.resolve(strict=True)
    if not args.wheelhouse.is_dir():
        raise ValueError("wheelhouse must be an existing directory")
    return checkout / "scripts", hashes


def load_exact_driver(scripts):
    sys.path.insert(0, str(scripts))
    modules = {}
    for name in SOURCES:
        module = importlib.import_module(name)
        if Path(module.__file__).resolve() != scripts / f"{name}.py":
            raise RuntimeError("a driver module was loaded outside the exact checkout")
        modules[name] = module
    return modules["verify_prime_campaign"], modules["prime_campaign_faults"]


def require_original_pair(experiment, state_type):
    state = state_type.model_validate_json(experiment.state_file.read_bytes())
    if (
        not state.lane_verified
        or state.cleanup_verified
        or len(state.guests) != 2
        or state.network is None
    ):
        raise RuntimeError("capacity lane requires exactly the original two verified guests")
    coordinator, worker = state.guests
    if (
        (coordinator.role, worker.role) != ("coordinator", "worker")
        or (coordinator.id, worker.id, state.network.id)
        != (experiment.coordinator, experiment.worker, experiment.lan)
        or not coordinator.boot_id
        or not worker.boot_id
        or coordinator.boot_id == worker.boot_id
    ):
        raise RuntimeError("capacity lane identities differ from the verified two-VM launch")


def append_stage(experiment, name, status, **facts):
    event = {"stage": name, "status": status, **facts}
    destination = experiment.args.output / STAGE_EVIDENCE
    with destination.open("a", encoding="utf-8", newline="\n") as log:
        log.write(json.dumps(event, sort_keys=True) + "\n")
    experiment.recorded.append({"capacity_focused_gate": event})
    print(f"Capacity focus {name}: {status}", flush=True)


@contextmanager
def gate(experiment, name, require_lane):
    append_stage(experiment, name, "started")
    facts = {}
    try:
        require_lane()
        yield facts
        require_lane()
    except BaseException as error:
        append_stage(experiment, name, "failed", error_type=type(error).__name__, **facts)
        for downstream in STAGES[STAGES.index(name) + 1 :]:
            append_stage(experiment, downstream, "skipped", blocked_by=name)
        raise
    else:
        append_stage(experiment, name, "verified", **facts)


def reserve(experiment, estimate, facts):
    available = experiment._usable_seconds()
    facts.update(
        available_seconds=available,
        estimated_total_seconds=estimate.total_seconds,
        worker_wait_seconds=estimate.worker_seconds,
        estimated_phases=asdict(estimate),
    )
    if not estimate.worker_limit_allows:
        facts["decision"] = "worker_runtime_limit"
        raise TimeoutError("measured forecast exceeds the existing worker runtime ceiling")
    if estimate.total_seconds > available:
        facts["decision"] = "insufficient_runtime_reserve"
        raise TimeoutError("measured forecast exceeds the active launcher's runtime reserve")
    facts["decision"] = "scheduled"


def run_capacity_path(experiment, driver, faults, require_lane):
    workers = max(driver.SCALE_WORKERS)
    if (driver.BASIC_JOBS, driver.SCALE_JOBS, driver.CAPACITY_JOBS, workers) != (16, 128, 1024, 8):
        raise RuntimeError("exact driver workload dimensions differ from the approved plan")

    with gate(experiment, "basic", require_lane) as facts:
        experiment.install(experiment.coordinator, coordinator=True)
        experiment.install(experiment.worker)
        basic = experiment.trial(
            "basic", driver.BASIC_JOBS, 1, "basic-cache", duplicate=True, cache_mode="cold"
        )
        facts.update(jobs=driver.BASIC_JOBS, workers=1, timing=asdict(basic))

    with gate(experiment, "fault-private-network", require_lane) as facts:
        available = experiment._usable_seconds()
        minimum = driver.plan_stages(
            "faults", basic, available + driver.CLEANUP_RESERVE_SECONDS
        ).fault_reserve_seconds
        facts.update(available_seconds=available, reserved_seconds=minimum)
        if available < minimum:
            facts["decision"] = "insufficient_runtime_reserve"
            raise TimeoutError("the existing fault reserve no longer fits the launch window")
        results = []
        faults._network_interruption(experiment, results)
        (network,) = results
        if (
            network["trial"] != "fault-private-network"
            or network["authenticated_probe_before_during_after"] != [True, False, True]
            or network["stale_completion_refused"] is not True
            or network["retry_generation"] != 2
        ):
            raise RuntimeError(
                "fresh authenticated isolation and stale completion rejection were not verified"
            )
        facts.update(
            stale_completion_refused=True,
            authenticated_probe_before_during_after=[True, False, True],
        )

    with gate(experiment, "capacity-calibration-8-cold", require_lane) as facts:
        estimate = driver.estimate_trial(driver.SCALE_JOBS, basic)
        reserve(experiment, estimate, facts)
        calibration = experiment.trial(
            "capacity-calibration-8-cold",
            driver.SCALE_JOBS,
            workers,
            "capacity-calibration-cache",
            cache_mode="cold",
            estimate=estimate,
        )
        facts.update(jobs=driver.SCALE_JOBS, workers=workers, timing=asdict(calibration))

    with gate(experiment, "capacity", require_lane) as facts:
        facts.update(basic_timing=asdict(basic), calibration_timing=asdict(calibration))
        estimate = driver.estimate_trial(driver.CAPACITY_JOBS, basic, calibration)
        reserve(experiment, estimate, facts)
        capacity = experiment.trial(
            "capacity",
            driver.CAPACITY_JOBS,
            workers,
            "capacity-cache",
            cache_mode="cold",
            estimate=estimate,
        )
        facts.update(jobs=driver.CAPACITY_JOBS, workers=workers, timing=asdict(capacity))


def main():
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument("--revision", required=True)
    parser.add_argument("--expected-tree", required=True)
    parser.add_argument(
        "--validate-only",
        action="store_true",
        help="verify checkout and payload without connecting",
    )
    for name in (
        "checkout",
        "release-manifest",
        "output",
        "wheel",
        "fixture-wheel",
        "wheelhouse",
        "lock",
        "guest",
    ):
        parser.add_argument(f"--{name}", required=True, type=Path)
    args = parser.parse_args()
    scripts, payload_hashes = validate_inputs(args)
    if args.validate_only:
        print(
            json.dumps(
                {
                    "verified": True,
                    "revision": args.revision,
                    "tree": args.expected_tree,
                    "payload_sha256": payload_hashes,
                },
                sort_keys=True,
            )
        )
        return
    state = Path(os.environ["CONTINUUM_PRIME_STATE"]).resolve(strict=True)
    driver, faults = load_exact_driver(scripts)

    class TwoVmExperiment(driver.Experiment):
        def replace_worker(self):
            raise RuntimeError("worker replacement is outside the two-VM lane approval")

    args.output.mkdir(parents=True, mode=0o700)
    driver.record(
        args.output / "capacity-focused-scope.json",
        {
            "scope": "fresh two-VM live capacity verification",
            "revision": args.revision,
            "tree": args.expected_tree,
            "stage_order": STAGES,
            "vm_count": 2,
            "replacement_allowed": False,
            "reruns_full_fault_matrix": False,
            "reruns_matched_scale_matrix": False,
            "live_scope_includes_only_network_fault": True,
            "capacity_jobs": 1024,
            "calibration_jobs": 128,
            "capacity_workers": 8,
            "trial_cache_mode": "cold",
            "payload_sha256": payload_hashes,
            "runner_sha256": digest(Path(__file__)),
        },
    )
    cloud = driver.PrimeCloud()
    try:
        experiment = TwoVmExperiment(args, state, cloud.client)
        try:
            run_capacity_path(
                experiment,
                driver,
                faults,
                lambda: require_original_pair(experiment, driver.RunState),
            )
        finally:
            driver.record(args.output / "trial-summary.json", experiment.recorded)
    finally:
        cloud.close()


if __name__ == "__main__":
    main()
