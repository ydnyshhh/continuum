"""Run installed workers and a coordinator for the detached synthetic VM conformance."""

import argparse
import json
import os
import ssl
import sys
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from hashlib import file_digest
from importlib import metadata, resources
from pathlib import Path
from queue import Empty, SimpleQueue
from tempfile import TemporaryDirectory
from threading import Lock
from time import monotonic, perf_counter_ns, process_time_ns, sleep
from typing import Annotated, Literal
from uuid import UUID
from zipfile import ZipFile

from m19_consumer import runtime_domains as fixture
from pydantic import Field

from continuum.artifacts import write_immutable_bytes
from continuum.campaign import (
    Campaign,
    CampaignJob,
    CampaignPolicy,
    Resources,
    Usage,
    WorkerProfile,
)
from continuum.campaign.records import TransactionTiming
from continuum.campaign.runtime import RUNTIME_IMPLEMENTATION
from continuum.core.errors import ArtifactIntegrityError, ArtifactWriteError, LeaseLost
from continuum.execution import (
    BranchSpec,
    Experiment,
    FrozenState,
    Intervention,
    LocalStore,
    ProfileBinding,
    ProfileRegistry,
    ProfileSpec,
)
from continuum.remote_campaign import (
    ArtifactCache,
    Coordinator,
    JobSource,
    RuntimeBuild,
    Worker,
    WorkerCapacity,
    pack_source,
)
from continuum.remote_campaign.records import Advance, ClaimReply
from continuum.remote_campaign.transport import (
    ListenerDiagnostics,
    RemoteClient,
    RemoteServer,
    certificate_fingerprint,
    client_tls,
    server_tls,
)
from continuum.v2 import BlobRef, ComponentRef, DomainPayload, Scored, bytes_identity, decode_record

REPORT = "report-repair"
SCHEDULE = "scheduling"
PROFILES = (REPORT, SCHEDULE)
MANIFEST = "manifest.json"
BOOT_FILE = Path("/proc/sys/kernel/random/boot_id")
STOPS = ("claim", "restoring", "validating", "running", "action", "before-complete", "complete-ack")
MAX_JOBS = 1024


class Reference(DomainPayload):
    job: CampaignJob
    profile: Literal["report-repair", "scheduling"]
    bundle: BlobRef
    cut: BlobRef
    score: Scored
    frozen: tuple[ComponentRef, ...]
    restored: BlobRef
    action_admissions: Literal[1] = 1


class Prepared(DomainPayload):
    build: RuntimeBuild
    fixture_wheel: str
    profiles: tuple[ProfileSpec, ...]
    workers: Annotated[int, Field(ge=1, le=32)]
    entries: Annotated[tuple[Reference, ...], Field(min_length=1, max_length=MAX_JOBS)]


def _digest(path: Path) -> str:
    with path.open("rb") as stream:
        return "sha256:" + file_digest(stream, "sha256").hexdigest()


def _verify_wheel(path: Path, package: str) -> str:
    installed = resources.files(package)
    if not Path(str(installed)).resolve().is_relative_to(Path(sys.prefix).resolve()):
        raise ArtifactIntegrityError("conformance must run from a detached wheel installation")
    with ZipFile(path) as wheel:
        names = tuple(name for name in wheel.namelist() if name.startswith(f"{package}/"))
        if f"{package}/__init__.py" not in names:
            raise ArtifactIntegrityError("declared wheel does not contain the expected package")
        for name in names:
            relative = Path(name)
            if ".." in relative.parts or name.endswith("/"):
                raise ArtifactIntegrityError("declared wheel contains an unexpected package entry")
            if installed.joinpath(*relative.parts[1:]).read_bytes() != wheel.read(name):
                raise ArtifactIntegrityError("installed package differs from the declared wheel")
    return _digest(path)


def _build(args: argparse.Namespace) -> tuple[RuntimeBuild, str]:
    runtime = _verify_wheel(args.wheel, "continuum")
    fixtures = _verify_wheel(args.fixture_wheel, "m19_consumer")
    return (
        RuntimeBuild(
            revision=args.revision,
            wheel=runtime,
            lock=bytes_identity(resources.files("continuum").joinpath("_uv.lock").read_bytes()),
            version=metadata.version("continuum-counterfactual"),
        ),
        fixtures,
    )


def _boot(path: Path) -> str:
    return bytes_identity(UUID(path.read_text(encoding="ascii").strip()).bytes)


def _report(workspace: Path) -> ProfileBinding:
    domain = fixture.report_domain(workspace)
    return ProfileBinding(domain, fixture.report_policy(domain), fixture.REPORT_EVALUATOR)


def _schedule(_workspace: Path) -> ProfileBinding:
    domain = fixture.schedule_domain()
    return ProfileBinding(domain, fixture.schedule_policy(domain), fixture.SCHEDULE_EVALUATOR)


def _registry() -> ProfileRegistry:
    registry = ProfileRegistry()
    with TemporaryDirectory(prefix="continuum-profile-describe-") as temporary:
        for profile, factory in ((REPORT, _report), (SCHEDULE, _schedule)):
            binding = factory(Path(temporary) / profile)
            registry.register(
                ProfileSpec(
                    name=profile,
                    domain=binding.domain.identity,
                    policy=binding.policy.spec,
                    evaluator=binding.evaluator.descriptor,
                    components=tuple(part.slot for part in binding.domain.participants),
                ),
                factory,
            )
    return registry


def _resources(workers: int) -> Resources:
    return Resources(cpu=workers, environment_slots=workers)


def _reference(
    experiment: Experiment,
    cut: BlobRef,
    profile: Literal["report-repair", "scheduling"],
    index: int,
    timeout_ms: int,
) -> Reference:
    plan = BranchSpec(
        experiment_id=experiment.experiment_id,
        parent_cut=cut,
        intervention=Intervention(kind="original"),
        policy=experiment.policy_spec.identity,
        evaluator=experiment.evaluator_descriptor.identity,
        replicate=index,
    )
    plan_ref = experiment.store.put(plan)
    bundle, _ = pack_source(experiment.store, plan_ref)
    with experiment.fork(cut, plan.intervention, replicate=index) as branch:
        baseline = branch.rollout()
    score, terminal = baseline.evaluation.result, baseline.evaluation.terminal
    if (
        not isinstance(score, Scored)
        or terminal is None
        or baseline.restore_receipt is None
        or baseline.remaining_actions != 0
    ):
        raise ArtifactIntegrityError("local fixture baseline did not restore, admit and score")
    frozen = experiment.store.get(FrozenState, terminal.artifact)
    return Reference(
        job=CampaignJob(
            slot=f"{profile}-{index:04d}",
            plan=plan_ref,
            implementation=RUNTIME_IMPLEMENTATION,
            resources=_resources(1),
            allowance=Usage(actions=1),
            timeout_ms=timeout_ms,
        ),
        profile=profile,
        bundle=bundle,
        cut=cut,
        score=score,
        frozen=frozen.components,
        restored=baseline.restore_receipt,
    )


def _write_json(path: Path, value: object) -> None:
    if os.path.lexists(path):
        raise FileExistsError("conformance evidence requires a fresh output path")
    write_immutable_bytes(path, (json.dumps(value, sort_keys=True) + "\n").encode("utf-8"))


def _prepared(path: Path) -> Prepared:
    return Prepared.model_validate_json((path / MANIFEST).read_bytes())


def prepare(args: argparse.Namespace) -> None:
    build, fixtures = _build(args)
    started = perf_counter_ns()
    args.root.mkdir(parents=True)
    store = LocalStore(args.root)
    registry = _registry()
    entries = []
    for offset, profile in enumerate(PROFILES):
        binding = registry.create(profile, args.root / f"workspace-{profile}")
        experiment = Experiment(store, binding.domain, binding.policy, binding.evaluator)
        with experiment.record(1) as root:
            cut = root.capture(root.propose())
        entries.extend(
            _reference(experiment, cut, profile, index, args.timeout_ms)
            for index in range(offset, args.jobs, len(PROFILES))
        )
    entries.sort(key=lambda row: row.job.slot)
    campaign = Campaign.create(
        args.root,
        CampaignPolicy(
            namespace=args.namespace,
            workers=args.workers,
            budget=Usage(actions=args.jobs * args.attempts),
            capacity=_resources(args.workers),
            max_attempts=args.attempts,
            lease_ms=args.lease_ms,
        ),
        tuple(entry.job for entry in entries),
    )
    manifest = Prepared(
        build=build,
        fixture_wheel=fixtures,
        profiles=registry.profiles(),
        workers=args.workers,
        entries=tuple(entries),
    )
    _write_json(args.root / MANIFEST, manifest.model_dump(mode="json"))
    print(
        json.dumps(
            {
                "campaign": campaign.status().campaign_id,
                "jobs": len(entries),
                "build": build.model_dump(mode="json"),
                "fixture_wheel": fixtures,
                "preparation_ns": perf_counter_ns() - started,
            },
            sort_keys=True,
        )
    )


def _coordinator(
    prepared: Prepared, campaign: Campaign, key_path: Path, names: tuple[str, ...]
) -> Coordinator:
    profiles = {profile.name: profile for profile in prepared.profiles}
    return Coordinator(
        campaign,
        ArtifactCache(campaign.path / "coordinator-cache"),
        build=prepared.build,
        secret=key_path.read_bytes(),
        workers={
            name: WorkerCapacity(
                profile=WorkerProfile(
                    implementations=(RUNTIME_IMPLEMENTATION,),
                    resources=_resources(prepared.workers),
                ),
                workers=prepared.workers,
            )
            for name in names
        },
        sources={
            entry.job.plan: JobSource(bundle=entry.bundle, profile=profiles[entry.profile])
            for entry in prepared.entries
        },
    )


def serve(args: argparse.Namespace) -> None:
    prepared = _prepared(args.root)
    principals = {
        certificate_fingerprint(certificate): f"worker_{index:02d}"
        for index, certificate in enumerate(args.worker_cert)
    }
    if len(principals) != len(args.worker_cert):
        raise ArtifactIntegrityError("each enrolled worker needs a distinct leaf certificate")
    with ExitStack() as stack:
        diagnostics = None
        if path := getattr(args, "listener_diagnostics", None):
            stream = stack.enter_context(path.open("xb", buffering=0))
            diagnostics = ListenerDiagnostics(stream)
            stack.callback(diagnostics.close)
        timing = (
            stack.enter_context(args.timings.open("a", encoding="utf-8")) if args.timings else None
        )
        write_lock = Lock()

        def record(tick: TransactionTiming) -> None:
            if timing is not None:
                with write_lock:
                    timing.write(
                        json.dumps(
                            {"write": tick.write, "wait_ns": tick.wait_ns, "held_ns": tick.held_ns}
                        )
                        + "\n"
                    )
                    timing.flush()

        campaign = Campaign(args.root, on_transaction=record if timing else None)
        coordinator = _coordinator(prepared, campaign, args.grant_key, tuple(principals.values()))
        tls = server_tls(args.server_cert, args.server_key, args.client_ca)
        with RemoteServer(
            (args.bind, args.port), coordinator, tls, principals, listener_diagnostics=diagnostics
        ) as server:
            ready = {
                "boot": _boot(args.boot_id_file),
                "kernel_boot_id": args.boot_id_file == BOOT_FILE,
                "port": server.server_port,
                "build": prepared.build.model_dump(mode="json"),
                "fixture_wheel": prepared.fixture_wheel,
            }
            if args.ready_file is not None:
                _write_json(args.ready_file, ready)
            print(json.dumps(ready, sort_keys=True), flush=True)
            server.serve_forever()


class _Barrier:
    def __init__(self, stage: str, path: Path, seconds: float) -> None:
        self.stage = stage
        self.path = path
        self.seconds = seconds
        self.lock = Lock()
        self.used = False

    def wait(self, stage: str, attempt: str) -> bool:
        if stage != self.stage:
            return False
        with self.lock:
            if self.used:
                return False
            self.used = True
        _write_json(self.path, {"stage": stage, "attempt": attempt})
        deadline = monotonic() + self.seconds
        release = self.path.with_suffix(self.path.suffix + ".release")
        while not release.exists():
            if monotonic() >= deadline:
                raise ArtifactWriteError("conformance fault barrier expired")
            sleep(0.02)
        return True


class _ObservedClient(RemoteClient):
    def __init__(
        self, host: str, port: int, context: ssl.SSLContext, *, barrier: _Barrier | None
    ) -> None:
        super().__init__(host, port, context)
        self.barrier = barrier
        self.attempt: str | None = None

    def request(self, route: str, body: bytes) -> bytes:
        barrier, attempt = self.barrier, self.attempt
        if barrier is not None and route == "complete" and attempt is not None:
            if barrier.wait("before-complete", attempt):
                self.close()
        reply = super().request(route, body)
        if barrier is None:
            return reply
        if route == "claim":
            grant = decode_record(ClaimReply, reply).grant
            if grant is not None:
                self.attempt = grant.attempt_id
                if barrier.wait("claim", grant.attempt_id):
                    self.close()
        elif attempt is not None:
            match route:
                case "phase":
                    if barrier.wait(decode_record(Advance, body).phase, attempt):
                        self.close()
                case "admit-action":
                    if barrier.wait("action", attempt):
                        self.close()
                case "complete":
                    if barrier.wait("complete-ack", attempt):
                        self.close()
        return reply


def _rss_bytes() -> int | None:
    if sys.platform == "linux":
        import resource

        return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss * 1024
    return None


def worker(args: argparse.Namespace) -> None:
    started, cpu_started = perf_counter_ns(), process_time_ns()
    build, fixtures = _build(args)
    boot = _boot(args.boot_id_file)
    cache_present = args.cache.exists()
    if (args.cache_mode == "cold" and cache_present) or (
        args.cache_mode == "warm" and not cache_present
    ):
        raise ArtifactIntegrityError("artifact cache state differs from the declared timing mode")
    cache = ArtifactCache(args.cache)
    registry = _registry()
    tls = client_tls(args.client_cert, args.client_key, args.server_ca)
    queue: SimpleQueue[int] = SimpleQueue()
    for index in range(args.target):
        queue.put(index)
    lock = Lock()
    barrier = _Barrier(args.barrier, args.barrier_file, args.max_wait) if args.barrier else None
    deadline = monotonic() + args.max_wait
    profiles = args.profile or PROFILES
    failures = []
    handshakes = []
    with args.output.open("x", encoding="utf-8") as report:

        def output(row: dict[str, object]) -> None:
            with lock:
                report.write(json.dumps(row, sort_keys=True) + "\n")
                report.flush()

        def drain() -> None:
            client = _ObservedClient(args.host, args.port, tls, barrier=barrier)
            try:
                drain_attempts(client)
            finally:
                with lock:
                    handshakes.append(client.connections_opened)
                client.close()

        def drain_attempts(client: _ObservedClient) -> None:
            engine = Worker(client, cache, args.scratch, build=build, registry=registry, boot=boot)
            for profile in profiles:
                engine.register(profile)
            while True:
                try:
                    index = queue.get_nowait()
                except Empty:
                    return
                cursor = index % len(profiles)
                while monotonic() < deadline:
                    profile = profiles[cursor]
                    cursor = (cursor + 1) % len(profiles)
                    try:
                        grant = engine.claim(profile)
                        if grant is None:
                            sleep(0.025)
                            continue
                        observed = engine.execute(grant, profile)
                    except (ArtifactWriteError, LeaseLost, OSError) as error:
                        output({"kind": "interrupted", "reason": type(error).__name__})
                        sleep(0.05)
                        continue
                    if args.duplicate_complete:
                        engine.complete(grant, observed.result)
                    output(
                        {
                            "kind": "attempt",
                            "profile": profile,
                            "slot": grant.job.slot,
                            "attempt": grant.attempt_id,
                            "generation": grant.generation,
                            "result": observed.result.model_dump(mode="json"),
                            "cache_hits": observed.hits,
                            "cache_misses": observed.misses,
                            "download_bytes": observed.downloaded_bytes,
                            "upload_bytes": observed.uploaded_bytes,
                            "download_ns": observed.download_ns,
                            "upload_ns": observed.upload_ns,
                            "source_materialization_ns": observed.source_materialization_ns,
                            "restoration_ns": observed.restoration_ns,
                            "branch_ns": observed.branch_ns,
                            "elapsed_ns": observed.elapsed_ns,
                            "duplicate_acknowledged": args.duplicate_complete,
                        }
                    )
                    break
                else:
                    with lock:
                        failures.append(index)
                    return

        with ThreadPoolExecutor(max_workers=args.workers) as pool:
            for operation in tuple(pool.submit(drain) for _ in range(args.workers)):
                operation.result()
        unmet = len(failures) + queue.qsize()
        summary = {
            "kind": "worker_summary",
            "target": args.target,
            "unmet": unmet,
            "workers": args.workers,
            "cache_mode": args.cache_mode,
            "cache_present_at_start": cache_present,
            "boot": boot,
            "kernel_boot_id": args.boot_id_file == BOOT_FILE,
            "build": build.model_dump(mode="json"),
            "fixture_wheel": fixtures,
            "elapsed_ns": perf_counter_ns() - started,
            "process_cpu_ns": process_time_ns() - cpu_started,
            "process_peak_rss_bytes": _rss_bytes(),
            "tls_connections_opened": sum(handshakes),
        }
        output(summary)
    print(json.dumps(summary, sort_keys=True))
    if unmet:
        raise ArtifactWriteError("worker did not reach its requested terminal receipt count")


def _percentiles(values: list[int]) -> dict[str, int | None]:
    ordered = sorted(values)
    return {
        f"p{rank}": ordered[(len(ordered) - 1) * rank // 100] if ordered else None
        for rank in (50, 95, 99)
    }


def audit(args: argparse.Namespace) -> None:
    campaign = Campaign(args.root)
    status = campaign.recover()
    events = campaign.audit()
    prepared = _prepared(args.root)
    coordinator = _coordinator(prepared, campaign, args.grant_key, ("worker_00",))
    reference = {entry.job.slot: entry for entry in prepared.entries}
    charged: dict[str, int] = {}
    for event in events:
        if event.kind == "action_admitted" and event.attempt_id is not None:
            charged[event.attempt_id] = charged.get(event.attempt_id, 0) + 1
    accepted = []
    for receipt in campaign.results():
        if receipt.result.status != "succeeded":
            continue
        entry = reference[receipt.job.slot]
        outcome = coordinator.audit_outcome(receipt)
        terminal = outcome.evaluation.terminal
        if terminal is None:
            raise ArtifactIntegrityError("accepted campaign outcome did not freeze a terminal")
        with TemporaryDirectory(prefix="continuum-remote-compare-", dir=args.root) as temporary:
            compare = LocalStore(Path(temporary))
            if not coordinator.artifacts.materialize(compare, terminal.artifact):
                raise ArtifactIntegrityError("accepted campaign lost its frozen terminal")
            frozen = compare.get(FrozenState, terminal.artifact)
        if (
            receipt.job != entry.job
            or outcome.lineage.attempt_id != receipt.attempt_id
            or outcome.lineage.branch_id != entry.job.plan.digest
            or outcome.evaluation.result != entry.score
            or outcome.restore_receipt != entry.restored
            or outcome.parent_cut != entry.cut
            or frozen.components != entry.frozen
            or charged.get(receipt.attempt_id) != entry.action_admissions
        ):
            raise ArtifactIntegrityError(
                "remote result differs from its independent local reference"
            )
        accepted.append(
            {
                "slot": receipt.job.slot,
                "attempt": receipt.attempt_id,
                "generation": receipt.generation,
                "profile": entry.profile,
                "score": entry.score.model_dump(mode="json"),
                "branch": entry.job.plan.digest,
                "source_cut": entry.cut.digest,
                "restored": entry.restored.digest,
                "frozen": terminal.artifact.digest,
                "action_admissions": charged[receipt.attempt_id],
            }
        )
    unique = {row["slot"] for row in accepted}
    duplicates = len(accepted) - len(unique)
    first = {event.slot: event.at_ns for event in events if event.kind == "queued"}
    leased = {
        event.attempt_id: (event.slot, event.at_ns)
        for event in events
        if event.kind == "leased" and event.slot is not None
    }
    completed = [(event.attempt_id, event.at_ns) for event in events if event.kind == "succeeded"]
    if status.succeeded != len(accepted) or duplicates:
        raise ArtifactIntegrityError("campaign accepted outcome count or identity diverged")
    if any(end < leased[attempt][1] for attempt, end in completed):
        raise ArtifactIntegrityError("coordinator elapsed-time journal is inconsistent")
    record = {
        "status": status.model_dump(mode="json"),
        "verified_results": accepted,
        "duplicate_results": duplicates,
        "journal_events": len(events),
        "queue_to_lease_ns": _percentiles([at - first[slot] for slot, at in leased.values()]),
        "lease_to_commit_ns": _percentiles(
            [end - leased[attempt][1] for attempt, end in completed]
        ),
        "queue_to_commit_ns": _percentiles(
            [end - first[leased[attempt][0]] for attempt, end in completed]
        ),
    }
    if args.output is not None:
        _write_json(args.output, record)
    summary = record if args.output is None else {**record, "verified_results": len(accepted)}
    print(json.dumps(summary, sort_keys=True))
    if args.require_complete and (
        len(accepted) != len(prepared.entries)
        or status.reserved != Usage()
        or status.unresolved != Usage()
        or status.spent.model_requests != 0
        or status.spent.actions != sum(charged.values())
    ):
        raise ArtifactIntegrityError("conformance did not finish with reconciled synthetic results")


def inspect(args: argparse.Namespace) -> None:
    campaign = Campaign(args.root)
    if args.cancel:
        campaign.cancel()
    status = campaign.recover() if args.recover else campaign.status()
    print(json.dumps(status.model_dump(mode="json"), sort_keys=True))


def _wheel_args(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--wheel", type=Path, required=True)
    parser.add_argument("--fixture-wheel", type=Path, required=True)
    parser.add_argument("--revision", required=True)


def _boot_arg(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--boot-id-file", type=Path, default=BOOT_FILE)


def _in_range(parser, field, value, lower, upper):
    if not lower <= value <= upper:
        parser.error(f"{field} must be between {lower} and {upper}")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    command = parser.add_subparsers(dest="command", required=True)
    init = command.add_parser("prepare")
    init.set_defaults(handler=prepare)
    init.add_argument("--root", type=Path, required=True)
    _wheel_args(init)
    init.add_argument("--jobs", type=int, required=True)
    init.add_argument("--workers", type=int, required=True)
    init.add_argument("--namespace", default="remote-conformance")
    init.add_argument("--lease-ms", type=int, default=12000)
    init.add_argument("--timeout-ms", type=int, default=60000)
    init.add_argument("--attempts", type=int, default=3)

    serving = command.add_parser("serve")
    serving.set_defaults(handler=serve)
    serving.add_argument("--root", type=Path, required=True)
    serving.add_argument("--bind", default="127.0.0.1")
    serving.add_argument("--port", type=int, default=8443)
    serving.add_argument("--server-cert", type=Path, required=True)
    serving.add_argument("--server-key", type=Path, required=True)
    serving.add_argument("--client-ca", type=Path, required=True)
    serving.add_argument("--worker-cert", type=Path, action="append", required=True)
    serving.add_argument("--grant-key", type=Path, required=True)
    serving.add_argument("--ready-file", type=Path)
    serving.add_argument("--timings", type=Path)
    serving.add_argument(
        "--listener-diagnostics", type=Path, help="write bounded listener diagnostics to a new file"
    )
    _boot_arg(serving)

    execute = command.add_parser("worker")
    execute.set_defaults(handler=worker)
    _wheel_args(execute)
    _boot_arg(execute)
    execute.add_argument("--host", required=True)
    execute.add_argument("--port", type=int, default=8443)
    execute.add_argument("--server-ca", type=Path, required=True)
    execute.add_argument("--client-cert", type=Path, required=True)
    execute.add_argument("--client-key", type=Path, required=True)
    execute.add_argument("--cache", type=Path, required=True)
    execute.add_argument("--cache-mode", choices=("cold", "warm", "reuse"), default="reuse")
    execute.add_argument("--scratch", type=Path, required=True)
    execute.add_argument("--output", type=Path, required=True)
    execute.add_argument("--workers", type=int, required=True)
    execute.add_argument("--target", type=int, required=True)
    execute.add_argument("--profile", choices=PROFILES, action="append")
    execute.add_argument("--max-wait", type=int, default=300)
    execute.add_argument("--duplicate-complete", action="store_true")
    execute.add_argument("--barrier", choices=STOPS)
    execute.add_argument("--barrier-file", type=Path)

    verify = command.add_parser("audit")
    verify.set_defaults(handler=audit)
    verify.add_argument("--root", type=Path, required=True)
    verify.add_argument("--grant-key", type=Path, required=True)
    verify.add_argument("--output", type=Path)
    verify.add_argument("--require-complete", action="store_true")

    status = command.add_parser("inspect")
    status.set_defaults(handler=inspect)
    status.add_argument("--root", type=Path, required=True)
    choice = status.add_mutually_exclusive_group()
    choice.add_argument("--recover", action="store_true")
    choice.add_argument("--cancel", action="store_true")

    args = parser.parse_args()
    if args.command in ("prepare", "worker"):
        _in_range(parser, "workers", args.workers, 1, 32)
    if args.command == "prepare":
        _in_range(parser, "jobs", args.jobs, 2, MAX_JOBS)
    if args.command == "worker":
        _in_range(parser, "target", args.target, 1, MAX_JOBS)
        _in_range(parser, "maximum wait", args.max_wait, 1, 3600)
        if bool(args.barrier) != bool(args.barrier_file):
            parser.error("a fault barrier requires both --barrier and --barrier-file")
    args.handler(args)


if __name__ == "__main__":
    main()
