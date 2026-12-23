"""Loopback TLS coordinator, artifact service and worker for the logical report fixture."""

import argparse
import hmac
import math
import platform
import re
import ssl
from contextlib import suppress
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from socket import IPPROTO_TCP, TCP_NODELAY, socket
from tempfile import TemporaryDirectory
from threading import BoundedSemaphore, Event, Thread
from time import monotonic, perf_counter
from typing import Literal, cast

from . import __version__
from .artifacts import ArtifactRef, read_bounded_file, write_immutable_bytes
from .backends.logical import LogicalBackend
from .checkpoints import CheckpointManifest, CheckpointStore, EnvironmentSnapshot, RestoreEvidence
from .comparison import BranchPhase, ComparisonPlan, Outcome, run_branch, verify_plan
from .core.canonical import decode, digest, encode, identity
from .core.errors import (
    ArtifactIntegrityError,
    ArtifactWriteError,
    ConfigError,
    JobCancelled,
    LeaseLost,
)
from .core.models import Budget, Decision, FrozenTerminalState, Transcript, VersionedRecord
from .fixture import ReportEvaluator, ScriptedPolicy
from .jobs import Lease
from .orchestration import Campaign, _arm, _load, _promote  # pyright: ignore[reportPrivateUsage]
from .remote_protocol import (
    LOOPBACK,
    MAX_MESSAGE,
    MAX_OBJECT,
    PORT_MAX,
    SECRET_RE,
    Ack,
    ClaimReply,
    Completion,
    Inputs,
    LeaseGrant,
    ServerSecrets,
    Settlement,
    SignedGrant,
    Update,
    WorkerProfile,
    WorkerRPC,
    WorkerScopeError,
    WorkerSettings,
    WorkerTransportError,
    request_body_limit,
)
from .run import verify_fixture_outcome

Service = Literal["coordinator", "artifacts"]
RequestSocket = socket | tuple[bytes, socket]
_RESULT_TYPES: dict[str, type[VersionedRecord]] = {
    record.__name__: record for record in (Outcome, RestoreEvidence, FrozenTerminalState)
}
_REJECTION_DRAIN_SECONDS = 1.0


class DispatchReceipt(VersionedRecord):
    grant: LeaseGrant
    profile: WorkerProfile
    locality_hit: bool


def _stage_path(root: Path, lease: Lease, schema_name: str) -> Path:
    return root / "remote-stage" / lease.attempt_id / f"{schema_name}.json"


class StagedResults(CheckpointStore):
    """Read the fixed upload slots for one fenced attempt."""

    def __init__(self, campaign: Campaign, lease: Lease) -> None:
        super().__init__(campaign.store.root)
        self._lease = lease

    def get[T: VersionedRecord](self, schema: type[T], ref: ArtifactRef) -> T:
        if _RESULT_TYPES.get(ref.schema_name) is not schema or ref.size > MAX_OBJECT:
            raise ArtifactIntegrityError("invalid remote result descriptor")
        data = read_bounded_file(
            _stage_path(self.root, self._lease, ref.schema_name), limit=ref.size
        )
        if len(data) != ref.size or digest(data) != ref.digest:
            raise ArtifactIntegrityError("staged result failed its size or SHA-256 check")
        return decode(schema, data)


class FixtureService:
    def __init__(self, service: Service, root: Path, secrets: ServerSecrets) -> None:
        self.service = service
        self.campaign = _load(root)
        manifest = self.campaign.snapshot
        if manifest.backend != LogicalBackend().capabilities:
            raise ConfigError("the network fixture supports the registered logical backend")
        self.campaign_id = identity(self.campaign.prepared)
        self.inputs = Inputs(
            plan=self.campaign.prepared.plan,
            manifest=self.campaign.store.put(manifest),
            environment=manifest.environment,
            transcript=manifest.transcript,
            budget=manifest.budget,
            decision=manifest.decision,
        )
        self.refs = {ref.digest: ref for ref in self.inputs.refs()}
        if any(ref.size > MAX_OBJECT for ref in self.refs.values()):
            raise ConfigError("fixture has a checkpoint object above the transfer limit")
        self._key = bytes.fromhex(secrets.signing_key)
        self._tokens = {entry.worker: entry.token for entry in secrets.principals}

    def authenticate(self, value: str) -> str:
        worker, separator, token = value.removeprefix("Bearer ").partition(":")
        if (
            not value.startswith("Bearer ")
            or not separator
            or SECRET_RE.fullmatch(token) is None
            or worker not in self._tokens
            or not hmac.compare_digest(self._tokens[worker], token)
        ):
            raise WorkerScopeError("invalid fixture credentials")
        return worker

    def _signature(self, grant: LeaseGrant) -> str:
        return hmac.digest(self._key, b"continuum-m11-lease-v1\0" + encode(grant), "sha256").hex()

    def authorize(self, worker: str, signed: SignedGrant) -> Lease:
        grant = signed.grant
        if (
            grant.worker != worker
            or grant.campaign != self.campaign_id
            or not hmac.compare_digest(self._signature(grant), signed.signature)
        ):
            raise WorkerScopeError("scoped grant is invalid")
        return grant.lease()

    def claim(self, worker: str, profile: WorkerProfile) -> ClaimReply:
        if profile.runtime_version != __version__:
            raise WorkerScopeError("worker software version differs from the registered runtime")
        lease = self.campaign.registry.claim()
        if lease is None:
            delay = self.campaign.registry.pending_delay()
            return ClaimReply(
                delay_ms=None if delay is None else min(600_000, math.ceil(delay * 1000))
            )
        grant = LeaseGrant(
            worker=worker,
            campaign=self.campaign_id,
            job=lease.job,
            attempt_id=lease.attempt_id,
            generation=lease.generation,
        )
        locality_hit = profile.cached_manifest == self.inputs.manifest.digest
        self.campaign.store.write_named(
            "remote-dispatch",
            f"{lease.attempt_id}.json",
            data=encode(DispatchReceipt(grant=grant, profile=profile, locality_hit=locality_hit)),
        )
        return ClaimReply(
            grant=SignedGrant(grant=grant, signature=self._signature(grant)),
            inputs=self.inputs,
            lease_ms=self.campaign.prepared.queue_policy.lease_ms,
            locality_hit=locality_hit,
        )

    def commit(self, lease: Lease, ref: ArtifactRef) -> Ack:
        registry = self.campaign.registry
        try:
            registry.check(lease)
            stage = StagedResults(self.campaign, lease)
            outcome = stage.get(Outcome, ref)
            arm = _arm(self.campaign, lease)
            plan = self.campaign.plan
            if (
                outcome.rollout_id != lease.job.rollout_id
                or outcome.attempt_id != lease.attempt_id
                or outcome.repeat != lease.job.repeat
                or outcome.arm != arm.name
                or outcome.experiment_id != plan.experiment_id
                or outcome.plan_id != identity(plan)
                or outcome.checkpoint_id != plan.checkpoint_id
                or outcome.evaluator != plan.evaluator
                or outcome.policy != plan.policy
            ):
                raise ArtifactIntegrityError("worker outcome differs from the issued rollout")
            verify_fixture_outcome(
                stage,
                self.campaign.snapshot,
                arm,
                outcome,
                self.campaign.prefix,
                self.campaign.budget,
                ReportEvaluator(),
            )
            registry.commit(
                lease,
                charged=outcome.charged_actions,
                invalid=outcome.invalid_reason is not None,
                promote=lambda: _promote(self.campaign, stage, lease, outcome),
            )
        except LeaseLost:
            # Respond to an exact retry after commit even if the first response was lost.
            if any(
                entry.job == lease.job
                and entry.attempt_id == lease.attempt_id
                and entry.result == ref
                for entry in registry.committed()
            ):
                self.campaign.store.get(Outcome, ref)
                return Ack(duplicate=True)
            raise
        return Ack()

    def read_object(self, lease: Lease, content_digest: str) -> bytes:
        self.campaign.registry.check(lease)
        ref = self.refs.get(content_digest)
        if ref is None:
            raise WorkerScopeError("object is outside the assigned fixture inputs")
        leaf = content_digest.removeprefix("sha256:")
        data = self.campaign.store.read_named("artifacts", "sha256", leaf[:2], leaf, limit=ref.size)
        if len(data) != ref.size or digest(data) != ref.digest:
            raise ArtifactIntegrityError("fixture input failed its size or SHA-256 check")
        return data

    def write_result(self, lease: Lease, name: str, content_digest: str, data: bytes) -> None:
        self.campaign.registry.check(lease)
        schema = _RESULT_TYPES.get(name)
        if schema is None:
            raise WorkerScopeError("unknown result slot")
        if digest(data) != content_digest:
            raise ArtifactIntegrityError("result digest differs from its content")
        record = decode(schema, data)
        if isinstance(record, FrozenTerminalState) and record.environment.kind != "logical":
            raise ArtifactIntegrityError("result cannot include an unregistered backend")
        write_immutable_bytes(_stage_path(self.campaign.store.root, lease, name), data)
        self.campaign.registry.check(lease)


class FixtureHTTPServer(ThreadingHTTPServer):
    request_queue_size = 96

    def __init__(self, service: FixtureService, context: ssl.SSLContext, port: int) -> None:
        self.fixture = service
        self._context = context
        self._sockets = BoundedSemaphore(96)
        super().__init__((LOOPBACK, port), FixtureRequest)

    def process_request(self, request: RequestSocket, client_address: tuple[str, int]) -> None:
        if not self._sockets.acquire(blocking=False):
            self.shutdown_request(cast(socket, request))
            return
        try:
            super().process_request(request, client_address)
        except BaseException:
            self._sockets.release()
            raise

    def process_request_thread(
        self, request: RequestSocket, client_address: tuple[str, int]
    ) -> None:
        client = cast(socket, request)
        try:
            client.settimeout(20)
            client.setsockopt(IPPROTO_TCP, TCP_NODELAY, 1)
            with self._context.wrap_socket(client, server_side=True) as encrypted:
                self.finish_request(encrypted, client_address)
        except (ssl.SSLError, OSError):
            pass
        finally:
            client.close()
            self._sockets.release()


class FixtureRequest(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, format: str, *args: object) -> None:
        # The canonical ledger is the durable record. No credentials or URLs are logged.
        pass

    def handle_expect_100(self) -> bool:
        self._reply(400)
        return False

    def _header(self, name: str) -> str:
        values = self.headers.get_all(name, [])
        if len(values) != 1:
            raise ArtifactIntegrityError("fixture request requires one value per header")
        return values[0]

    def _body_length(self) -> int:
        length = self._header("Content-Length")
        if (
            self.headers.get_all("Transfer-Encoding")
            or re.fullmatch(r"[0-9]{1,7}", length) is None
            or int(length) > request_body_limit(self.command)
        ):
            raise ArtifactIntegrityError("invalid fixture request length")
        return int(length)

    def _body(self) -> bytes:
        length = self._body_length()
        self._body_started = True
        data = self.rfile.read(length)
        if len(data) != length:
            raise ArtifactIntegrityError("incomplete fixture request")
        return data

    def _reply(self, status: int, data: bytes = b"") -> None:
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Cache-Control", "no-store")
        if status != 200:
            self.close_connection = True
            self.send_header("Connection", "close")
        self.end_headers()
        if data:
            self.wfile.write(data)

    def _reject(self, status: int) -> None:
        self._reply(status)
        if self._body_started:
            return
        # Drain only a valid, bounded frame so connection close can deliver the reply.
        with suppress(ArtifactIntegrityError, OSError):
            remaining = self._body_length()
            deadline = monotonic() + _REJECTION_DRAIN_SECONDS
            while remaining:
                left = deadline - monotonic()
                if left <= 0:
                    return
                self.connection.settimeout(left)
                chunk = self.rfile.read1(remaining)
                if not chunk:
                    return
                remaining -= len(chunk)

    def _control(self, fixture: FixtureService, worker: str) -> bytes:
        data = self._body()
        registry = fixture.campaign.registry
        match self.path:
            case "/v1/claim":
                return encode(fixture.claim(worker, decode(WorkerProfile, data)))
            case "/v1/commit":
                result = decode(Completion, data)
                return encode(
                    fixture.commit(fixture.authorize(worker, result.grant), result.result)
                )
            case "/v1/fail" | "/v1/cancelled":
                receipt = decode(Settlement, data)
                lease = fixture.authorize(worker, receipt.grant)
                if self.path == "/v1/fail":
                    registry.fail(lease, charged=receipt.charged)
                elif receipt.charged is not None:
                    registry.settle_cancelled(lease, charged=receipt.charged)
                else:
                    raise ArtifactIntegrityError("cancellation requires observed usage")
            case "/v1/check" | "/v1/heartbeat" | "/v1/advance":
                update = decode(Update, data)
                lease = fixture.authorize(worker, update.grant)
                if self.path == "/v1/advance" and update.phase is not None:
                    registry.advance(lease, update.phase)
                elif self.path == "/v1/heartbeat" and update.phase is None:
                    registry.heartbeat(lease)
                elif self.path == "/v1/check" and update.phase is None:
                    registry.check(lease)
                else:
                    raise ArtifactIntegrityError("unexpected worker phase")
            case _:
                raise WorkerScopeError("unknown coordinator operation")
        return encode(Ack())

    def _artifacts(self, fixture: FixtureService, worker: str) -> bytes:
        header = self._header("X-Continuum-Lease").encode("utf-8")
        if len(header) > MAX_MESSAGE:
            raise ArtifactIntegrityError("oversized fixture grant")
        lease = fixture.authorize(worker, decode(SignedGrant, header))
        if self.command == "GET" and self.path.startswith("/v1/object/"):
            self._body()
            return fixture.read_object(lease, "sha256:" + self.path.removeprefix("/v1/object/"))
        if self.command == "PUT" and self.path.startswith("/v1/result/"):
            fixture.write_result(
                lease,
                self.path.removeprefix("/v1/result/"),
                self._header("X-Continuum-Digest"),
                self._body(),
            )
            return encode(Ack())
        raise WorkerScopeError("operation is outside the artifact endpoint")

    def _route(self) -> None:
        self._body_started = False
        fixture = cast(FixtureHTTPServer, self.server).fixture
        try:
            worker = fixture.authenticate(self._header("Authorization"))
        except (WorkerScopeError, ArtifactIntegrityError):
            self._reject(401)
            return
        try:
            if fixture.service == "coordinator" and self.command == "POST":
                data = self._control(fixture, worker)
            elif fixture.service == "artifacts":
                data = self._artifacts(fixture, worker)
            else:
                raise WorkerScopeError("operation is outside the endpoint")
        except WorkerScopeError:
            self._reject(403)
        except LeaseLost:
            self._reject(409)
        except JobCancelled:
            self._reject(410)
        except (ArtifactIntegrityError, ConfigError):
            self._reject(400)
        except ArtifactWriteError:
            self._reject(503)
        else:
            self._reply(200, data)

    do_POST = do_GET = do_PUT = _route


class _StartupCredentialError(ConfigError):
    """A credential load failure safe to print during startup."""


def _load_credential_record[T: VersionedRecord](schema: type[T], path: Path, message: str) -> T:
    try:
        return decode(schema, read_bounded_file(path, limit=MAX_MESSAGE))
    except ArtifactIntegrityError:
        # Validation details may expose credential values and unexpected field names.
        pass
    raise _StartupCredentialError(message)


def serve(
    service: Service, root: Path, cert: Path, key: Path, credentials: Path, ready: Path, port: int
) -> None:
    """Bind a fixture service to IPv4 loopback and publish the assigned port."""
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.minimum_version = ssl.TLSVersion.TLSv1_2
    context.load_cert_chain(cert, key)
    secrets = _load_credential_record(
        ServerSecrets, credentials, "could not load fixture server credentials"
    )
    with FixtureHTTPServer(FixtureService(service, root, secrets), context, port) as server:
        write_immutable_bytes(ready.absolute(), str(server.server_port).encode("ascii"))
        server.serve_forever()


def profile(cached_manifest: str | None = None) -> WorkerProfile:
    return WorkerProfile(
        platform=platform.system(), architecture=platform.machine(), cached_manifest=cached_manifest
    )


class CheckpointCache:
    """One verified immutable logical bundle, with bounded per-process materialization."""

    def __init__(self, scratch: Path, artifacts: WorkerRPC) -> None:
        self.store = CheckpointStore(scratch)
        self.inputs: Inputs | None = None
        self.download_bytes = 0
        self._artifacts = artifacts

    def _fetch[T: VersionedRecord](
        self, schema: type[T], ref: ArtifactRef, grant: SignedGrant
    ) -> T:
        if ref.schema_name != schema.__name__ or ref.size > MAX_OBJECT:
            raise ArtifactIntegrityError("invalid fixture artifact descriptor")
        data = self._artifacts.request(
            f"/v1/object/{ref.digest.removeprefix('sha256:')}",
            lease=grant,
            method="GET",
            limit=ref.size,
        )
        self.download_bytes += len(data)
        if len(data) != ref.size or digest(data) != ref.digest:
            raise ArtifactIntegrityError("received artifact failed its size or SHA-256 check")
        record = decode(schema, data)
        if self.store.put(record) != ref:
            raise ArtifactIntegrityError("local fixture artifact changed its descriptor")
        return record

    def materialize(self, inputs: Inputs, grant: SignedGrant) -> tuple[ComparisonPlan, Budget]:
        if self.inputs is None:
            plan = self._fetch(ComparisonPlan, inputs.plan, grant)
            manifest = self._fetch(CheckpointManifest, inputs.manifest, grant)
            if (
                manifest.backend != LogicalBackend().capabilities
                or plan.checkpoint_id != inputs.manifest.digest
                or (manifest.environment, manifest.transcript, manifest.budget, manifest.decision)
                != (inputs.environment, inputs.transcript, inputs.budget, inputs.decision)
            ):
                raise ArtifactIntegrityError("remote checkpoint descriptors disagree")
            self._fetch(EnvironmentSnapshot, inputs.environment, grant)
            self._fetch(Transcript, inputs.transcript, grant)
            self._fetch(Budget, inputs.budget, grant)
            self._fetch(Decision, inputs.decision, grant)
            verify_plan(self.store, manifest, plan)
            if self.store.publish_checkpoint(manifest) != inputs.manifest.digest:
                raise ArtifactIntegrityError("remote checkpoint identity changed locally")
            self.inputs = inputs
        elif self.inputs != inputs:
            raise ArtifactIntegrityError("a worker process accepts one immutable fixture bundle")
        return self.store.get(ComparisonPlan, inputs.plan), self.store.get(Budget, inputs.budget)


class WorkerSummary(VersionedRecord):
    worker: str
    completed: int
    interrupted: int
    locality_hits: int
    downloaded_bytes: int
    uploaded_bytes: int
    job_seconds: tuple[float, ...]


def _attempt(
    assignment: ClaimReply,
    control: WorkerRPC,
    artifacts: WorkerRPC,
    pulse: WorkerRPC,
    cache: CheckpointCache,
    scratch: Path,
) -> int:
    grant, inputs, lease_ms = assignment.grant, assignment.inputs, assignment.lease_ms
    if grant is None or inputs is None or lease_ms is None:
        raise ArtifactIntegrityError("worker did not receive a complete lease")
    update = Update(grant=grant)
    stop = Event()
    heartbeat_errors: list[LeaseLost | JobCancelled | WorkerTransportError] = []
    charged = 0

    def heartbeat() -> None:
        while not stop.wait(lease_ms / 3000):
            try:
                pulse.call("heartbeat", update, Ack)
            except (LeaseLost, JobCancelled, WorkerTransportError) as error:
                heartbeat_errors.append(error)
                return

    def boundary(phase: BranchPhase | None, used: int) -> None:
        nonlocal charged
        charged = used
        if heartbeat_errors:
            raise heartbeat_errors[0]
        if phase is None:
            control.call("check", update, Ack)
        else:
            control.call("advance", Update(grant=grant, phase=phase), Ack)

    thread = Thread(target=heartbeat, name="continuum-remote-heartbeat", daemon=True)
    thread.start()
    try:
        plan, budget = cache.materialize(inputs, grant)
        job = grant.grant.job
        index, repeat = divmod(job.ordinal, plan.repeats)
        if index >= len(plan.arms) or plan.arms[index].name != job.arm or repeat != job.repeat:
            raise ArtifactIntegrityError("admitted job differs from the verified plan")
        with TemporaryDirectory(prefix="attempt-", dir=scratch) as temporary:
            results = CheckpointStore(Path(temporary))
            outcome = run_branch(
                cache.store,
                plan,
                plan.arms[index],
                repeat,
                budget,
                LogicalBackend(),
                ScriptedPolicy(),
                ReportEvaluator(),
                attempt_id=grant.grant.attempt_id,
                results=results,
                checkpoint=boundary,
            )
            charged = outcome.charged_actions
            if outcome.rollout_id != job.rollout_id:
                raise ArtifactIntegrityError("worker rollout identity differs from its lease")
            result = results.put(outcome)
            uploads: tuple[tuple[ArtifactRef, type[VersionedRecord]], ...] = ((result, Outcome),)
            if outcome.restore_evidence is not None:
                uploads += ((outcome.restore_evidence, RestoreEvidence),)
            if outcome.terminal is not None:
                uploads += ((outcome.terminal, FrozenTerminalState),)
            sent = 0
            for ref, schema in uploads:
                body = encode(results.get(schema, ref))
                if len(body) > MAX_OBJECT:
                    raise ArtifactIntegrityError("worker result exceeds the transfer limit")
                decode(
                    Ack,
                    artifacts.request(
                        f"/v1/result/{ref.schema_name}",
                        method="PUT",
                        body=body,
                        lease=grant,
                        object_ref=ref,
                    ),
                )
                sent += len(body)
            completion = Completion(grant=grant, result=result)
            try:
                control.call("commit", completion, Ack)
            except WorkerTransportError:
                control.call("commit", completion, Ack)
        return sent
    except JobCancelled:
        try:
            control.call("cancelled", Settlement(grant=grant, charged=charged), Ack)
        except LeaseLost:
            pass
        raise
    except (ArtifactIntegrityError, ArtifactWriteError, OSError):
        # An unacknowledged operation cannot be assumed to have consumed no actions.
        try:
            control.call("fail", Settlement(grant=grant), Ack)
        except LeaseLost:
            pass
        raise
    finally:
        stop.set()
        thread.join()


def work(settings: WorkerSettings, cert: Path, scratch: Path) -> WorkerSummary:
    """Run one fixture worker with a separate identity, local scratch, and a single slot."""
    control = WorkerRPC(settings.coordinator_port, settings.principal, cert)
    pulse = WorkerRPC(settings.coordinator_port, settings.principal, cert)
    artifacts = WorkerRPC(settings.artifact_port, settings.principal, cert)
    cache = CheckpointCache(scratch / "cache", artifacts)
    job_seconds: list[float] = []
    uploaded = locality_hits = interrupted = 0
    try:
        while True:
            started = perf_counter()
            manifest = cache.inputs.manifest.digest if cache.inputs is not None else None
            assignment = control.call("claim", profile(manifest), ClaimReply)
            if assignment.grant is None:
                if assignment.delay_ms is None:
                    break
                Event().wait(min(0.2, max(0.02, assignment.delay_ms / 1000)))
                continue
            try:
                uploaded += _attempt(assignment, control, artifacts, pulse, cache, scratch)
            except (LeaseLost, JobCancelled, ArtifactIntegrityError, ArtifactWriteError, OSError):
                interrupted += 1
                continue
            finally:
                # A waiting worker can outlive the artifact server's idle socket timeout.
                artifacts.close()
                pulse.close()
            locality_hits += assignment.locality_hit
            job_seconds.append(perf_counter() - started)
    finally:
        control.close()
        pulse.close()
        artifacts.close()
    return WorkerSummary(
        worker=settings.principal.worker,
        completed=len(job_seconds),
        interrupted=interrupted,
        locality_hits=locality_hits,
        downloaded_bytes=cache.download_bytes,
        uploaded_bytes=uploaded,
        job_seconds=tuple(job_seconds),
    )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    roles = parser.add_subparsers(dest="role", required=True)
    for role in ("coordinator", "artifacts"):
        server = roles.add_parser(role)
        for option in ("run", "cert", "key", "credentials", "ready"):
            server.add_argument(f"--{option}", type=Path, required=True)
        server.add_argument("--port", type=int, default=0)
    worker = roles.add_parser("worker")
    worker.add_argument("--settings", type=Path, required=True)
    worker.add_argument("--cert", type=Path, required=True)
    worker.add_argument("--scratch-parent", type=Path, required=True)
    args = parser.parse_args()
    try:
        if args.role == "worker":
            settings = _load_credential_record(
                WorkerSettings, args.settings, "could not load fixture worker settings"
            )
            with TemporaryDirectory(
                prefix="continuum-worker-", dir=args.scratch_parent
            ) as temporary:
                print(encode(work(settings, args.cert, Path(temporary))).decode("utf-8"))
        else:
            if not 0 <= args.port <= PORT_MAX:
                parser.error("fixture port must be between 0 and 65535")
            serve(args.role, args.run, args.cert, args.key, args.credentials, args.ready, args.port)
    except _StartupCredentialError as error:
        raise SystemExit(str(error)) from None


if __name__ == "__main__":
    main()
