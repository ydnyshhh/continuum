"""Canonical messages and loopback TLS transport for the distributed fixture."""

import re
import ssl
from http.client import HTTPException, HTTPSConnection
from pathlib import Path
from typing import Annotated, Literal

from pydantic import Field, StringConstraints, model_validator

from . import __version__
from .artifacts import ArtifactRef
from .core.canonical import decode, encode
from .core.errors import ArtifactIntegrityError, ArtifactWriteError, JobCancelled, LeaseLost
from .core.models import AttemptId, Digest, Name, VersionedRecord
from .jobs import JobSpec, Lease, Phase

LOOPBACK = "127.0.0.1"
MAX_MESSAGE = 16 * 1024
MAX_OBJECT = 64 * 1024
PORT_MAX = 65_535
SECRET_RE = re.compile(r"[0-9a-f]{64}\Z")
Secret = Annotated[str, StringConstraints(pattern=r"^[0-9a-f]{64}$")]
Port = Annotated[int, Field(ge=1, le=PORT_MAX)]
Platform = Annotated[str, StringConstraints(pattern=r"^[A-Za-z0-9_-]{1,64}$")]


class Principal(VersionedRecord):
    worker: Name
    token: Secret = Field(repr=False)


class ServerSecrets(VersionedRecord):
    signing_key: Secret = Field(repr=False)
    principals: Annotated[tuple[Principal, ...], Field(min_length=1, max_length=32)]

    @model_validator(mode="after")
    def unique_credentials(self) -> "ServerSecrets":
        if (
            len({entry.worker for entry in self.principals}) != len(self.principals)
            or len({entry.token for entry in self.principals}) != len(self.principals)
            or any(entry.token == self.signing_key for entry in self.principals)
        ):
            raise ValueError("credential identities and tokens must be unique")
        return self


class WorkerSettings(VersionedRecord):
    coordinator_port: Port
    artifact_port: Port
    principal: Principal


class Inputs(VersionedRecord):
    plan: ArtifactRef
    manifest: ArtifactRef
    environment: ArtifactRef
    transcript: ArtifactRef
    budget: ArtifactRef
    decision: ArtifactRef

    def refs(self) -> tuple[ArtifactRef, ...]:
        return (
            self.plan,
            self.manifest,
            self.environment,
            self.transcript,
            self.budget,
            self.decision,
        )


class WorkerProfile(VersionedRecord):
    backend: Literal["logical"] = "logical"
    adapter: Literal["report-repair-v1"] = "report-repair-v1"
    platform: Platform
    architecture: Platform
    runtime_version: Annotated[str, StringConstraints(min_length=1, max_length=32)] = __version__
    available_slots: Literal[1] = 1
    max_object_bytes: Literal[65536] = MAX_OBJECT
    cached_manifest: Digest | None = None


class LeaseGrant(VersionedRecord):
    worker: Name
    campaign: Digest
    job: JobSpec
    attempt_id: AttemptId
    generation: Annotated[int, Field(ge=1, le=8)]

    def lease(self) -> Lease:
        return Lease(self.job, self.attempt_id, self.generation)


class SignedGrant(VersionedRecord):
    grant: LeaseGrant
    signature: Secret = Field(repr=False)


class ClaimReply(VersionedRecord):
    grant: SignedGrant | None = None
    inputs: Inputs | None = None
    lease_ms: Annotated[int, Field(ge=200, le=600_000)] | None = None
    delay_ms: Annotated[int, Field(ge=0, le=600_000)] | None = None
    locality_hit: bool = False

    @model_validator(mode="after")
    def consistent_assignment(self) -> "ClaimReply":
        if self.grant is None:
            if self.inputs is not None or self.lease_ms is not None or self.locality_hit:
                raise ValueError("unassigned claim carried assignment data")
        elif self.inputs is None or self.lease_ms is None or self.delay_ms is not None:
            raise ValueError("assignment must carry inputs and a lease duration only")
        return self


class Update(VersionedRecord):
    grant: SignedGrant
    phase: Phase | None = None


class Settlement(VersionedRecord):
    grant: SignedGrant
    charged: Annotated[int, Field(ge=0, le=64)] | None = None


class Completion(VersionedRecord):
    grant: SignedGrant
    result: ArtifactRef


class Ack(VersionedRecord):
    duplicate: bool = False


class WorkerScopeError(ArtifactIntegrityError):
    """Credentials or signed lease lack authority for this operation."""


class WorkerTransportError(ArtifactWriteError):
    """The peer did not acknowledge a request, so its effect is uncertain."""


def request_body_limit(method: str) -> int:
    """Return the fixture wire bound for one supported request method."""
    match method:
        case "GET":
            return 0
        case "POST":
            return MAX_MESSAGE
        case "PUT":
            return MAX_OBJECT
        case _:
            raise ArtifactIntegrityError("unsupported fixture request method")


class WorkerRPC:
    """One bounded direct connection to a fixture endpoint; owned by one thread."""

    def __init__(self, port: int, principal: Principal, cert: Path) -> None:
        context = ssl.create_default_context(cafile=str(cert))
        context.minimum_version = ssl.TLSVersion.TLSv1_2
        self._connection = HTTPSConnection(LOOPBACK, port, context=context, timeout=15)
        self._auth = f"Bearer {principal.worker}:{principal.token}"

    def close(self) -> None:
        self._connection.close()

    def request(
        self,
        path: str,
        *,
        body: bytes = b"",
        lease: SignedGrant | None = None,
        object_ref: ArtifactRef | None = None,
        method: Literal["GET", "POST", "PUT"] = "POST",
        limit: int = MAX_MESSAGE,
    ) -> bytes:
        if len(body) > request_body_limit(method):
            raise ArtifactIntegrityError("fixture request body exceeds the method limit")
        headers = {"Authorization": self._auth, "Content-Length": str(len(body))}
        if lease is not None:
            headers["X-Continuum-Lease"] = encode(lease).decode("ascii")
        if object_ref is not None:
            headers["X-Continuum-Digest"] = object_ref.digest
        try:
            self._connection.request(method, path, body=body, headers=headers)
            with self._connection.getresponse() as response:
                status = response.status
                length = response.getheader("Content-Length", "")
                if not re.fullmatch(r"[0-9]{1,7}", length) or int(length) > limit:
                    raise WorkerTransportError("invalid bounded fixture response length")
                received = response.read(int(length) + 1)
                if len(received) != int(length):
                    raise WorkerTransportError("incomplete fixture response")
        except (OSError, HTTPException, WorkerTransportError) as error:
            self.close()
            raise WorkerTransportError(
                "the fixture endpoint did not acknowledge the request"
            ) from error
        if status != 200:
            self.close()
        match status:
            case 200:
                return received
            case 401 | 403 | 404:
                raise WorkerScopeError("worker has no authority for this request")
            case 409:
                raise LeaseLost("the attempt is expired, superseded, or already settled")
            case 410:
                raise JobCancelled("the campaign was cancelled")
            case 503:
                raise WorkerTransportError(
                    "the fixture endpoint could not safely finish the request"
                )
            case _:
                raise ArtifactIntegrityError("the fixture endpoint rejected an invalid request")

    def call[T: VersionedRecord](self, name: str, request: VersionedRecord, reply: type[T]) -> T:
        return decode(reply, self.request(f"/v1/{name}", body=encode(request)))
