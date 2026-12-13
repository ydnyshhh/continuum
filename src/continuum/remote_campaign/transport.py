"""Private, mutually authenticated transport for a trusted campaign coordinator."""

import hashlib
import re
import socket
import ssl
from collections.abc import Callable, Iterator, Mapping
from contextlib import AbstractContextManager, contextmanager, suppress
from dataclasses import dataclass
from http.client import HTTPException, HTTPResponse, HTTPSConnection
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from threading import BoundedSemaphore, Timer, local
from time import monotonic
from typing import BinaryIO, Protocol, cast

from ..core.errors import (
    ArtifactIntegrityError,
    ArtifactWriteError,
    BudgetExceeded,
    CapabilityError,
    ConfigError,
    JobCancelled,
    LeaseLost,
)
from ..streaming_io import BUFFER_BYTES, BinarySource
from ..v2 import BlobRef

_CONTROL_PATH = re.compile(r"/continuum/v1/control/([a-z][a-z0-9_-]{0,47})", re.ASCII)
_ARTIFACT_PATH = re.compile(r"/continuum/v1/blob/([0-9a-f]{64})/([0-9]{1,9})", re.ASCII)
_FINGERPRINT = re.compile(r"[0-9a-f]{64}", re.ASCII)
_TOKEN = re.compile(r"[A-Za-z0-9_.:-]{1,256}", re.ASCII)
_LENGTH = re.compile(r"[0-9]{1,9}", re.ASCII)
_JSON = "application/json"
_BINARY = "application/octet-stream"
_GRANT_HEADER = "X-Continuum-Grant"


class RemoteTransportError(ArtifactWriteError):
    """The peer did not acknowledge the operation. Its durable effect is uncertain."""


class RemoteAuthorityError(ArtifactIntegrityError):
    """The authenticated peer lacks access to the requested operation."""


class _ReadStream(Protocol):
    def read1(self, size: int, /) -> bytes: ...


class _ReadBody:
    """Read at most the declared body, with streaming validation at its boundary."""

    def __init__(self, source: _ReadStream, size: int, ref: BlobRef | None = None) -> None:
        self._source = source
        self._remaining = size
        self._ref = ref
        self._digest = hashlib.sha256()

    def read(self, size: int, /) -> bytes:
        if size < 0:
            raise ValueError("remote bodies require an explicit read size")
        requested = min(self._remaining, size, BUFFER_BYTES)
        if not requested:
            return b""
        block = self._source.read1(requested)
        if not block:
            raise RemoteTransportError("the remote body ended before its declared size")
        if len(block) > requested:
            raise ArtifactIntegrityError("remote body exceeded the requested size")
        self._remaining -= len(block)
        if self._ref is not None:
            self._digest.update(block)
            if not self._remaining:
                self.finish()
        return block

    def finish(self) -> None:
        if self._remaining:
            raise RemoteTransportError("the remote body was not fully read")
        if self._ref is not None and "sha256:" + self._digest.hexdigest() != self._ref.digest:
            raise ArtifactIntegrityError("remote artifact bytes do not match their reference")


class _FileReader:
    def __init__(self, file: BinarySource) -> None:
        self.file = file

    def read1(self, size: int, /) -> bytes:
        return self.file.read(size)


class CoordinatorService(Protocol):
    def dispatch(self, principal: str, route: str, body: bytes) -> bytes: ...

    def open_download(
        self, principal: str, token: str, ref: BlobRef
    ) -> AbstractContextManager[BinarySource]: ...

    def receive_upload(
        self, principal: str, token: str, ref: BlobRef, source: BinarySource
    ) -> None: ...


@dataclass(frozen=True, slots=True)
class TransportLimits:
    control_bytes: int = 1 << 20
    artifact_bytes: int = 128 << 20
    connections: int = 32
    timeout_seconds: float = 30

    def __post_init__(self) -> None:
        if (
            not 1 <= self.control_bytes <= 8 << 20
            or not 1 <= self.artifact_bytes <= 128 << 20
            or not 1 <= self.connections <= 128
            or not 0 < self.timeout_seconds <= 300
        ):
            raise ValueError("transport limits are outside the supported profile")


DEFAULT_LIMITS = TransportLimits()


def server_tls(certificate: Path, key: Path, trusted_clients: Path) -> ssl.SSLContext:
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.minimum_version = ssl.TLSVersion.TLSv1_2
    context.load_cert_chain(certfile=certificate, keyfile=key)
    context.load_verify_locations(cafile=trusted_clients)
    context.verify_mode = ssl.CERT_REQUIRED
    return context


def client_tls(certificate: Path, key: Path, trusted_server: Path) -> ssl.SSLContext:
    context = ssl.create_default_context(cafile=str(trusted_server))
    context.minimum_version = ssl.TLSVersion.TLSv1_2
    context.load_cert_chain(certfile=certificate, keyfile=key)
    return context


def certificate_fingerprint(certificate: Path) -> str:
    """Get a pin for the leaf certificate. No private key is read."""
    data = ssl.PEM_cert_to_DER_cert(certificate.read_text(encoding="ascii"))
    return hashlib.sha256(data).hexdigest()


def _stop(connection: socket.socket) -> None:
    with suppress(OSError):
        connection.shutdown(socket.SHUT_RDWR)


@contextmanager
def _bounded_socket(connection: socket.socket, seconds: float) -> Iterator[None]:
    timer = Timer(seconds, _stop, args=(connection,))
    timer.daemon = True
    timer.start()
    try:
        yield
    finally:
        timer.cancel()


def _body_size(lengths: list[str], limit: int) -> int:
    if len(lengths) != 1 or _LENGTH.fullmatch(lengths[0]) is None:
        raise ArtifactIntegrityError("remote message requires one bounded content length")
    size = int(lengths[0])
    if size > limit:
        raise ArtifactIntegrityError("remote message exceeds its byte limit")
    return size


def _token(value: str) -> str:
    if _TOKEN.fullmatch(value) is None:
        raise RemoteAuthorityError("the remote attempt grant is invalid")
    return value


def _copy(source: _ReadBody, write: Callable[[bytes], int]) -> None:
    while block := source.read(BUFFER_BYTES):
        if write(block) != len(block):
            raise RemoteTransportError("could not fully write the remote message")
    source.finish()


class RemoteServer(ThreadingHTTPServer):
    """Bounded mutually authenticated connections with per-request deadlines."""

    daemon_threads = True

    def __init__(
        self,
        address: tuple[str, int],
        service: CoordinatorService,
        context: ssl.SSLContext,
        principals: Mapping[str, str],
        *,
        limits: TransportLimits = DEFAULT_LIMITS,
    ) -> None:
        if (
            context.verify_mode != ssl.CERT_REQUIRED
            or context.minimum_version < ssl.TLSVersion.TLSv1_2
        ):
            raise ValueError("remote server requires client certificate verification")
        if not principals or any(
            not name or _FINGERPRINT.fullmatch(pin) is None for pin, name in principals.items()
        ):
            raise ValueError("register TLS leaf certificate fingerprints and principal names")
        self.service = service
        self.tls_context = context
        self.principals = dict(principals)
        self.limits = limits
        self._slots = BoundedSemaphore(limits.connections)
        super().__init__(address, _Handler)

    def process_request(
        self, request: socket.socket | tuple[bytes, socket.socket], client_address: tuple[str, int]
    ) -> None:
        request = cast(socket.socket, request)  # ThreadingHTTPServer uses TCP sockets.
        if not self._slots.acquire(blocking=False):
            self.shutdown_request(request)
            return
        try:
            super().process_request(request, client_address)
        except BaseException:
            self._slots.release()
            raise

    def process_request_thread(
        self, request: socket.socket | tuple[bytes, socket.socket], client_address: tuple[str, int]
    ) -> None:
        request = cast(socket.socket, request)
        try:
            request.settimeout(self.limits.timeout_seconds)
            with self.tls_context.wrap_socket(
                request, server_side=True, do_handshake_on_connect=False
            ) as secured:
                with _bounded_socket(secured, self.limits.timeout_seconds):
                    secured.do_handshake()
                self.finish_request(secured, client_address)
        except (OSError, EOFError):
            # Peer departure or an incomplete handshake carries no authority.
            pass
        finally:
            self.shutdown_request(request)
            self._slots.release()


class _Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    disable_nagle_algorithm = True
    _responding = False

    def handle_one_request(self) -> None:
        self._responding = False
        server = cast(RemoteServer, self.server)
        with _bounded_socket(self.connection, server.limits.timeout_seconds):
            super().handle_one_request()

    def log_message(self, format: str, *args: object) -> None:
        # Leave peer addresses and request paths out of ordinary service logs.
        pass

    def handle_expect_100(self) -> bool:
        self.close_connection = True
        self._reply(417)
        return False

    def do_POST(self) -> None:
        self._route()

    def do_GET(self) -> None:
        self._route()

    def do_PUT(self) -> None:
        self._route()

    def _headers(self, status: int, size: int, media: str) -> None:
        self._responding = True
        self.send_response(status)
        self.send_header("Content-Length", str(size))
        self.send_header("Content-Type", media)
        if self.close_connection:
            self.send_header("Connection", "close")
        self.end_headers()

    def _reply(self, status: int, data: bytes = b"") -> None:
        if status != 200:
            self.close_connection = True
        if self._responding:
            _stop(self.connection)
            return
        self._headers(status, len(data), _JSON)
        self.wfile.write(data)

    def _route(self) -> None:
        server = cast(RemoteServer, self.server)
        peer = cast(ssl.SSLSocket, self.connection).getpeercert(binary_form=True)
        principal = server.principals.get(hashlib.sha256(peer).hexdigest()) if peer else None
        if principal is None:
            self._reply(403)
            return
        try:
            if self.headers.get_all("Transfer-Encoding"):
                raise ArtifactIntegrityError("remote requests do not use transfer encoding")
            self._dispatch(server, principal)
        except RemoteAuthorityError:
            self._reply(403)
        except LeaseLost:
            self._reply(409)
        except JobCancelled:
            self._reply(410)
        except BudgetExceeded:
            self._reply(429)
        except CapabilityError:
            self._reply(412)
        except (ArtifactIntegrityError, ConfigError, ValueError):
            self._reply(422)
        except ArtifactWriteError:
            self._reply(503)

    def _dispatch(self, server: RemoteServer, principal: str) -> None:
        lengths = self.headers.get_all("Content-Length") or []
        if self.command == "POST" and (control := _CONTROL_PATH.fullmatch(self.path)) is not None:
            if self.headers.get_all("Content-Type") != [_JSON]:
                raise ArtifactIntegrityError("invalid control media type")
            size = _body_size(lengths, server.limits.control_bytes)
            body = _ReadBody(self.rfile, size)
            parts: list[bytes] = []
            while part := body.read(server.limits.control_bytes):
                parts.append(part)
            answer = server.service.dispatch(principal, control[1], b"".join(parts))
            if len(answer) > server.limits.control_bytes:
                raise ArtifactIntegrityError("coordinator response exceeds the control limit")
            self._reply(200, answer)
            return
        route = _ARTIFACT_PATH.fullmatch(self.path)
        if route is None or self.command not in ("GET", "PUT"):
            self._reply(404)
            return
        grants = self.headers.get_all(_GRANT_HEADER) or []
        if len(grants) != 1:
            raise RemoteAuthorityError("exactly one attempt grant is required")
        grant = _token(grants[0])
        ref = BlobRef(digest="sha256:" + route[1], size=int(route[2]))
        if ref.size > server.limits.artifact_bytes:
            raise ArtifactIntegrityError("remote artifact exceeds the configured limit")
        if self.command == "GET":
            _body_size(lengths, 0)
            with server.service.open_download(principal, grant, ref) as source:
                self._headers(200, ref.size, _BINARY)
                # After headers are on the wire a failure can only terminate this response.
                try:
                    _copy(_ReadBody(_FileReader(source), ref.size, ref), self.wfile.write)
                except (ArtifactIntegrityError, ArtifactWriteError, OSError):
                    _stop(self.connection)
            return
        if (
            self.headers.get_all("Content-Type") != [_BINARY]
            or _body_size(lengths, ref.size) != ref.size
        ):
            raise ArtifactIntegrityError("upload size or media type does not match its reference")
        body = _ReadBody(self.rfile, ref.size, ref)
        # CoordinatorService reads from the supplied bounded byte stream.
        server.service.receive_upload(principal, grant, ref, body)
        body.finish()
        self._reply(200)


class RemoteClient:
    """Worker-side transport with one serial connection per dispatch thread."""

    def __init__(
        self,
        host: str,
        port: int,
        context: ssl.SSLContext,
        *,
        limits: TransportLimits = DEFAULT_LIMITS,
    ) -> None:
        if not context.check_hostname or context.verify_mode != ssl.CERT_REQUIRED:
            raise ValueError("remote client requires verification of the coordinator TLS endpoint")
        self.host, self.port, self.context, self.limits = host, port, context, limits
        self._thread = local()

    def close(self) -> None:
        connection = cast(HTTPSConnection | None, getattr(self._thread, "connection", None))
        if connection is not None:
            connection.close()
            self._thread.connection = None

    @property
    def connections_opened(self) -> int:
        """Count completed TLS handshakes on the current dispatch thread."""
        return cast(int, getattr(self._thread, "handshakes", 0))

    def _connection(self) -> HTTPSConnection:
        current = cast(HTTPSConnection | None, getattr(self._thread, "connection", None))
        last_request = cast(float, getattr(self._thread, "last_request", 0.0))
        if (
            current is not None
            and current.sock is not None
            and monotonic() - last_request < self.limits.timeout_seconds / 2
        ):
            return current
        self.close()
        connection = HTTPSConnection(
            self.host, self.port, timeout=self.limits.timeout_seconds, context=self.context
        )
        self._thread.connection = connection
        connection.connect()
        self._thread.handshakes = self.connections_opened + 1
        return connection

    @contextmanager
    def _exchange(
        self,
        method: str,
        path: str,
        *,
        data: bytes | _ReadBody = b"",
        size: int = 0,
        grant: str | None = None,
        media: str = _JSON,
    ) -> Iterator[HTTPResponse]:
        headers = {"Content-Length": str(size), "Content-Type": media}
        if grant is not None:
            headers[_GRANT_HEADER] = _token(grant)
        try:
            connection = self._connection()
            secured = connection.sock
            if secured is None:
                raise RemoteTransportError("coordinator TLS connection is missing")
            with _bounded_socket(secured, self.limits.timeout_seconds):
                request_body = cast(BinaryIO, data) if isinstance(data, _ReadBody) else data
                connection.request(method, path, request_body, headers)
                if isinstance(data, _ReadBody):
                    data.finish()
                with connection.getresponse() as response:
                    self._check_response(response)
                    yield response
        except (OSError, HTTPException) as error:
            self.close()
            raise RemoteTransportError(
                "coordinator did not acknowledge the remote operation"
            ) from error
        except BaseException:
            self.close()
            raise
        else:
            self._thread.last_request = monotonic()

    @staticmethod
    def _check_response(response: HTTPResponse) -> None:
        match response.status:
            case 200:
                if response.headers.get_all("Transfer-Encoding"):
                    raise ArtifactIntegrityError("remote responses do not use transfer encoding")
            case 401 | 403 | 404:
                raise RemoteAuthorityError("coordinator refused the request scope")
            case 409:
                raise LeaseLost("coordinator fenced the remote attempt")
            case 410:
                raise JobCancelled("coordinator cancelled the remote campaign")
            case 412:
                raise CapabilityError("coordinator refused the advertised capability")
            case 429:
                raise BudgetExceeded("coordinator refused the requested usage")
            case 503:
                raise RemoteTransportError("coordinator could not acknowledge the remote operation")
            case _:
                raise ArtifactIntegrityError("coordinator rejected the remote message")

    def request(self, route: str, body: bytes) -> bytes:
        path = f"/continuum/v1/control/{route}"
        if _CONTROL_PATH.fullmatch(path) is None or len(body) > self.limits.control_bytes:
            raise ConfigError("remote control request is outside the supported envelope")
        with self._exchange("POST", path, data=body, size=len(body)) as response:
            size = _body_size(
                response.headers.get_all("Content-Length") or [], self.limits.control_bytes
            )
            reader = _ReadBody(response, size)
            parts: list[bytes] = []
            while part := reader.read(size):
                parts.append(part)
            return b"".join(parts)

    def _path(self, ref: BlobRef) -> str:
        path = f"/continuum/v1/blob/{ref.digest.removeprefix('sha256:')}/{ref.size}"
        if ref.size > self.limits.artifact_bytes or _ARTIFACT_PATH.fullmatch(path) is None:
            raise ConfigError("remote artifact is outside the supported envelope")
        return path

    @contextmanager
    def download(self, token: str, ref: BlobRef) -> Iterator[BinarySource]:
        with self._exchange("GET", self._path(ref), grant=token) as response:
            lengths = response.headers.get_all("Content-Length") or []
            if _body_size(lengths, ref.size) != ref.size or response.headers.get_all(
                "Content-Type"
            ) != [_BINARY]:
                raise ArtifactIntegrityError(
                    "download metadata differs from the requested reference"
                )
            source = _ReadBody(response, ref.size, ref)
            yield source
            source.finish()

    def upload(self, token: str, ref: BlobRef, source: BinarySource) -> None:
        body = _ReadBody(_FileReader(source), ref.size, ref)
        with self._exchange(
            "PUT", self._path(ref), data=body, size=ref.size, grant=token, media=_BINARY
        ) as response:
            _body_size(response.headers.get_all("Content-Length") or [], 0)
