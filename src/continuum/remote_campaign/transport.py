"""Private, mutually authenticated transport for a trusted campaign coordinator."""

import hashlib
import json
import re
import socket
import ssl
from collections.abc import Callable, Iterator, Mapping
from contextlib import AbstractContextManager, contextmanager, suppress
from dataclasses import dataclass, field
from http.client import HTTPException, HTTPResponse, HTTPSConnection
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from ipaddress import ip_address
from pathlib import Path
from queue import SimpleQueue
from threading import BoundedSemaphore, Event, Lock, Thread, Timer, local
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
_PROBE_HEADER = "X-Continuum-Probe"
_PROBE_PATH = "/__continuum_prime_lan_probe__"
_PROBE_ID = re.compile(r"[0-9a-f]{32}", re.ASCII)
_TLS_MESSAGE_CALLBACK_ATTR = "_msg_callback"
_SSL_DIAGNOSTIC_REASONS = frozenset(
    (
        "CERTIFICATE_VERIFY_FAILED",
        "PEER_DID_NOT_RETURN_A_CERTIFICATE",
        "SSLV3_ALERT_BAD_CERTIFICATE",
        "SSLV3_ALERT_CERTIFICATE_UNKNOWN",
        "TLSV13_ALERT_CERTIFICATE_REQUIRED",
        "TLSV1_ALERT_UNKNOWN_CA",
        "UNEXPECTED_EOF_WHILE_READING",
        "WRONG_VERSION_NUMBER",
    )
)


class ListenerDiagnostics:
    """Optional bounded JSONL trace with file writes outside the listener threads."""

    def __init__(self, stream: BinaryIO, *, record_limit: int = 1024) -> None:
        if not 2 <= record_limit <= 1024:
            raise ValueError("listener diagnostics must retain between 2 and 1024 records")
        self.record_limit = record_limit
        self._stream = stream
        self._rows: SimpleQueue[bytes | None] = SimpleQueue()
        self._lock = Lock()
        self._sequence = 0
        self._connections = 0
        self._closed = False
        self._truncated = False
        self._writer = Thread(
            target=self._write, name="continuum-listener-diagnostics", daemon=True
        )
        self._writer.start()

    def _record(
        self, event: str, connection: int | None, fields: Mapping[str, str | int | bool | None]
    ) -> None:
        if self._closed or self._truncated:
            return
        self._sequence += 1
        row = {"sequence": self._sequence, "connection": connection, "event": event, **fields}
        encoded = (json.dumps(row, separators=(",", ":")) + "\n").encode("ascii")
        if self._sequence == self.record_limit or len(encoded) > 512:
            self._truncated = True
            row = {"sequence": self._sequence, "connection": None, "event": "truncated"}
            encoded = (json.dumps(row, separators=(",", ":")) + "\n").encode("ascii")
        self._rows.put_nowait(encoded)

    def accept(self, *, loopback: bool) -> int:
        with self._lock:
            self._connections += 1
            self._record("accept", self._connections, {"loopback": loopback})
            return self._connections

    def record(self, event: str, connection: int | None, **fields: str | int | bool | None) -> None:
        with self._lock:
            self._record(event, connection, fields)

    def _write(self) -> None:
        while (row := self._rows.get()) is not None:
            try:
                if self._stream.write(row) != len(row):
                    break
                self._stream.flush()
            except (OSError, ValueError):
                break
        with self._lock:
            self._closed = True

    def close(self) -> None:
        with self._lock:
            if not self._closed:
                self._closed = True
                self._rows.put_nowait(None)
        self._writer.join(timeout=1)


@dataclass(slots=True)
class _ConnectionDiagnostic:
    number: int
    hello_recorded: bool = False
    authentication_recorded: bool = False
    reason: str = "request_complete"
    deadline_shutdown: Event = field(default_factory=Event)


def _connection_failure(error: OSError | EOFError) -> dict[str, str | int]:
    if isinstance(error, ssl.SSLEOFError | EOFError) or (
        isinstance(error, ssl.SSLError) and error.reason == "UNEXPECTED_EOF_WHILE_READING"
    ):
        reason = "peer_eof"
    elif isinstance(error, ssl.SSLCertVerificationError):
        reason = "certificate_verification_failed"
    elif isinstance(error, ssl.SSLError):
        reason = "tls_error"
    elif isinstance(error, TimeoutError):
        reason = "timeout"
    elif isinstance(error, ConnectionResetError):
        reason = "connection_reset"
    elif isinstance(error, BrokenPipeError):
        reason = "broken_pipe"
    else:
        reason = "socket_error"
    result: dict[str, str | int] = {"reason": reason}
    if isinstance(error, ssl.SSLError) and error.reason in _SSL_DIAGNOSTIC_REASONS:
        result["ssl_reason"] = error.reason
    if isinstance(error, OSError) and type(error.errno) is int:
        result["errno"] = error.errno
    return result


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


def _stop(connection: socket.socket, expired: Event | None = None) -> None:
    if expired is not None:
        expired.set()
    with suppress(OSError):
        connection.shutdown(socket.SHUT_RDWR)


@contextmanager
def _bounded_socket(
    connection: socket.socket, seconds: float, *, expired: Event | None = None
) -> Iterator[None]:
    args = (connection,) if expired is None else (connection, expired)
    timer = Timer(seconds, _stop, args=args)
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
        listener_diagnostics: ListenerDiagnostics | None = None,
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
        self._diagnostics = listener_diagnostics
        self._listener_pending: dict[socket.socket, int] = {}
        self._listener_lock = Lock()
        self._listener_scope = local()
        self._listener_started = False
        self._observes_tls_messages = False
        super().__init__(address, _Handler)
        if self._diagnostics is not None:
            self._observes_tls_messages = self._enable_tls_observer()
            self._diagnostics.record(
                "listener_started",
                None,
                schema="continuum.listener-diagnostics.v1",
                record_limit=self._diagnostics.record_limit,
                client_hello_available=self._observes_tls_messages,
            )
            self._listener_started = True

    def _enable_tls_observer(self) -> bool:
        # The pinned CPython callback exposes TLS messages, but we only retain selected fields.
        try:
            if getattr(self.tls_context, _TLS_MESSAGE_CALLBACK_ATTR) is not None:
                return False
            setattr(self.tls_context, _TLS_MESSAGE_CALLBACK_ATTR, self._tls_message)
        except (AttributeError, NotImplementedError, TypeError):
            return False
        return True

    def server_close(self) -> None:
        super().server_close()
        if self._observes_tls_messages:
            with suppress(AttributeError, NotImplementedError, TypeError):
                if getattr(self.tls_context, _TLS_MESSAGE_CALLBACK_ATTR) == self._tls_message:
                    setattr(self.tls_context, _TLS_MESSAGE_CALLBACK_ATTR, None)
            self._observes_tls_messages = False
        if self._listener_started and self._diagnostics is not None:
            self._diagnostics.record("listener_stopped", None)
            self._listener_started = False

    def connection_diagnostic(self) -> _ConnectionDiagnostic | None:
        if self._diagnostics is None:
            return None
        return cast(_ConnectionDiagnostic | None, getattr(self._listener_scope, "connection", None))

    def observe_listener_event(self, event: str, **fields: str | int | bool | None) -> None:
        if (
            self._diagnostics is not None
            and (connection := self.connection_diagnostic()) is not None
        ):
            self._diagnostics.record(event, connection.number, **fields)

    def _tls_message(
        self,
        _connection: ssl.SSLSocket,
        direction: str,
        _version: int,
        content_type: int,
        message_type: int,
        data: bytes,
    ) -> None:
        trace = self.connection_diagnostic()
        if trace is None:
            return
        if direction == "read" and content_type == 22 and message_type == 1:
            if not trace.hello_recorded and len(data) >= 38:
                trace.hello_recorded = True
                self.observe_listener_event(
                    "client_hello", client_hello_sha256=hashlib.sha256(data).hexdigest()
                )
        elif direction == "write" and content_type == 22 and message_type == 2:
            self.observe_listener_event("server_hello")
        elif content_type == 21 and direction in ("read", "write") and len(data) == 2:
            self.observe_listener_event(
                "tls_alert", direction=direction, level=data[0], description=data[1]
            )

    def process_request(
        self, request: socket.socket | tuple[bytes, socket.socket], client_address: tuple[str, int]
    ) -> None:
        request = cast(socket.socket, request)  # ThreadingHTTPServer uses TCP sockets.
        diagnostics = self._diagnostics
        number = (
            diagnostics.accept(loopback=ip_address(client_address[0]).is_loopback)
            if diagnostics is not None
            else None
        )
        if not self._slots.acquire(blocking=False):
            if diagnostics is not None:
                diagnostics.record("close", number, phase="tcp", reason="connection_capacity")
            self.shutdown_request(request)
            return
        if number is not None:
            with self._listener_lock:
                self._listener_pending[request] = number
        try:
            super().process_request(request, client_address)
        except BaseException:
            if diagnostics is not None:
                with self._listener_lock:
                    self._listener_pending.pop(request, None)
                diagnostics.record("close", number, phase="tcp", reason="worker_start_failed")
            self._slots.release()
            raise

    def process_request_thread(
        self, request: socket.socket | tuple[bytes, socket.socket], client_address: tuple[str, int]
    ) -> None:
        request = cast(socket.socket, request)
        trace = None
        if self._diagnostics is not None:
            with self._listener_lock:
                number = self._listener_pending.pop(request, None)
            if number is not None:
                trace = _ConnectionDiagnostic(number)
                self._listener_scope.connection = trace
        phase = "tcp"
        failure = None
        try:
            request.settimeout(self.limits.timeout_seconds)
            with self.tls_context.wrap_socket(
                request, server_side=True, do_handshake_on_connect=False
            ) as secured:
                phase = "handshake"
                self.observe_listener_event("handshake_started")
                with _bounded_socket(
                    secured,
                    self.limits.timeout_seconds,
                    expired=trace.deadline_shutdown if trace is not None else None,
                ):
                    secured.do_handshake()
                self.observe_listener_event("handshake_complete")
                phase = "http"
                self.finish_request(secured, client_address)
        except (OSError, EOFError) as error:
            # Peer departure or an incomplete handshake carries no authority.
            if trace is not None:
                failure = _connection_failure(error)
        finally:
            if trace is not None:
                details = failure if failure is not None else {"reason": trace.reason}
                if trace.deadline_shutdown.is_set():
                    details["reason"] = "listener_deadline"
                self.observe_listener_event("close", phase=phase, **details)
                del self._listener_scope.connection
            self.shutdown_request(request)
            self._slots.release()


class _Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    disable_nagle_algorithm = True
    _responding = False

    def handle_one_request(self) -> None:
        self._responding = False
        server = cast(RemoteServer, self.server)
        trace = server.connection_diagnostic()
        with _bounded_socket(
            self.connection,
            server.limits.timeout_seconds,
            expired=trace.deadline_shutdown if trace is not None else None,
        ):
            super().handle_one_request()
        if (
            trace is not None
            and trace.reason == "request_complete"
            and getattr(self, "raw_requestline", None) == b""
        ):
            trace.reason = "http_read_eof"

    def log_message(self, format: str, *args: object) -> None:
        # Leave peer addresses and request paths out of ordinary service logs.
        pass

    def log_error(self, format: str, *args: object) -> None:
        server = cast(RemoteServer, self.server)
        if format == "Request timed out: %r":
            if (trace := server.connection_diagnostic()) is not None:
                trace.reason = "http_read_timeout"
        super().log_error(format, *args)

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
        trace = server.connection_diagnostic()
        if trace is not None and not trace.authentication_recorded:
            trace.authentication_recorded = True
            server.observe_listener_event("authentication", enrolled=principal is not None)
        if principal is None:
            self._reply(403)
            return
        try:
            if self.headers.get_all("Transfer-Encoding"):
                raise ArtifactIntegrityError("remote requests do not use transfer encoding")
            probe_id = None
            if trace is not None and self.command == "GET" and self.path == _PROBE_PATH:
                candidates = self.headers.get_all(_PROBE_HEADER) or []
                if len(candidates) == 1 and _PROBE_ID.fullmatch(candidates[0]):
                    probe_id = candidates[0]
                    server.observe_listener_event("probe_received", probe_id=probe_id)
            self._dispatch(server, principal)
            if probe_id is not None:
                server.observe_listener_event("probe_replied", probe_id=probe_id, status=404)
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
