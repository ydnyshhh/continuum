"""Prime Hosted Chat Completions for the registered-tool provider gateway."""

import http.client
import re
from collections.abc import Callable
from contextlib import suppress
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from socket import SHUT_RDWR
from threading import Event, Lock, Thread
from time import time_ns
from typing import Annotated, cast, get_args

from pydantic import Field, SecretStr

from ..core.errors import CapabilityError, ConfigError
from ..execution import Deadline
from ..inference import MAX_WIRE_BYTES, ProviderUnavailable, TransportReply, UncertainProviderResult
from ..v2 import DomainPayload, ImplementationRef, SchemaRef, bytes_identity
from ..v2._json import read_json_object, write_canonical_object
from ._prime_protocol import (
    CATALOG_URL,
    PrimeChatDialect,
    PrimeProtocolEvidence,
    PrimeSampling,
    PrimeTariff,
    ProviderProfile,
    profile_from_catalog,
)
from ._structured_records import (
    MAX_ARGUMENT_BYTES,
    PrimeErrorCode,
    PrimeErrorParameter,
    PrimeHTTPErrorEvidence,
)

__all__ = [
    "CATALOG_URL",
    "PrimeHostedTransport",
    "PrimeProtocolEvidence",
    "PrimeSampling",
    "PrimeTariff",
    "PrimeTimeouts",
    "PrimeTransportError",
    "ProviderProfile",
    "profile_from_catalog",
]

_HOST = "api.pinference.ai"
_PATH = "/api/v1/chat/completions"
_REQUEST_ID = re.compile(r"[A-Za-z0-9_.:-]{1,200}\Z")
_HEADER_SECRET = re.compile(r"[\x21-\x7e]{1,4096}\Z")
_CATALOG_MAX_AGE = timedelta(minutes=5)
_MAX_ERROR_BYTES = 8 * 1024
_ERROR_CODES = frozenset(get_args(PrimeErrorCode))
_ERROR_PARAMETERS = frozenset(get_args(PrimeErrorParameter))
type _Connect = Callable[[float], http.client.HTTPConnection]


class _ResponseLimitError(ValueError):
    pass


class PrimeTimeouts(DomainPayload):
    connect_seconds: Annotated[float, Field(gt=0, le=60)] = 5.0
    read_seconds: Annotated[float, Field(gt=0, le=120)] = 20.0
    total_seconds: Annotated[float, Field(gt=0, le=180)] = 30.0


class PrimeTransportError(UncertainProviderResult):
    """A single admitted HTTP request may have produced usage."""

    def __init__(
        self,
        message: str,
        *,
        http_status: int | None = None,
        provider_request_id: str | None = None,
        http_error: PrimeHTTPErrorEvidence | None = None,
    ) -> None:
        super().__init__(message, provider_request_id=provider_request_id)
        self.http_status = http_status
        self.http_error = http_error


@dataclass(slots=True)
class _Dispatch:
    stop: Event = field(default_factory=Event)
    done: Event = field(default_factory=Event)
    connection: http.client.HTTPConnection | None = None
    outcome: TransportReply | Exception | None = None
    error_headers: tuple[int, str | None] | None = None

    def interrupt(self) -> None:
        self.stop.set()
        if self.connection is not None:
            sock = self.connection.sock
            if sock is not None:
                with suppress(OSError):
                    sock.shutdown(SHUT_RDWR)


def _open_https(timeout: float) -> http.client.HTTPConnection:
    return http.client.HTTPSConnection(_HOST, timeout=timeout)


def _utc_now() -> datetime:
    return datetime.now(UTC)


def _credential(value: SecretStr | None) -> str | None:
    if value is None:
        return None
    secret = value.get_secret_value()
    if not _HEADER_SECRET.fullmatch(secret):
        raise ConfigError("Prime credential is not a valid authorization header")
    return secret


class PrimeHostedTransport:
    """One non-streaming POST with explicit authority and no SDK retries."""

    def __init__(
        self,
        profile: ProviderProfile,
        *,
        sampling: PrimeSampling | None = None,
        timeouts: PrimeTimeouts | None = None,
        api_key: SecretStr | None = None,
        team_id: SecretStr | None = None,
        connection_factory: _Connect | None = None,
        current_profile: ProviderProfile | None = None,
    ) -> None:
        self._profile = ProviderProfile.model_validate(profile)
        self._offline = connection_factory is not None
        self._current_profile: ProviderProfile | None = None
        self._timeouts = PrimeTimeouts.model_validate(timeouts or PrimeTimeouts())
        self._key = _credential(api_key)
        self._team = _credential(team_id)
        if self.offline:
            if self.profile.source != "offline-fixture" or self._key or self._team:
                raise ConfigError(
                    "injected Prime HTTP requires an offline profile and no credentials"
                )
        else:
            self.profile.require_live_contract()
            if current_profile is None:
                raise CapabilityError("Prime Hosted transport requires a current catalog recheck")
            fresh = ProviderProfile.model_validate(current_profile)
            fresh.require_live_contract()
            self.profile.require_current(fresh)
            self._current_profile = fresh
            self._require_recent_catalog()
            if self._key is None or (self._team is not None) != (profile.billing_scope == "team"):
                raise ConfigError("Prime credential does not match the approved billing scope")
        self._dialect = PrimeChatDialect(self.profile, sampling or PrimeSampling())
        self._connect = connection_factory or _open_https
        self._active = Lock()
        self._identity = ImplementationRef(
            implementation=SchemaRef(
                namespace="continuum.provider",
                name="prime-fixture-http" if self.offline else "prime-hosted-http",
                version=1,
            ),
            configuration_digest=bytes_identity(
                write_canonical_object(
                    {
                        "endpoint": "https://" + _HOST + _PATH,
                        "profile": self.profile.identity,
                        "dialect": self.dialect.identity.model_dump(mode="json"),
                        "timeouts": self._timeouts.model_dump(mode="json"),
                    },
                    max_bytes=8192,
                )
            ),
        )

    @property
    def profile(self) -> ProviderProfile:
        return self._profile

    @property
    def offline(self) -> bool:
        return self._offline

    @property
    def dialect(self) -> PrimeChatDialect:
        return self._dialect

    @property
    def identity(self) -> ImplementationRef:
        return self._identity

    def _require_recent_catalog(self) -> None:
        if self._current_profile is None:
            raise CapabilityError("Prime Hosted transport requires a current catalog recheck")
        age = _utc_now() - datetime.fromisoformat(self._current_profile.observed_at_utc)
        if not timedelta() <= age <= _CATALOG_MAX_AGE:
            raise CapabilityError(
                "Prime catalog observation is in the future or older than five minutes"
            )

    def validate_request(self, wire: bytes, prompt_tokens: int) -> None:
        """Refuse unsupported wire options and invalid bounds before reservation."""
        self.dialect.validate_request(wire, prompt_tokens)

    def send(
        self,
        wire: bytes,
        client_request_id: str,
        deadline: Deadline,
        cancelled: Callable[[], bool] | None,
    ) -> TransportReply:
        expires_utc_ns = None
        if self._key is not None:
            from ._structured_gateway import require_metered_dispatch

            expires_utc_ns = require_metered_dispatch(self.identity, client_request_id, wire)
            if expires_utc_ns is None:
                raise ConfigError("Prime Hosted dispatch requires a finite approval expiry")
            self._require_recent_catalog()
            self.dialect.validate_wire(wire)
        remaining = min(deadline.remaining(), self._timeouts.total_seconds)
        if expires_utc_ns is not None:
            remaining = min(remaining, (expires_utc_ns - time_ns()) / 1_000_000_000)
        if not _REQUEST_ID.fullmatch(client_request_id):
            raise ProviderUnavailable("Prime client request identity failed validation")
        if remaining <= 0 or (cancelled is not None and cancelled()):
            raise ProviderUnavailable("Prime request stopped before HTTP dispatch")
        total = Deadline.after(remaining)
        if not self._active.acquire(blocking=False):
            raise ProviderUnavailable("Prime transport already has one active dispatch")
        dispatch = _Dispatch()

        def perform() -> None:
            try:
                dispatch.outcome = self._post(
                    wire, client_request_id, total, dispatch, expires_utc_ns
                )
            except (ProviderUnavailable, PrimeTransportError) as error:
                dispatch.outcome = error
            except Exception:
                dispatch.outcome = PrimeTransportError("Prime HTTP dispatcher failed")
            finally:
                self._active.release()
                dispatch.done.set()

        try:
            Thread(target=perform, daemon=True, name="continuum-prime-http").start()
        except Exception:
            self._active.release()
            raise ProviderUnavailable("Prime request could not start its HTTP dispatch") from None
        while not dispatch.done.wait(min(0.05, total.remaining())):
            if total.remaining() <= 0 or (cancelled is not None and cancelled()):
                status, request_id = dispatch.error_headers or (None, None)
                dispatch.interrupt()
                raise PrimeTransportError(
                    "Prime request interrupted before a complete reply",
                    http_status=status,
                    provider_request_id=request_id,
                )
        if isinstance(dispatch.outcome, Exception):
            raise dispatch.outcome
        if dispatch.outcome is None:
            raise PrimeTransportError("Prime request finished without a reply")
        return dispatch.outcome

    def _post(
        self,
        wire: bytes,
        client_request_id: str,
        total: Deadline,
        dispatch: _Dispatch,
        expires_utc_ns: int | None,
    ) -> TransportReply:
        if dispatch.stop.is_set() or total.remaining() <= 0:
            raise ProviderUnavailable("Prime connection stopped before dispatch")
        connection = self._connect(min(total.remaining(), self._timeouts.connect_seconds))
        dispatch.connection = connection
        headers = {
            "Accept": "application/json",
            "Accept-Encoding": "identity",
            "Content-Type": "application/json",
            "X-Client-Request-Id": client_request_id,
        }
        if self._key is not None:
            headers["Authorization"] = f"Bearer {self._key}"
        if self._team is not None:
            headers["X-Prime-Team-ID"] = self._team
        request_id = None
        status = None
        try:
            try:
                connection.connect()
            except (OSError, http.client.HTTPException):
                raise ProviderUnavailable("Prime connection failed before POST") from None
            if dispatch.stop.is_set() or total.remaining() <= 0:
                raise ProviderUnavailable("Prime connection stopped before POST")
            if expires_utc_ns is not None:
                self._require_recent_catalog()
            self._read_timeout(connection, total)
            if expires_utc_ns is not None and time_ns() >= expires_utc_ns:
                raise ProviderUnavailable("Prime approval expired before POST")
            connection.request("POST", _PATH, body=wire, headers=headers)
            self._read_timeout(connection, total)
            with connection.getresponse() as response:
                status = response.status
                header = response.getheader("x-request-id")
                if (
                    header is not None
                    and _REQUEST_ID.fullmatch(header)
                    and not self._secret(header)
                ):
                    request_id = header
                if status != 200:
                    dispatch.error_headers = (status, request_id)
                    diagnostics = self._response_error(response, connection, total, dispatch)
                    raise PrimeTransportError(
                        "Prime HTTP response did not confirm a completion",
                        http_status=status,
                        provider_request_id=request_id,
                        http_error=diagnostics,
                    )
                body = self._read_body(response, connection, total, dispatch)
                if self._response_contains_secret(body):
                    raise ValueError("Prime response contains credential material")
                return TransportReply(payload=body, provider_request_id=request_id)
        except (OSError, http.client.HTTPException, ValueError):
            raise PrimeTransportError(
                "Prime response was incomplete or invalid after dispatch",
                http_status=status,
                provider_request_id=request_id,
            ) from None
        finally:
            connection.close()

    def _read_timeout(self, connection: http.client.HTTPConnection, total: Deadline) -> None:
        left = total.remaining()
        if left <= 0:
            raise TimeoutError("Prime transport deadline expired")
        if connection.sock is not None:
            connection.sock.settimeout(min(left, self._timeouts.read_seconds))

    def _read_body(
        self,
        response: http.client.HTTPResponse,
        connection: http.client.HTTPConnection,
        total: Deadline,
        dispatch: _Dispatch,
        *,
        limit: int = MAX_WIRE_BYTES,
    ) -> bytes:
        if response.getheader("content-type", "").partition(";")[0].strip() != "application/json":
            raise ValueError("Prime response is not JSON")
        if response.getheader("content-encoding", "identity") != "identity":
            raise ValueError("Prime response does not use identity encoding")
        length = response.getheader("content-length")
        expected = int(length) if length is not None else None
        if expected is not None and expected > limit:
            raise _ResponseLimitError("Prime response length exceeds its bound")
        if expected is not None and expected < 0:
            raise ValueError("Prime response length is negative")
        body = bytearray()
        while len(body) <= limit:
            if dispatch.stop.is_set():
                raise TimeoutError("Prime response read interrupted")
            self._read_timeout(connection, total)
            chunk = response.read1(min(limit + 1 - len(body), 64 * 1024))
            if not chunk:
                break
            body.extend(chunk)
        if len(body) > limit:
            raise _ResponseLimitError("Prime response length exceeds its bound")
        if expected is not None and len(body) != expected:
            raise ValueError("Prime response length differs from its verified boundary")
        return bytes(body)

    def _response_error(
        self,
        response: http.client.HTTPResponse,
        connection: http.client.HTTPConnection,
        total: Deadline,
        dispatch: _Dispatch,
    ) -> PrimeHTTPErrorEvidence | None:
        try:
            body = self._read_body(response, connection, total, dispatch, limit=_MAX_ERROR_BYTES)
            error = read_json_object(body, max_bytes=_MAX_ERROR_BYTES).get("error")
        except _ResponseLimitError:
            return PrimeHTTPErrorEvidence(body_limit_exceeded=True)
        except (OSError, http.client.HTTPException, ValueError):
            return None
        if not isinstance(error, dict):
            return None
        fields = cast(dict[str, object], error)
        code, parameter = fields.get("code"), fields.get("param")
        safe_code = (
            cast(PrimeErrorCode, code)
            if isinstance(code, str) and code in _ERROR_CODES and not self._secret(code)
            else None
        )
        safe_parameter = (
            cast(PrimeErrorParameter, parameter)
            if isinstance(parameter, str)
            and parameter in _ERROR_PARAMETERS
            and not self._secret(parameter)
            else None
        )
        if safe_code is None and safe_parameter is None:
            return None
        return PrimeHTTPErrorEvidence(code=safe_code, parameter=safe_parameter)

    def _secret(self, value: str | bytes) -> bool:
        data = value.encode() if isinstance(value, str) else value
        return any(
            secret is not None and secret.encode() in data for secret in (self._key, self._team)
        )

    def _response_contains_secret(self, body: bytes) -> bool:
        if self._key is None and self._team is None:
            return False
        if self._secret(body):
            return True
        try:
            payload = read_json_object(body, max_bytes=MAX_WIRE_BYTES)
        except ValueError:
            return False
        return self._json_contains_secret(payload, inspect_arguments=True)

    def _json_contains_secret(self, value: object, *, inspect_arguments: bool) -> bool:
        if isinstance(value, str):
            return self._secret(value)
        if isinstance(value, list):
            return any(
                self._json_contains_secret(item, inspect_arguments=inspect_arguments)
                for item in cast(list[object], value)
            )
        if isinstance(value, dict):
            for key, item in cast(dict[str, object], value).items():
                if self._secret(key) or self._json_contains_secret(
                    item, inspect_arguments=inspect_arguments
                ):
                    return True
                if key == "arguments" and inspect_arguments and isinstance(item, str):
                    try:
                        arguments = read_json_object(item.encode(), max_bytes=MAX_ARGUMENT_BYTES)
                    except ValueError:
                        continue
                    if self._json_contains_secret(arguments, inspect_arguments=False):
                        return True
        return False
