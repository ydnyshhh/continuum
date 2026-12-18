"""Durable reserve-before-dispatch accounting for registered provider tools."""

import sqlite3
from collections import deque
from collections.abc import Callable, Iterable, Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from pathlib import Path
from threading import Lock
from time import monotonic_ns
from typing import Never, Protocol, cast
from uuid import uuid4

from pydantic import TypeAdapter, ValidationError

from ..artifacts import check_directory
from ..core.canonical import json_bytes
from ..core.errors import ArtifactIntegrityError, BudgetExceeded, ConfigError, JobCancelled
from ..execution import Deadline
from ..inference import (
    MAX_WIRE_BYTES,
    ProviderLimits,
    ProviderUnavailable,
    TokenUsage,
    TransportReply,
    UncertainProviderResult,
)
from ..local_sqlite import private_sqlite_file
from ..v2 import (
    MAX_RECORD_BYTES,
    ActionEnvelope,
    ImplementationRef,
    ObservationEnvelope,
    SchemaRef,
    bytes_identity,
    decode_record,
    encode_record,
    record_identity,
    require_observation_for,
)
from ._structured_records import (
    PrimeHTTPErrorEvidence,
    ProviderAcceptance,
    ProviderActionRejected,
    ProviderCompletion,
    ProviderID,
    ProviderReceipt,
    ProviderReportedUsage,
    ProviderRequest,
    ProviderStatus,
)

_MAX_LEDGER_CALLS = 512
_SELECT = (
    f"SELECT client_id, operation, substr(record, 1, {MAX_RECORD_BYTES + 1}), "
    "exposure, status FROM provider_requests"
)
type _Row = tuple[str, str, bytes, int, str]
_PROVIDER_ID: TypeAdapter[str] = TypeAdapter(ProviderID)
type _ObserveSettlement = Callable[[ProviderReceipt], None]


@dataclass(frozen=True, slots=True)
class MeteredDispatch:
    start: Callable[[], None]
    settle: _ObserveSettlement
    expires_utc_ns: int | None = None


@dataclass(frozen=True, slots=True)
class _DispatchAccounting:
    check: Callable[[], None]
    admit: Callable[[ProviderReceipt], _ObserveSettlement | MeteredDispatch]
    transport: ImplementationRef | None = None


_accounting: ContextVar[_DispatchAccounting | None] = ContextVar(
    "structured_provider_dispatch_accounting", default=None
)
_dispatch_permit: ContextVar[tuple[ImplementationRef, str, str, int | None] | None] = ContextVar(
    "metered_provider_dispatch_permit", default=None
)


@contextmanager
def account_offline_dispatch(
    check: Callable[[], None], admit: Callable[[ProviderReceipt], _ObserveSettlement]
) -> Iterator[None]:
    """Observe the shipped mock transport in one trusted synchronous call scope."""
    token = _accounting.set(_DispatchAccounting(check, admit))
    try:
        yield
    finally:
        _accounting.reset(token)


@contextmanager
def account_metered_dispatch(
    transport: ImplementationRef,
    check: Callable[[], None],
    admit: Callable[[ProviderReceipt], MeteredDispatch],
) -> Iterator[None]:
    """Install the local campaign admission hook for one exact transport."""
    token = _accounting.set(_DispatchAccounting(check, admit, transport))
    try:
        yield
    finally:
        _accounting.reset(token)


def require_metered_dispatch(
    transport: ImplementationRef, request_id: str, wire: bytes
) -> int | None:
    """Consume the single-use grant issued after the campaign dispatch marker."""
    permit = _dispatch_permit.get()
    if permit is None or permit[:3] != (transport, request_id, bytes_identity(wire)):
        raise ConfigError("Prime transport requires a matching campaign dispatch permit")
    _dispatch_permit.set(None)
    return permit[3]


class StructuredTransport(Protocol):
    """A trusted synchronous transport that accepts the active local deadline."""

    @property
    def identity(self) -> ImplementationRef: ...

    def send(
        self,
        wire: bytes,
        client_request_id: str,
        deadline: Deadline,
        cancelled: Callable[[], bool] | None,
    ) -> TransportReply: ...


def _check_request(deadline: Deadline, cancelled: Callable[[], bool] | None) -> None:
    deadline.check()
    if cancelled is not None and cancelled():
        raise JobCancelled("provider request cancelled")


def _provider_id(value: str | None) -> str | None:
    try:
        return _PROVIDER_ID.validate_python(value, strict=True)
    except ValidationError:
        return None


class MockToolTransport:
    """The shipped transport. Use only finite synthetic response sequences."""

    identity = ImplementationRef(
        implementation=SchemaRef(namespace="continuum.provider", name="offline-mock", version=1),
        configuration_digest=bytes_identity(b"structured-chat-completions-mock-v1"),
    )

    def __init__(self, responses: Iterable[TransportReply | Exception]) -> None:
        self._responses = deque(responses)
        self._lock = Lock()
        self.requests: list[tuple[str, bytes]] = []

    def send(
        self,
        wire: bytes,
        client_request_id: str,
        deadline: Deadline,
        cancelled: Callable[[], bool] | None,
    ) -> TransportReply:
        with self._lock:
            self.requests.append((client_request_id, wire))
            if not self._responses:
                raise ProviderUnavailable("offline mock has no further response")
            reply = self._responses.popleft()
        if isinstance(reply, Exception):
            raise reply
        return reply


class StructuredProviderGateway:
    """Persist attempt-local receipts and never retry uncertain dispatch implicitly."""

    def __init__(self, path: Path, transport: StructuredTransport, limits: ProviderLimits) -> None:
        self.path = path.absolute()
        self.transport = transport
        self.limits = ProviderLimits.model_validate(limits)
        if self.limits.max_calls > _MAX_LEDGER_CALLS:
            raise ConfigError("structured provider ledger supports at most 512 admitted requests")
        self._binding = ImplementationRef.model_validate(transport.identity)
        self._settings = json_bytes(
            [
                "registered-tool-provider-v2",
                self._binding.model_dump(mode="json"),
                self.limits.model_dump(mode="json"),
            ]
        )
        check_directory(self.path.parent, create=False)
        with self._transaction(write=True, initialize=True) as db:
            db.execute(
                "CREATE TABLE IF NOT EXISTS provider_settings (id INT PRIMARY KEY, data BLOB)"
            )
            db.execute(
                """CREATE TABLE IF NOT EXISTS provider_requests (
                ordinal INTEGER PRIMARY KEY, client_id TEXT UNIQUE NOT NULL,
                operation TEXT NOT NULL, record BLOB NOT NULL, exposure INTEGER NOT NULL,
                status TEXT NOT NULL
                ) STRICT"""
            )
            db.execute(
                "CREATE INDEX IF NOT EXISTS provider_operation ON provider_requests(operation)"
            )
            db.execute(
                """CREATE TABLE IF NOT EXISTS provider_acceptances (
                invocation_id TEXT PRIMARY KEY, client_id TEXT UNIQUE NOT NULL,
                record BLOB NOT NULL
                ) STRICT"""
            )
            db.execute("INSERT OR IGNORE INTO provider_settings VALUES (1, ?)", (self._settings,))
            self._require_settings(db)

    def _require_settings(self, db: sqlite3.Connection) -> None:
        row = cast(
            tuple[bytes] | None,
            db.execute("SELECT data FROM provider_settings WHERE id=1").fetchone(),
        )
        if row != (self._settings,):
            raise ConfigError("provider ledger profile, limits or transport identity differ")

    @contextmanager
    def _transaction(
        self, *, write: bool = False, initialize: bool = False
    ) -> Iterator[sqlite3.Connection]:
        check_directory(self.path.parent, create=False)
        for suffix in ("", "-journal", "-wal", "-shm"):
            file = self.path.with_name(self.path.name + suffix)
            if not private_sqlite_file(file) and not suffix and not initialize:
                raise ArtifactIntegrityError("provider usage ledger is missing")
        mode = "rwc" if initialize else "rw" if write else "ro"
        try:
            connection = sqlite3.connect(
                f"{self.path.as_uri()}?mode={mode}", uri=True, isolation_level=None, timeout=10
            )
            try:
                if write:
                    connection.execute("PRAGMA synchronous=FULL")
                connection.execute("BEGIN IMMEDIATE" if write else "BEGIN")
                if not initialize:
                    self._require_settings(connection)
                yield connection
                connection.commit()
            finally:
                connection.close()
        except sqlite3.Error as error:
            raise ArtifactIntegrityError("provider usage ledger transaction failed") from error

    def _decode(self, row: _Row) -> ProviderReceipt:
        client, operation, data, exposure, status = row
        receipt = decode_record(ProviderReceipt, data)
        if (
            receipt.client_request_id,
            receipt.operation,
            receipt.transport,
            receipt.token_exposure,
            receipt.status,
        ) != (
            client,
            operation,
            self._binding,
            exposure,
            status,
        ):
            raise ArtifactIntegrityError("provider usage ledger index differs from its receipt")
        if (
            receipt.token_reservation
            != self.limits.prompt_reserve_per_request + receipt.request.max_completion_tokens
        ):
            raise ArtifactIntegrityError(
                "provider request does not match its configured reservation"
            )
        if receipt.completion is not None and receipt.status != self._usage_status(
            receipt, receipt.completion
        ):
            raise ArtifactIntegrityError(
                "provider request status does not match its observed usage"
            )
        reported = receipt.rejected_usage
        if reported is not None and (receipt.status == "over_budget") != self._overage(
            receipt, reported.usage
        ):
            raise ArtifactIntegrityError(
                "rejected provider request has inconsistent reported usage"
            )
        return receipt

    def _records(
        self, db: sqlite3.Connection, operation: str | None
    ) -> tuple[ProviderReceipt, ...]:
        rows = (
            db.execute(_SELECT + " ORDER BY ordinal LIMIT ?", (self.limits.max_calls + 1,))
            if (operation is None)
            else db.execute(
                _SELECT + " WHERE operation=? ORDER BY ordinal LIMIT ?",
                (operation, self.limits.max_attempts_per_operation + 1),
            )
        )
        records = tuple(self._decode(cast(_Row, row)) for row in rows)
        limit = (
            self.limits.max_calls if operation is None else self.limits.max_attempts_per_operation
        )
        if len(records) > limit:
            raise ArtifactIntegrityError("provider usage ledger exceeded its configured count")
        return records

    def records(self, operation: str | None = None) -> tuple[ProviderReceipt, ...]:
        """Audit canonical request receipts and their usage index."""
        with self._transaction() as db:
            return self._records(db, operation)

    @staticmethod
    def _link(
        receipt: ProviderReceipt, action: ActionEnvelope, observation: ObservationEnvelope
    ) -> ProviderAcceptance:
        require_observation_for(action, observation)
        if (
            receipt.status not in ("complete", "missing")
            or receipt.completion is None
            or action.origin != "policy_selected"
            or receipt.completion.action != action.payload
        ):
            raise ArtifactIntegrityError("runtime invocation cannot accept this provider receipt")
        return ProviderAcceptance(
            invocation_id=action.invocation_id,
            lineage=receipt.request.lineage,
            operation=receipt.operation,
            client_request_id=receipt.client_request_id,
            receipt_digest=record_identity(receipt),
            action_digest=record_identity(action),
            observation_digest=record_identity(observation),
        )

    @staticmethod
    def _read_acceptance(db: sqlite3.Connection, invocation_id: str) -> ProviderAcceptance | None:
        row = cast(
            tuple[str, bytes] | None,
            db.execute(
                f"SELECT client_id, substr(record, 1, {MAX_RECORD_BYTES + 1}) "
                "FROM provider_acceptances WHERE invocation_id=?",
                (invocation_id,),
            ).fetchone(),
        )
        if row is None:
            return None
        accepted = decode_record(ProviderAcceptance, row[1])
        if (accepted.invocation_id, accepted.client_request_id) != (invocation_id, row[0]):
            raise ArtifactIntegrityError("provider acceptance index differs from its record")
        return accepted

    def accept(
        self, receipt: ProviderReceipt, action: ActionEnvelope, observation: ObservationEnvelope
    ) -> None:
        """Link an actual observed turn to its settled request, without affecting usage."""
        expected = self._link(receipt, action, observation)
        with self._transaction(write=True) as db:
            row = cast(
                _Row | None,
                db.execute(
                    _SELECT + " WHERE client_id=?",
                    (expected.client_request_id,),
                ).fetchone(),
            )
            if row is None or self._decode(row) != receipt:
                raise ArtifactIntegrityError("provider acceptance lacks its settled request")
            db.execute(
                "INSERT INTO provider_acceptances VALUES (?, ?, ?) "
                "ON CONFLICT(invocation_id) DO NOTHING",
                (expected.invocation_id, expected.client_request_id, encode_record(expected)),
            )
            if self._read_acceptance(db, expected.invocation_id) != expected:
                raise ArtifactIntegrityError(
                    "runtime invocation already accepted a different receipt"
                )

    def verify_acceptance(
        self, receipt: ProviderReceipt, action: ActionEnvelope, observation: ObservationEnvelope
    ) -> None:
        """Refuse restored pairs whose runtime invocation accepted a different request."""
        expected = self._link(receipt, action, observation)
        with self._transaction() as db:
            if self._read_acceptance(db, expected.invocation_id) != expected:
                raise ArtifactIntegrityError(
                    "runtime invocation has no matching durable provider acceptance"
                )

    def _usage_status(
        self, admitted: ProviderReceipt, completion: ProviderCompletion
    ) -> ProviderStatus:
        usage = completion.usage
        if usage is None:
            return "missing"
        if self._overage(admitted, usage):
            return "over_budget"
        return "complete" if usage.complete else "missing"

    def _overage(self, admitted: ProviderReceipt, usage: TokenUsage) -> bool:
        return (
            (usage.prompt_tokens or 0) > self.limits.prompt_reserve_per_request
            or (usage.completion_tokens or 0) > admitted.request.max_completion_tokens
            or (usage.total_tokens or 0) > admitted.token_reservation
        )

    def _admit(self, request: ProviderRequest) -> ProviderReceipt:
        operation = request.operation
        with self._transaction(write=True) as db:
            previous = self._records(db, operation)
            if previous:
                last = previous[-1]
                if last.request != request:
                    raise ArtifactIntegrityError(
                        "reused provider operation has a different request"
                    )
                if last.status in ("complete", "missing"):
                    return last
                if last.status != "not_dispatched":
                    raise UncertainProviderResult(
                        "earlier provider attempt cannot be safely retried"
                    )
                if len(previous) >= self.limits.max_attempts_per_operation:
                    raise BudgetExceeded("provider attempt limit reached")
            records = self._records(db, None)
            reservation = self.limits.prompt_reserve_per_request + request.max_completion_tokens
            if (
                len(records) >= self.limits.max_calls
                or reservation > 10_000_000
                or sum(item.token_exposure for item in records) + reservation
                > self.limits.max_token_exposure
                or any(item.status == "over_budget" for item in records)
            ):
                raise BudgetExceeded("provider call or token exposure budget exhausted")
            admitted = ProviderReceipt(
                client_request_id="req_" + uuid4().hex,
                transport=self._binding,
                operation=operation,
                request=request,
                wire_digest=bytes_identity(request.wire),
                token_reservation=reservation,
            )
            db.execute(
                "INSERT INTO provider_requests(client_id, operation, record, exposure, status) "
                "VALUES (?, ?, ?, ?, ?)",
                (
                    admitted.client_request_id,
                    operation,
                    encode_record(admitted),
                    admitted.token_exposure,
                    admitted.status,
                ),
            )
            return admitted

    def _settle(
        self,
        admitted: ProviderReceipt,
        status: ProviderStatus,
        *,
        provider_request_id: str | None = None,
        completion: ProviderCompletion | None = None,
        rejected_usage: ProviderReportedUsage | None = None,
        observe: _ObserveSettlement | None = None,
        transport_elapsed_ns: int | None = None,
        http_status: int | None = None,
        http_error: PrimeHTTPErrorEvidence | None = None,
    ) -> ProviderReceipt:
        receipt = admitted.model_copy(
            update={
                "status": status,
                "completion": completion,
                "rejected_usage": rejected_usage,
                "provider_request_id": provider_request_id,
                "transport_elapsed_ns": transport_elapsed_ns,
                "http_status": http_status,
                "http_error": http_error,
            }
        )
        with self._transaction(write=True) as db:
            written = db.execute(
                "UPDATE provider_requests SET record=?, exposure=?, status=? "
                "WHERE client_id=? AND status='admitted'",
                (encode_record(receipt), receipt.token_exposure, status, receipt.client_request_id),
            )
            if written.rowcount != 1:
                stored = db.execute(
                    _SELECT + " WHERE client_id=?", (receipt.client_request_id,)
                ).fetchone()
                if (
                    status != "not_dispatched"
                    or stored is None
                    or self._decode(cast(_Row, stored)) != receipt
                ):
                    raise ArtifactIntegrityError("provider request was already settled")
                return receipt
        if observe is not None:
            observe(receipt)
        return receipt

    def reconcile_metered_nondispatch(
        self, admitted: ProviderReceipt, certify: Callable[[], bool]
    ) -> bool:
        """Close an admitted receipt after its campaign certifies nondispatch."""
        if admitted.status != "admitted" or admitted.request.wire_profile != "prime-chat-v1":
            raise ArtifactIntegrityError("nondispatch reconciliation requires a metered admission")
        if not certify():
            return False
        self._settle(admitted, "not_dispatched")
        return True

    def _unknown(
        self,
        admitted: ProviderReceipt,
        error: Exception,
        *,
        deadline: Deadline,
        cancelled: Callable[[], bool] | None,
        provider_request_id: str | None = None,
        report: ProviderReportedUsage | None = None,
        observe: _ObserveSettlement | None = None,
        transport_elapsed_ns: int | None = None,
        http_status: int | None = None,
        http_error: PrimeHTTPErrorEvidence | None = None,
    ) -> Never:
        if provider_request_id is None and isinstance(error, UncertainProviderResult):
            provider_request_id = _provider_id(error.provider_request_id)
        if report is not None and report.model != admitted.request.model:
            report = None
        overage = report is not None and self._overage(admitted, report.usage)
        self._settle(
            admitted,
            "over_budget" if overage else "unknown",
            provider_request_id=provider_request_id,
            rejected_usage=report,
            observe=observe,
            transport_elapsed_ns=transport_elapsed_ns,
            http_status=http_status,
            http_error=http_error,
        )
        _check_request(deadline, cancelled)
        if overage:
            raise BudgetExceeded(
                "rejected provider reply exceeded its token reservation"
            ) from error
        if isinstance(error, JobCancelled):
            raise error
        raise UncertainProviderResult(
            "admitted provider request lacks a valid settled response",
            provider_request_id=provider_request_id,
        ) from error

    def infer(
        self,
        request: ProviderRequest,
        deadline: Deadline,
        decode: Callable[[bytes], ProviderCompletion],
        *,
        cancelled: Callable[[], bool] | None = None,
    ) -> ProviderReceipt:
        """Admit, dispatch, and settle known or conservatively reserved usage."""
        request = ProviderRequest.model_validate(request)
        transport = self.transport
        if transport.identity != self._binding:
            raise ConfigError("provider transport identity changed after ledger initialization")
        accounting = _accounting.get()
        prime = request.wire_profile == "prime-chat-v1"
        if prime:
            from .prime_inference import PrimeHostedTransport

            if type(transport) is not PrimeHostedTransport:
                raise ConfigError("Prime wire requires the registered Prime transport")
            if accounting is None and not transport.offline:
                raise ConfigError("live provider dispatch requires local campaign authority")
            transport.validate_request(request.wire, self.limits.prompt_reserve_per_request)
        if accounting is not None:
            if prime and accounting.transport != transport.identity:
                raise ConfigError("Prime transport does not match the campaign dispatch scope")
            if not prime and (
                type(transport) is not MockToolTransport or accounting.transport is not None
            ):
                raise ConfigError("campaign provider dispatch requires the shipped offline mock")
            accounting.check()
        _check_request(deadline, cancelled)
        admitted = self._admit(request)
        if admitted.status != "admitted":
            if prime and accounting is not None:
                raise UncertainProviderResult(
                    "metered operation already has a receipt; reconcile it"
                )
            _check_request(deadline, cancelled)
            return admitted
        observe = None
        grant = None
        try:
            if accounting is not None:
                registration = accounting.admit(admitted)
                if isinstance(registration, MeteredDispatch):
                    grant = registration
                    observe = grant.settle
                else:
                    observe = registration
            _check_request(deadline, cancelled)
            if accounting is not None:
                accounting.check()
            if prime and accounting is not None:
                if grant is None:
                    raise ConfigError("Prime admission did not produce a metered dispatch grant")
                grant.start()
        except Exception:
            self._settle(admitted, "not_dispatched", observe=observe)
            raise

        permit = None
        if grant is not None:
            permit = _dispatch_permit.set(
                (
                    transport.identity,
                    admitted.client_request_id,
                    admitted.wire_digest,
                    grant.expires_utc_ns,
                )
            )
        started = monotonic_ns() if prime else None
        try:
            delivered = transport.send(
                request.wire,
                admitted.client_request_id,
                deadline,
                cancelled,
            )
        except ProviderUnavailable as error:
            if prime:
                self._unknown(
                    admitted,
                    error,
                    deadline=deadline,
                    cancelled=cancelled,
                    observe=observe,
                    transport_elapsed_ns=_elapsed(started),
                )
            self._settle(admitted, "not_dispatched", observe=observe)
            _check_request(deadline, cancelled)
            raise
        except Exception as error:
            status_code = getattr(error, "http_status", None) if prime else None
            diagnostics = getattr(error, "http_error", None) if prime else None
            self._unknown(
                admitted,
                error,
                deadline=deadline,
                cancelled=cancelled,
                observe=observe,
                transport_elapsed_ns=_elapsed(started),
                http_status=status_code if type(status_code) is int else None,
                http_error=diagnostics if isinstance(diagnostics, PrimeHTTPErrorEvidence) else None,
            )
        finally:
            if permit is not None:
                _dispatch_permit.reset(permit)
        elapsed = _elapsed(started)

        reply: TransportReply | None = None
        try:
            reply = TransportReply.model_validate(delivered)
            if len(reply.payload) > MAX_WIRE_BYTES:
                raise ValueError("provider response exceeds its byte limit")
            completion = ProviderCompletion.model_validate(decode(reply.payload))
            if completion.model != request.model:
                raise ValueError("provider responded with a different model")
        except Exception as error:
            self._unknown(
                admitted,
                error,
                deadline=deadline,
                cancelled=cancelled,
                provider_request_id=reply.provider_request_id if reply is not None else None,
                report=error.report if isinstance(error, ProviderActionRejected) else None,
                observe=observe,
                transport_elapsed_ns=elapsed,
                http_status=200 if prime else None,
            )

        status = self._usage_status(admitted, completion)
        settled = self._settle(
            admitted,
            status,
            provider_request_id=reply.provider_request_id,
            completion=completion,
            observe=observe,
            transport_elapsed_ns=elapsed,
            http_status=200 if prime else None,
        )
        _check_request(deadline, cancelled)
        if status == "over_budget":
            raise BudgetExceeded("provider exceeded its configured token reservation")
        if prime and grant is not None and status != "complete":
            raise UncertainProviderResult("metered provider usage requires reconciliation")
        return settled


def _elapsed(started: int | None) -> int | None:
    return monotonic_ns() - started if started is not None else None
