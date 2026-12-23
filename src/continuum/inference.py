"""Chat Completions transport, trusted tool projection and durable usage admission."""

import http.client
import json
import sqlite3
from collections import deque
from collections.abc import Iterable, Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Annotated, Literal, Protocol, Self, cast
from urllib.parse import urlsplit
from uuid import uuid4

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    SecretStr,
    StringConstraints,
    ValidationError,
    model_validator,
)

from .artifacts import check_directory
from .core.canonical import decode, digest, encode, identity, json_bytes
from .core.errors import ArtifactIntegrityError, BudgetExceeded, ConfigError, ContinuumError
from .core.models import Action, Digest, Identity, PolicyView, Record, VersionedRecord
from .local_sqlite import private_sqlite_file

MAX_WIRE_BYTES = 256 * 1024
_ID = Annotated[str, StringConstraints(pattern=r"^[a-zA-Z0-9_.:-]{1,200}$")]
_ModelName = Annotated[str, StringConstraints(pattern=r"^[a-zA-Z0-9_./:-]{1,200}$")]
_Tokens = Annotated[int, Field(ge=0, le=10_000_000)]
_FunctionArguments = Annotated[str, StringConstraints(min_length=2, max_length=4096)]
_MessageText = Annotated[str, StringConstraints(max_length=16_384)]


class ProviderUnavailable(ContinuumError):
    """The transport proved that it did not dispatch the request."""


class UncertainProviderResult(ContinuumError):
    """An admitted request may have run, so its exposure cannot be released."""

    def __init__(self, message: str, *, provider_request_id: str | None = None) -> None:
        super().__init__(message)
        self.provider_request_id = provider_request_id


class Function(Record):
    name: Literal["continuum_action"] = "continuum_action"
    arguments: _FunctionArguments

    def action(self) -> Action:
        return Action.model_validate(_json_object(self.arguments.encode("utf-8")))


class ToolCall(Record):
    id: _ID
    type: Literal["function"] = "function"
    function: Function


class ChatMessage(Record):
    role: Literal["system", "user", "assistant", "tool"]
    content: _MessageText | None = None
    tool_calls: tuple[ToolCall, ...] = ()
    tool_call_id: _ID | None = None

    @model_validator(mode="after")
    def message_shape(self) -> Self:
        if self.role == "tool":
            valid = (
                self.tool_call_id is not None and self.content is not None and not self.tool_calls
            )
        elif self.role == "assistant":
            valid = (
                self.tool_call_id is None
                and len(self.tool_calls) <= 1
                and (self.content is not None or bool(self.tool_calls))
            )
        else:
            valid = bool(self.content) and self.tool_call_id is None and not self.tool_calls
        if not valid:
            raise ValueError("message does not match its role")
        return self

    def wire(self) -> dict[str, object]:
        message: dict[str, object] = {"role": self.role, "content": self.content}
        if self.tool_calls:
            message["tool_calls"] = [call.model_dump(mode="json") for call in self.tool_calls]
        if self.tool_call_id is not None:
            message["tool_call_id"] = self.tool_call_id
        return message


def check_tool_pairs(messages: tuple[ChatMessage, ...]) -> None:
    pending: str | None = None
    seen: set[str] = set()
    for message in messages:
        if pending is not None:
            if message.role != "tool" or message.tool_call_id != pending:
                raise ValueError("assistant tool call lacks its next tool observation")
            pending = None
        elif message.role == "tool":
            raise ValueError("tool observation has no preceding call")
        elif message.tool_calls:
            pending = message.tool_calls[0].id
            if pending in seen:
                raise ValueError("tool call IDs must be unique within a request history")
            seen.add(pending)
    if pending is not None:
        raise ValueError("request history ends in an unresolved tool call")


class ChatRequest(VersionedRecord):
    model: _ModelName
    messages: Annotated[tuple[ChatMessage, ...], Field(min_length=1, max_length=132)]
    max_completion_tokens: Annotated[int, Field(ge=1, le=65_536)]

    @model_validator(mode="after")
    def paired_tool_observations(self) -> Self:
        check_tool_pairs(self.messages)
        return self

    def wire(self) -> bytes:
        data = json_bytes(
            {
                "model": self.model,
                "messages": [message.wire() for message in self.messages],
                "max_completion_tokens": self.max_completion_tokens,
                "n": 1,
                "parallel_tool_calls": False,
                "tool_choice": {"type": "function", "function": {"name": "continuum_action"}},
                "tools": [
                    {
                        "type": "function",
                        "function": {
                            "name": "continuum_action",
                            "description": "Request one controlled report-repair tool action.",
                            "strict": True,
                            "parameters": {
                                "type": "object",
                                "properties": {
                                    "kind": {
                                        "type": "string",
                                        "enum": ["inspect", "write_report", "submit", "noop"],
                                    },
                                    "method": {
                                        "type": ["string", "null"],
                                        "enum": ["count", "sum", None],
                                    },
                                },
                                "required": ["kind", "method"],
                                "additionalProperties": False,
                            },
                        },
                    }
                ],
            }
        )
        if len(data) > MAX_WIRE_BYTES:
            raise ConfigError("provider request exceeds the byte limit")
        return data


class TokenUsage(Record):
    prompt_tokens: _Tokens | None = None
    completion_tokens: _Tokens | None = None
    total_tokens: _Tokens | None = None

    @model_validator(mode="after")
    def token_sum(self) -> Self:
        if (
            self.prompt_tokens is not None
            and self.completion_tokens is not None
            and self.total_tokens is not None
            and self.total_tokens != self.prompt_tokens + self.completion_tokens
        ):
            raise ValueError("provider token totals do not add up")
        return self

    @property
    def complete(self) -> bool:
        return None not in (self.prompt_tokens, self.completion_tokens, self.total_tokens)

    @property
    def underreported_total(self) -> bool:
        known_tokens = (self.prompt_tokens or 0) + (self.completion_tokens or 0)
        return self.total_tokens is not None and self.total_tokens < known_tokens


class ChatResult(VersionedRecord):
    response_id: _ID
    model: _ModelName
    assistant: ChatMessage
    usage: TokenUsage | None

    @model_validator(mode="after")
    def one_tool_call(self) -> Self:
        if self.assistant.role != "assistant" or len(self.assistant.tool_calls) != 1:
            raise ValueError("completion must contain one assistant tool call")
        self.assistant.tool_calls[0].function.action()
        return self

    @property
    def action(self) -> Action:
        return self.assistant.tool_calls[0].function.action()


class _WireObject(BaseModel):
    model_config = ConfigDict(strict=True, extra="ignore")


class _WireUsage(_WireObject):
    prompt_tokens: _Tokens | None = None
    completion_tokens: _Tokens | None = None
    total_tokens: _Tokens | None = None


class _WireMessage(_WireObject):
    role: Literal["assistant"]
    content: _MessageText | None = None
    tool_calls: Annotated[list[ToolCall], Field(min_length=1, max_length=1)]


class _WireChoice(_WireObject):
    index: Literal[0]
    finish_reason: Literal["tool_calls"]
    message: _WireMessage


class _WireResult(_WireObject):
    id: _ID
    model: _ModelName
    choices: Annotated[list[_WireChoice], Field(min_length=1, max_length=1)]
    usage: _WireUsage | None = None


def _json_object(data: bytes) -> dict[str, object]:
    def unique(pairs: list[tuple[str, object]]) -> dict[str, object]:
        result: dict[str, object] = {}
        for key, value in pairs:
            if key in result:
                raise ValueError("duplicate JSON field")
            result[key] = value
        return result

    def nonfinite(name: str) -> object:
        raise ValueError(f"nonfinite number {name}")

    parsed: object = json.loads(
        data.decode("utf-8"), object_pairs_hook=unique, parse_constant=nonfinite
    )
    if not isinstance(parsed, dict):
        raise ValueError("provider response must be a JSON object")
    return cast(dict[str, object], parsed)


class TransportReply(Record):
    payload: bytes
    provider_request_id: _ID | None = None


class ChatTransport(Protocol):
    @property
    def identity(self) -> Identity: ...

    def send(self, wire: bytes, client_request_id: str) -> TransportReply: ...


class ChatCompletionsHTTP:
    """Direct non-streaming requests without redirects, environment proxies or SDK retries."""

    def __init__(
        self,
        endpoint: str,
        *,
        api_key: SecretStr | None = None,
        allow_metered: bool = False,
        timeout_seconds: int = 10,
    ) -> None:
        try:
            url = urlsplit(endpoint)
            port = url.port
        except ValueError as error:
            raise ConfigError("invalid Chat Completions endpoint") from error
        if (
            url.path != "/v1/chat/completions"
            or url.query
            or url.fragment
            or url.username is not None
            or url.password is not None
            or not 1 <= timeout_seconds <= 60
        ):
            raise ConfigError("endpoint must be a plain bounded Chat Completions URL")
        loopback = url.scheme == "http" and url.hostname in {"127.0.0.1", "::1"}
        openai = url.scheme == "https" and url.hostname == "api.openai.com" and port in (None, 443)
        if not loopback and not (openai and allow_metered and api_key is not None):
            raise ConfigError("metered OpenAI transport requires explicit admission and a key")
        if api_key is not None and not api_key.get_secret_value():
            raise ConfigError("provider credentials must be nonempty")
        if loopback and api_key is not None:
            raise ConfigError("the local fixture transport does not accept credentials")
        self._host = cast(str, url.hostname)
        self._port = port
        self._timeout = timeout_seconds
        self._key = api_key
        self.identity = Identity(
            name="chat-http-loopback" if loopback else "openai-chat-http", version=1
        )

    def send(self, wire: bytes, client_request_id: str) -> TransportReply:
        connection_type = (
            http.client.HTTPConnection if self._key is None else http.client.HTTPSConnection
        )
        connection = connection_type(self._host, self._port, timeout=self._timeout)
        headers = {
            "Content-Type": "application/json",
            "Accept": "application/json",
            "X-Client-Request-Id": client_request_id,
        }
        if self._key is not None:
            headers["Authorization"] = "Bearer " + self._key.get_secret_value()
        request_id = None
        try:
            connection.request("POST", "/v1/chat/completions", body=wire, headers=headers)
            response = connection.getresponse()
            request_id = response.getheader("x-request-id")
            if response.status != 200:
                raise UncertainProviderResult(
                    "HTTP response did not confirm a completion",
                    provider_request_id=_safe_server_id(request_id),
                )
            length_header = response.getheader("Content-Length")
            length = None if length_header is None else int(length_header)
            if length is not None and not 0 <= length <= MAX_WIRE_BYTES:
                raise ValueError("provider response length exceeds its byte limit")
            data = response.read(MAX_WIRE_BYTES + 1)
            if length is not None and len(data) != length:
                raise ValueError("provider response ended before its declared length")
            return TransportReply(payload=data, provider_request_id=_safe_server_id(request_id))
        except (OSError, http.client.HTTPException, ValidationError, ValueError) as error:
            raise UncertainProviderResult(
                "Chat Completions transport failed after admission",
                provider_request_id=_safe_server_id(request_id),
            ) from error
        finally:
            connection.close()


def _safe_server_id(value: str | None) -> str | None:
    if (
        value is None
        or not 1 <= len(value) <= 200
        or any(not (ch.isascii() and ch.isalnum()) and ch not in "_.:-" for ch in value)
    ):
        return None
    return value


class MockChatTransport:
    """An explicit offline sequence of response envelopes and delivery outcomes."""

    identity = Identity(name="chat-offline-mock", version=1)

    def __init__(
        self, responses: Iterable[TransportReply | ProviderUnavailable | UncertainProviderResult]
    ) -> None:
        self._responses = deque(responses)
        self.requests: list[tuple[str, bytes]] = []

    def send(self, wire: bytes, client_request_id: str) -> TransportReply:
        self.requests.append((client_request_id, wire))
        if not self._responses:
            raise ProviderUnavailable("offline mock has no further response")
        reply = self._responses.popleft()
        if isinstance(reply, Exception):
            raise reply
        return reply


class ProviderLimits(VersionedRecord):
    max_calls: Annotated[int, Field(ge=1, le=100_000)]
    max_token_exposure: Annotated[int, Field(ge=1, le=1_000_000_000)]
    prompt_reserve_per_request: Annotated[int, Field(ge=1, le=10_000_000)]
    max_attempts_per_operation: Annotated[int, Field(ge=1, le=4)] = 1


UsageStatus = Literal["admitted", "complete", "missing", "unknown", "not_dispatched", "over_budget"]


class RequestRecord(VersionedRecord):
    operation: Digest
    client_request_id: _ID
    provider: Identity
    request: ChatRequest
    wire_digest: Digest
    status: UsageStatus = "admitted"
    token_reservation: _Tokens
    provider_request_id: _ID | None = None
    result: ChatResult | None = None
    monetary_coverage: Literal["not_observed"] = "not_observed"

    @model_validator(mode="after")
    def status_and_result(self) -> Self:
        if (self.status in ("complete", "missing", "over_budget")) != (self.result is not None):
            raise ValueError("provider status and result disagree")
        if self.result is not None and self.status in ("complete", "missing"):
            complete = self.result.usage is not None and self.result.usage.complete
            if complete != (self.status == "complete"):
                raise ValueError("provider status and usage completeness disagree")
        return self

    @property
    def token_exposure(self) -> int:
        if self.result is not None and (usage := self.result.usage) is not None:
            if self.status == "complete" and usage.total_tokens is not None:
                return usage.total_tokens
            if self.status == "over_budget":
                known = max(
                    usage.total_tokens or 0,
                    (usage.prompt_tokens or 0) + (usage.completion_tokens or 0),
                )
                return max(self.token_reservation, known)
        return 0 if self.status == "not_dispatched" else self.token_reservation


class ProviderGateway:
    """Record admission before transport dispatch and settle usage once after it returns."""

    def __init__(self, path: Path, provider: ChatTransport, limits: ProviderLimits) -> None:
        self.path = path.absolute()
        self.provider = provider
        self.limits = limits
        check_directory(self.path.parent, create=False)
        with self._transaction(create=True) as db:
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
            settings = json_bytes([encode(limits).decode(), encode(provider.identity).decode()])
            db.execute("INSERT OR IGNORE INTO provider_settings VALUES (1, ?)", (settings,))
            stored = cast(
                tuple[bytes], db.execute("SELECT data FROM provider_settings WHERE id=1").fetchone()
            )
            if stored[0] != settings:
                raise ConfigError("provider ledger limits or transport identity differ")

    @contextmanager
    def _transaction(self, *, create: bool = False) -> Iterator[sqlite3.Connection]:
        for suffix in ("", "-journal", "-wal", "-shm"):
            path = self.path.with_name(self.path.name + suffix)
            if not private_sqlite_file(path) and not suffix and not create:
                raise ArtifactIntegrityError("provider usage ledger is missing")
        mode = "rwc" if create else "rw"
        try:
            connection = sqlite3.connect(
                f"{self.path.as_uri()}?mode={mode}", uri=True, isolation_level=None, timeout=10
            )
            try:
                connection.execute("PRAGMA synchronous=FULL")
                connection.execute("BEGIN IMMEDIATE")
                yield connection
                connection.commit()
            finally:
                connection.close()
        except sqlite3.Error as error:
            raise ArtifactIntegrityError("provider usage ledger transaction failed") from error

    def records(self, operation: str | None = None) -> tuple[RequestRecord, ...]:
        with self._transaction() as db:
            query = "SELECT record, exposure, status FROM provider_requests"
            rows = (
                db.execute(query + " ORDER BY ordinal")
                if operation is None
                else db.execute(query + " WHERE operation=? ORDER BY ordinal", (operation,))
            )
            return tuple(self._decode_row(cast(tuple[bytes, int, str], row)) for row in rows)

    @staticmethod
    def _decode_row(row: tuple[bytes, int, str]) -> RequestRecord:
        record = decode(RequestRecord, row[0])
        if (
            record.token_exposure != row[1]
            or record.status != row[2]
            or digest(record.request.wire()) != record.wire_digest
        ):
            raise ArtifactIntegrityError(
                "provider usage ledger disagrees with its canonical record"
            )
        if record.status == "missing" and record.result is not None:
            usage = record.result.usage
            if usage is not None and usage.underreported_total:
                # Older ledgers accepted these partial totals. Keep their exposure and fence replay.
                return record.model_copy(update={"status": "unknown", "result": None})
        return record

    def prior(self, operation: str) -> RequestRecord:
        records = self.records(operation)
        if not records or records[-1].result is None or records[-1].status == "over_budget":
            raise ArtifactIntegrityError("provider context lacks its settled tool call")
        return records[-1]

    def _admit(self, operation: str, request: ChatRequest, wire: bytes) -> RequestRecord:
        with self._transaction() as db:
            rows = db.execute(
                """SELECT record, exposure, status FROM provider_requests
                   WHERE operation=? ORDER BY ordinal""",
                (operation,),
            ).fetchall()
            previous = [self._decode_row(cast(tuple[bytes, int, str], row)) for row in rows]
            wire_digest = digest(wire)
            if previous:
                last = previous[-1]
                if last.request != request or last.wire_digest != wire_digest:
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
            calls = exposure = 0
            exceeded = False
            for row in db.execute("SELECT record, exposure, status FROM provider_requests"):
                recorded = self._decode_row(cast(tuple[bytes, int, str], row))
                calls += 1
                exposure += recorded.token_exposure
                exceeded = exceeded or recorded.status == "over_budget"
            reservation = self.limits.prompt_reserve_per_request + request.max_completion_tokens
            if (
                exceeded
                or calls >= self.limits.max_calls
                or exposure + reservation > self.limits.max_token_exposure
                or reservation > 10_000_000
            ):
                raise BudgetExceeded("provider call or token exposure budget exhausted")
            record = RequestRecord(
                operation=operation,
                client_request_id="req_" + uuid4().hex,
                provider=self.provider.identity,
                request=request,
                wire_digest=wire_digest,
                token_reservation=reservation,
            )
            db.execute(
                """INSERT INTO provider_requests(client_id, operation, record, exposure, status)
                   VALUES (?, ?, ?, ?, ?)""",
                (record.client_request_id, operation, encode(record), reservation, record.status),
            )
            return record

    def _settle(self, record: RequestRecord) -> None:
        with self._transaction() as db:
            updated = db.execute(
                """UPDATE provider_requests SET record=?, exposure=?, status=?
                   WHERE client_id=? AND status='admitted'""",
                (encode(record), record.token_exposure, record.status, record.client_request_id),
            )
            if updated.rowcount != 1:
                raise ArtifactIntegrityError("provider request was already settled")

    def infer(self, operation: str, request: ChatRequest) -> RequestRecord:
        wire = request.wire()
        admitted = self._admit(operation, request, wire)
        if admitted.status != "admitted":
            return admitted
        reply: TransportReply | None = None
        try:
            reply = self.provider.send(wire, admitted.client_request_id)
            if len(reply.payload) > MAX_WIRE_BYTES:
                raise ValueError("provider response exceeds the byte limit")
            wire_result = _WireResult.model_validate(_json_object(reply.payload))
            message = wire_result.choices[0].message
            usage = (
                TokenUsage.model_validate(wire_result.usage.model_dump())
                if wire_result.usage is not None
                else None
            )
            if usage is not None and usage.underreported_total:
                raise ValueError("provider token totals do not add up")
            if message.tool_calls[0].id in {
                call.id for prior in request.messages for call in prior.tool_calls
            }:
                raise ValueError("provider reused a visible tool call ID")
            result = ChatResult(
                response_id=wire_result.id,
                model=wire_result.model,
                assistant=ChatMessage(
                    role=message.role, content=message.content, tool_calls=tuple(message.tool_calls)
                ),
                usage=usage,
            )
        except ProviderUnavailable:
            self._settle(admitted.model_copy(update={"status": "not_dispatched"}))
            raise
        except (UncertainProviderResult, OSError, ValueError, RecursionError) as error:
            self._settle(
                admitted.model_copy(
                    update={
                        "status": "unknown",
                        "provider_request_id": (
                            reply.provider_request_id
                            if reply
                            else _safe_server_id(error.provider_request_id)
                            if isinstance(error, UncertainProviderResult)
                            else None
                        ),
                    }
                )
            )
            raise UncertainProviderResult(
                "admitted request lacks a valid settled response"
            ) from error
        status: UsageStatus = "complete" if usage is not None and usage.complete else "missing"
        if usage is not None and (
            (usage.prompt_tokens or 0) > self.limits.prompt_reserve_per_request
            or (usage.completion_tokens or 0) > request.max_completion_tokens
            or (usage.total_tokens or 0) > admitted.token_reservation
        ):
            status = "over_budget"
        settled = admitted.model_copy(
            update={
                "status": status,
                "result": result,
                "provider_request_id": reply.provider_request_id,
            }
        )
        self._settle(settled)
        if status == "over_budget":
            raise BudgetExceeded("provider exceeded its configured token reservation")
        return settled


class ProviderPolicy:
    """A normal Continuum policy with provider-visible provenance per session scope."""

    supports_checkpoint = False

    def __init__(
        self,
        gateway: ProviderGateway,
        base: PolicyView,
        *,
        scope: str,
        model: str,
        max_completion_tokens: int = 100,
        prefix: tuple[ChatMessage, ...] | None = None,
    ) -> None:
        if not scope or len(scope) > 128:
            raise ConfigError("provider session scope must be nonempty and bounded")
        if not prefix and base.transcript.receipts:
            raise ConfigError("a nonempty receipt history requires an explicit visible prefix")
        self._gateway = gateway
        self._base = base
        self._scope = scope
        self._model = model
        self._completion_limit = max_completion_tokens
        self._prefix = prefix or (ChatMessage(role="user", content=base.transcript.instruction),)
        descriptor = ChatRequest(
            model=model, max_completion_tokens=max_completion_tokens, messages=self._prefix
        )
        fingerprint = digest(
            json_bytes([identity(descriptor), identity(gateway.provider.identity)])
        )
        self.identity = Identity(name="chat-policy-" + fingerprint[7:23], version=1)

    def _operation(self, view: PolicyView) -> str:
        return digest(json_bytes([self._scope, identity(view)]))

    def _request(self, view: PolicyView) -> ChatRequest:
        past = view.transcript.receipts
        initial = self._base.transcript.receipts
        if (
            view.transcript.instruction != self._base.transcript.instruction
            or past[: len(initial)] != initial
            or view.budget.remaining_actions + len(past) - len(initial)
            != self._base.budget.remaining_actions
        ):
            raise ArtifactIntegrityError("provider view is not a continuation of its visible cut")
        messages = list(self._prefix)
        for index, receipt in enumerate(past[len(initial) :], start=len(initial)):
            if receipt.origin == "policy_selected":
                preceding = PolicyView(
                    transcript=self._base.transcript.model_copy(update={"receipts": past[:index]}),
                    budget=view.budget.model_copy(
                        update={
                            "remaining_actions": view.budget.remaining_actions + len(past) - index,
                        }
                    ),
                )
                request = self._gateway.prior(self._operation(preceding))
                result = request.result
                if (
                    result is None
                    or result.action != receipt.action
                    or request.request.messages != tuple(messages)
                ):
                    raise ArtifactIntegrityError(
                        "tool observation does not match its provider call"
                    )
                messages.extend(
                    (
                        result.assistant,
                        ChatMessage(
                            role="tool",
                            tool_call_id=result.assistant.tool_calls[0].id,
                            content=receipt.observation,
                        ),
                    )
                )
            else:
                messages.append(
                    ChatMessage(
                        role="user",
                        content=json_bytes(
                            {
                                "controller_intervention": receipt.origin,
                                "action": receipt.action.model_dump(mode="json"),
                                "observation": receipt.observation,
                            }
                        ).decode("utf-8"),
                    )
                )
        return ChatRequest(
            model=self._model,
            messages=tuple(messages),
            max_completion_tokens=self._completion_limit,
        )

    def propose(self, view: PolicyView) -> Action:
        record = self._gateway.infer(self._operation(view), self._request(view))
        if record.result is None:
            raise ArtifactIntegrityError("settled provider request lacks its completion")
        return record.result.action
