"""Versioned observations and limited native harness session control."""

import json
import math
import re
import time
from collections.abc import Callable
from typing import Annotated, Literal, Self, cast
from uuid import UUID

from pydantic import Field, StringConstraints, ValidationError, model_validator

from .core.canonical import digest, json_bytes
from .core.errors import ArtifactIntegrityError, CapabilityError, ExecutionError
from .core.models import Digest, Record, VersionedRecord

CODEX_VERSION = "0.145.0"
CLAUDE_VERSION = "2.1.235"
MAX_NATIVE_FRAME_BYTES = 1_048_576
_MAX_FRAMES = 4_096
_ID = re.compile(r"[a-zA-Z0-9_-]{1,128}")
NativeID = Annotated[str, StringConstraints(pattern=r"^[a-zA-Z0-9_-]{1,128}$")]
Status = Literal["inProgress", "completed", "interrupted", "failed"]
_STATUS = ("inProgress", "completed", "interrupted", "failed")
_TokenCount = Annotated[int, Field(ge=0, le=2**63 - 1)]
_JSON = dict[str, object]


def check_codex_version(version: str) -> None:
    if version != CODEX_VERSION:
        raise CapabilityError(f"Codex App Server requires verified CLI version {CODEX_VERSION}")


def _object(value: object) -> _JSON:
    if not isinstance(value, dict):
        raise ArtifactIntegrityError("native frame was missing an object")
    return cast(_JSON, value)


def _object_members(items: list[tuple[str, object]]) -> _JSON:
    result = dict(items)
    if len(result) != len(items):
        raise ValueError("duplicate native object field")
    return result


def _nonfinite(name: str) -> object:
    raise ValueError(f"invalid native number {name}")


def _finite_float(raw: str) -> float:
    number = float(raw)
    if not math.isfinite(number):
        raise ValueError("overflowing native number")
    return number


def decode_native_frame(frame: bytes) -> _JSON:
    if len(frame) > MAX_NATIVE_FRAME_BYTES or not frame.endswith(b"\n"):
        raise ArtifactIntegrityError("native stdio frame exceeded its limit or is incomplete")
    try:
        return _object(
            json.loads(
                frame.decode("utf-8"),
                object_pairs_hook=_object_members,
                parse_constant=_nonfinite,
                parse_float=_finite_float,
            )
        )
    except (ValueError, RecursionError) as error:
        raise ArtifactIntegrityError("invalid native JSONL frame") from error


def _identifier(value: object) -> str:
    if not isinstance(value, str) or _ID.fullmatch(value) is None:
        raise ArtifactIntegrityError("native event contains an invalid identifier")
    return value


def _text(value: object) -> str:
    if not isinstance(value, str) or any(0xD800 <= ord(ch) <= 0xDFFF for ch in value):
        raise ArtifactIntegrityError("native event contains invalid Unicode text")
    return value


class ClaudeTokenCounts(Record):
    input_tokens: _TokenCount
    output_tokens: _TokenCount
    cache_read_input_tokens: _TokenCount
    cache_creation_input_tokens: _TokenCount


class ClaudeObservation(VersionedRecord):
    harness: Literal["claude-code"] = "claude-code"
    cli_version: Literal["2.1.235"] = CLAUDE_VERSION
    session_id: NativeID
    cwd: str
    assistant_digest: Digest
    observed_usage: ClaudeTokenCounts
    status: Literal["completed"] = "completed"


def observe_claude_turn(
    version: str, frames: tuple[bytes, bytes, bytes], *, expected_cwd: str
) -> ClaudeObservation:
    """Project one verified text-only, foreground Claude Code CLI turn."""
    if version != CLAUDE_VERSION:
        raise CapabilityError(f"Claude Code requires verified CLI version {CLAUDE_VERSION}")
    start, assistant, result = (decode_native_frame(frame) for frame in frames)
    session = _text(start.get("session_id"))
    try:
        if str(UUID(session)) != session:
            raise ValueError("noncanonical UUID")
    except ValueError as error:
        raise ArtifactIntegrityError("Claude Code reported an invalid session identity") from error
    if (
        start.get("type") != "system"
        or start.get("subtype") != "init"
        or start.get("cwd") != expected_cwd
        or start.get("claude_code_version") != version
        or start.get("permissionMode") != "default"
        or start.get("tools") != []
        or start.get("mcp_servers") != []
    ):
        raise CapabilityError("Claude Code did not confirm the text-only fixture configuration")
    if assistant.get("session_id") != session or result.get("session_id") != session:
        raise ArtifactIntegrityError("Claude Code events disagree about session identity")
    message = _object(assistant.get("message"))
    raw_content = message.get("content")
    if (
        assistant.get("type") != "assistant"
        or message.get("role") != "assistant"
        or not isinstance(raw_content, list)
    ):
        raise ArtifactIntegrityError("Claude Code did not emit the expected assistant text event")
    content = cast(list[object], raw_content)
    if len(content) != 1:
        raise ArtifactIntegrityError("Claude Code requires one assistant text block")
    block = _object(content[0])
    if block.get("type") != "text":
        raise ArtifactIntegrityError("Claude Code emitted an unsupported assistant block")
    text = _text(block.get("text"))
    if (
        result.get("type") != "result"
        or result.get("subtype") != "success"
        or result.get("is_error") is not False
        or type(result.get("num_turns")) is not int
        or result.get("num_turns") != 1
        or result.get("stop_reason") != "end_turn"
        or result.get("result") != text
    ):
        raise ArtifactIntegrityError("Claude Code did not confirm the completed synthetic turn")
    usage = _object(result.get("usage"))
    try:
        counts = ClaudeTokenCounts.model_validate(
            {key: usage.get(key) for key in ClaudeTokenCounts.model_fields}
        )
    except ValidationError:
        raise ArtifactIntegrityError("Claude Code emitted invalid usage counters") from None
    return ClaudeObservation(
        session_id=session,
        cwd=expected_cwd,
        assistant_digest=digest(text.encode("utf-8")),
        observed_usage=counts,
    )


def _status(value: object) -> Status:
    if value not in _STATUS:
        raise ArtifactIntegrityError("invalid native turn status")
    return value


class NativeTokenCounts(Record):
    """Observed harness counters. These values do not establish provider charges."""

    input_tokens: _TokenCount
    cached_input_tokens: _TokenCount
    output_tokens: _TokenCount
    reasoning_output_tokens: _TokenCount
    total_tokens: _TokenCount

    @classmethod
    def from_wire(cls, value: object) -> Self:
        fields = _object(value)
        try:
            return cls.model_validate(
                {
                    "input_tokens": fields.get("inputTokens"),
                    "cached_input_tokens": fields.get("cachedInputTokens"),
                    "output_tokens": fields.get("outputTokens"),
                    "reasoning_output_tokens": fields.get("reasoningOutputTokens"),
                    "total_tokens": fields.get("totalTokens"),
                }
            )
        except ValidationError:
            raise ArtifactIntegrityError("Codex emitted invalid usage counters") from None


class NativeObservation(VersionedRecord):
    """An allowlisted event projection with message bytes replaced by their digests."""

    harness: Literal["codex-app-server"] = "codex-app-server"
    cli_version: Literal["0.145.0"] = CODEX_VERSION
    sequence: Annotated[int, Field(ge=0)]
    kind: Literal[
        "thread_started", "turn_started", "turn_completed", "item_completed", "token_usage"
    ]
    thread_id: NativeID
    parent_id: NativeID | None = None
    turn_id: NativeID | None = None
    item_id: NativeID | None = None
    item_kind: NativeID | None = None
    message_digest: Digest | None = None
    status: Status | None = None
    last_usage: NativeTokenCounts | None = None
    total_usage: NativeTokenCounts | None = None

    @model_validator(mode="after")
    def check_kind(self) -> Self:
        if (self.kind == "thread_started") != (self.turn_id is None):
            raise ValueError("all non-thread observations require a turn")
        if (self.kind in ("turn_started", "turn_completed")) != (self.status is not None):
            raise ValueError("only turn boundaries carry a turn status")
        if (self.kind == "item_completed") != (self.item_id is not None) or (
            self.item_id is None
        ) != (self.item_kind is None):
            raise ValueError("item observation requires an item identity and kind")
        if self.message_digest is not None and self.item_kind not in (
            "agentMessage",
            "userMessage",
        ):
            raise ValueError("only visible user and assistant messages carry a text digest")
        if self.parent_id is not None and self.kind != "thread_started":
            raise ValueError("only thread creation carries fork provenance")
        if (self.kind == "token_usage") != (self.last_usage is not None) or (
            self.last_usage is None
        ) != (self.total_usage is None):
            raise ValueError("a usage observation requires last and cumulative counters")
        return self


def _message_digest(item: _JSON) -> str | None:
    if item.get("type") == "agentMessage":
        return digest(_text(item.get("text")).encode("utf-8"))
    if item.get("type") == "userMessage":
        content = item.get("content")
        if not isinstance(content, list):
            raise ArtifactIntegrityError("native user message is missing content")
        parts = [_object(part) for part in cast(list[object], content)]
        if all(part.get("type") == "text" for part in parts):
            return digest(json_bytes([_text(part.get("text")) for part in parts]))
    return None


def observe_codex_event(
    message: _JSON, *, sequence: int, owned_threads: frozenset[str]
) -> NativeObservation | None:
    """Project documented notifications only for explicitly owned thread IDs."""
    method = message.get("method")
    if method not in (
        "thread/started",
        "turn/started",
        "turn/completed",
        "item/completed",
        "thread/tokenUsage/updated",
    ):
        return None
    if "id" in message:
        raise ArtifactIntegrityError("server requests cannot be projected as notifications")
    params = _object(message.get("params"))
    if method == "thread/started":
        thread = _object(params.get("thread"))
        thread_id = _identifier(thread.get("id"))
        if thread_id not in owned_threads:
            return None
        parent = thread.get("forkedFromId")
        return NativeObservation(
            sequence=sequence,
            kind="thread_started",
            thread_id=thread_id,
            parent_id=_identifier(parent) if parent is not None else None,
        )
    thread_id = _identifier(params.get("threadId"))
    if thread_id not in owned_threads:
        return None
    if method in ("turn/started", "turn/completed"):
        turn = _object(params.get("turn"))
        return NativeObservation(
            sequence=sequence,
            kind="turn_started" if method == "turn/started" else "turn_completed",
            thread_id=thread_id,
            turn_id=_identifier(turn.get("id")),
            status=_status(turn.get("status")),
        )
    turn_id = _identifier(params.get("turnId"))
    if method == "item/completed":
        item = _object(params.get("item"))
        return NativeObservation(
            sequence=sequence,
            kind="item_completed",
            thread_id=thread_id,
            turn_id=turn_id,
            item_id=_identifier(item.get("id")),
            item_kind=_identifier(item.get("type")),
            message_digest=_message_digest(item),
        )
    usage = _object(params.get("tokenUsage"))
    return NativeObservation(
        sequence=sequence,
        kind="token_usage",
        thread_id=thread_id,
        turn_id=turn_id,
        last_usage=NativeTokenCounts.from_wire(usage.get("last")),
        total_usage=NativeTokenCounts.from_wire(usage.get("total")),
    )


class NativeThread(Record):
    thread_id: NativeID
    parent_id: NativeID | None = None
    cwd: Annotated[str, StringConstraints(min_length=1, max_length=1024)]
    ephemeral: bool


class NativeTurn(Record):
    thread_id: NativeID
    turn_id: NativeID
    status: Status
    assistant_digests: tuple[Digest, ...]
    observed_usage: NativeTokenCounts | None = None


class NativeProtocolError(ExecutionError):
    """A connection did not satisfy the versioned native protocol."""


class CodexAppServer:
    """Bounded serial client for a caller-isolated 0.145.0 stdio connection."""

    def __init__(
        self,
        cli_version: str,
        write_frame: Callable[[bytes], None],
        read_frame: Callable[[float], bytes],
        *,
        provider: str,
        allowed_cwds: frozenset[str],
    ) -> None:
        check_codex_version(cli_version)
        if not allowed_cwds or not provider:
            raise CapabilityError("native provider and disposable working directories are required")
        self._write = write_frame
        self._read = read_frame
        self._provider = provider
        self._allowed_cwds = allowed_cwds
        self._threads: dict[str, NativeThread] = {}
        self._events: list[NativeObservation] = []
        self._next_id = 1
        self._frames = 0
        self._ready = False

    @property
    def observations(self) -> tuple[NativeObservation, ...]:
        return tuple(self._events)

    def _receive(self, deadline: float) -> _JSON:
        self._frames += 1
        if self._frames > _MAX_FRAMES or time.monotonic() >= deadline:
            raise NativeProtocolError("native protocol time or frame budget exhausted")
        return decode_native_frame(self._read(deadline))

    def _observe(self, frame: _JSON) -> None:
        if "id" in frame and "method" in frame:
            raise CapabilityError(
                "server tool and approval requests are outside the verified client"
            )
        observation = observe_codex_event(
            frame, sequence=len(self._events), owned_threads=frozenset(self._threads)
        )
        if observation is not None:
            self._events.append(observation)

    def _request(self, method: str, params: _JSON, deadline: float) -> _JSON:
        request_id = self._next_id
        self._next_id += 1
        self._write(json_bytes({"id": request_id, "method": method, "params": params}) + b"\n")
        while True:
            frame = self._receive(deadline)
            if type(frame.get("id")) is int and frame["id"] == request_id and "method" not in frame:
                if "error" in frame:
                    error = _object(frame.get("error"))
                    code = error.get("code")
                    if type(code) is not int:
                        raise ArtifactIntegrityError("invalid native JSON-RPC error code")
                    raise NativeProtocolError(f"{method} was rejected (JSON-RPC {code})")
                return _object(frame.get("result"))
            if "id" in frame and "method" not in frame:
                raise ArtifactIntegrityError("unexpected native response identity")
            self._observe(frame)

    def initialize(self) -> None:
        if self._ready:
            raise NativeProtocolError("native connection has already been initialized")
        self._request(
            "initialize",
            {"clientInfo": {"name": "continuum", "title": "Continuum fixture", "version": "0.1.0"}},
            time.monotonic() + 15,
        )
        self._write(json_bytes({"method": "initialized", "params": {}}) + b"\n")
        self._ready = True

    def _validate_cwd(self, cwd: str) -> None:
        if not self._ready:
            raise NativeProtocolError("native connection must be initialized first")
        if cwd not in self._allowed_cwds:
            raise CapabilityError("native workspace is outside the authorized fixture directories")

    def _thread_result(
        self, response: _JSON, cwd: str, parent_id: str | None
    ) -> tuple[NativeThread, tuple[Digest, ...]]:
        native = _object(response.get("thread"))
        if (
            native.get("cwd") != cwd
            or native.get("forkedFromId") != parent_id
            or native.get("modelProvider") != self._provider
            or response.get("approvalPolicy") != "never"
            or _object(response.get("sandbox")).get("type") != "readOnly"
            or native.get("ephemeral") is not (parent_id is not None)
        ):
            raise ArtifactIntegrityError("native thread workspace, lineage or permissions changed")
        thread_id = _identifier(native.get("id"))
        if thread_id in self._threads:
            raise ArtifactIntegrityError("native server reused an owned thread identifier")
        history = _history_digests(native.get("turns"))
        thread = NativeThread(
            thread_id=thread_id,
            parent_id=parent_id,
            cwd=cwd,
            ephemeral=parent_id is not None,
        )
        return thread, history

    def start(self, cwd: str) -> NativeThread:
        self._validate_cwd(cwd)
        result = self._request(
            "thread/start",
            {
                "cwd": cwd,
                "modelProvider": self._provider,
                "sandbox": "read-only",
                "approvalPolicy": "never",
                "ephemeral": False,
            },
            time.monotonic() + 15,
        )
        thread, history = self._thread_result(result, cwd, None)
        if history:
            raise ArtifactIntegrityError("fresh native thread already contains history")
        self._threads[thread.thread_id] = thread
        return thread

    def _owned(self, thread: NativeThread) -> None:
        if self._threads.get(thread.thread_id) != thread:
            raise CapabilityError("thread is outside this native connection's owned history")

    def history(self, thread: NativeThread) -> tuple[Digest, ...]:
        self._owned(thread)
        result = self._request(
            "thread/read",
            {"threadId": thread.thread_id, "includeTurns": True},
            time.monotonic() + 15,
        )
        native = _object(result.get("thread"))
        if (
            native.get("id") != thread.thread_id
            or native.get("cwd") != thread.cwd
            or native.get("forkedFromId") != thread.parent_id
            or native.get("ephemeral") is not thread.ephemeral
            or native.get("modelProvider") != self._provider
        ):
            raise ArtifactIntegrityError(
                "native history was returned for the wrong workspace or thread"
            )
        return _history_digests(native.get("turns"))

    def fork(self, parent: NativeThread, cwd: str) -> NativeThread:
        self._owned(parent)
        self._validate_cwd(cwd)
        if cwd in {thread.cwd for thread in self._threads.values()}:
            raise CapabilityError("a fork requires an independent unused workspace")
        expected = self.history(parent)
        if not expected:
            raise CapabilityError("the parent needs a completed visible turn before forking")
        result = self._request(
            "thread/fork",
            {
                "threadId": parent.thread_id,
                "cwd": cwd,
                "modelProvider": self._provider,
                "sandbox": "read-only",
                "approvalPolicy": "never",
                "ephemeral": True,
            },
            time.monotonic() + 15,
        )
        fork, inherited = self._thread_result(result, cwd, parent.thread_id)
        if inherited != expected:
            raise ArtifactIntegrityError(
                "native fork did not preserve its verified visible history"
            )
        self._threads[fork.thread_id] = fork
        return fork

    def turn(self, thread: NativeThread, prompt: str) -> NativeTurn:
        self._owned(thread)
        if not prompt or len(_text(prompt).encode("utf-8")) > 8_192:
            raise CapabilityError("native fixture turns require a bounded plain-text prompt")
        deadline = time.monotonic() + 25
        before = len(self._events)
        result = self._request(
            "turn/start",
            {"threadId": thread.thread_id, "input": [{"type": "text", "text": prompt}]},
            deadline,
        )
        turn_id = _identifier(_object(result.get("turn")).get("id"))
        index = before
        messages: list[str] = []
        usage = None
        started = False
        seen_items: set[str] = set()
        while True:
            if index == len(self._events):
                self._observe(self._receive(deadline))
                continue
            event = self._events[index]
            index += 1
            if event.thread_id != thread.thread_id or event.turn_id != turn_id:
                continue
            if event.kind == "turn_started":
                if started or event.status != "inProgress":
                    raise ArtifactIntegrityError("invalid native turn start ordering")
                started = True
                continue
            if not started:
                raise ArtifactIntegrityError("native turn output preceded its start boundary")
            if event.item_id is not None:
                if event.item_id in seen_items:
                    raise ArtifactIntegrityError("native turn repeated a completed item")
                seen_items.add(event.item_id)
            if event.kind == "item_completed" and event.item_kind == "agentMessage":
                if event.message_digest is None:
                    raise ArtifactIntegrityError(
                        "native agent completed a message without visible text"
                    )
                messages.append(event.message_digest)
            if event.kind == "token_usage":
                usage = event.last_usage
            if event.kind == "turn_completed" and event.status is not None:
                if event.status == "inProgress":
                    raise ArtifactIntegrityError("native turn completion has an active status")
                return NativeTurn(
                    thread_id=thread.thread_id,
                    turn_id=turn_id,
                    status=event.status,
                    assistant_digests=tuple(messages),
                    observed_usage=usage,
                )


def _history_digests(value: object) -> tuple[Digest, ...]:
    if not isinstance(value, list):
        raise ArtifactIntegrityError("native thread lacks its visible turn projection")
    result: list[str] = []
    for raw_turn in cast(list[object], value):
        turn = _object(raw_turn)
        items = turn.get("items")
        if turn.get("status") != "completed" or not isinstance(items, list):
            raise CapabilityError("native history is only supported at completed visible turns")
        visible: list[tuple[str, str]] = []
        for raw_item in cast(list[object], items):
            item = _object(raw_item)
            kind = item.get("type")
            if kind not in ("userMessage", "agentMessage"):
                raise CapabilityError("this native fixture supports text-only turn histories")
            text_digest = _message_digest(item)
            if text_digest is None:
                raise CapabilityError("this native fixture requires plain-text history")
            visible.append((kind, text_digest))
        if not visible:
            raise ArtifactIntegrityError("native completed turn lacks visible items")
        result.append(digest(json_bytes((_identifier(turn.get("id")), visible))))
    return tuple(result)
