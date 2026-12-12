from collections import deque
from pathlib import Path

import pytest

from continuum.cas import WorkspaceManifest
from continuum.core.canonical import decode, digest, encode, json_bytes
from continuum.core.errors import ArtifactIntegrityError, CapabilityError
from continuum.native import (
    CLAUDE_VERSION,
    MAX_NATIVE_FRAME_BYTES,
    ClaudeObservation,
    CodexAppServer,
    NativeObservation,
    NativeProtocolError,
    NativeThread,
    decode_native_frame,
    observe_claude_turn,
    observe_codex_event,
)

_SESSION = "e6676e98-6c11-4a7e-a5cb-595d8792e84b"
_CLAUDE_CWD = "/work/fixture"
_EVIDENCE = Path(__file__).resolve().parents[1] / "docs/architecture/evidence/m7"


def _claude_frames():
    return (
        {
            "type": "system",
            "subtype": "init",
            "session_id": _SESSION,
            "cwd": _CLAUDE_CWD,
            "claude_code_version": CLAUDE_VERSION,
            "permissionMode": "default",
            "tools": [],
            "mcp_servers": [],
        },
        {
            "type": "assistant",
            "session_id": _SESSION,
            "message": {
                "role": "assistant",
                "content": [{"type": "text", "text": "synthetic assistant answer"}],
            },
        },
        {
            "type": "result",
            "subtype": "success",
            "session_id": _SESSION,
            "is_error": False,
            "num_turns": 1,
            "stop_reason": "end_turn",
            "result": "synthetic assistant answer",
            "total_cost_usd": 0.000057,
            "usage": {
                "input_tokens": 4,
                "output_tokens": 3,
                "cache_read_input_tokens": 0,
                "cache_creation_input_tokens": 0,
                "service_tier": "standard",
            },
        },
    )


def _observe_claude(frames, version=CLAUDE_VERSION):
    return observe_claude_turn(
        version, tuple(json_bytes(frame) + b"\n" for frame in frames), expected_cwd=_CLAUDE_CWD
    )


def test_claude_observation_redacts_text_and_excludes_estimated_cost():
    result = _observe_claude(_claude_frames())
    assert result.session_id == _SESSION
    assert result.assistant_digest == digest(b"synthetic assistant answer")
    assert result.observed_usage.input_tokens == 4
    stored = encode(result)
    assert b"synthetic assistant answer" not in stored
    assert b"cost" not in stored
    assert b"service_tier" not in stored


@pytest.mark.parametrize(
    ("index", "field", "value"),
    [
        (0, "cwd", "/work/other"),
        (0, "tools", ["Bash"]),
        (0, "mcp_servers", [{"name": "untrusted"}]),
        (0, "claude_code_version", "0.0.1"),
        (0, "permissionMode", "bypassPermissions"),
    ],
)
def test_claude_refuses_an_unverified_runtime_configuration(index, field, value):
    frames = _claude_frames()
    frames[index][field] = value
    with pytest.raises(CapabilityError):
        _observe_claude(frames)


@pytest.mark.parametrize(
    ("index", "field", "value"),
    [
        (0, "session_id", "invalid"),
        (1, "session_id", "8d9c6a3c-714f-4dbd-951d-af3eaff631a9"),
        (1, "message", {"role": "assistant", "content": [{"type": "tool_use"}]}),
        (2, "subtype", "error_during_execution"),
        (2, "num_turns", True),
        (2, "result", "different answer"),
        (2, "usage", {"input_tokens": 4, "output_tokens": "3"}),
    ],
)
def test_claude_rejects_inconsistent_native_event_sequences(index, field, value):
    frames = _claude_frames()
    frames[index][field] = value
    with pytest.raises(ArtifactIntegrityError):
        _observe_claude(frames)


def test_claude_rejects_other_cli_versions():
    with pytest.raises(CapabilityError, match=CLAUDE_VERSION):
        _observe_claude(_claude_frames(), version="2.1.234")


def _reply(request_id, **fields):
    return {"id": request_id, "result": fields}


def _event(method, **params):
    return {"method": method, "params": params}


def _thread(thread_id="parent", cwd="/fixture/parent", parent_id=None, turns=()):
    return {
        "id": thread_id,
        "cwd": cwd,
        "modelProvider": "fixture",
        "forkedFromId": parent_id,
        "ephemeral": parent_id is not None,
        "turns": list(turns),
    }


def _thread_reply(request_id, thread):
    return _reply(request_id, thread=thread, sandbox={"type": "readOnly"}, approvalPolicy="never")


def _turn(turn_id="turn1", *, status="completed", items=()):
    return {"id": turn_id, "status": status, "items": list(items)}


def _assistant(text="fixture text"):
    return {"id": "item1", "type": "agentMessage", "text": text}


class _MockWire:
    def __init__(self, frames):
        self._frames = deque(json_bytes(frame) + b"\n" for frame in frames)
        self.sent = []

    def write(self, frame):
        self.sent.append(decode_native_frame(frame))

    def read(self, _deadline):
        if not self._frames:
            raise NativeProtocolError("mock stdio is closed")
        return self._frames.popleft()

    def client(self, version="0.145.0"):
        return CodexAppServer(
            version,
            self.write,
            self.read,
            provider="fixture",
            allowed_cwds=frozenset(("/fixture/parent", "/fixture/branch")),
        )


def _startup():
    return [_reply(1), _thread_reply(2, _thread())]


def test_rejects_unverified_cli_versions():
    with pytest.raises(CapabilityError, match="0.145.0"):
        _MockWire([]).client("0.177.1")


@pytest.mark.parametrize(
    "frame",
    [
        b'{"id":1,"id":2}\n',
        b'{"id":NaN}\n',
        b'{"id":1e9999}\n',
        b'{"id":1}',
        b"[]\n",
        b"{}\xff\n",
        pytest.param(b" " * MAX_NATIVE_FRAME_BYTES + b"\n", id="over-size-limit"),
    ],
)
def test_rejects_ambiguous_invalid_or_unbounded_native_frames(frame):
    with pytest.raises(ArtifactIntegrityError):
        decode_native_frame(frame)


def test_projects_only_owned_thread_metadata_and_redacts_visible_text():
    message = _event(
        "item/completed",
        threadId="parent",
        turnId="turn1",
        item=_assistant("synthetic private text"),
    )
    assert observe_codex_event(message, sequence=0, owned_threads=frozenset()) is None
    observed = observe_codex_event(message, sequence=0, owned_threads=frozenset({"parent"}))
    assert observed.message_digest == digest(b"synthetic private text")
    assert b"synthetic private text" not in encode(observed)
    assert (
        observe_codex_event(
            _event("rawResponse/completed", usage={"private": "data"}),
            sequence=1,
            owned_threads=frozenset({"parent"}),
        )
        is None
    )


def test_copies_verified_completed_history_and_reports_observed_usage():
    history = (_turn(items=(_assistant(),)),)
    usage = {
        "inputTokens": 4,
        "cachedInputTokens": 0,
        "outputTokens": 3,
        "reasoningOutputTokens": 0,
        "totalTokens": 7,
    }
    wire = _MockWire(
        [
            *_startup(),
            _event("thread/started", thread=_thread()),
            _reply(3, turn=_turn(status="inProgress")),
            _event("turn/started", threadId="parent", turn=_turn(status="inProgress")),
            _event("item/completed", threadId="parent", turnId="turn1", item=_assistant()),
            _event(
                "thread/tokenUsage/updated",
                threadId="parent",
                turnId="turn1",
                tokenUsage={"last": usage, "total": usage},
            ),
            _event("turn/completed", threadId="parent", turn=_turn()),
            _reply(4, thread=_thread(turns=history)),
            _thread_reply(5, _thread("child", "/fixture/branch", "parent", history)),
        ]
    )
    app = wire.client()
    app.initialize()
    parent = app.start("/fixture/parent")
    result = app.turn(parent, "fixture prompt")
    child = app.fork(parent, "/fixture/branch")
    assert child.parent_id == parent.thread_id
    assert child.ephemeral is True
    assert result.status == "completed"
    assert result.assistant_digests == (digest(b"fixture text"),)
    assert result.observed_usage.total_tokens == 7
    assert [event.sequence for event in app.observations] == list(range(5))
    assert wire.sent[-1]["params"]["threadId"] == parent.thread_id


@pytest.mark.parametrize("alter", ["history", "cwd", "parent", "provider", "sandbox"])
def test_rejects_invalid_native_fork_state(alter):
    source = (_turn(items=(_assistant(),)),)
    child = _thread("child", "/fixture/branch", "parent", source)
    reply = _thread_reply(4, child)
    if alter == "history":
        child["turns"] = [_turn(items=(_assistant("different"),))]
    elif alter == "cwd":
        child["cwd"] = "/fixture/parent"
    elif alter == "parent":
        child["forkedFromId"] = "elsewhere"
    elif alter == "provider":
        child["modelProvider"] = "other"
    else:
        reply["result"]["sandbox"] = {"type": "workspaceWrite"}
    wire = _MockWire([*_startup(), _reply(3, thread=_thread(turns=source)), reply])
    app = wire.client()
    app.initialize()
    parent = app.start("/fixture/parent")
    with pytest.raises(ArtifactIntegrityError, match="history|permissions"):
        app.fork(parent, "/fixture/branch")


def test_missing_usage_and_interrupted_completion_remain_explicit():
    wire = _MockWire(
        [
            *_startup(),
            _reply(3, turn=_turn(status="inProgress")),
            _event("turn/started", threadId="parent", turn=_turn(status="inProgress")),
            _event("turn/completed", threadId="parent", turn=_turn(status="interrupted")),
        ]
    )
    app = wire.client()
    app.initialize()
    result = app.turn(app.start("/fixture/parent"), "fixture prompt")
    assert result.status == "interrupted"
    assert result.observed_usage is None


def test_blocks_foreign_threads_unsupported_forks_and_tool_approvals():
    wire = _MockWire(
        [
            *_startup(),
            _reply(3, thread=_thread()),
            _reply(4, turn=_turn(status="inProgress")),
            {"id": "tool1", "method": "item/commandExecution/requestApproval", "params": {}},
        ]
    )
    app = wire.client()
    app.initialize()
    parent = app.start("/fixture/parent")
    with pytest.raises(CapabilityError, match="outside this"):
        app.history(NativeThread(thread_id="unknown", cwd=parent.cwd, ephemeral=False))
    with pytest.raises(CapabilityError, match="independent"):
        app.fork(parent, parent.cwd)
    with pytest.raises(CapabilityError, match="completed visible turn"):
        app.fork(parent, "/fixture/branch")
    with pytest.raises(CapabilityError, match="approval"):
        app.turn(parent, "fixture prompt")
    assert not any(frame.get("id") == "tool1" for frame in wire.sent)


def test_rejects_turn_completion_without_start_notification():
    wire = _MockWire(
        [
            *_startup(),
            _reply(3, turn=_turn(status="inProgress")),
            _event("turn/completed", threadId="parent", turn=_turn()),
        ]
    )
    app = wire.client()
    app.initialize()
    parent = app.start("/fixture/parent")
    with pytest.raises(ArtifactIntegrityError, match="preceded"):
        app.turn(parent, "fixture prompt")


def test_retained_codex_native_evidence_binds_threads_and_workspace():
    report = decode_native_frame((_EVIDENCE / "codex-report.json").read_bytes() + b"\n")
    observations = [
        decode(NativeObservation, frame)
        for frame in (_EVIDENCE / "codex-observations.jsonl").read_bytes().splitlines()
    ]
    assert [item.sequence for item in observations] == list(range(20))
    source = report["source"]["thread_id"]
    original, alternative = report["original"], report["alternative"]
    assert original["thread"]["parent_id"] == alternative["thread"]["parent_id"] == source
    assert original["inherited_history"] == alternative["inherited_history"]
    assert (original["reward"], alternative["reward"]) == (0, 1)
    assert (report["workspace_byte_isolation"], report["paid_calls"]) == (True, 0)
    assert {item.thread_id for item in observations if item.status == "completed"} == {
        source,
        original["thread"]["thread_id"],
        alternative["thread"]["thread_id"],
    }
    manifest = (_EVIDENCE / "codex-workspace-manifest.json").read_bytes()
    assert digest(manifest) == report["workspace_digest"]
    (entry,) = decode(WorkspaceManifest, manifest).entries
    assert entry.path == "orders.csv" and entry.blob is not None
    assert entry.blob.digest == digest((_EVIDENCE / "codex-orders.csv").read_bytes())


def test_retained_claude_native_evidence_matches_both_distinct_sessions():
    report = decode_native_frame((_EVIDENCE / "claude-report.json").read_bytes() + b"\n")
    source, alternative = [
        decode(ClaudeObservation, frame)
        for frame in (_EVIDENCE / "claude-observations.jsonl").read_bytes().splitlines()
    ]
    assert source.session_id != alternative.session_id
    assert source.session_id == report["source"]["session_id"]
    assert alternative.session_id == report["alternative"]["session_id"]
    assert report["mock_user_history"][0] == report["mock_user_history"][1][:-1]
    assert report["paid_calls"] == 0
