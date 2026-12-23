import json
import sqlite3
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Event, Thread

import pytest
from pydantic import SecretStr, ValidationError

from continuum.backends.workspace import WorkspaceBackend
from continuum.checkpoints import CheckpointStore, capture, restore
from continuum.core.canonical import digest, encode, json_bytes
from continuum.core.errors import (
    ArtifactIntegrityError,
    BudgetExceeded,
    CapabilityError,
    ConfigError,
)
from continuum.core.models import (
    Action,
    Budget,
    CaptureRequest,
    FrozenTerminalState,
    PolicyView,
    Transcript,
)
from continuum.fixture import TASK, ReportEvaluator
from continuum.inference import (
    ChatCompletionsHTTP,
    ChatMessage,
    ChatRequest,
    MockChatTransport,
    ProviderGateway,
    ProviderLimits,
    ProviderPolicy,
    ProviderUnavailable,
    TransportReply,
    UncertainProviderResult,
)
from continuum.m5_fixture import mock_completion, run_adapter_fixtures, write_swg_report_pack
from continuum.runtime import Session
from continuum.swg import SWG_REVISION, import_swg_pack, open_swg_import, run_swg_report_fixture

MODEL = "fixture-chat-v1"
USAGE = {"prompt_tokens": 45, "completion_tokens": 5, "total_tokens": 50}
REQUEST = ChatRequest(
    model=MODEL, max_completion_tokens=10, messages=(ChatMessage(role="user", content=TASK),)
)


def limits(cap=220, max_attempts=2):
    return ProviderLimits(
        max_calls=6,
        max_token_exposure=cap,
        prompt_reserve_per_request=100,
        max_attempts_per_operation=max_attempts,
    )


def operation(text):
    return digest(text.encode())


def test_normal_provider_session_and_matched_swg_continuations(tmp_path):
    output = tmp_path / "m5"
    report = run_adapter_fixtures(output)
    assert report.swg_source_revision == SWG_REVISION
    assert [(sample.task_id, sample.reward) for sample in report.swg_outcomes] == [
        ("repair-original", 0),
        ("repair-original", 0),
        ("repair-alternative", 1),
        ("repair-alternative", 1),
        ("failure-original", 0),
        ("failure-original", 0),
        ("failure-submit", 0),
        ("failure-submit", 0),
    ]
    swg_store = CheckpointStore(output / "swg-import")
    terminal = swg_store.get(FrozenTerminalState, report.swg_outcomes[2].terminal)
    assert terminal.transcript.receipts[0].observation == "quantity\n2\n3\n7\n"
    assert terminal.transcript.receipts[1].origin == "forced_alternative"
    assert terminal.transcript.receipts[2].origin == "policy_selected"
    assert ReportEvaluator().evaluate(terminal) == 1
    provider = report.provider
    assert (
        provider.reward,
        provider.dispatches,
        provider.complete_usage,
        provider.missing_usage,
    ) == (
        1,
        3,
        2,
        1,
    )
    db = ProviderGateway(
        output / "provider" / "provider-usage.sqlite3",
        MockChatTransport(()),
        ProviderLimits(max_calls=3, max_token_exposure=3300, prompt_reserve_per_request=1000),
    )
    first, second, third = db.records()
    assert first.provider_request_id == "provider-request-1"
    assert first.result.response_id == "completion-1"
    assert first.client_request_id.startswith("req_")
    assert len({entry.client_request_id for entry in (first, second, third)}) == 3
    assert [message.role for message in third.request.messages] == [
        "user",
        "assistant",
        "tool",
        "assistant",
        "tool",
    ]
    assert second.request.messages[1].tool_calls[0].id == "tool-call-1"
    assert second.request.messages[2].tool_call_id == "tool-call-1"
    assert second.request.messages[2].content == "Order quantities: 2, 3, 7"
    assert third.request.messages[4].tool_call_id == "tool-call-2"
    assert third.request.messages[4].content == "Wrote report.csv"
    assert third.status == "missing"
    assert all(record.monetary_coverage == "not_observed" for record in db.records())
    assert provider.token_exposure == 1220


def test_forced_observation_has_controller_provenance_and_no_fabricated_tool_call(tmp_path):
    transport = MockChatTransport([mock_completion(Action(kind="submit"), 1, usage=USAGE)])
    gateway = ProviderGateway(tmp_path / "meter.sqlite", transport, limits())
    view = PolicyView(transcript=Transcript(instruction=TASK), budget=Budget(remaining_actions=2))
    policy = ProviderPolicy(
        gateway, view, scope="forced-fixture", model=MODEL, max_completion_tokens=10
    )
    with Session(WorkspaceBackend(tmp_path).prepare(), policy, view) as session:
        session.force(Action(kind="write_report", method="sum"), "forced_alternative")
        terminal = session.continue_to_terminal()
    assert ReportEvaluator().evaluate(terminal) == 1
    wire = json.loads(transport.requests[0][1])
    intervention = wire["messages"][1]
    assert intervention["role"] == "user"
    assert json.loads(intervention["content"]) == {
        "controller_intervention": "forced_alternative",
        "action": {"kind": "write_report", "method": "sum"},
        "observation": "Wrote report.csv",
    }
    assert all(message["role"] != "tool" for message in wire["messages"])


def test_provider_policy_refuses_unbound_checkpoint_context(tmp_path):
    gateway = ProviderGateway(
        tmp_path / "meter.sqlite",
        MockChatTransport([mock_completion(Action(kind="inspect"), 1, usage=USAGE)]),
        limits(),
    )
    view = PolicyView(transcript=Transcript(instruction=TASK), budget=Budget(remaining_actions=2))
    policy = ProviderPolicy(gateway, view, scope="capture", model=MODEL, max_completion_tokens=10)
    backend = WorkspaceBackend(tmp_path)
    store = CheckpointStore(tmp_path / "artifacts")
    with Session(backend.prepare(), policy, view) as session:
        decision = session.propose()
        with pytest.raises(CapabilityError, match="context outside"):
            capture(
                store,
                session,
                decision,
                backend,
                CaptureRequest(required=("workspace",)),
                experiment_id="exp_" + "a" * 32,
                proposal_event=operation("event"),
                config_digest=operation("config"),
                evaluator=ReportEvaluator().identity,
            )
    with pytest.raises(CapabilityError, match="context outside"):
        restore(store, operation("checkpoint"), backend, policy)
    assert not store.root.exists()


def test_retries_bound_dispatch_and_reopened_operation_reuses_its_own_receipt(tmp_path):
    query = operation("known-rejection")
    reply = mock_completion(Action(kind="inspect"), 1, usage=USAGE)
    transport = MockChatTransport([ProviderUnavailable("before dispatch"), reply])
    path = tmp_path / "meter.sqlite"
    gateway = ProviderGateway(path, transport, limits())
    with pytest.raises(ProviderUnavailable):
        gateway.infer(query, REQUEST)
    known = gateway.infer(query, REQUEST)
    assert [record.status for record in gateway.records()] == ["not_dispatched", "complete"]
    assert gateway.records()[0].token_exposure == 0
    assert transport.requests[0][0] != transport.requests[1][0]
    assert gateway.infer(query, REQUEST) == known
    restarted = ProviderGateway(path, MockChatTransport([]), limits())
    assert restarted.infer(query, REQUEST) == known
    with pytest.raises(ArtifactIntegrityError, match="different request"):
        restarted.infer(query, REQUEST.model_copy(update={"model": "different"}))
    assert len(transport.requests) == 2


@pytest.mark.parametrize("total_tokens", (None, 46))
def test_partial_usage_retains_reservation_and_overreport_blocks_admission(tmp_path, total_tokens):
    usage = {"prompt_tokens": 45}
    if total_tokens is not None:
        usage["total_tokens"] = total_tokens
    transport = MockChatTransport(
        [
            mock_completion(Action(kind="inspect"), 1, usage=usage),
            mock_completion(
                Action(kind="inspect"),
                2,
                usage={
                    "prompt_tokens": 110,
                    "completion_tokens": 3,
                    "total_tokens": 113,
                },
            ),
        ]
    )
    gateway = ProviderGateway(tmp_path / "meter.sqlite", transport, limits())
    partial = gateway.infer(operation("partial"), REQUEST)
    assert partial.status == "missing"
    assert partial.result.usage.prompt_tokens == 45
    assert partial.result.usage.total_tokens == total_tokens
    assert partial.token_exposure == 110
    with pytest.raises(BudgetExceeded, match="exceeded"):
        gateway.infer(operation("over"), REQUEST)
    assert gateway.records()[1].token_exposure == 113
    with pytest.raises(BudgetExceeded):
        gateway.infer(operation("later"), REQUEST)
    assert len(transport.requests) == 2


@pytest.mark.parametrize("known_count", ("prompt_tokens", "completion_tokens"))
def test_partial_usage_cannot_report_less_than_known_tokens(tmp_path, known_count):
    reply = mock_completion(Action(kind="inspect"), 1, usage={known_count: 9, "total_tokens": 4})
    transport = MockChatTransport([reply])
    path = tmp_path / "meter.sqlite"
    query = operation("invalid-partial-total")
    gateway = ProviderGateway(path, transport, limits(cap=110))

    with pytest.raises(UncertainProviderResult, match="lacks a valid settled response"):
        gateway.infer(query, REQUEST)

    restarted_transport = MockChatTransport([])
    restarted = ProviderGateway(path, restarted_transport, limits(cap=110))
    (record,) = restarted.records(query)
    assert record.status == "unknown"
    assert record.result is None
    assert record.provider_request_id == reply.provider_request_id
    assert record.token_exposure == record.token_reservation == 110
    with pytest.raises(UncertainProviderResult, match="cannot be safely retried"):
        restarted.infer(query, REQUEST)
    with pytest.raises(BudgetExceeded, match="token exposure budget exhausted"):
        restarted.infer(operation("another"), REQUEST)
    assert len(transport.requests) == 1
    assert restarted_transport.requests == []


def test_legacy_underreported_partial_usage_keeps_reservation_without_replay(tmp_path):
    reply = mock_completion(Action(kind="inspect"), 1, usage={"prompt_tokens": 9})
    transport = MockChatTransport([reply])
    path = tmp_path / "meter.sqlite"
    query = operation("legacy-partial-total")
    gateway = ProviderGateway(path, transport, limits(cap=110))
    record = gateway.infer(query, REQUEST)
    result = record.result
    assert result is not None and result.usage is not None
    legacy_usage = result.usage.model_copy(update={"total_tokens": 4})
    legacy_result = result.model_copy(update={"usage": legacy_usage})
    legacy_record = encode(record.model_copy(update={"result": legacy_result}))
    with closing(sqlite3.connect(path)) as db, db:
        db.execute("UPDATE provider_requests SET record=?", (legacy_record,))

    restarted = ProviderGateway(path, transport, limits(cap=110))
    (restored,) = restarted.records()
    assert restored.status == "unknown"
    assert restored.result is None
    assert restored.provider_request_id == reply.provider_request_id
    assert restored.token_exposure == restored.token_reservation == 110
    with pytest.raises(ArtifactIntegrityError, match="lacks its settled tool call"):
        restarted.prior(query)
    with pytest.raises(UncertainProviderResult, match="cannot be safely retried"):
        restarted.infer(query, REQUEST)
    with pytest.raises(BudgetExceeded, match="token exposure budget exhausted"):
        restarted.infer(operation("another"), REQUEST)
    assert len(transport.requests) == 1
    with closing(sqlite3.connect(path)) as db:
        assert db.execute("SELECT record FROM provider_requests").fetchone() == (legacy_record,)


def test_malformed_result_keeps_provider_request_id_and_is_never_retried(tmp_path):
    transport = MockChatTransport(
        [TransportReply(payload=b'{"choices": [', provider_request_id="known-request")]
    )
    gateway = ProviderGateway(tmp_path / "meter.sqlite", transport, limits(cap=110))
    target = operation("broken-response")
    with pytest.raises(UncertainProviderResult):
        gateway.infer(target, REQUEST)
    (record,) = gateway.records()
    assert record.status == "unknown"
    assert record.provider_request_id == "known-request"
    assert record.token_exposure == 110
    with pytest.raises(UncertainProviderResult, match="cannot be safely retried"):
        gateway.infer(target, REQUEST)
    with pytest.raises(BudgetExceeded):
        gateway.infer(operation("another"), REQUEST)
    assert len(transport.requests) == 1


def test_pending_admission_is_atomic_across_contenders(tmp_path):
    entered = Event()
    release = Event()

    class BlockingTransport(MockChatTransport):
        def send(self, wire, client_request_id):
            entered.set()
            assert release.wait(5)
            return super().send(wire, client_request_id)

    transport = BlockingTransport([mock_completion(Action(kind="inspect"), 1, usage=USAGE)])
    gateway = ProviderGateway(tmp_path / "meter.sqlite", transport, limits(cap=110))
    with ThreadPoolExecutor(max_workers=2) as pool:
        first = pool.submit(gateway.infer, operation("first"), REQUEST)
        try:
            assert entered.wait(5)
            with pytest.raises(BudgetExceeded, match="budget"):
                gateway.infer(operation("second"), REQUEST)
            assert gateway.records()[0].status == "admitted"
        finally:
            release.set()
        assert first.result(timeout=5).status == "complete"
    assert len(transport.requests) == 1


def test_hard_exit_keeps_ambiguous_provider_exposure(tmp_path):
    path = tmp_path / "meter.sqlite"
    process = subprocess.run(
        [
            sys.executable,
            "-c",
            """
import os
import sys
from pathlib import Path
from continuum.core.canonical import digest
from continuum.inference import ChatMessage, ChatRequest, MockChatTransport
from continuum.inference import ProviderGateway, ProviderLimits

class Abandoned(MockChatTransport):
    def send(self, wire, client_request_id):
        os._exit(44)

limits = ProviderLimits(max_calls=6, max_token_exposure=110,
                        prompt_reserve_per_request=100, max_attempts_per_operation=2)
ProviderGateway(Path(sys.argv[1]), Abandoned([]), limits).infer(
    digest(b"hard-exit"), ChatRequest(model="fixture-chat-v1", max_completion_tokens=10,
        messages=(ChatMessage(role="user", content=sys.argv[2]),)))
""",
            str(path),
            TASK,
        ],
        timeout=15,
        check=False,
    )
    assert process.returncode == 44
    transport = MockChatTransport([])
    gateway = ProviderGateway(path, transport, limits(cap=110))
    with pytest.raises(UncertainProviderResult):
        gateway.infer(operation("hard-exit"), REQUEST)
    with pytest.raises(BudgetExceeded):
        gateway.infer(operation("different"), REQUEST)
    assert gateway.records()[0].status == "admitted"
    assert gateway.records()[0].token_exposure == 110
    assert transport.requests == []


@pytest.mark.parametrize(("exposure", "status"), [(0, "complete"), (50, "missing")])
def test_provider_usage_index_mismatch_blocks_audit_and_admission(tmp_path, exposure, status):
    path = tmp_path / "meter.sqlite"
    transport = MockChatTransport(
        [
            mock_completion(Action(kind="inspect"), 1, usage=USAGE),
            mock_completion(Action(kind="submit"), 2, usage=USAGE),
        ]
    )
    gateway = ProviderGateway(path, transport, limits())
    gateway.infer(operation("complete"), REQUEST)
    with closing(sqlite3.connect(path)) as db:
        with db:
            db.execute("UPDATE provider_requests SET exposure=?, status=?", (exposure, status))
        with pytest.raises(ArtifactIntegrityError, match="disagrees"):
            gateway.records()
        with pytest.raises(ArtifactIntegrityError, match="disagrees"):
            gateway.infer(operation("different"), REQUEST)
        assert db.execute("SELECT count(*) FROM provider_requests").fetchone() == (1,)
    assert len(transport.requests) == 1


@pytest.mark.parametrize("status, truncated", [(200, False), (429, False), (200, True)])
def test_actual_http_chat_on_credential_free_loopback(tmp_path, status, truncated):
    response = mock_completion(Action(kind="submit"), 1, usage=USAGE).payload
    seen = []

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            data = self.rfile.read(int(self.headers["Content-Length"]))
            seen.append(
                (
                    self.path,
                    self.headers["X-Client-Request-Id"],
                    self.headers.get("Authorization"),
                    data,
                )
            )
            self.send_response(status)
            self.send_header("Content-Length", str(len(response) + int(truncated)))
            self.send_header("x-request-id", "request-from-loopback")
            self.end_headers()
            self.wfile.write(response)

        def log_message(self, format, *args):
            pass

    with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
        thread = Thread(target=lambda: server.serve_forever(poll_interval=0.05), daemon=True)
        thread.start()
        try:
            transport = ChatCompletionsHTTP(
                f"http://127.0.0.1:{server.server_port}/v1/chat/completions"
            )
            gateway = ProviderGateway(tmp_path / "http.sqlite", transport, limits())
            key = operation("loopback")
            if status == 200 and not truncated:
                assert gateway.infer(key, REQUEST).result.action == Action(kind="submit")
            else:
                with pytest.raises(UncertainProviderResult):
                    gateway.infer(key, REQUEST)
                assert gateway.records()[0].status == "unknown"
        finally:
            server.shutdown()
            thread.join(timeout=5)
    (record,) = gateway.records()
    assert record.provider_request_id == "request-from-loopback"
    assert seen == [("/v1/chat/completions", record.client_request_id, None, REQUEST.wire())]


def test_provider_endpoints_and_tool_protocol_fail_closed():
    with pytest.raises(ConfigError, match="explicit admission"):
        ChatCompletionsHTTP(
            "https://api.openai.com/v1/chat/completions", api_key=SecretStr("local")
        )
    with pytest.raises(ConfigError, match="does not accept"):
        ChatCompletionsHTTP("http://127.0.0.1/v1/chat/completions", api_key=SecretStr("local"))
    with pytest.raises(ConfigError):
        ChatCompletionsHTTP("http://127.0.0.1/v1/chat/completions?redirect=1")
    with pytest.raises(ValidationError, match="no preceding"):
        ChatRequest(
            model=MODEL,
            max_completion_tokens=10,
            messages=(ChatMessage(role="tool", content="result", tool_call_id="orphan"),),
        )


def test_open_swg_branch_never_intervenes(tmp_path):
    source, target = tmp_path / "source", tmp_path / "imported"
    write_swg_report_pack(source, mode="open")
    pack = import_swg_pack(source, target, source_revision=SWG_REVISION)
    assert pack.branches[0].mode == "open"
    assert pack.branches[0].forced_action is None
    (outcome,) = run_swg_report_fixture(target, group="group-repair", repeats=1)
    terminal = CheckpointStore(target).get(FrozenTerminalState, outcome.terminal)
    assert outcome.reward == 0
    assert all(receipt.origin == "policy_selected" for receipt in terminal.transcript.receipts)


def test_swg_never_reads_hidden_assets_or_exposes_reference_solution(tmp_path, monkeypatch):
    from continuum import swg

    source, target = tmp_path / "source", tmp_path / "imported"
    write_swg_report_pack(source)
    branch = source / "environments" / "repair-original"
    (branch / "hidden").mkdir()
    (branch / "hidden" / "private.json").write_text(
        '{"evaluator_magic":"private"}', encoding="utf-8"
    )
    manifest_path = branch / "manifest.json"
    manifest = json.loads(manifest_path.read_bytes())
    manifest["hidden_files"] = ["private.json"]
    manifest["reference_solution"] = {"token": "hidden reference must stay out"}
    manifest_path.write_bytes(json_bytes(manifest))
    actual = swg.read_bounded_file

    def guarded(path, **kwargs):
        assert "hidden" not in path.parts
        return actual(path, **kwargs)

    monkeypatch.setattr(swg, "read_bounded_file", guarded)
    pack = import_swg_pack(source, target, source_revision=SWG_REVISION)
    assert open_swg_import(target) == pack
    imported_bytes = (target / "swg-import.json").read_bytes()
    assert b"hidden reference must stay out" not in imported_bytes
    assert b"private.json" not in imported_bytes
    assert b"evaluator_magic" not in imported_bytes


@pytest.mark.parametrize(
    "mutate, message",
    [
        (lambda row: row.update(environment_path="../../escape"), "invalid SWG"),
        (lambda row: row.update(format_version="2.0"), "invalid SWG"),
        (lambda row: row.update(remaining_steps=100), "differs from"),
        (lambda row: row.update(mode="open"), "invalid SWG"),
        (
            lambda row: row.update(forced_action={"tool": "write_file", "args": {"path": "../x"}}),
            "portable relative",
        ),
        (
            lambda row: row["prefix_messages"][2].update(name="write_file"),
            "unpaired tool",
        ),
        (lambda row: row["metadata"].update(root_trajectory_id="other-root"), "mismatched state"),
    ],
)
def test_swg_malformed_branch_artifacts_fail_without_publishing(tmp_path, mutate, message):
    source, target = tmp_path / "source", tmp_path / "imported"
    write_swg_report_pack(source)
    manifest = source / "manifest.jsonl"
    rows = [json.loads(line) for line in manifest.read_bytes().splitlines()]
    row = rows[0]
    mutate(row)
    branch = source / "environments" / row["task_id"]
    (branch / "branch.json").write_bytes(json_bytes(row))
    (branch / "prefix_messages.json").write_bytes(json_bytes(row["prefix_messages"]))
    manifest.write_bytes(b"".join(json_bytes(item) + b"\n" for item in rows))
    with pytest.raises(ArtifactIntegrityError, match=message):
        import_swg_pack(source, target, source_revision=SWG_REVISION)
    assert not target.exists()


def test_swg_import_rejects_unknown_revision_corruption_and_unregistered_evaluation(tmp_path):
    source, target = tmp_path / "source", tmp_path / "imported"
    write_swg_report_pack(source)
    with pytest.raises(CapabilityError, match="unsupported SWG source revision"):
        import_swg_pack(source, target, source_revision="main")
    for task in ("repair-original", "repair-alternative"):
        path = source / "environments" / task / "manifest.json"
        manifest = json.loads(path.read_bytes())
        manifest["evaluator_entrypoint"] = "untrusted_package:EvilEvaluator"
        path.write_bytes(json_bytes(manifest))
    import_swg_pack(source, target, source_revision=SWG_REVISION)
    with pytest.raises(CapabilityError, match="registered report evaluator"):
        run_swg_report_fixture(target, group="group-repair", repeats=1)
    (blob,) = [path for path in (target / "objects").rglob("*") if path.is_file()]
    blob.write_bytes(b"bad")
    with pytest.raises(ArtifactIntegrityError, match="size or SHA"):
        open_swg_import(target)
