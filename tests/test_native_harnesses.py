"""Portable conformance for the installed optional native harnesses."""

import json
import subprocess
import sys
from pathlib import Path

import pytest

from continuum.core.canonical import digest, json_bytes
from continuum.core.errors import ArtifactIntegrityError, CapabilityError
from continuum.native_harnesses import _claude as installed_claude
from continuum.native_harnesses import (
    audit_native_bundle,
    check_native_binary,
    native_profile,
)
from continuum.native_harnesses._claude_workspace import (
    _ARM_PROMPT,
    _MARKER,
    _SOURCE_ANSWER,
    _SOURCE_PROMPT,
    _TOOL_ID,
    _WorkspaceMessages,
)
from continuum.native_harnesses._profiles import host_environment, native_host_blockers

_GOLDENS = Path(__file__).parents[1] / "docs" / "architecture" / "evidence" / "m7"


def _seed_bundle(root, harness):
    name = "codex" if harness == "codex-app-server" else "claude"
    for filename in ("report.json", "observations.jsonl"):
        (root / filename).write_bytes((_GOLDENS / f"{name}-{filename}").read_bytes())
    if name == "codex":
        for value, prefix in (
            ("codex-workspace-manifest.json", root / "cas" / "manifests"),
            ("codex-orders.csv", root / "objects"),
        ):
            data = (_GOLDENS / value).read_bytes()
            leaf = digest(data).split(":")[1]
            target = prefix / "sha256" / leaf[:2] / leaf
            target.parent.mkdir(parents=True)
            target.write_bytes(data)


def _rewrite(path, **changes):
    report = json.loads(path.read_bytes())
    path.write_bytes(json_bytes({**report, **changes}))


@pytest.mark.parametrize(
    ("name", "version", "tier", "workspace"),
    [
        ("codex-app-server", "0.145.0", "T2", True),
        ("claude-code", "2.1.235", "T1", False),
    ],
)
def test_negotiates_only_pinned_native_features(name, version, tier, workspace):
    profile = native_profile(name, version)
    assert profile.maximum_tier == tier
    assert profile.scope == "private-canned-fixture"
    profile.require("observation", "session_fork")
    assert ("paired_workspace" in profile.features) is workspace
    for unsupported in (
        "controlled_tools",
        "action_replacement",
        "active_interruption",
        "compaction",
    ):
        with pytest.raises(CapabilityError, match=unsupported):
            profile.require(unsupported)
    with pytest.raises(CapabilityError, match="pinned CLI"):
        native_profile(name, version + "-unverified")


def test_claude_does_not_inherit_codex_workspace_support():
    with pytest.raises(CapabilityError, match="paired_workspace"):
        native_profile("claude-code").require("paired_workspace")


def test_fingerprint_check_compares_bytes_without_running_executable(tmp_path):
    path = tmp_path / "candidate"
    data = b"synthetic file for the SHA-256 control"
    profile = native_profile("codex-app-server").model_copy(
        update={"binary_digest": digest(data), "binary_size": len(data)}
    )
    path.write_bytes(data)
    check_native_binary(profile, path)
    path.write_bytes(data.swapcase())
    with pytest.raises(CapabilityError, match="exact pinned"):
        check_native_binary(profile, path)
    with pytest.raises(CapabilityError, match="could not read"):
        check_native_binary(profile, path.with_suffix(".missing"))
    with pytest.raises(CapabilityError, match="exact pinned"):
        check_native_binary(profile, tmp_path)


def test_native_helpers_omit_ambient_environment_and_resolve_only_system_tools(monkeypatch):
    for variable in ("PATH", "HOME", "OPENAI_API_KEY", "ANTHROPIC_API_KEY", "LD_LIBRARY_PATH"):
        monkeypatch.setenv(variable, "/fixture/untrusted")
    calls = []

    def capture(command, *, text, timeout, env):
        calls.append((command, env))
        return ""

    monkeypatch.setattr(installed_claude.subprocess, "check_output", capture)
    binary = Path("synthetic-binary")
    installed_claude._copy_dependencies(binary, Path("synthetic-jail"))
    expected = {"PATH": "/usr/sbin:/usr/bin:/sbin:/bin", "LANG": "C", "LC_ALL": "C"}
    assert host_environment() == expected
    assert calls == [(("ldd", binary), expected)]
    helper_queries = []

    def which(tool, *, path):
        helper_queries.append((tool, path))
        return None

    import continuum.native_harnesses._profiles as profiles

    monkeypatch.setattr(profiles.platform, "system", lambda: "Linux")
    monkeypatch.setattr(profiles.platform, "machine", lambda: "x86_64")
    monkeypatch.setattr(profiles.shutil, "which", which)
    assert "missing-ldd" in native_host_blockers("claude-code")
    assert all(path == expected["PATH"] for _, path in helper_queries)


@pytest.mark.parametrize(
    ("harness", "count"),
    [("codex-app-server", 20), ("claude-code", 2)],
)
def test_replays_original_normalized_evidence_without_writing(tmp_path, harness, count):
    _seed_bundle(tmp_path, harness)
    files_before = {path.relative_to(tmp_path) for path in tmp_path.rglob("*")}
    audit = audit_native_bundle(harness, tmp_path)
    assert audit.observation_count == count
    assert audit.report_digest == digest((tmp_path / "report.json").read_bytes())
    assert audit.observations_digest == digest((tmp_path / "observations.jsonl").read_bytes())
    assert {path.relative_to(tmp_path) for path in tmp_path.rglob("*")} == files_before


@pytest.mark.parametrize("fault", ["lineage", "history", "usage", "framing", "object", "binary"])
def test_codex_audit_rejects_inconsistent_or_missing_evidence(tmp_path, fault):
    _seed_bundle(tmp_path, "codex-app-server")
    report = tmp_path / "report.json"
    events = tmp_path / "observations.jsonl"
    body = json.loads(report.read_bytes())
    if fault == "lineage":
        body["alternative"]["thread"]["parent_id"] = "foreign"
        report.write_bytes(json_bytes(body))
    elif fault == "history":
        body["original"]["inherited_history"] = [digest(b"tampered")]
        report.write_bytes(json_bytes(body))
    elif fault == "usage":
        frames = events.read_bytes().splitlines()
        changed = json.loads(frames[4])
        changed["last_usage"]["input_tokens"] += 1
        frames[4] = json_bytes(changed)
        events.write_bytes(b"\n".join(frames) + b"\n")
    elif fault == "framing":
        events.write_bytes(events.read_bytes().removesuffix(b"\n"))
    elif fault == "object":
        next(path for path in (tmp_path / "objects").rglob("*") if path.is_file()).unlink()
    else:
        _rewrite(report, binary_digest=digest(b"tampered"))
    with pytest.raises(ArtifactIntegrityError):
        audit_native_bundle("codex-app-server", tmp_path)


@pytest.mark.parametrize("fault", ["identity", "prefix", "duplicate"])
def test_claude_audit_rejects_inconsistent_fork_evidence(tmp_path, fault):
    _seed_bundle(tmp_path, "claude-code")
    report = tmp_path / "report.json"
    events = tmp_path / "observations.jsonl"
    if fault == "identity":
        body = json.loads(report.read_bytes())
        body["alternative"]["session_id"] = body["source"]["session_id"]
        report.write_bytes(json_bytes(body))
        events.write_bytes(
            json_bytes(body["source"]) + b"\n" + json_bytes(body["alternative"]) + b"\n"
        )
    elif fault == "prefix":
        _rewrite(report, mock_user_history=(("different",), ("unmatched", "branch")))
    else:
        events.write_bytes(events.read_bytes() + events.read_bytes())
    with pytest.raises(ArtifactIntegrityError):
        audit_native_bundle("claude-code", tmp_path)


def test_capabilities_cli_reports_profile_and_fails_for_unverified_binary(tmp_path):
    command = (
        sys.executable,
        "-m",
        "continuum.native_harnesses",
        "capabilities",
        "codex-app-server",
    )
    status = subprocess.run(command, check=True, capture_output=True, timeout=15)
    report = json.loads(status.stdout)
    assert report["profile"]["cli_version"] == "0.145.0"
    assert report["binary_digest_checked"] is False
    if sys.platform == "win32":
        assert report["host_blockers"] == ["linux-amd64-required"]
    status = subprocess.run(
        (*command, "--binary", str(tmp_path / "missing")),
        check=False,
        capture_output=True,
        timeout=15,
    )
    assert status.returncode == 1
    assert not status.stdout
    assert b"could not read the pinned native executable" in status.stderr


@pytest.fixture
def workspace_request(monkeypatch):
    monkeypatch.setattr(_WorkspaceMessages, "requests", 2)
    monkeypatch.setattr(_WorkspaceMessages, "observed_files", [])
    return {
        "tools": [{"name": "Read"}],
        "messages": [
            {"role": "user", "content": [{"type": "text", "text": _SOURCE_PROMPT}]},
            {"role": "assistant", "content": [{"type": "text", "text": _SOURCE_ANSWER}]},
            {"role": "user", "content": [{"type": "text", "text": _ARM_PROMPT}]},
            {
                "role": "assistant",
                "content": [
                    {
                        "type": "tool_use",
                        "name": "Read",
                        "id": _TOOL_ID,
                        "input": {"file_path": "/work/restored/marker.txt"},
                    }
                ],
            },
            {
                "role": "user",
                "content": [
                    {
                        "type": "tool_result",
                        "tool_use_id": _TOOL_ID,
                        "content": (
                            "1\t" + _MARKER.decode() + "2\n\n<system-reminder>\n"
                            "<total_tokens>15000000 tokens left</total_tokens>\n</system-reminder>"
                        ),
                    }
                ],
            },
        ],
    }


def test_workspace_probe_accounts_for_observed_file_bytes(workspace_request):
    assert b"file-verified" in _WorkspaceMessages._response(workspace_request)
    assert _WorkspaceMessages.observed_files == [digest(_MARKER)]
    assert _WorkspaceMessages.requests == 3


@pytest.mark.parametrize("fault", ["tools", "history", "path", "file", "tool_id", "extra_content"])
def test_workspace_probe_rejects_unmatched_native_workspace_request(workspace_request, fault):
    messages = workspace_request["messages"]
    if fault == "tools":
        workspace_request["tools"].append({"name": "unexpected"})
    elif fault == "history":
        del messages[1]
    elif fault == "path":
        messages[-2]["content"][0]["input"]["file_path"] = "/work/changed/marker.txt"
    elif fault == "file":
        messages[-1]["content"][0]["content"] = "1\tchanged bytes\n2\n"
    elif fault == "tool_id":
        messages[-1]["content"][0]["tool_use_id"] = "unpaired-tool-id"
    else:
        messages[-1]["content"][0]["content"] += "unexpected after marker"
    with pytest.raises(ValueError):
        _WorkspaceMessages._response(workspace_request)
    assert _WorkspaceMessages.observed_files == []
    assert _WorkspaceMessages.requests == 2
