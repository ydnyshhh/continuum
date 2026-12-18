import csv
from contextlib import closing
from http.client import HTTPConnection
from threading import Thread

import pytest

from continuum import comparison
from continuum.analysis.__main__ import main as analysis_cli
from continuum.artifacts import ArtifactStore, digest_leaf
from continuum.backends.logical import LogicalBackend
from continuum.checkpoints import CheckpointStore
from continuum.comparison import ComparisonPlan
from continuum.config import RunConfig
from continuum.core.canonical import decode, digest, encode, identity
from continuum.core.errors import ArtifactIntegrityError, ConfigError, EvaluationError
from continuum.events import Ledger
from continuum.fixture import ReportEvaluator, ScriptedPolicy
from continuum.orchestration import QueueOptions, resume, schedule
from continuum.run import run_demo
from continuum.validation.history import fixture_probe_plan, load_fixture_history
from continuum.validation.probes import execute_validated_plan
from continuum.viewer.__main__ import main as viewer_cli
from continuum.viewer.archive import (
    PAGE_SIZE,
    Archive,
    AuthorizedDetails,
    Catalog,
    ViewerInput,
    build_archive,
)
from continuum.viewer.server import ViewerServer, render


def test_build_command_requires_source(tmp_path, capsys):
    output = tmp_path / "empty"
    assert viewer_cli(["build", "--output", str(output)]) == 2
    assert "requires a serial, scheduled, or execution source" in capsys.readouterr().err
    assert not output.exists()


def _artifact(root, reference):
    leaf = digest_leaf(reference.digest)
    return root / "artifacts" / "sha256" / leaf[:2] / leaf


def test_real_workspace_archive_pages_without_source_or_unrequested_details(tmp_path):
    source = tmp_path / "workspace"
    output = tmp_path / "details"
    private = tmp_path / "summary"
    report = run_demo(source, RunConfig(repeats=8))
    metadata = build_archive(private, (ViewerInput(source),))
    full = build_archive(output, (ViewerInput(source),), authorized=True)
    source.rename(tmp_path / "moved-source")
    assert full.include_authorized_details and not metadata.include_authorized_details
    group_id = report.plan_id
    archive = Archive(output)
    group = archive.group(group_id)
    assert group.authorized is not None
    assert len(group.pages["all"]) == 2
    assert len(archive.page(group, "all", 1).attempts) == PAGE_SIZE
    assert group.analysis.historical_reward == group.analysis.original_q == 0
    assert group.analysis.tested_regret == 1
    view = render(archive, f"/?group={group_id}")
    assert "Source checkpoint" in view and "Forced write_report (sum)" in view
    assert "Historical reward 0. Repeated original Q 0." in view
    assert "Descriptive only" in view and "Page 1 of 2" in view
    assert 'name="status"' in render(archive, "/")
    assert "Page 2 of 2" in render(archive, f"/?group={group_id}&page=1")
    attempt = render(archive, f"/?group={group_id}&row=8")
    assert "forced_alternative" in attempt and "declared_equality" in attempt
    assert "after/report.csv" in attempt and "+total_units,12" in attempt
    assert "charged" in attempt.lower() and report.checkpoint_id in view
    summary_only = Archive(private)
    assert summary_only.group(group_id).authorized is None
    summary_attempt = render(summary_only, f"/?group={group_id}&row=8")
    assert "authorized context and file details are unavailable" in summary_attempt.lower()
    assert "after/report.csv" not in summary_attempt


def test_real_invalidity_shows_missing_rewards_and_filter(tmp_path, monkeypatch):
    real_score = comparison.score

    def fail_alternate(evaluator, terminal):
        if any(receipt.origin == "forced_alternative" for receipt in terminal.transcript.receipts):
            raise EvaluationError("controlled held-out evaluation failure")
        return real_score(evaluator, terminal)

    monkeypatch.setattr(comparison, "score", fail_alternate)
    source, destination = tmp_path / "run", tmp_path / "viewer"
    run_demo(source, RunConfig(backend="logical"))
    manifest = build_archive(destination, (ViewerInput(source),))
    ref = manifest.groups[0]
    assert (ref.n_valid, ref.n_invalid) == (6, 2)
    archive = Archive(destination)
    rows = archive.page(archive.group(ref.group_id), "invalid", 0).attempts
    assert len(rows) == 2 and all(row.invalid_reason == "evaluation_failed" for row in rows)
    assert all(row.reward is None for row in rows)
    view = render(archive, f"/?group={ref.group_id}&status=invalid")
    assert "Tested regret Unavailable" in view and "evaluation_failed (2)" in view
    assert "sum · 1" in view and "original · 1" not in view
    assert ref.experiment_id in render(archive, f"/?root={ref.root_id}&status=invalid")
    other = digest(b"unknown group")
    assert "No committed comparisons match" in render(archive, f"/?filter={other}")

    analysis_output = tmp_path / "analysis"
    assert (
        analysis_cli(["run", "--run", str(source), "--output", str(analysis_output), "--csv"]) == 0
    )
    with (analysis_output / "outcomes.csv").open(encoding="utf-8", newline="") as stream:
        csv_rows = list(csv.DictReader(stream))
    assert len(csv_rows) == 8
    assert {item["outcome_id"] for item in csv_rows if not item["reward"]} == {
        row.outcome_id for row in rows
    }


def test_optional_validation_and_scheduled_audit(tmp_path):
    src = tmp_path / "serial"
    run_demo(src, RunConfig(backend="logical"))
    store = CheckpointStore(src)
    plan = decode(ComparisonPlan, store.read_named("plans", "comparison.json"))
    receipt = execute_validated_plan(
        store,
        plan,
        fixture_probe_plan(store, load_fixture_history(src)),
        LogicalBackend(),
        ScriptedPolicy(),
        ReportEvaluator(),
        Ledger(plan.experiment_id),
    )
    scheduled = tmp_path / "scheduled"
    schedule(scheduled, RunConfig(backend="logical"), QueueOptions(workers=1))
    resume(scheduled)
    destination = tmp_path / "viewer"
    manifest = build_archive(
        destination,
        (
            ViewerInput(src, validation_id=identity(receipt)),
            ViewerInput(scheduled, "scheduled"),
        ),
    )
    archive = Archive(destination)
    validated = render(archive, f"/?group={manifest.groups[0].group_id}")
    assert "Separate M9 validation cohort. 8/8 passed" in validated
    assert "transition" in validated and identity(receipt) in validated
    queue = render(archive, f"/?group={manifest.groups[1].group_id}")
    assert "Scheduled action cap" in queue and "Unresolved 0" in queue


def test_bounded_pages_at_full_fixture_repeats_and_maximum_catalog(tmp_path, monkeypatch):
    source, output = tmp_path / "run", tmp_path / "viewer"
    report = run_demo(source, RunConfig(backend="logical", repeats=32))
    catalog = build_archive(output, (ViewerInput(source),))
    first = catalog.groups[0]
    # Expanded catalog metadata exercises the index limit without constructing 256 real trials.
    groups = (first,) + tuple(
        first.model_copy(update={"group_id": digest(f"index-row-{n}".encode())}) for n in range(255)
    )
    (output / "viewer.json").write_bytes(
        encode(Catalog(include_authorized_details=False, groups=groups))
    )
    reads = []
    original = ArtifactStore.read_named

    def observed(self, *path, **kwargs):
        reads.append(path[-1])
        return original(self, *path, **kwargs)

    monkeypatch.setattr(ArtifactStore, "read_named", observed)
    archive = Archive(output)
    index = render(archive, "/?page=15")
    assert "Page 16 of 16" in index
    assert reads == ["viewer.json"]
    state = render(archive, f"/?group={report.plan_id}&page=7")
    assert "Page 8 of 8" in state
    assert state.count("&amp;row=") == 16
    assert len(reads) == 3 and len(state.encode()) < 20000
    with pytest.raises(KeyError):
        render(archive, f"/?group={report.plan_id}&page=8")


def test_tampered_run_and_page_cannot_publish_or_render(tmp_path):
    source, output = tmp_path / "run", tmp_path / "viewer"
    report = run_demo(source, RunConfig(backend="logical"))
    build_archive(output, (ViewerInput(source),))
    archive = Archive(output)
    group = archive.group(report.plan_id)
    page = _artifact(output, group.pages["all"][0])
    data = page.read_bytes()
    page.write_bytes(data.replace(b'"reward":0', b'"reward":1', 1))
    with pytest.raises(ArtifactIntegrityError, match="digest"):
        render(archive, f"/?group={report.plan_id}")
    source_data = source / "outcomes.jsonl"
    source_data.write_bytes(source_data.read_bytes() + b"\n")
    rejected = tmp_path / "rejected"
    with pytest.raises(ArtifactIntegrityError):
        build_archive(rejected, (ViewerInput(source),))
    assert not rejected.exists()
    with pytest.raises(ConfigError, match="outside"):
        build_archive(source / "forbidden", (ViewerInput(source),))


def test_authorized_markup_is_escaped(tmp_path):
    source, output = tmp_path / "run", tmp_path / "viewer"
    report = run_demo(source, RunConfig(backend="logical"))
    catalog = build_archive(output, (ViewerInput(source),), authorized=True)
    # An intentionally newly committed projection exercises the pure rendering trust boundary.
    store = ArtifactStore(output)
    group = Archive(output).group(report.plan_id)
    text = '<script>unsafe()</script> <img src="/any">'
    content = store.put(AuthorizedDetails(context=text, workspace_diff=text))
    reference = store.put(group.model_copy(update={"authorized": content}))
    new_catalog = catalog.model_copy(
        update={
            "groups": (catalog.groups[0].model_copy(update={"group": reference}),),
        }
    )
    (output / "viewer.json").write_bytes(encode(new_catalog))
    view = render(Archive(output), f"/?group={report.plan_id}")
    assert "&lt;script&gt;unsafe()&lt;/script&gt;" in view
    assert "<script>" not in view and "<img " not in view


def test_real_loopback_transport_is_read_only_and_checks_boundaries(tmp_path):
    output = tmp_path / "empty"
    build_archive(output, ())
    with ViewerServer(Archive(output), 0) as server:
        assert server.server_address[0] == "127.0.0.1"
        thread = Thread(target=server.serve_forever, daemon=True)
        thread.start()

        def request(method, path, headers=None):
            with closing(HTTPConnection("127.0.0.1", server.server_port, timeout=3)) as client:
                client.request(method, path, headers=headers or {})
                response = client.getresponse()
                return response.status, dict(response.getheaders()), response.read()

        try:
            code, headers, data = request("GET", "/")
            assert code == 200 and b"No committed comparisons match" in data
            assert headers["Cache-Control"] == "no-store"
            assert "default-src 'none'" in headers["Content-Security-Policy"]
            assert request("GET", "/", {"Host": "unexpected"})[0] == 403
            assert request("GET", "/", {"Sec-Fetch-Site": "cross-site"})[0] == 403
            assert request("POST", "/")[0] == 405
            assert request("GET", "/?page=0&page=1")[0] == 400
            assert request("GET", "/?filter=../viewer.json")[0] == 400
            assert request("GET", "/artifacts/sha256")[0] == 404
            assert request("GET", "/?page=999")[0] == 400
        finally:
            server.shutdown()
            thread.join(5)
