"""Exercise generic audited evidence from capture through detached navigation."""

import os
from contextlib import closing
from dataclasses import replace
from http.client import HTTPConnection
from importlib import import_module
from pathlib import Path
from threading import Thread

import pytest

from continuum.artifacts import ArtifactStore, digest_leaf
from continuum.core.canonical import decode, digest, encode
from continuum.core.errors import ArtifactIntegrityError
from continuum.execution import Experiment, Intervention, LocalStore
from continuum.v2 import Invalid, InvalidReason
from continuum.viewer.__main__ import main
from continuum.viewer.archive import PAGE_SIZE
from continuum.viewer.execution import (
    EXECUTION_MANIFEST,
    ExecutionArchive,
    Treatment,
    build_execution_archive,
)
from continuum.viewer.server import ViewerServer, render


@pytest.fixture
def run(tmp_path, monkeypatch):
    monkeypatch.syspath_prepend(str(Path(__file__).parent / "fixtures" / "m19_consumer" / "src"))
    domains = import_module("m19_consumer.runtime_domains")
    domain = domains.schedule_domain()
    source = tmp_path / "run"
    evaluator = domains.SCHEDULE_EVALUATOR
    invalid = False

    def score(components):
        if invalid:
            return Invalid(
                reason=InvalidReason.EVALUATOR_ERROR, detail="PRIVATE evaluator diagnostic"
            )
        return evaluator.score(components)

    experiment = Experiment(
        LocalStore(source),
        domain,
        domains.schedule_policy(domain),
        replace(evaluator, evaluate=score),
    )
    with experiment.record(3) as session:
        root = session.capture(session.propose())
        session.rollout()
    action = domain.registry.pack(
        domain.actions, domains.scheduling.ScheduleAction(job=0, start_slot=5)
    )
    with experiment.fork(
        root, Intervention(kind="alternative", visibility="audit_only", payload=action)
    ) as session:
        session.step(session.propose())
        nested = session.capture(session.propose())
    for replicate in range(PAGE_SIZE):
        with experiment.fork(nested, Intervention(kind="original"), replicate=replicate) as session:
            session.rollout()
    invalid = True
    # Retry the original plan with the same replicate and a distinct attempt identity.
    with experiment.fork(nested, Intervention(kind="original"), replicate=0) as session:
        session.rollout()
    invalid = False
    with experiment.fork(root, Intervention(kind="no_op")) as session:
        session.rollout()
    assert experiment.audit()
    return source, experiment.experiment_id, root.digest, nested.digest


def _capture(root):
    return {
        path.relative_to(root): (path.stat().st_mtime_ns, path.read_bytes())
        for path in root.rglob("*")
        if path.is_file()
    }


def test_legacy_treatment_wire_digest():
    treatment = Treatment(kind="original", visibility="controller_visible", alternative=None)
    encoded = encode(treatment)
    assert digest(encoded) == (
        "sha256:6f7e8f6ed55b7c4b65c14424c939688b1e91800c13863df947fbc957bc684e20"
    )
    decoded = decode(Treatment, encoded)
    assert decoded.action_horizon is None
    assert encode(decoded) == encoded


@pytest.fixture
def detached(run, tmp_path):
    source, experiment, root, nested = run
    output = tmp_path / "view"
    before = _capture(source)
    assert (
        main(
            [
                "build",
                "--execution",
                str(source),
                "--experiment-id",
                experiment,
                "--output",
                str(output),
            ]
        )
        == 0
    )
    assert _capture(source) == before
    source.rename(tmp_path / "moved-source")
    return output, root, nested


def test_nested_navigation_compares_restored_attempts_scores_and_invalidity(detached, monkeypatch):
    output, root, nested = detached
    archive = ExecutionArchive(output)
    assert [row.cut_id for row in archive.children[None]] == [root]
    assert [row.cut_id for row in archive.children[root]] == [nested]
    sources = archive.cut(root)
    assert sources.recording.scored is not None
    assert {row.treatment.kind for row in sources.treatments} == {"alternative", "no_op"}
    parent_attempts = archive.page(sources, "all", 0).rows
    assert parent_attempts[0].treatment.visibility == "audit_only"
    assert parent_attempts[0].origins == {"forced_alternative": 1}
    assert parent_attempts[0].status == "pending" and parent_attempts[0].closed
    assert parent_attempts[1].origins["forced_noop"] == 1

    scope = archive.cut(nested)
    control = scope.treatments[0]
    assert control.scored_count == PAGE_SIZE and control.invalid_count == 1
    assert control.pending_count == 0 and control.verified_restores == PAGE_SIZE + 1
    assert control.observed_mean == 0.5
    assert control.attrition_lower == pytest.approx(8 / 17)
    assert control.attrition_upper == pytest.approx(9 / 17)
    assert scope.probes and scope.components
    first = archive.page(scope, "all", 0).rows[0]
    retry = archive.page(scope, "all", 1).rows[0]
    assert first.branch_id == retry.branch_id and first.attempt_id != retry.attempt_id
    assert retry.scored is None and retry.invalid_reason is InvalidReason.EVALUATOR_ERROR
    assert retry.admitted_actions == 1 and retry.origins == {"forced_original": 1}

    assert root in render(archive, "/")
    ancestry = render(archive, f"/?parent={root}")
    assert "Child checkpoints" in ancestry and nested in ancestry
    detail = render(archive, f"/?cut={nested}&status=invalid&row=0")
    assert "Invalid" in detail and "evaluator error" in detail
    assert "Verified restore" in detail and "forced original (1)" in detail
    assert "Provider usage is unavailable" in detail
    assert "PRIVATE" not in detail
    assert all(b"PRIVATE" not in data for _, data in _capture(output).values())
    comparison = render(archive, f"/?cut={nested}&view=comparison")
    assert "Attrition range" in comparison and "Original control" in comparison
    assert "limit uncapped, 2 of 2 actions available" in comparison
    assert "0.5" in comparison

    reads = []
    original_read = ArtifactStore.read_named

    def counted_read(self, *relative, **options):
        reads.append(relative)
        return original_read(self, *relative, **options)

    monkeypatch.setattr(ArtifactStore, "read_named", counted_read)
    assert "Page 2 of 2" in render(archive, f"/?cut={nested}&page=1")
    assert len(reads) == 2
    assert all(relative[0] == "artifacts" for relative in reads)


def test_cli_refuses_mixed_sources_and_rejects_corrupt_journal(run, tmp_path):
    source, experiment, _, _ = run
    output = tmp_path / "view"
    arguments = [
        "build",
        "--execution",
        str(source),
        "--experiment-id",
        experiment,
        "--output",
        str(output),
    ]
    assert main(arguments + ["--include-authorized-details"]) == 2
    assert main(arguments + ["--serial", str(source)]) == 2
    assert not output.exists()
    # A stale-on-disk journal cannot publish a supposedly audited archive.
    path = source / "execution" / "journal.sqlite3"
    path.write_bytes(b"not a journal")
    with pytest.raises(ArtifactIntegrityError, match="execution journal"):
        build_execution_archive(output, source, experiment)
    assert not output.exists()


def test_detached_transport_caps_queries_and_checks_projected_artifacts(detached):
    output, _, nested = detached
    archive = ExecutionArchive(output)
    assert (output / EXECUTION_MANIFEST).is_file()
    with ViewerServer(archive, 0) as server:
        thread = Thread(target=server.serve_forever, daemon=True)
        thread.start()

        def request(method, target):
            with closing(HTTPConnection("127.0.0.1", server.server_port, timeout=5)) as connection:
                connection.request(method, target)
                with closing(connection.getresponse()) as response:
                    return response.status, response.read(), response.headers

        try:
            status, body, headers = request("GET", f"/?cut={nested}&page=1")
            assert status == 200 and b"Page 2 of 2" in body
            assert "default-src 'none'" in headers["Content-Security-Policy"]
            assert request("GET", f"/?cut={nested}&page=2")[0] == 404
            assert request("GET", f"/?cut={nested}&view=comparison&status=invalid")[0] == 400
            assert request("GET", f"/?cut={nested}&row=99")[0] == 400
            assert request("GET", f"/?cut={nested}&cut={nested}")[0] == 400
            assert request("POST", "/")[0] == 405
            cut = archive.cut(nested)
            leaf = digest_leaf(cut.pages["all"][0].digest)
            (output / "artifacts" / "sha256" / leaf[:2] / leaf).write_bytes(b"{}")
            assert request("GET", f"/?cut={nested}")[0] == 500
        finally:
            server.shutdown()
            thread.join(timeout=5)


@pytest.mark.skipif(
    os.environ.get("CONTINUUM_TEST_BROWSER") != "1",
    reason="requires pinned Chromium headless shell",
)
def test_chromium_navigates_detached_checkpoint_graph(detached):
    from continuum.browser_fixture.browser import launch_browser

    output, root, nested = detached
    with ViewerServer(ExecutionArchive(output), 0) as server:
        thread = Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            with launch_browser() as browser:
                origin = f"http://127.0.0.1:{server.server_port}"
                page = browser.new_page()
                unexpected = []
                page.on(
                    "request",
                    lambda request: unexpected.append(request.url)
                    if not request.url.startswith(origin + "/")
                    else None,
                )
                assert page.goto(origin + "/").ok
                page.keyboard.press("Tab")
                assert page.locator(":focus").inner_text() == "Skip to content"
                page.get_by_role("link", name=root[7:19]).click()
                page.get_by_role("link", name="Child checkpoints (1)").click()
                page.get_by_role("link", name=nested[7:19]).click()
                page.get_by_role("link", name="Next").click()
                assert (
                    page.get_by_role("navigation", name="Pagination")
                    .inner_text()
                    .find("Page 2 of 2")
                    >= 0
                )
                page.get_by_label("Attempt status").select_option("invalid")
                page.get_by_role("button", name="Filter").click()
                page.get_by_role("link", name="Compare treatments").click()
                assert "Attrition range" in page.get_by_role("table").inner_text()
                assert not unexpected
        finally:
            server.shutdown()
            thread.join(timeout=5)
