"""Controlled Chromium profiles use the same public component and audit contracts."""

import os
from dataclasses import fields
from pathlib import Path
from threading import Event

import pytest

from continuum.core.errors import ArtifactIntegrityError, ConsistencyError

requires_browser = pytest.mark.skipif(
    os.environ.get("CONTINUUM_TEST_BROWSER") != "1",
    reason="set CONTINUUM_TEST_BROWSER=1 with the pinned Chromium shell installed",
)


def test_frozen_browser_evaluator_has_no_application_owner() -> None:
    pytest.importorskip("playwright.sync_api")
    from continuum.browser_fixture.composite import CompositeEvaluator
    from continuum.browser_fixture.inventory_application import InventoryApplication
    from continuum.browser_fixture.review_application import ReviewApplication
    from continuum.v2 import bytes_identity

    for name, projector in (
        ("inventory", InventoryApplication.project),
        ("review", ReviewApplication.project),
    ):
        fingerprint = bytes_identity(name.encode("ascii"))
        evaluator = CompositeEvaluator.configured(
            name=name, fingerprint=fingerprint, project=projector
        )
        assert {field.name for field in fields(evaluator)} == {"descriptor", "project"}
        assert evaluator.project is projector
        assert getattr(evaluator.project, "__self__", None) is None
        assert projector.__closure__ is None
        assert evaluator.descriptor.identity.configuration_digest == fingerprint


@requires_browser
def test_two_applications_through_public_execution_and_offline_readback(tmp_path: Path) -> None:
    from continuum.browser_fixture.composite_pilot import audit_composite_pilot, run_composite_pilot
    from continuum.core.canonical import encode

    output = tmp_path / "evidence"
    evidence = run_composite_pilot(output, trials=1)
    assert audit_composite_pilot(output) == evidence
    assert tuple(profile.profile for profile in evidence.profiles) == ("inventory", "review")
    assert len({profile.fingerprint for profile in evidence.profiles}) == 2
    for profile in evidence.profiles:
        trial = profile.trials[0]
        assert trial.omitted_components_rejected == 1
        assert trial.first_restore_divergence == "database"
        assert trial.cut_ns > 0 and trial.restore_ns > 0 and trial.cut_bytes > 0
    assert not (output / "live-resources").exists()

    inventory, review = evidence.profiles
    trial = inventory.trials[0].model_copy(update={"omitted_components_rejected": 0})
    altered = evidence.model_copy(
        update={"profiles": (inventory.model_copy(update={"trials": (trial,)}), review)}
    )
    (output / "browser-composite.json").write_bytes(encode(altered))
    with pytest.raises(ArtifactIntegrityError, match="trial evidence"):
        audit_composite_pilot(output)


@requires_browser
def test_review_refuses_cut_and_new_mutation_while_worker_is_active(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from continuum.browser_fixture.browser import launch_browser
    from continuum.browser_fixture.composite import Action
    from continuum.browser_fixture.review_application import review_application
    from continuum.execution import Deadline

    started, release = Event(), Event()
    with launch_browser() as browser:
        app = review_application(browser)
        with app.open(browser, tmp_path, None) as branch:
            branch.apply(Action(kind="enqueue"), Deadline.after(5))
            complete = branch.review._complete

            def held() -> None:
                started.set()
                if not release.wait(3):
                    raise TimeoutError("test worker gate was not released")
                complete()

            monkeypatch.setattr(branch.review, "_complete", held)
            worker = branch.review.dispatch()
            try:
                assert started.wait(2)
                with pytest.raises(ConsistencyError, match="paused or active"):
                    branch.quiesce(Deadline.after(2))
                with pytest.raises(ConsistencyError, match="admission is closed"):
                    branch.review.enqueue("approve")
            finally:
                release.set()
                worker.result(timeout=3)
