"""The browser cases exercise the installed, pinned Chromium on loopback."""

import os
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import Event
from urllib.error import HTTPError
from urllib.request import urlopen

import pytest
from pydantic import ValidationError

from continuum.artifacts import ArtifactRef, ArtifactStore, digest_leaf
from continuum.browser_fixture.records import (
    DEPENDENCIES,
    CutManifest,
    Epoch,
    ParticipantRef,
    Queue,
    Reservation,
    participant_order,
)
from continuum.browser_fixture.service import QuiescenceError
from continuum.core.errors import ArtifactIntegrityError, RestoreMismatchError

requires_browser = pytest.mark.skipif(
    os.environ.get("CONTINUUM_TEST_BROWSER") != "1",
    reason="set CONTINUUM_TEST_BROWSER=1 after installing the pinned Chromium shell",
)


def test_participant_graph_rejects_unknown_dependencies_and_cycles() -> None:
    assert participant_order(DEPENDENCIES) == ("database", "queue", "browser")
    with pytest.raises(ArtifactIntegrityError, match="missing"):
        participant_order({"browser": ("queue",)})
    with pytest.raises(ArtifactIntegrityError, match="cyclic"):
        participant_order({"database": ("queue",), "queue": ("database",)})


@requires_browser
def test_capture_and_restore_on_a_fresh_origin(tmp_path: Path) -> None:
    from continuum.browser_fixture.cut import load_cut, open_fixture

    store = ArtifactStore(tmp_path / "cut")
    with open_fixture(tmp_path) as fixture, fixture.start() as root:
        root.browser.page.select_option("#panel", "reservations")
        root.browser.page.select_option("#preference", "compact")
        root.browser.page.fill("#draft", "Draft only")
        root.browser.page.fill("#quantity", "2")
        root.browser.action("queue")
        root.browser.context.add_cookies(
            [
                {
                    "name": "fixture-color",
                    "value": "fixture-green",
                    "domain": "127.0.0.1",
                    "path": "/",
                    "httpOnly": True,
                    "secure": False,
                    "sameSite": "Strict",
                }
            ]
        )
        root.browser.page.fill("#quantity", "4")
        ref = fixture.capture(root, store)
        assert fixture.capture(root, store) == ref
        cut = load_cut(store, ref)
        assert cut.manifest.epoch == cut.database.epoch == cut.queue.epoch == cut.browser.epoch
        assert cut.queue.state.pending == (Reservation(serial=1, quantity=2),)
        source_namespace = root.backend.namespace
        source_db = root.backend.path
    assert not source_db.exists()

    with open_fixture(tmp_path) as fixture, fixture.restore(store, ref) as restored:
        assert restored.backend.namespace != source_namespace
        assert restored.browser.snapshot() == cut.browser.state
        assert restored.browser.page.input_value("#quantity") == "4"
        assert restored.browser.page.input_value("#draft") == "Draft only"
        assert restored.browser.page.input_value("#panel") == "reservations"
        assert restored.browser.page.input_value("#preference") == "compact"
        assert restored.browser.snapshot().profile.cookie == "fixture-green"
        restored.browser.action("work")
        assert restored.backend.inventory().reserved == 2
        assert restored.backend.queue().pending == ()
        assert restored.browser.snapshot().visible.available == 10


@requires_browser
def test_storage_only_detects_changed_server_and_forks_isolate_browsers(tmp_path: Path) -> None:
    from continuum.browser_fixture.cut import load_cut, open_fixture

    store = ArtifactStore(tmp_path / "cut")
    with open_fixture(tmp_path) as fixture, fixture.start() as root:
        root.browser.page.select_option("#preference", "compact")
        ref = fixture.capture(root, store)
        expected = load_cut(store, ref)
        root.backend.edit("Different live server")
        with fixture.storage_only_control(root, expected.browser.state.profile) as negative:
            assert negative.snapshot().profile == expected.browser.state.profile
            assert negative.snapshot().app == expected.browser.state.app
            assert root.backend.queue() == expected.queue.state
            assert negative.snapshot().visible.title == "Different live server"
            assert root.backend.inventory() != expected.database.state

        with fixture.restore(store, ref) as first, fixture.restore(store, ref) as sibling:
            assert len({branch.backend.namespace for branch in (root, first, sibling)}) == 3
            first.browser.page.select_option("#preference", "list")
            first.browser.page.fill("#draft", "First branch title")
            first.browser.action("save")
            assert first.backend.inventory().title == "First branch title"
            assert sibling.browser.snapshot() == expected.browser.state
            assert sibling.backend.inventory() == expected.database.state
            assert root.backend.inventory().title == "Different live server"
            assert (
                first.browser.page.evaluate(
                    "url => fetch(url).then(() => 'allowed', () => 'blocked')",
                    sibling.prefix + "/state",
                )
                == "blocked"
            )
        assert not first.backend.path.exists()
        with pytest.raises(HTTPError) as error, urlopen(first.prefix + "/state", timeout=3):
            pytest.fail("removed fixture branch was still reachable")
        assert error.value.code == 404


@requires_browser
def test_cut_rejects_active_work_and_releases_barrier(tmp_path: Path) -> None:
    from continuum.browser_fixture.cut import open_fixture

    store = ArtifactStore(tmp_path / "cut")
    with open_fixture(tmp_path) as fixture, fixture.start() as root:
        root.browser.action("queue")
        gate = Event()
        future = root.backend.dispatch(gate)
        try:
            with pytest.raises(QuiescenceError, match="in flight"):
                fixture.capture(root, store)
            assert not store.root.exists()
        finally:
            gate.set()
            future.result(timeout=5)

        with pytest.raises(RestoreMismatchError, match="synchronized"):
            fixture.capture(root, store)
        assert not store.root.exists()
        root.browser.action("refresh")
        root.backend.prepare_barrier()
        try:
            with ThreadPoolExecutor(max_workers=1) as executor:
                with pytest.raises(QuiescenceError, match="frozen"):
                    executor.submit(root.backend.edit, "Rejected").result(timeout=3)
        finally:
            root.backend.release()
        assert fixture.capture(root, store).size > 0


@requires_browser
def test_cut_checks_active_browser_and_unsupported_navigation(tmp_path: Path) -> None:
    from continuum.browser_fixture.cut import open_fixture

    store = ArtifactStore(tmp_path / "cut")
    with open_fixture(tmp_path) as fixture, fixture.start() as root:
        page = root.browser.page
        page.evaluate("""() => {
            const fetch = window.fetch;
            window.fetch = (...args) => new Promise(resolve => {
                window.resumeFetch = () => {window.fetch = fetch; resolve(fetch(...args));};
            });
            document.getElementById('refresh').click();
        }""")
        page.wait_for_function("() => typeof window.resumeFetch === 'function'")
        with pytest.raises(QuiescenceError, match="browser has an active"):
            fixture.capture(root, store)
        page.evaluate("() => {window.resumeFetch();}")
        root.browser.wait_ready()
        popup = root.browser.context.new_page()
        try:
            with pytest.raises(QuiescenceError, match="exactly one"):
                fixture.capture(root, store)
        finally:
            popup.close()
        assert fixture.capture(root, store).size > 0


@requires_browser
def test_cut_rejects_omission_corruption_epoch_and_causal_state(tmp_path: Path) -> None:
    from continuum.browser_fixture.cut import load_cut, open_fixture

    store = ArtifactStore(tmp_path / "cut")
    with open_fixture(tmp_path) as fixture, fixture.start() as branch:
        branch.browser.action("queue")
        ref = fixture.capture(branch, store)
    cut = load_cut(store, ref)
    db_ref, queue_ref, browser_ref = cut.manifest.participants
    with pytest.raises(ValidationError, match="missing, extra, or unordered"):
        CutManifest.model_validate(cut.manifest.model_copy(update={"participants": (browser_ref,)}))
    with pytest.raises(ValidationError, match="dependency reference"):
        CutManifest.model_validate(
            cut.manifest.model_copy(
                update={
                    "participants": (
                        db_ref,
                        queue_ref,
                        browser_ref.model_copy(update={"dependencies": ()}),
                    ),
                }
            )
        )

    def replace_queue(queue_artifact: ArtifactRef) -> ArtifactRef:
        return store.put(
            CutManifest(
                epoch=cut.manifest.epoch,
                build=cut.manifest.build,
                participants=(
                    db_ref,
                    ParticipantRef(
                        name="queue",
                        artifact=queue_artifact,
                        dependencies=(db_ref.artifact.digest,),
                    ),
                    ParticipantRef(
                        name="browser",
                        artifact=browser_ref.artifact,
                        dependencies=(db_ref.artifact.digest, queue_artifact.digest),
                    ),
                ),
            )
        )

    foreign = store.put(
        cut.queue.model_copy(
            update={
                "epoch": Epoch(source="a" * 32, generation=cut.manifest.epoch.generation),
            }
        )
    )
    with pytest.raises(ArtifactIntegrityError, match="stale or foreign"):
        load_cut(store, replace_queue(foreign))
    impossible = store.put(
        cut.queue.model_copy(
            update={
                "state": Queue(next_serial=2, pending=(Reservation(serial=2, quantity=1),)),
            }
        )
    )
    with pytest.raises(ArtifactIntegrityError, match="reservation sequences"):
        load_cut(store, replace_queue(impossible))

    leaf = digest_leaf(db_ref.artifact.digest)
    database_path = store.root / "artifacts" / "sha256" / leaf[:2] / leaf
    data = database_path.read_bytes()
    database_path.write_bytes(data.replace(b"Copper washer", b"Copper Washer"))
    with pytest.raises(ArtifactIntegrityError, match="digest or size mismatch"):
        load_cut(store, ref)
    database_path.unlink()
    with pytest.raises(ArtifactIntegrityError, match="could not read"):
        load_cut(store, ref)


@requires_browser
def test_queue_bounds_and_failed_browser_context_cleanup(tmp_path: Path, monkeypatch) -> None:
    from continuum.browser_fixture.browser import BrowserSession
    from continuum.browser_fixture.cut import open_fixture

    store = ArtifactStore(tmp_path / "cut")
    with open_fixture(tmp_path) as fixture, fixture.start() as root:
        with pytest.raises(ValueError, match="insufficient stock"):
            root.backend.enqueue(13)
        assert root.backend.snapshot()[0].generation == 0
        for _ in range(4):
            root.browser.action("queue")
        with pytest.raises(ValueError, match="at capacity"):
            root.backend.enqueue(1)
        ref = fixture.capture(root, store)

        def fail_snapshot(self):
            raise RestoreMismatchError("injected browser validation failure")

        with monkeypatch.context() as fault:
            fault.setattr(BrowserSession, "snapshot", fail_snapshot)
            with pytest.raises(RestoreMismatchError, match="injected"), fixture.restore(store, ref):
                pytest.fail("failed restore exposed a browser branch")
        with fixture.restore(store, ref) as after:
            assert len(after.backend.queue().pending) == 4
            assert after.browser.snapshot().visible.pending == 4
        service_path = root.backend.path.parent.parent
        assert tuple(service_path.iterdir()) == (root.backend.path.parent,)
