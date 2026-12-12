"""Offline R2 pilot using actual browser and backend observations."""

import platform
import sqlite3
from pathlib import Path
from statistics import quantiles
from time import perf_counter_ns
from typing import Annotated, Literal

from pydantic import Field

from ..artifacts import ArtifactRef, ArtifactStore, staged_output
from ..core.canonical import encode, identity
from ..core.errors import ArtifactIntegrityError
from ..core.models import Digest, Record, VersionedRecord
from .cut import Branch, CompositeCut, Fixture, load_cut, open_fixture
from .records import (
    BrowserBuild,
    BrowserState,
    CutManifest,
    DatabaseFragment,
    Epoch,
    Inventory,
    ParticipantRef,
    Queue,
)

PROBE_VERSION = "inventory-r2-v1"
DIVERGED_TITLE = "Diverged synthetic inventory"
EXCLUDED = (
    "JavaScript heap and undeclared UI state",
    "additional pages and browser history",
    "IndexedDB, session storage, cache and service workers",
    "open sockets and network state",
    "in-flight writes and running jobs",
    "real accounts, sites and external dependencies",
)


class StateObservation(VersionedRecord):
    generation: int
    database: Inventory
    queue: Queue
    browser: BrowserState


class BrowserTrial(Record):
    trial: int
    cut: ArtifactRef
    expected: StateObservation
    composite: StateObservation
    storage_only: StateObservation
    post_transition: StateObservation
    expected_digest: Digest
    composite_digest: Digest
    storage_only_digest: Digest
    first_storage_only_divergence: Literal["database"]
    sibling_unchanged: bool
    capture_ns: int
    composite_restore_ns: int
    storage_only_restore_ns: int
    probe_ns: int
    cut_bytes: int


class Timing(Record):
    p50_ns: int
    p95_ns: int
    p99_ns: int


class PilotReport(VersionedRecord):
    kind: Literal["continuum.r2-inventory-browser"] = "continuum.r2-inventory-browser"
    probe_version: Literal["inventory-r2-v1"] = PROBE_VERSION
    build: BrowserBuild
    host: str
    machine: str
    python: str
    sqlite: str
    trials: Annotated[tuple[BrowserTrial, ...], Field(min_length=1, max_length=100)]
    composite_passed: int
    storage_only_detected: int
    missing_participant_rejected: bool
    stale_participant_rejected: bool
    missing_cut: ArtifactRef
    stale_cut: ArtifactRef
    siblings_unchanged: int
    capture_timing: Timing
    composite_restore_timing: Timing
    storage_only_restore_timing: Timing
    probe_timing: Timing
    integrity_tolerance: Literal["exact-logical-v1"] = "exact-logical-v1"
    excluded: tuple[str, ...] = EXCLUDED


def _prepared_root(branch: Branch) -> None:
    branch.browser.page.select_option("#preference", "compact")
    branch.browser.page.fill("#quantity", "2")
    branch.browser.action("queue")
    branch.browser.page.fill("#quantity", "3")
    branch.browser.action("queue")
    branch.browser.action("work")
    # Keep controls at their defaults so a storage-only context reconstructs the same UI
    # draft by default. The changed database is the independent source of divergence.
    branch.browser.page.fill("#quantity", "1")


def _observe(branch: Branch, *, browser: BrowserState | None = None) -> StateObservation:
    epoch, database, queue = branch.backend.snapshot()
    return StateObservation(
        generation=epoch.generation,
        database=database,
        queue=queue,
        browser=branch.browser.snapshot() if browser is None else browser,
    )


def _expected(cut: CompositeCut) -> StateObservation:
    return StateObservation(
        generation=cut.manifest.epoch.generation,
        database=cut.database.state,
        queue=cut.queue.state,
        browser=cut.browser.state,
    )


def _negative_manifests(
    store: ArtifactStore,
    cut: CompositeCut,
) -> tuple[ArtifactRef, ArtifactRef]:
    _, queue, browser = cut.manifest.participants
    missing_store = ArtifactStore(store.root / "missing-database")
    missing = missing_store.put(cut.manifest)
    missing_store.put(cut.queue)
    missing_store.put(cut.browser)
    try:
        load_cut(missing_store, missing)
    except ArtifactIntegrityError:
        pass
    else:
        raise RuntimeError("composite cut accepted a missing database artifact")

    stale_db = store.put(
        DatabaseFragment(
            epoch=Epoch(
                source=cut.manifest.epoch.source, generation=cut.manifest.epoch.generation - 1
            ),
            state=cut.database.state,
        )
    )
    stale = store.put(
        CutManifest(
            epoch=cut.manifest.epoch,
            build=cut.manifest.build,
            participants=(
                ParticipantRef(name="database", artifact=stale_db, dependencies=()),
                ParticipantRef(
                    name="queue", artifact=queue.artifact, dependencies=(stale_db.digest,)
                ),
                ParticipantRef(
                    name="browser",
                    artifact=browser.artifact,
                    dependencies=(stale_db.digest, queue.artifact.digest),
                ),
            ),
        )
    )
    try:
        load_cut(store, stale)
    except ArtifactIntegrityError as error:
        if str(error) != "stale or foreign participant epoch":
            raise
    else:
        raise RuntimeError("composite cut accepted a stale database epoch")
    return missing, stale


def _run_trial(fixture: Fixture, store: ArtifactStore, trial: int) -> BrowserTrial:
    with fixture.start() as live:
        _prepared_root(live)
        start = perf_counter_ns()
        ref = fixture.capture(live, store)
        capture_ns = perf_counter_ns() - start
        cut = load_cut(store, ref)
        expected = _expected(cut)
        live.backend.edit(DIVERGED_TITLE)
        start = perf_counter_ns()
        with fixture.storage_only_control(live, expected.browser.profile) as negative:
            storage_only_restore_ns = perf_counter_ns() - start
            storage_only = _observe(live, browser=negative.snapshot())
        if (
            storage_only.browser.profile != expected.browser.profile
            or storage_only.browser.app != expected.browser.app
            or storage_only.queue != expected.queue
            or storage_only.database == expected.database
            or storage_only.browser.visible.title != DIVERGED_TITLE
        ):
            raise RuntimeError("browser-storage-only control did not isolate database divergence")

        start = perf_counter_ns()
        with fixture.restore(store, ref) as treatment:
            composite_restore_ns = perf_counter_ns() - start
            composite = _observe(treatment)
            start = perf_counter_ns()
            with fixture.restore(store, ref) as validation_clone:
                validation_clone.browser.action("work")
                transitioned = _observe(validation_clone)
            sibling_unchanged = _observe(treatment) == expected
            probe_ns = perf_counter_ns() - start
        if (
            composite != expected
            or not sibling_unchanged
            or transitioned.database.reserved != 5
            or transitioned.queue.pending
            or transitioned.browser.visible.available != 7
            or transitioned.browser.visible.pending != 0
            or transitioned.generation != expected.generation + 1
            or transitioned.database.completed[-1:] != expected.queue.pending
        ):
            raise RuntimeError("composite restore or FIFO behavioral probe diverged")
    return BrowserTrial(
        trial=trial,
        cut=ref,
        expected=expected,
        composite=composite,
        storage_only=storage_only,
        post_transition=transitioned,
        expected_digest=identity(expected),
        composite_digest=identity(composite),
        storage_only_digest=identity(storage_only),
        first_storage_only_divergence="database",
        sibling_unchanged=sibling_unchanged,
        capture_ns=capture_ns,
        composite_restore_ns=composite_restore_ns,
        storage_only_restore_ns=storage_only_restore_ns,
        probe_ns=probe_ns,
        cut_bytes=ref.size + sum(entry.artifact.size for entry in cut.manifest.participants),
    )


def _timing(values: list[int]) -> Timing:
    cuts = quantiles(values, n=100, method="inclusive") if len(values) > 1 else values * 99
    return Timing(p50_ns=round(cuts[49]), p95_ns=round(cuts[94]), p99_ns=round(cuts[98]))


def run_pilot(output: Path, *, trial_count: int = 30) -> PilotReport:
    if not 1 <= trial_count <= 100:
        raise ValueError("trial count must be between 1 and 100")
    with staged_output(output) as stage:
        store = ArtifactStore(stage)
        with open_fixture(stage) as fixture:
            trials = tuple(_run_trial(fixture, store, index) for index in range(1, trial_count + 1))
            missing, stale = _negative_manifests(store, load_cut(store, trials[0].cut))
            report = PilotReport(
                build=fixture.build,
                host=platform.platform(),
                machine=platform.machine(),
                python=platform.python_version(),
                sqlite=sqlite3.sqlite_version,
                trials=trials,
                composite_passed=sum(trial.composite == trial.expected for trial in trials),
                storage_only_detected=sum(trial.storage_only != trial.expected for trial in trials),
                missing_participant_rejected=True,
                stale_participant_rejected=True,
                missing_cut=missing,
                stale_cut=stale,
                siblings_unchanged=sum(trial.sibling_unchanged for trial in trials),
                capture_timing=_timing([trial.capture_ns for trial in trials]),
                composite_restore_timing=_timing([trial.composite_restore_ns for trial in trials]),
                storage_only_restore_timing=_timing(
                    [trial.storage_only_restore_ns for trial in trials]
                ),
                probe_timing=_timing([trial.probe_ns for trial in trials]),
            )
        store.write_named("report.json", data=encode(report))
    return report
