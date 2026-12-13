"""Run and recheck the controlled browser profiles through v2 execution and its journal."""

import argparse
import platform
import sqlite3
from collections import Counter
from collections.abc import Callable, Iterator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from time import perf_counter_ns

from playwright.sync_api import Browser

from ..artifacts import staged_output
from ..core.canonical import decode, encode
from ..core.models import Record, VersionedRecord
from ..execution import (
    ArtifactIntegrityError,
    CheckpointManifest,
    Experiment,
    FrozenState,
    LocalStore,
    Outcome,
    RestoreMismatchError,
    RestoreReceipt,
)
from ..integrations._sdk import require_sdk
from ..v2 import BlobRef, Invalid, InvalidReason, Scored
from .browser import launch_browser
from .composite import (
    COMPONENTS,
    Application,
    Component,
    CompositeDomain,
    CompositeEvaluator,
    CompositePolicy,
    Projector,
    RunningApplication,
    read_record,
)
from .inventory_application import open_inventory
from .records import PLAYWRIGHT_VERSION, Inventory
from .review_application import Ledger, review_application


class BrowserTrial(Record):
    cut: BlobRef
    restored: BlobRef
    sibling: BlobRef
    outcome: BlobRef
    invalid_outcome: BlobRef
    omitted: BlobRef
    omitted_components_rejected: int
    first_restore_divergence: str
    cut_ns: int
    restore_ns: int
    cut_bytes: int


class ProfileEvidence(Record):
    profile: str
    fingerprint: str
    experiment_id: str
    trials: tuple[BrowserTrial, ...]


class BrowserEvidence(VersionedRecord):
    host: str
    python: str
    sqlite: str
    playwright: str
    chromium: str
    profiles: tuple[ProfileEvidence, ...]


class _Missing(LocalStore):
    def __init__(self, directory: Path, omitted: BlobRef) -> None:
        super().__init__(directory)
        self.omitted = omitted
        self.rejections = 0

    def get_blob(self, ref: BlobRef) -> bytes:
        if ref == self.omitted:
            self.rejections += 1
            raise ArtifactIntegrityError("negative control withheld one required queue artifact")
        return super().get_blob(ref)


@dataclass(frozen=True, slots=True)
class _Drift:
    app: Application
    database_change: Callable[[bytes], bytes]

    @property
    def name(self) -> str:
        return self.app.name

    @property
    def fingerprint(self) -> str:
        return self.app.fingerprint

    @contextmanager
    def open(
        self, browser: Browser, directory: Path, state: Mapping[Component, bytes] | None
    ) -> Iterator[RunningApplication]:
        if state is None:
            raise AssertionError("drift control requires a captured cut")
        changed_database = self.database_change(state["database"])
        with self.app.open(browser, directory, {**state, "database": changed_database}) as running:
            if (
                running.read("database") != changed_database
                or running.read("browser") == state["browser"]
                or changed_database == state["database"]
            ):
                raise AssertionError("database drift did not reach the restored native browser")
            yield running

    @property
    def project(self) -> Projector:
        return self.app.project


def _change_inventory(data: bytes) -> bytes:
    current = read_record(Inventory, data)
    return encode(current.model_copy(update={"title": "Divergent synthetic inventory"}))


def _change_review(data: bytes) -> bytes:
    current = read_record(Ledger, data)
    return encode(current.model_copy(update={"title": "Divergent synthetic document"}))


def _experiment(
    store: LocalStore, app: Application, browser: Browser, live: Path, identifier: str | None = None
) -> Experiment:
    domain = CompositeDomain(app, browser, live)
    evaluator = CompositeEvaluator.configured(
        name=app.name, fingerprint=app.fingerprint, project=app.project
    )
    return Experiment(store, domain, CompositePolicy(domain), evaluator, experiment_id=identifier)


def _trial(
    experiment: Experiment,
    changed: Experiment,
    directory: Path,
    app: Application,
    browser: Browser,
    live: Path,
    trial: int,
) -> BrowserTrial:
    store = experiment.store
    with experiment.record(2) as root:
        root.step(root.propose())
        proposed = root.propose()
        started = perf_counter_ns()
        cut = root.capture(proposed)
        cut_ns = perf_counter_ns() - started
    manifest = experiment.validate_checkpoint(cut)
    if tuple(item.component_id for item in manifest.components) != COMPONENTS:
        raise AssertionError("public engine has the wrong component inventory")

    started = perf_counter_ns()
    with experiment.restore(cut, replicate=trial) as branch:
        restore_ns = perf_counter_ns() - started
        restored = branch.restore_receipt
        if restored is None:
            raise AssertionError("verified browser restore has no receipt")
        result = branch.rollout()
        outcome = branch.outcome_ref
        if outcome is None or result.evaluation.result != Scored(scalar=1, success=True):
            raise AssertionError("restored asynchronous transition did not reach its frozen target")

    # A second native reconstruction after mutation must still match the same source cut.
    with experiment.restore(cut, replicate=trial + 100) as sibling_branch:
        sibling = sibling_branch.restore_receipt
        if sibling is None:
            raise AssertionError("sibling restore has no receipt")
        if store.get(RestoreReceipt, sibling) != store.get(RestoreReceipt, restored):
            raise AssertionError("fresh sibling diverged after the treatment")

    omitted = manifest.components[2].artifact
    missing_store = _Missing(directory, omitted)
    missing = _experiment(missing_store, app, browser, live, experiment.experiment_id)
    try:
        with missing.restore(cut, replicate=trial + 200):
            raise AssertionError("restore accepted the missing queue component")
    except ArtifactIntegrityError:
        if missing_store.rejections != 1:
            raise

    before = store.events(experiment.experiment_id)[-1].sequence
    try:
        with changed.restore(cut, replicate=trial + 300):
            raise AssertionError("restored browser accepted divergent durable state")
    except RestoreMismatchError:
        pass
    markers = store.events(experiment.experiment_id, after=before)
    invalid = tuple(event.subject for event in markers if event.kind == "outcome" and event.subject)
    if len(invalid) != 1 or any(event.kind == "restore_succeeded" for event in markers):
        raise AssertionError("divergent restore did not publish exactly one invalid outcome")
    invalid_outcome = store.get(Outcome, invalid[0])
    if (
        invalid_outcome.restore_receipt is not None
        or invalid_outcome.evaluation.terminal is not None
        or invalid_outcome.evaluation.result != Invalid(reason=InvalidReason.INCOMPATIBLE_STATE)
    ):
        raise AssertionError("divergent restore produced an ineligible score or receipt")

    return BrowserTrial(
        cut=cut,
        restored=restored,
        sibling=sibling,
        outcome=outcome,
        invalid_outcome=invalid[0],
        omitted=omitted,
        omitted_components_rejected=missing_store.rejections,
        first_restore_divergence="database",
        cut_ns=cut_ns,
        restore_ns=restore_ns,
        cut_bytes=cut.size + sum(component.artifact.size for component in manifest.components),
    )


def _profile(
    output: Path,
    live: Path,
    app: Application,
    browser: Browser,
    database_change: Callable[[bytes], bytes],
    repetitions: int,
) -> ProfileEvidence:
    directory = output / app.name
    store = LocalStore(directory)
    experiment = _experiment(store, app, browser, live)
    changed = _experiment(
        store, _Drift(app, database_change), browser, live, experiment.experiment_id
    )
    trials = tuple(
        _trial(experiment, changed, directory, app, browser, live, trial)
        for trial in range(repetitions)
    )
    experiment.audit()
    return ProfileEvidence(
        profile=app.name,
        fingerprint=app.fingerprint,
        experiment_id=experiment.experiment_id,
        trials=trials,
    )


def run_composite_pilot(output: Path, *, trials: int = 30) -> BrowserEvidence:
    if type(trials) is not int or not 1 <= trials <= 100:
        raise ValueError("browser trial count must be between 1 and 100")
    require_sdk("playwright", PLAYWRIGHT_VERSION, "browser")
    with staged_output(output) as stage:
        live = stage / "live-resources"
        live.mkdir()
        with launch_browser() as browser, open_inventory(browser) as inventory:
            evidence = BrowserEvidence(
                host=platform.platform(),
                python=platform.python_version(),
                sqlite=sqlite3.sqlite_version,
                playwright=PLAYWRIGHT_VERSION,
                chromium=browser.version,
                profiles=(
                    _profile(stage, live, inventory, browser, _change_inventory, trials),
                    _profile(
                        stage, live, review_application(browser), browser, _change_review, trials
                    ),
                ),
            )
        live.rmdir()
        (stage / "browser-composite.json").write_bytes(encode(evidence))
        audit_composite_pilot(stage)
    return evidence


def audit_composite_pilot(output: Path) -> BrowserEvidence:
    evidence = decode(BrowserEvidence, (output / "browser-composite.json").read_bytes())
    if tuple(profile.profile for profile in evidence.profiles) != ("inventory", "review"):
        raise ArtifactIntegrityError("unexpected composite browser profiles")
    for profile in evidence.profiles:
        store = LocalStore(output / profile.profile)
        events = store.events(profile.experiment_id)
        cut_refs = {
            (event.subject.digest, event.subject.size)
            for event in events
            if event.kind == "checkpoint" and event.subject is not None
        }
        outcome_refs = {
            (event.subject.digest, event.subject.size)
            for event in events
            if event.kind == "outcome" and event.subject is not None
        }
        restored_attempts = {
            event.lineage.attempt_id: store.get(RestoreReceipt, event.subject)
            for event in events
            if event.kind == "restore_succeeded" and event.subject is not None
        }
        if (
            cut_refs != {(trial.cut.digest, trial.cut.size) for trial in profile.trials}
            or outcome_refs
            != {
                (ref.digest, ref.size)
                for trial in profile.trials
                for ref in (trial.outcome, trial.invalid_outcome)
            }
            or len(cut_refs) != len(profile.trials)
        ):
            raise ArtifactIntegrityError(
                "browser report does not match its checkpoint and outcome journal"
            )
        if Counter(receipt.cut.digest for receipt in restored_attempts.values()) != Counter(
            {trial.cut.digest: 2 for trial in profile.trials}
        ):
            raise ArtifactIntegrityError(
                "browser report lacks independent restored sibling attempts"
            )
        for trial in profile.trials:
            manifest = store.get(CheckpointManifest, trial.cut)
            restored = store.get(RestoreReceipt, trial.restored)
            sibling = store.get(RestoreReceipt, trial.sibling)
            outcome = store.get(Outcome, trial.outcome)
            invalid = store.get(Outcome, trial.invalid_outcome)
            frozen_ref = outcome.evaluation.terminal
            if (
                tuple(item.component_id for item in manifest.components) != COMPONENTS
                or any(
                    item.backend_fingerprint != profile.fingerprint for item in manifest.components
                )
                or trial.omitted != manifest.components[2].artifact
                or restored.cut != trial.cut
                or (restored.components, restored.probes) != (manifest.components, manifest.probes)
                or restored != sibling
                or outcome.restore_receipt != trial.restored
                or restored_attempts.get(outcome.lineage.attempt_id) != restored
                or outcome.evaluation.result != Scored(scalar=1, success=True)
                or invalid.parent_cut != trial.cut
                or invalid.evaluation.result != Invalid(reason=InvalidReason.INCOMPATIBLE_STATE)
                or invalid.evaluation.terminal is not None
                or invalid.restore_receipt is not None
                or frozen_ref is None
                or trial.first_restore_divergence != "database"
                or trial.omitted_components_rejected != 1
                or trial.cut_bytes
                != trial.cut.size + sum(item.artifact.size for item in manifest.components)
            ):
                raise ArtifactIntegrityError(
                    "browser trial evidence differs from its stored proofs"
                )
            frozen = store.get(FrozenState, frozen_ref.artifact)
            if tuple(item.component_id for item in frozen.components) != COMPONENTS:
                raise ArtifactIntegrityError("frozen browser outcome lacks a declared component")
            for fragment in (*manifest.components, *frozen.components):
                store.get_blob(fragment.artifact)
    return evidence


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("operation", choices=("run", "audit"))
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--trials", type=int, default=30)
    args = parser.parse_args(argv)
    evidence = (
        run_composite_pilot(args.output, trials=args.trials)
        if args.operation == "run"
        else audit_composite_pilot(args.output)
    )
    for profile in evidence.profiles:
        print(f"{profile.profile}: {len(profile.trials)} audited trials")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
