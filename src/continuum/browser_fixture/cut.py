"""Coordinated capture, artifact validation and dependency-ordered restore."""

from collections.abc import Callable, Iterator
from contextlib import AbstractContextManager, ExitStack, contextmanager
from dataclasses import dataclass
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Protocol
from uuid import uuid4

from playwright.sync_api import Browser

from ..artifacts import ArtifactRef, ArtifactStore
from ..core.canonical import digest, json_bytes
from ..core.errors import ArtifactIntegrityError, RestoreMismatchError
from ..integrations._sdk import require_sdk
from .browser import INITIAL_PROFILE, BrowserSession, launch_browser
from .records import (
    DEPENDENCIES,
    PARTICIPANTS,
    PLAYWRIGHT_VERSION,
    BrowserBuild,
    BrowserFragment,
    BrowserProfile,
    BrowserState,
    CutManifest,
    DatabaseFragment,
    Epoch,
    Fragment,
    ParticipantName,
    ParticipantRef,
    QueueFragment,
    validate_causal_state,
    visible_inventory,
)
from .service import HTML, INITIAL_INVENTORY, INITIAL_QUEUE, Backend, InventoryService


@dataclass(frozen=True)
class CompositeCut:
    manifest: CutManifest
    database: DatabaseFragment
    queue: QueueFragment
    browser: BrowserFragment


def load_cut(store: ArtifactStore, ref: ArtifactRef) -> CompositeCut:
    """Authenticate typed references and causal state before creating a branch."""
    manifest = store.get(CutManifest, ref)
    db_ref, queue_ref, browser_ref = manifest.participants
    db = store.get(DatabaseFragment, db_ref.artifact)
    queue = store.get(QueueFragment, queue_ref.artifact)
    browser = store.get(BrowserFragment, browser_ref.artifact)
    if any(fragment.epoch != manifest.epoch for fragment in (db, queue, browser)):
        raise ArtifactIntegrityError("stale or foreign participant epoch")
    _validate_state(manifest.epoch, db, queue, browser)
    return CompositeCut(manifest, db, queue, browser)


def _validate_state(
    epoch: Epoch, db: DatabaseFragment, queue: QueueFragment, browser: BrowserFragment
) -> None:
    validate_causal_state(db.state, queue.state)
    if browser.state.visible != visible_inventory(epoch.generation, db.state, queue.state):
        raise RestoreMismatchError("browser observation does not match the synchronized backend")


@dataclass
class Branch:
    backend: Backend
    prefix: str = ""
    session: BrowserSession | None = None

    @property
    def browser(self) -> BrowserSession:
        if self.session is None:
            raise RuntimeError("fixture browser has not been mounted")
        return self.session


class StateParticipant(Protocol):
    @property
    def name(self) -> ParticipantName: ...
    def prepare_barrier(self, branch: Branch, release: ExitStack) -> None: ...
    def capture_fragment(self, branch: Branch, epoch: Epoch) -> Fragment: ...
    def restore_fragment(self, branch: Branch, fragment: Fragment, cleanup: ExitStack) -> None: ...
    def validate(self, branch: Branch, expected: Fragment) -> None: ...


class _DatabaseParticipant:
    name: ParticipantName = "database"

    def prepare_barrier(self, branch: Branch, release: ExitStack) -> None:
        branch.backend.prepare_barrier()
        release.callback(branch.backend.release)

    def capture_fragment(self, branch: Branch, epoch: Epoch) -> DatabaseFragment:
        return DatabaseFragment(epoch=epoch, state=branch.backend.inventory())

    def restore_fragment(self, branch: Branch, fragment: Fragment, cleanup: ExitStack) -> None:
        if not isinstance(fragment, DatabaseFragment):
            raise ArtifactIntegrityError("database participant has the wrong fragment type")
        branch.backend.restore_database(fragment.state)

    def validate(self, branch: Branch, expected: Fragment) -> None:
        if self.capture_fragment(branch, expected.epoch) != expected:
            raise RestoreMismatchError("restored normalized database rows differ")


class _QueueParticipant:
    name: ParticipantName = "queue"

    def prepare_barrier(self, branch: Branch, release: ExitStack) -> None:
        # The database participant already holds the scheduling and write-admission lock.
        _, db, queue = branch.backend.snapshot()
        validate_causal_state(db, queue)

    def capture_fragment(self, branch: Branch, epoch: Epoch) -> QueueFragment:
        return QueueFragment(epoch=epoch, state=branch.backend.queue())

    def restore_fragment(self, branch: Branch, fragment: Fragment, cleanup: ExitStack) -> None:
        if not isinstance(fragment, QueueFragment):
            raise ArtifactIntegrityError("queue participant has the wrong fragment type")
        branch.backend.restore_queue(fragment.state)

    def validate(self, branch: Branch, expected: Fragment) -> None:
        if self.capture_fragment(branch, expected.epoch) != expected:
            raise RestoreMismatchError("restored pending queue differs")


class _BrowserParticipant:
    name: ParticipantName = "browser"

    def __init__(
        self,
        mount: Callable[[Branch, BrowserProfile, BrowserState], AbstractContextManager[None]],
    ) -> None:
        self.mount = mount

    def prepare_barrier(self, branch: Branch, release: ExitStack) -> None:
        # There are no timers or automatic writers. A Playwright call checks UI readiness while
        # the same thread owns the DB and queue barrier. Any queued server write is rejected.
        branch.browser.require_ready()

    def capture_fragment(self, branch: Branch, epoch: Epoch) -> BrowserFragment:
        return BrowserFragment(epoch=epoch, state=branch.browser.snapshot())

    def restore_fragment(self, branch: Branch, fragment: Fragment, cleanup: ExitStack) -> None:
        if not isinstance(fragment, BrowserFragment):
            raise ArtifactIntegrityError("browser participant has the wrong fragment type")
        state = fragment.state
        cleanup.enter_context(self.mount(branch, state.profile, state))

    def validate(self, branch: Branch, expected: Fragment) -> None:
        if self.capture_fragment(branch, expected.epoch) != expected:
            raise RestoreMismatchError("restored browser profile, route, UI or observation differs")


class Fixture:
    """Own the explicitly scoped loopback service and one pinned Chromium process."""

    def __init__(self, service: InventoryService, browser: Browser, directory: Path) -> None:
        self._service = service
        self._browser = browser
        self._directory = directory
        self.build = BrowserBuild(
            app_digest=digest(HTML),
            fixture_digest=digest(
                json_bytes(
                    {
                        "contract": "inventory-sqlite-fifo-fix-v1",
                        "inventory": INITIAL_INVENTORY.model_dump(),
                        "queue": INITIAL_QUEUE.model_dump(),
                    }
                )
            ),
            playwright=PLAYWRIGHT_VERSION,
            chromium=browser.version,
        )
        participants: tuple[StateParticipant, ...] = (
            _DatabaseParticipant(),
            _QueueParticipant(),
            _BrowserParticipant(self._mount),
        )
        self._participants = {participant.name: participant for participant in participants}

    @contextmanager
    def _backend(self, generation: int) -> Iterator[Branch]:
        with TemporaryDirectory(prefix="branch-", dir=self._directory) as temporary:
            branch = Branch(Backend(Path(temporary) / "inventory.sqlite", uuid4().hex, generation))
            try:
                yield branch
            finally:
                branch.backend.close()

    @contextmanager
    def _mount(
        self,
        branch: Branch,
        profile: BrowserProfile,
        state: BrowserState | None = None,
    ) -> Iterator[None]:
        branch.prefix = self._service.mount(branch.backend)
        try:
            branch.session = BrowserSession(
                self._browser,
                self._service.origin,
                branch.prefix,
                profile,
                state.app if state is not None else None,
            )
            try:
                yield
            finally:
                branch.browser.close()
                branch.session = None
        finally:
            self._service.unmount(branch.backend)

    @contextmanager
    def start(self) -> Iterator[Branch]:
        with self._backend(0) as branch:
            branch.backend.restore_database(INITIAL_INVENTORY)
            branch.backend.restore_queue(INITIAL_QUEUE)
            with self._mount(branch, INITIAL_PROFILE):
                yield branch

    @contextmanager
    def storage_only_control(
        self,
        live: Branch,
        profile: BrowserProfile,
    ) -> Iterator[BrowserSession]:
        """R2 negative arm. Open a fresh storage-seeded context against a live changed backend."""
        session = BrowserSession(self._browser, self._service.origin, live.prefix, profile, None)
        try:
            yield session
        finally:
            session.close()

    def capture(self, branch: Branch, store: ArtifactStore) -> ArtifactRef:
        with ExitStack() as release:
            for name in PARTICIPANTS:
                self._participants[name].prepare_barrier(branch, release)
            epoch, _, _ = branch.backend.snapshot()
            database, queue, browser = (
                self._participants[name].capture_fragment(branch, epoch) for name in PARTICIPANTS
            )
            if not (
                isinstance(database, DatabaseFragment)
                and isinstance(queue, QueueFragment)
                and isinstance(browser, BrowserFragment)
            ):
                raise ArtifactIntegrityError("captured participant type does not match protocol")
            _validate_state(epoch, database, queue, browser)
        artifacts: dict[ParticipantName, ArtifactRef] = {}
        refs: list[ParticipantRef] = []
        for name, fragment in zip(PARTICIPANTS, (database, queue, browser), strict=True):
            artifacts[name] = store.put(fragment)
            refs.append(
                ParticipantRef(
                    name=name,
                    artifact=artifacts[name],
                    dependencies=tuple(artifacts[parent].digest for parent in DEPENDENCIES[name]),
                )
            )
        return store.put(CutManifest(epoch=epoch, build=self.build, participants=tuple(refs)))

    @contextmanager
    def restore(self, store: ArtifactStore, ref: ArtifactRef) -> Iterator[Branch]:
        cut = load_cut(store, ref)
        if cut.manifest.build != self.build:
            raise RestoreMismatchError("composite fixture build or browser runtime is incompatible")
        with self._backend(cut.manifest.epoch.generation) as branch, ExitStack() as cleanup:
            participants = zip(PARTICIPANTS, (cut.database, cut.queue, cut.browser), strict=True)
            for name, fragment in participants:
                participant = self._participants[name]
                participant.restore_fragment(branch, fragment, cleanup)
                participant.validate(branch, fragment)
            if branch.backend.snapshot()[0].generation != cut.manifest.epoch.generation:
                raise RestoreMismatchError("restored backend generation differs")
            yield branch


@contextmanager
def open_fixture(workspace: Path) -> Iterator[Fixture]:
    require_sdk("playwright", PLAYWRIGHT_VERSION, "browser")
    with TemporaryDirectory(prefix="inventory-service-", dir=workspace) as directory:
        with launch_browser() as browser:
            service = InventoryService()
            try:
                yield Fixture(service, browser, Path(directory))
            finally:
                service.close()
