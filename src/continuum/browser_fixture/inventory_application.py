"""Bridge the historical inventory application to the public composite runtime."""

from collections.abc import Iterator, Mapping
from contextlib import ExitStack, contextmanager
from dataclasses import dataclass
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4

from playwright.sync_api import Browser

from ..core.canonical import encode, json_bytes
from ..core.models import Record
from ..execution import ConsistencyError, Deadline, RestoreMismatchError
from .browser import INITIAL_PROFILE, BrowserSession
from .composite import Action, Component, Progress, browser_timeout_ms, fingerprint, read_record
from .records import (
    APP_PATH,
    AppState,
    BrowserState,
    Generation,
    Inventory,
    Queue,
    validate_causal_state,
    visible_inventory,
)
from .service import (
    HTML,
    INITIAL_INVENTORY,
    INITIAL_QUEUE,
    Backend,
    InventoryService,
    QuiescenceError,
)


class InventoryClock(Record):
    generation: Generation


_BROWSER_START = BrowserState(
    profile=INITIAL_PROFILE,
    app=AppState(page=APP_PATH, panel="details", draft="", quantity="1"),
    visible=visible_inventory(0, INITIAL_INVENTORY, INITIAL_QUEUE),
)
_INITIAL: Mapping[Component, bytes] = {
    "service": encode(InventoryClock(generation=0)),
    "database": encode(INITIAL_INVENTORY),
    "queue": encode(INITIAL_QUEUE),
    "browser": encode(_BROWSER_START),
}


@dataclass(frozen=True, slots=True)
class InventoryBranch:
    backend: Backend
    browser: BrowserSession

    def quiesce(self, deadline: Deadline) -> None:
        try:
            self.backend.prepare_barrier()
            try:
                self.browser.require_ready()
                deadline.check()
            except BaseException:
                self.backend.release()
                raise
        except QuiescenceError as error:
            raise ConsistencyError("inventory cannot establish a coordinated cut") from error

    def resume(self) -> None:
        self.backend.release()

    def read(self, component: Component) -> bytes:
        if component == "service":
            return encode(InventoryClock(generation=self.backend.snapshot()[0].generation))
        if component == "database":
            return encode(self.backend.inventory())
        if component == "queue":
            return encode(self.backend.queue())
        return encode(self.browser.snapshot())

    def apply(self, action: Action, deadline: Deadline) -> None:
        if action.kind == "enqueue":
            self.browser.page.fill("#quantity", "2", timeout=browser_timeout_ms(deadline))
        self.browser.action(
            "queue" if action.kind == "enqueue" else "work",
            timeout=browser_timeout_ms(deadline),
        )

    def observable(self) -> bytes:
        page = self.browser.page
        fields = ("#title", "#available", "#pending")
        return json_bytes([page.locator(field).inner_text() for field in fields])


@dataclass(frozen=True, slots=True)
class InventoryApplication:
    service: InventoryService
    fingerprint: str
    name: str = "inventory"

    @contextmanager
    def open(
        self, browser: Browser, directory: Path, state: Mapping[Component, bytes] | None
    ) -> Iterator[InventoryBranch]:
        components = _INITIAL if state is None else state
        clock = read_record(InventoryClock, components["service"])
        inventory = read_record(Inventory, components["database"])
        queue = read_record(Queue, components["queue"])
        view = read_record(BrowserState, components["browser"])
        validate_causal_state(inventory, queue)
        with ExitStack() as resources:
            branch_directory = resources.enter_context(TemporaryDirectory(dir=directory))
            backend = Backend(
                Path(branch_directory) / "inventory.sqlite", uuid4().hex, clock.generation
            )
            resources.callback(backend.close)
            backend.restore_database(inventory)
            backend.restore_queue(queue)
            prefix = self.service.mount(backend)
            resources.callback(self.service.unmount, backend)
            session = BrowserSession(browser, self.service.origin, prefix, view.profile, view.app)
            resources.callback(session.close)
            yield InventoryBranch(backend, session)

    @staticmethod
    def project(components: Mapping[Component, bytes]) -> Progress:
        clock = read_record(InventoryClock, components["service"])
        inventory = read_record(Inventory, components["database"])
        queue = read_record(Queue, components["queue"])
        view = read_record(BrowserState, components["browser"])
        validate_causal_state(inventory, queue)
        if view.visible != visible_inventory(clock.generation, inventory, queue):
            raise RestoreMismatchError(
                "inventory DOM differs from its logical clock, SQLite and queue"
            )
        return Progress(
            pending=len(queue.pending),
            completed=len(inventory.completed),
            target_met=inventory.reserved == 2,
        )


@contextmanager
def open_inventory(browser: Browser) -> Iterator[InventoryApplication]:
    service = InventoryService()
    try:
        yield InventoryApplication(
            service, fingerprint(HTML, browser, _INITIAL, "service.py", "inventory_application.py")
        )
    finally:
        service.close()
