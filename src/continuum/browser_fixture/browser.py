"""Declared browser state at one supported Chromium page and one local branch."""

from collections.abc import Iterator
from contextlib import contextmanager
from typing import Literal, cast

from playwright.sync_api import Browser, BrowserContext, Error, Route, StorageState, sync_playwright

from ..core.errors import CapabilityError, RestoreMismatchError
from ..core.models import Record
from .records import (
    APP_PATH,
    CHROMIUM_VERSION,
    AppState,
    BrowserProfile,
    BrowserState,
    Label,
    VisibleInventory,
)
from .service import QuiescenceError

COOKIE_NAME = "fixture-color"
PREFERENCE_KEY = "fixture-display"
INITIAL_PROFILE = BrowserProfile(cookie="fixture-blue", preference="list")


class _Reading(Record):
    ready: bool
    panel: Literal["details", "reservations"]
    draft: Label
    quantity: str
    visible: VisibleInventory | None


@contextmanager
def launch_browser() -> Iterator[Browser]:
    with sync_playwright() as playwright:
        try:
            browser = playwright.chromium.launch(headless=True, timeout=15_000)
        except Error as error:
            raise CapabilityError(
                "pinned Chromium unavailable; run python -m playwright install "
                "--only-shell chromium"
            ) from error
        try:
            if browser.version != CHROMIUM_VERSION:
                raise CapabilityError("Chromium version is outside the composite fixture contract")
            yield browser
        finally:
            browser.close()


def scoped_context(
    browser: Browser, allowed: frozenset[str], storage: StorageState | None = None
) -> BrowserContext:
    """Open a fresh context whose requests are limited to its own declared loopback routes."""
    context = browser.new_context(
        storage_state=storage,
        viewport={"width": 1024, "height": 768},
        locale="en-US",
        timezone_id="UTC",
        service_workers="block",
        accept_downloads=False,
    )
    try:

        def route(request: Route) -> None:
            if request.request.url in allowed:
                request.continue_()
            else:
                request.abort()

        context.route("**/*", route)
        context.route_web_socket("**/*", lambda connection: connection.close())
        context.set_default_timeout(5_000)
        return context
    except BaseException:
        context.close()
        raise


class BrowserSession:
    def __init__(
        self,
        browser: Browser,
        origin: str,
        prefix: str,
        profile: BrowserProfile,
        state: AppState | None,
    ) -> None:
        self.origin = origin
        self.url = prefix + APP_PATH
        self.context = scoped_context(
            browser,
            frozenset(prefix + path for path in (APP_PATH, "/state", "/edit", "/enqueue", "/work")),
            self._storage(profile),
        )
        try:
            self.page = self.context.new_page()
            response = self.page.goto(self.url)
            if response is None or not response.ok:
                raise RestoreMismatchError("fixture navigation did not load the approved page")
            self.wait_ready()
            if state is not None:
                self.page.select_option("#panel", state.panel)
                self.page.fill("#draft", state.draft)
                self.page.fill("#quantity", state.quantity)
        except BaseException:
            self.context.close()
            raise

    def _storage(self, profile: BrowserProfile) -> StorageState:
        return {
            "cookies": [
                {
                    "name": COOKIE_NAME,
                    "value": profile.cookie,
                    "domain": "127.0.0.1",
                    "path": "/",
                    "expires": -1,
                    "httpOnly": True,
                    "secure": False,
                    "sameSite": "Strict",
                }
            ],
            "origins": [
                {
                    "origin": self.origin,
                    "localStorage": [
                        {
                            "name": PREFERENCE_KEY,
                            "value": profile.preference,
                        }
                    ],
                }
            ],
        }

    def _profile(self, context: BrowserContext) -> BrowserProfile:
        state = context.storage_state(indexed_db=False)
        cookies, origins = state.get("cookies", []), state.get("origins", [])
        if len(cookies) != 1 or len(origins) != 1:
            raise QuiescenceError("browser profile exceeds the fixture storage contract")
        local = origins[0]["localStorage"]
        if len(local) != 1:
            raise QuiescenceError("unexpected local storage in the fixture profile")
        profile = BrowserProfile.model_validate(
            {
                "cookie": cookies[0].get("value"),
                "preference": local[0]["value"],
            }
        )
        if self._storage(profile) != state:
            raise QuiescenceError("browser profile does not match approved synthetic storage")
        return profile

    def wait_ready(self, *, timeout: float = 5_000) -> None:
        self.page.wait_for_function(
            "() => window.fixtureSnapshot?.().ready === true", timeout=timeout
        )

    def require_ready(self) -> None:
        if self.page.evaluate("() => window.fixtureSnapshot?.().ready === true") is not True:
            raise QuiescenceError("browser has an active or failed action")

    def snapshot(self) -> BrowserState:
        if self.context.pages != [self.page] or self.page.url != self.url:
            raise QuiescenceError("composite fixture supports exactly one approved inventory page")
        data = _Reading.model_validate_json(
            cast(str, self.page.evaluate("() => JSON.stringify(window.fixtureSnapshot())"))
        )
        if not data.ready or data.visible is None:
            raise QuiescenceError("browser has an active or failed action")
        return BrowserState(
            profile=self._profile(self.context),
            visible=data.visible,
            app=AppState(page=APP_PATH, panel=data.panel, draft=data.draft, quantity=data.quantity),
        )

    def action(
        self, name: Literal["save", "queue", "work", "refresh"], *, timeout: float = 5_000
    ) -> None:
        self.page.click("#" + name, timeout=timeout)
        self.wait_ready(timeout=timeout)

    def close(self) -> None:
        self.context.close()
