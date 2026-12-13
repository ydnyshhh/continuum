"""A controlled editorial review app with its own SQLite ledger and asynchronous queue."""

import sqlite3
from collections.abc import Iterator, Mapping
from concurrent.futures import Future, ThreadPoolExecutor
from contextlib import ExitStack, closing, contextmanager
from dataclasses import dataclass
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import RLock, Thread
from typing import Annotated, Literal, cast

from playwright.sync_api import Browser, BrowserContext
from pydantic import Field, StringConstraints

from ..core.canonical import encode, json_bytes
from ..core.models import Record
from ..execution import ConsistencyError, Deadline, RestoreMismatchError
from .browser import scoped_context
from .composite import Action, Component, Progress, browser_timeout_ms, fingerprint, read_record

_HTML = b"""<!doctype html>
<html lang="en"><meta charset="utf-8"><title>Editorial review queue</title>
<main>
<h1>Editorial review</h1>
<p>Document <output id="document"></output></p>
<p>Logical time <output id="tick"></output></p>
<p>Awaiting review <output id="queued"></output></p>
<p>Published decisions <output id="completed"></output></p>
<p>Last decision <output id="last"></output></p>
<label>Draft decision
  <select id="draft"><option>approve</option><option>revise</option></select>
</label>
<label>View <select id="layout"><option>cards</option><option>table</option></select></label>
<button id="enqueue">Submit draft</button><button id="dispatch">Publish next decision</button>
<output id="status">Loading</output>
</main>
<script>
"use strict";
const byId = id => document.getElementById(id);
const displayed = ["document", "tick", "queued", "completed", "last"];
let busy = false;
const key = "review-layout";
byId("layout").value = localStorage.getItem(key) ?? "cards";
localStorage.setItem(key, byId("layout").value);
byId("layout").onchange = () => localStorage.setItem(key, byId("layout").value);
async function request(path, data) {
  const response = await fetch(path, data === undefined ? {} : {
    method: "POST", headers: {"Content-Type": "application/json"}, body: JSON.stringify(data)
  });
  if (!response.ok) throw Error("Review request rejected");
  return await response.json();
}
async function update(path, data) {
  if (busy) return;
  busy = true;
  byId("status").textContent = "Working";
  try {
    if (path) await request(path, data);
    const state = await request("/state");
    for (const id of displayed) byId(id).textContent = state[id] ?? "";
    byId("status").textContent = "Ready";
  } catch (e) { byId("status").textContent = "Failed"; }
  finally { busy = false; }
}
window.fixtureReady = () => !busy && byId("status").textContent === "Ready";
window.fixtureSnapshot = () => ({
  draft: byId("draft").value,
  layout: byId("layout").value,
  visible: {document: byId("document").textContent,
    tick: Number(byId("tick").textContent), queued: Number(byId("queued").textContent),
    completed: Number(byId("completed").textContent), last: byId("last").textContent || null}
});
byId("enqueue").onclick = () => update("/enqueue", {verdict: byId("draft").value});
byId("dispatch").onclick = () => update("/dispatch", {});
update();
</script></html>
"""
_PATHS = ("/review", "/state", "/enqueue", "/dispatch")
type Verdict = Literal["approve", "revise"]
type Layout = Literal["cards", "table"]
type Title = Annotated[str, StringConstraints(min_length=1, max_length=64)]


class Clock(Record):
    tick: Annotated[int, Field(ge=0, le=8)]


class Decision(Record):
    ticket: Annotated[int, Field(ge=1, le=4)]
    verdict: Verdict


class Draft(Record):
    verdict: Verdict


class Ledger(Record):
    title: Title
    decisions: Annotated[tuple[Decision, ...], Field(max_length=4)]


class Queue(Record):
    allocated: Annotated[int, Field(ge=0, le=4)]
    pending: Annotated[tuple[Decision, ...], Field(max_length=4)]


class Visible(Record):
    document: Title
    tick: int
    queued: int
    completed: int
    last: Verdict | None


class Projection(Record):
    draft: Verdict
    layout: Layout
    visible: Visible


def _visible(clock: Clock, ledger: Ledger, queue: Queue) -> Visible:
    sequence = tuple(item.ticket for item in (*ledger.decisions, *queue.pending))
    if sequence != tuple(range(1, queue.allocated + 1)):
        raise RestoreMismatchError("review ledger and pending decisions disagree")
    if clock.tick != queue.allocated + len(ledger.decisions):
        raise RestoreMismatchError("review service clock and completed decisions disagree")
    return Visible(
        document=ledger.title,
        tick=clock.tick,
        queued=len(queue.pending),
        completed=len(ledger.decisions),
        last=ledger.decisions[-1].verdict if ledger.decisions else None,
    )


_START_DOCUMENT = "Synthetic editorial cache"
_INITIAL: Mapping[Component, bytes] = {
    "service": encode(Clock(tick=0)),
    "database": encode(Ledger(title=_START_DOCUMENT, decisions=())),
    "queue": encode(Queue(allocated=0, pending=())),
    "browser": encode(
        Projection(
            draft="revise",
            layout="table",
            visible=Visible(document=_START_DOCUMENT, tick=0, queued=0, completed=0, last=None),
        )
    ),
}


class _Review:
    def __init__(self, path: Path, clock: Clock, ledger: Ledger, queue: Queue) -> None:
        self.path = path
        self.clock = clock
        self.queue: Queue = queue
        self.lock = RLock()
        self.paused = False
        self.busy = False
        with closing(self.connect()) as database, database:
            database.execute("CREATE TABLE document (title TEXT NOT NULL)")
            database.execute("INSERT INTO document VALUES (?)", (ledger.title,))
            database.execute("CREATE TABLE decided (ticket INTEGER PRIMARY KEY, verdict TEXT)")
            database.executemany(
                "INSERT INTO decided VALUES (?, ?)",
                ((item.ticket, item.verdict) for item in ledger.decisions),
            )
        self.executor = ThreadPoolExecutor(max_workers=1, thread_name_prefix="review-job")

    def connect(self) -> sqlite3.Connection:
        return sqlite3.connect(self.path, timeout=2)

    def states(self) -> tuple[Clock, Ledger, Queue]:
        with self.lock, closing(self.connect()) as database:
            (title,) = cast(tuple[str], database.execute("SELECT title FROM document").fetchone())
            rows = cast(
                list[tuple[int, Verdict]],
                database.execute("SELECT ticket, verdict FROM decided ORDER BY ticket").fetchall(),
            )
            return (
                self.clock,
                Ledger(
                    title=title,
                    decisions=tuple(
                        Decision(ticket=ticket, verdict=verdict) for ticket, verdict in rows
                    ),
                ),
                self.queue,
            )

    @contextmanager
    def _mutation(self) -> Iterator[None]:
        if not self.lock.acquire(blocking=False):
            raise ConsistencyError("review mutation admission is closed")
        try:
            if self.paused or self.busy:
                raise ConsistencyError("review mutation admission is closed")
            yield
        finally:
            self.lock.release()

    def enqueue(self, verdict: Verdict) -> None:
        with self._mutation():
            ticket = self.queue.allocated + 1
            command = Decision(ticket=ticket, verdict=verdict)
            following = Queue(allocated=ticket, pending=(*self.queue.pending, command))
            clock = Clock(tick=self.clock.tick + 1)
            self.queue, self.clock = following, clock

    def dispatch(self) -> Future[None]:
        with self._mutation():
            if not self.queue.pending:
                raise ConsistencyError("review queue is empty")
            self.busy = True
            try:
                return self.executor.submit(self._complete)
            except BaseException:
                self.busy = False
                raise

    def _complete(self) -> None:
        with self.lock:
            try:
                command = self.queue.pending[0]
                following = Queue(allocated=self.queue.allocated, pending=self.queue.pending[1:])
                clock = Clock(tick=self.clock.tick + 1)
                with closing(self.connect()) as database, database:
                    database.execute(
                        "INSERT INTO decided VALUES (?, ?)", (command.ticket, command.verdict)
                    )
                self.queue, self.clock = following, clock
            finally:
                self.busy = False

    def close(self) -> None:
        self.executor.shutdown(wait=True)


class _Server(ThreadingHTTPServer):
    def __init__(self, review: _Review) -> None:
        super().__init__(("127.0.0.1", 0), _Handler)
        self.review = review


class _Handler(BaseHTTPRequestHandler):
    timeout = 3

    def log_message(self, format: str, *args: object) -> None:
        pass

    def _reply(self, status: HTTPStatus, body: bytes, media: str) -> None:
        self.send_response(status)
        self.send_header("Content-Type", media)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.send_header("X-Content-Type-Options", "nosniff")
        self.send_header(
            "Content-Security-Policy",
            "default-src 'none'; script-src 'unsafe-inline'; connect-src 'self'; "
            "base-uri 'none'; form-action 'none'; frame-ancestors 'none'",
        )
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self) -> None:
        review = cast(_Server, self.server).review
        if self.path == "/review":
            self._reply(HTTPStatus.OK, _HTML, "text/html; charset=utf-8")
        elif self.path == "/state":
            self._reply(HTTPStatus.OK, encode(_visible(*review.states())), "application/json")
        else:
            self._reply(HTTPStatus.NOT_FOUND, b"unknown route", "text/plain")

    def do_POST(self) -> None:
        review = cast(_Server, self.server).review
        try:
            length = int(self.headers.get("Content-Length", "0"))
            if not 1 <= length <= 256 or self.headers.get("Content-Type") != "application/json":
                raise ValueError("expected a bounded JSON request")
            body = self.rfile.read(length)
            if self.path == "/enqueue":
                review.enqueue(Draft.model_validate_json(body).verdict)
            elif self.path == "/dispatch" and body == b"{}":
                review.dispatch().result(timeout=3)
            else:
                self._reply(HTTPStatus.NOT_FOUND, b"unknown action", "text/plain")
                return
        except (ValueError, ConsistencyError, TimeoutError):
            self._reply(HTTPStatus.CONFLICT, b"review action declined", "text/plain")
        else:
            self._reply(HTTPStatus.OK, b"{}", "application/json")


class _Page:
    def __init__(self, context: BrowserContext, origin: str, view: Projection) -> None:
        self.context = context
        self.origin = origin
        self.page = context.new_page()
        response = self.page.goto(origin + "/review")
        if response is None or not response.ok:
            raise RestoreMismatchError("review controller did not open its declared page")
        self.page.wait_for_function("() => window.fixtureReady()")
        self.page.select_option("#draft", view.draft)
        self.page.select_option("#layout", view.layout)

    def ready(self) -> None:
        if self.context.pages != [self.page] or self.page.url != self.origin + "/review":
            raise ConsistencyError("review state requires exactly one declared browser page")
        if self.page.evaluate("() => window.fixtureReady()") is not True:
            raise ConsistencyError("review browser has an in-flight action")

    def snapshot(self) -> Projection:
        self.ready()
        raw = cast(str, self.page.evaluate("() => JSON.stringify(window.fixtureSnapshot())"))
        view = Projection.model_validate_json(raw)
        if self.context.storage_state(indexed_db=False) != {
            "cookies": [],
            "origins": [
                {
                    "origin": self.origin,
                    "localStorage": [{"name": "review-layout", "value": view.layout}],
                }
            ],
        }:
            raise ConsistencyError("review browser storage differs from the declared layout")
        return view


@dataclass(frozen=True, slots=True)
class ReviewBranch:
    review: _Review
    browser: _Page

    def quiesce(self, deadline: Deadline) -> None:
        if not self.review.lock.acquire(blocking=False):
            raise ConsistencyError("review has an active transition")
        try:
            if self.review.paused or self.review.busy:
                raise ConsistencyError("review worker is paused or active")
            self.browser.ready()
            deadline.check()
            self.review.paused = True
        except BaseException:
            self.review.lock.release()
            raise

    def resume(self) -> None:
        self.review.paused = False
        self.review.lock.release()

    def read(self, component: Component) -> bytes:
        if component == "browser":
            return encode(self.browser.snapshot())
        clock, ledger, queue = self.review.states()
        states = {"service": clock, "database": ledger, "queue": queue}
        return encode(states[component])

    def apply(self, action: Action, deadline: Deadline) -> None:
        page = self.browser.page
        page.click("#" + action.kind, timeout=browser_timeout_ms(deadline))
        page.wait_for_function("() => window.fixtureReady()", timeout=browser_timeout_ms(deadline))

    def observable(self) -> bytes:
        page = self.browser.page
        fields = ("#document", "#tick", "#queued", "#completed", "#last")
        return json_bytes([page.locator(field).inner_text() for field in fields])


@dataclass(frozen=True, slots=True)
class ReviewApplication:
    fingerprint: str
    name: str = "review"

    @contextmanager
    def open(
        self, browser: Browser, directory: Path, state: Mapping[Component, bytes] | None
    ) -> Iterator[ReviewBranch]:
        components = _INITIAL if state is None else state
        clock = read_record(Clock, components["service"])
        ledger = read_record(Ledger, components["database"])
        queue = read_record(Queue, components["queue"])
        view = read_record(Projection, components["browser"])
        _visible(clock, ledger, queue)
        with ExitStack() as resources:
            branch_directory = resources.enter_context(TemporaryDirectory(dir=directory))
            review = _Review(Path(branch_directory) / "review.sqlite", clock, ledger, queue)
            resources.callback(review.close)
            server = _Server(review)
            resources.callback(server.server_close)
            thread = Thread(target=server.serve_forever, kwargs={"poll_interval": 0.01})
            thread.start()
            resources.callback(thread.join)
            resources.callback(server.shutdown)
            origin = f"http://127.0.0.1:{server.server_port}"
            context = scoped_context(browser, frozenset(origin + path for path in _PATHS))
            resources.callback(context.close)
            yield ReviewBranch(review, _Page(context, origin, view))

    @staticmethod
    def project(components: Mapping[Component, bytes]) -> Progress:
        clock = read_record(Clock, components["service"])
        ledger = read_record(Ledger, components["database"])
        queue = read_record(Queue, components["queue"])
        view = read_record(Projection, components["browser"])
        if view.visible != _visible(clock, ledger, queue):
            raise RestoreMismatchError(
                "review DOM differs from the logical clock, SQLite and queue"
            )
        return Progress(
            pending=len(queue.pending),
            completed=len(ledger.decisions),
            target_met=view.visible.last == "revise",
        )


def review_application(browser: Browser) -> ReviewApplication:
    return ReviewApplication(fingerprint(_HTML, browser, _INITIAL, "review_application.py"))
