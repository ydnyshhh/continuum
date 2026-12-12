"""Loopback inventory service and a bounded, explicitly dispatched reservation worker."""

import json
import sqlite3
from collections.abc import Iterator
from concurrent.futures import Future, ThreadPoolExecutor
from contextlib import closing, contextmanager
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from socket import socket
from threading import Condition, Event, RLock, Thread
from typing import cast

from pydantic import ValidationError

from ..core.canonical import json_bytes
from ..core.models import Record
from .records import (
    APP_PATH,
    JOB_LIMIT,
    MAX_STOCK,
    QUEUE_LIMIT,
    Epoch,
    Inventory,
    Label,
    Queue,
    Reservation,
    validate_causal_state,
    visible_inventory,
)

HTML = b"""<!doctype html>
<html lang="en"><meta charset="UTF-8"><title>Inventory reservation fixture</title>
<main>
  <h1>Inventory</h1>
  <dl><dt>Item</dt><dd id="title"></dd><dt>Available</dt><dd id="available"></dd>
  <dt>Queued reservations</dt><dd id="pending"></dd></dl>
  <label>Panel <select id="panel"><option>details</option><option>reservations</option>
  </select></label>
  <label>Display <select id="preference"><option>list</option><option>compact</option>
  </select></label>
  <label>Draft title <input id="draft" maxlength="64"></label>
  <button id="save" type="button">Save title</button>
  <label>Quantity <input id="quantity" type="number" min="1" max="99" value="1"></label>
  <button id="queue" type="button">Reserve</button>
  <button id="work" type="button">Dispatch next job</button>
  <button id="refresh" type="button">Refresh</button>
  <p id="status" role="status">Loading</p>
</main>
<script>
"use strict";
const byId = id => document.getElementById(id);
const endpoint = location.pathname.slice(0, -"/inventory".length);
const preferenceKey = "fixture-display";
const buttons = ["save", "queue", "work", "refresh"].map(byId);
let busy = false;
let visible = null;
function setReady(ready) {
  buttons.forEach(button => {button.disabled = !ready;});
}
async function request(segment, payload) {
  const options = payload === undefined ? {} : {
    method: "POST", headers: {"Content-Type": "application/json"},
    body: JSON.stringify(payload)
  };
  const response = await fetch(endpoint + segment, options);
  if (!response.ok) throw Error(await response.text());
  return await response.json();
}
async function refresh() {
  visible = await request("/state");
  for (const key of ["title", "available", "pending"]) byId(key).textContent = visible[key];
}
async function action(work) {
  if (busy) return;
  busy = true;
  setReady(false);
  byId("status").textContent = "Working";
  try {
    await work();
    await refresh();
    byId("status").textContent = "Ready";
  } catch (error) {byId("status").textContent = "Error: " + error.message;}
  finally {busy = false; setReady(true);}
}
window.fixtureSnapshot = () => ({ready: !busy && byId("status").textContent === "Ready",
  panel: byId("panel").value, draft: byId("draft").value, quantity: byId("quantity").value,
  visible: visible === null ? null : {generation: visible.generation,
    title: byId("title").textContent, available: Number(byId("available").textContent),
    pending: Number(byId("pending").textContent)}});
byId("preference").value = localStorage.getItem(preferenceKey) ?? "list";
localStorage.setItem(preferenceKey, byId("preference").value);
byId("preference").onchange = () => localStorage.setItem(preferenceKey, byId("preference").value);
byId("save").onclick = () => action(() => request("/edit", {title: byId("draft").value}));
byId("queue").onclick = () => action(() => request("/enqueue", {
  quantity: Number(byId("quantity").value)
}));
byId("work").onclick = () => action(() => request("/work", {}));
byId("refresh").onclick = () => action(async () => {});
action(async () => {});
</script></html>
"""

INITIAL_INVENTORY = Inventory(title="Copper washer", stock=12, reserved=0, completed=())
INITIAL_QUEUE = Queue(next_serial=1, pending=())


class QuiescenceError(RuntimeError):
    """The requested state cut is outside the fixture's supported boundary."""


class InventoryEdit(Record):
    title: Label


class Quantity(Record):
    quantity: int


class Backend:
    """A distinct SQLite namespace with an explicitly dispatched FIFO worker."""

    def __init__(self, path: Path, namespace: str, generation: int) -> None:
        self.path = path
        self.namespace = namespace
        self._lock = RLock()
        self._frozen = False
        self._running = False
        self._worker = ThreadPoolExecutor(max_workers=1, thread_name_prefix="inventory-job")
        with self._transaction() as connection:
            connection.execute("CREATE TABLE generation (value INTEGER NOT NULL)")
            connection.execute("INSERT INTO generation VALUES (?)", (generation,))
            connection.execute(
                "CREATE TABLE inventory (title TEXT, stock INTEGER, reserved INTEGER)"
            )
            connection.execute(
                "CREATE TABLE completed (serial INTEGER PRIMARY KEY, quantity INTEGER)"
            )
            connection.execute("CREATE TABLE queue (serial INTEGER PRIMARY KEY, quantity INTEGER)")
            connection.execute("CREATE TABLE queue_counter (next_serial INTEGER NOT NULL)")

    @contextmanager
    def _transaction(self) -> Iterator[sqlite3.Connection]:
        with closing(sqlite3.connect(self.path, timeout=3)) as connection, connection:
            connection.execute("BEGIN IMMEDIATE")
            yield connection

    @staticmethod
    def _read_jobs(connection: sqlite3.Connection, *, completed: bool) -> tuple[Reservation, ...]:
        query = (
            "SELECT serial, quantity FROM completed ORDER BY serial"
            if completed
            else "SELECT serial, quantity FROM queue ORDER BY serial"
        )
        rows = cast(list[tuple[int, int]], connection.execute(query).fetchall())
        return tuple(Reservation(serial=serial, quantity=quantity) for serial, quantity in rows)

    @staticmethod
    def _read_inventory(connection: sqlite3.Connection) -> Inventory:
        title, stock, reserved = cast(
            tuple[str, int, int], connection.execute("SELECT * FROM inventory").fetchone()
        )
        return Inventory(
            title=title,
            stock=stock,
            reserved=reserved,
            completed=Backend._read_jobs(connection, completed=True),
        )

    @staticmethod
    def _read_queue(connection: sqlite3.Connection) -> Queue:
        (serial,) = cast(
            tuple[int], connection.execute("SELECT next_serial FROM queue_counter").fetchone()
        )
        return Queue(next_serial=serial, pending=Backend._read_jobs(connection, completed=False))

    def restore_database(self, state: Inventory) -> None:
        with self._transaction() as connection:
            connection.execute(
                "INSERT INTO inventory VALUES (?, ?, ?)", (state.title, state.stock, state.reserved)
            )
            connection.executemany(
                "INSERT INTO completed VALUES (?, ?)",
                ((job.serial, job.quantity) for job in state.completed),
            )

    def restore_queue(self, state: Queue) -> None:
        with self._transaction() as connection:
            connection.execute("INSERT INTO queue_counter VALUES (?)", (state.next_serial,))
            connection.executemany(
                "INSERT INTO queue VALUES (?, ?)",
                ((job.serial, job.quantity) for job in state.pending),
            )

    def snapshot(self) -> tuple[Epoch, Inventory, Queue]:
        with self._lock, self._transaction() as connection:
            (generation,) = cast(
                tuple[int], connection.execute("SELECT value FROM generation").fetchone()
            )
            return (
                Epoch(source=self.namespace, generation=generation),
                self._read_inventory(connection),
                self._read_queue(connection),
            )

    def inventory(self) -> Inventory:
        with self._lock, self._transaction() as connection:
            return self._read_inventory(connection)

    def queue(self) -> Queue:
        with self._lock, self._transaction() as connection:
            return self._read_queue(connection)

    def prepare_barrier(self) -> Epoch:
        if not self._lock.acquire(blocking=False):
            raise QuiescenceError("backend operation is active")
        try:
            if self._frozen or self._running:
                raise QuiescenceError("backend is frozen or a job is in flight")
            epoch, db, queue = self.snapshot()
            validate_causal_state(db, queue)
            self._frozen = True
            return epoch
        except BaseException:
            self._lock.release()
            raise

    def release(self) -> None:
        self._frozen = False
        self._lock.release()

    @contextmanager
    def _mutation(self) -> Iterator[sqlite3.Connection]:
        if not self._lock.acquire(blocking=False):
            raise QuiescenceError("backend is busy or frozen")
        try:
            if self._frozen:
                raise QuiescenceError("backend is frozen")
            with self._transaction() as connection:
                yield connection
                connection.execute("UPDATE generation SET value = value + 1")
        finally:
            self._lock.release()

    def edit(self, title: str) -> None:
        if not 1 <= len(title) <= 64 or not title.strip():
            raise ValueError("title must have between 1 and 64 characters")
        with self._mutation() as connection:
            connection.execute("UPDATE inventory SET title = ?", (title,))

    def enqueue(self, quantity: int) -> None:
        if type(quantity) is not int or not 1 <= quantity <= MAX_STOCK:
            raise ValueError("invalid reservation quantity")
        with self._mutation() as connection:
            db, queue = self._read_inventory(connection), self._read_queue(connection)
            if len(queue.pending) >= QUEUE_LIMIT or queue.next_serial > JOB_LIMIT:
                raise ValueError("reservation queue is at capacity")
            if quantity + sum(job.quantity for job in queue.pending) > db.stock - db.reserved:
                raise ValueError("insufficient stock for reservation")
            connection.execute("INSERT INTO queue VALUES (?, ?)", (queue.next_serial, quantity))
            connection.execute("UPDATE queue_counter SET next_serial = next_serial + 1")

    def dispatch(self, hold: Event | None = None) -> Future[None]:
        if not self._lock.acquire(blocking=False):
            raise QuiescenceError("backend is busy or frozen")
        try:
            if self._frozen or self._running:
                raise QuiescenceError("backend is frozen or a job is in flight")
            _, _, queue = self.snapshot()
            if not queue.pending:
                raise ValueError("there is no queued reservation")
            self._running = True
            try:
                return self._worker.submit(self._complete, queue.pending[0], hold)
            except BaseException:
                self._running = False
                raise
        finally:
            self._lock.release()

    def _complete(self, job: Reservation, hold: Event | None) -> None:
        try:
            if hold is not None and not hold.wait(timeout=5):
                raise TimeoutError("controlled job gate timed out")
            # Dispatch marks the worker active before releasing the branch lock.
            with self._lock, self._mutation() as connection:
                connection.execute("DELETE FROM queue WHERE serial = ?", (job.serial,))
                connection.execute(
                    "INSERT INTO completed VALUES (?, ?)", (job.serial, job.quantity)
                )
                connection.execute("UPDATE inventory SET reserved = reserved + ?", (job.quantity,))
        finally:
            with self._lock:
                self._running = False

    def close(self) -> None:
        self._worker.shutdown(wait=True)


class _HTTPServer(ThreadingHTTPServer):
    def __init__(self) -> None:
        self.branches: dict[str, Backend] = {}
        self.active: dict[str, int] = {}
        self.routes = Condition()
        super().__init__(("127.0.0.1", 0), _Handler)

    def get_request(self) -> tuple[socket, tuple[str, int]]:
        client, address = super().get_request()
        client.settimeout(3)
        return client, cast(tuple[str, int], address)

    @contextmanager
    def admitted(self, namespace: str) -> Iterator[Backend | None]:
        with self.routes:
            branch = self.branches.get(namespace)
            if branch is not None:
                self.active[namespace] += 1
        try:
            yield branch
        finally:
            if branch is not None:
                with self.routes:
                    self.active[namespace] -= 1
                    self.routes.notify_all()


class _Handler(BaseHTTPRequestHandler):
    def log_message(self, format: str, *args: object) -> None:
        del format, args

    def _respond(self, status: HTTPStatus, data: bytes, content_type: str) -> None:
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Cache-Control", "no-store")
        self.send_header("X-Content-Type-Options", "nosniff")
        self.send_header(
            "Content-Security-Policy",
            "default-src 'none'; script-src 'unsafe-inline'; "
            "connect-src 'self'; base-uri 'none'; form-action 'none'; frame-ancestors 'none'",
        )
        self.end_headers()
        self.wfile.write(data)

    def _error(self, status: HTTPStatus, message: str) -> None:
        self._respond(status, message.encode("utf-8"), "text/plain; charset=utf-8")

    @contextmanager
    def _route(self) -> Iterator[tuple[Backend, str] | None]:
        parts = self.path.split("/", 3)
        if len(parts) == 4 and parts[:2] == ["", "branches"]:
            server = cast(_HTTPServer, self.server)
            with server.admitted(parts[2]) as branch:
                if branch is not None:
                    yield branch, "/" + parts[3]
                    return
        self._error(HTTPStatus.NOT_FOUND, "unknown fixture branch")
        yield None

    def do_GET(self) -> None:
        with self._route() as route:
            if route is not None:
                self._get(*route)

    def _get(self, branch: Backend, path: str) -> None:
        if path == APP_PATH:
            self._respond(HTTPStatus.OK, HTML, "text/html; charset=utf-8")
        elif path == "/state":
            epoch, db, queue = branch.snapshot()
            state = visible_inventory(epoch.generation, db, queue)
            self._respond(HTTPStatus.OK, json_bytes(state.model_dump()), "application/json")
        else:
            self._error(HTTPStatus.NOT_FOUND, "unknown fixture resource")

    def do_POST(self) -> None:
        with self._route() as route:
            if route is not None:
                self._post(*route)

    def _post(self, branch: Backend, path: str) -> None:
        try:
            length = int(self.headers.get("Content-Length", "0"))
            if not 1 <= length <= 1_024 or self.headers.get("Content-Type") != "application/json":
                raise ValueError("expected a bounded application/json payload")
            body = self.rfile.read(length)
            if path == "/edit":
                branch.edit(InventoryEdit.model_validate_json(body).title)
            elif path == "/enqueue":
                branch.enqueue(Quantity.model_validate_json(body).quantity)
            elif path == "/work" and json.loads(body) == {}:
                branch.dispatch().result(timeout=4)
            else:
                self._error(HTTPStatus.NOT_FOUND, "unknown fixture action")
                return
        except QuiescenceError as error:
            self._error(HTTPStatus.CONFLICT, str(error))
        except (ValidationError, ValueError, TimeoutError) as error:
            self._error(HTTPStatus.BAD_REQUEST, str(error))
        else:
            self._respond(HTTPStatus.OK, b"{}", "application/json")


class InventoryService:
    def __init__(self) -> None:
        self._server = _HTTPServer()
        self._thread = Thread(target=self._server.serve_forever, kwargs={"poll_interval": 0.05})
        self._thread.start()
        self.origin = f"http://127.0.0.1:{self._server.server_port}"

    def mount(self, branch: Backend) -> str:
        with self._server.routes:
            if branch.namespace in self._server.active:
                raise RuntimeError("fixture namespace is already mounted")
            self._server.branches[branch.namespace] = branch
            self._server.active[branch.namespace] = 0
        return f"{self.origin}/branches/{branch.namespace}"

    def unmount(self, branch: Backend) -> None:
        with self._server.routes:
            self._server.branches.pop(branch.namespace)
            self._server.routes.wait_for(lambda: self._server.active[branch.namespace] == 0)
            del self._server.active[branch.namespace]

    def close(self) -> None:
        self._server.shutdown()
        self._server.server_close()
        self._thread.join()
