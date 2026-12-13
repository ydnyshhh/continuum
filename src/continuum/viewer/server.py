"""Loopback HTTP transport for the immutable local viewer archive."""

from http.server import BaseHTTPRequestHandler, HTTPServer
from typing import cast
from urllib.parse import parse_qs, urlsplit

from ..artifacts import digest_leaf
from ..core.errors import ContinuumError
from . import execution_html, html
from .archive import PAGE_SIZE, Archive, Status
from .execution import ExecutionArchive

MAX_TARGET = 512
MAX_RESPONSE = 128 * 1024


def _query(value: str) -> dict[str, str]:
    raw = parse_qs(value, strict_parsing=True, keep_blank_values=True, max_num_fields=6)
    if any(len(values) != 1 for values in raw.values()):
        raise ValueError("query parameters must be unique")
    return {key: values[0] for key, values in raw.items()}


def _number(value: str, *, upper: int) -> int:
    if not value.isascii() or not value.isdecimal() or len(value) > 3 or int(value) > upper:
        raise ValueError("page selection exceeds its bounds")
    return int(value)


def _status(value: str) -> Status:
    if value not in ("all", "valid", "invalid"):
        raise ValueError("invalid status filter")
    return value


def _id(value: str) -> str:
    if value:
        try:
            digest_leaf(value)
        except ContinuumError as error:
            raise ValueError("expected a canonical artifact ID") from error
    return value


def _render_execution(archive: ExecutionArchive, params: dict[str, str]) -> str:
    page = _number(params.get("page", "0"), upper=255)
    if "cut" not in params:
        if params.keys() - {"parent", "page"}:
            raise ValueError("unknown checkpoint-list option")
        parent = _id(params["parent"]) if "parent" in params else None
        if parent is not None and parent not in archive.cuts:
            raise KeyError("parent checkpoint")
        return execution_html.cut_list(archive, archive.children.get(parent, []), parent, page)
    cut = archive.cut(_id(params["cut"]))
    if "view" in params:
        if params.keys() - {"cut", "view", "page"} or params["view"] != "comparison":
            raise ValueError("unknown comparison-view option")
        return execution_html.comparison(cut, page)
    if params.keys() - {"cut", "status", "page", "row"}:
        raise ValueError("unknown checkpoint option")
    status = _status(params.get("status", "all"))
    rows = archive.page(cut, status, page) if cut.pages[status] else None
    if "row" in params:
        row = _number(params["row"], upper=PAGE_SIZE - 1)
        if rows is None or row >= len(rows.rows):
            raise KeyError("execution attempt row")
        return execution_html.attempt_detail(cut, rows.rows[row])
    if rows is None and page:
        raise KeyError("execution attempt page")
    return execution_html.cut_detail(
        cut, len(archive.children.get(cut.cut_id, ())), rows, status, page
    )


def render(archive: Archive | ExecutionArchive, target: str) -> str:
    if len(target) > MAX_TARGET or not target.startswith("/") or target.startswith("//"):
        raise ValueError("invalid viewer request target")
    parts = urlsplit(target)
    if parts.path != "/" or parts.fragment:
        raise KeyError("viewer route")
    params = _query(parts.query)
    if isinstance(archive, ExecutionArchive):
        return _render_execution(archive, params)
    status = _status(params.get("status", "all"))
    page = _number(params.get("page", "0"), upper=255)
    if "group" not in params:
        if params.keys() - {"root", "filter", "status", "page"}:
            raise ValueError("unknown comparison-list option")
        return html.index(
            archive.catalog.groups,
            _id(params.get("root", "")),
            _id(params.get("filter", "")),
            status,
            page,
        )
    if params.keys() - {"group", "status", "page", "row"}:
        raise ValueError("unknown comparison option")
    group = archive.group(_id(params["group"]))
    attempt_page = archive.page(group, status, page) if group.pages[status] else None
    if "row" in params:
        row = _number(params["row"], upper=PAGE_SIZE - 1)
        if attempt_page is None or row >= len(attempt_page.attempts):
            raise KeyError("attempt row")
        attempt = attempt_page.attempts[row]
        details = archive.details(attempt.authorized) if attempt.authorized is not None else None
        return html.attempt_detail(attempt, group, details)
    if attempt_page is None and page:
        raise KeyError("attempt page")
    details = archive.details(group.authorized) if group.authorized is not None else None
    return html.comparison(group, attempt_page, status, page, details)


class ViewerServer(HTTPServer):
    """The HTTP entry point always binds literal IPv4 loopback."""

    def __init__(self, archive: Archive | ExecutionArchive, port: int) -> None:
        self.archive = archive
        super().__init__(("127.0.0.1", port), ViewerHandler)


class ViewerHandler(BaseHTTPRequestHandler):
    server_version = "ContinuumViewer"
    sys_version = ""

    def setup(self) -> None:
        self.request.settimeout(5)
        super().setup()

    def log_message(self, format: str, *args: object) -> None:
        # Query strings can include sensitive archive identifiers.
        return None

    def _send(self, code: int, response: str) -> None:
        body = response.encode("utf-8")
        if len(body) > MAX_RESPONSE:
            code = 500
            body = html.frame(
                "Viewer error", "<p>The requested page exceeds its limit.</p>"
            ).encode()
        self.send_response(code)
        self.send_header("Content-Type", "text/html; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.send_header("X-Content-Type-Options", "nosniff")
        self.send_header("X-Frame-Options", "DENY")
        self.send_header("Referrer-Policy", "no-referrer")
        self.send_header("Cross-Origin-Resource-Policy", "same-origin")
        self.send_header(
            "Content-Security-Policy",
            "default-src 'none'; base-uri 'none'; form-action 'self'; frame-ancestors 'none'; "
            f"style-src 'sha256-{html.CSS_HASH}'",
        )
        if code == 405:
            self.send_header("Allow", "GET")
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(body)

    def do_GET(self) -> None:
        server = cast(ViewerServer, self.server)
        expected = f"127.0.0.1:{server.server_port}"
        if (
            self.headers.get_all("Host") != [expected]
            or self.headers.get("Sec-Fetch-Site") == "cross-site"
        ):
            self._send(
                403, html.frame("Access denied", "<p>Open the viewer using its loopback URL.</p>")
            )
            return
        try:
            body = render(server.archive, self.path)
        except ValueError:
            self._send(
                400, html.frame("Invalid selection", "<p>Check the chosen filters and page.</p>")
            )
        except KeyError:
            self._send(
                404, html.frame("Page unavailable", "<p>No committed page matches the request.</p>")
            )
        except (ContinuumError, OSError):
            self._send(
                500, html.frame("Viewer error", "<p>The archive failed its integrity check.</p>")
            )
        else:
            self._send(200, body)

    def _deny_method(self) -> None:
        self._send(405, html.frame("Read-only viewer", "<p>Use GET to view committed pages.</p>"))

    do_HEAD = do_POST = do_PUT = do_DELETE = do_PATCH = do_OPTIONS = _deny_method
