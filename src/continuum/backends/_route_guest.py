"""Trusted guest for the registered synthetic route-selection task."""

import base64
import json
import signal
import sys
from collections.abc import Callable
from pathlib import Path
from types import FrameType

_WORKSPACE = Path("/workspace")
_NAMES = ("routes.json", "selection.json")


def _canonical(value: object) -> bytes:
    return json.dumps(value, sort_keys=True, separators=(",", ":")).encode("ascii")


def run_guest(
    isolation: Callable[[], dict[str, object]], expire: Callable[[int, FrameType | None], None]
) -> None:
    if sys.platform == "win32":
        raise RuntimeError("the route guest requires Linux")
    deadline = int(sys.argv[1])
    if not 1 <= deadline <= 10:
        raise ValueError("invalid guest deadline")
    signal.signal(signal.SIGALRM, expire)
    signal.setitimer(signal.ITIMER_REAL, deadline)

    data = sys.stdin.buffer.read(8193)
    if len(data) > 8192:
        raise ValueError("guest input exceeds its byte limit")
    request = json.loads(data)
    actual = isolation()
    quota, period = actual["cpu_quota"], actual["cpu_period"]
    if type(quota) is not int or type(period) is not int:
        raise ValueError("invalid guest CPU limits")
    actual["cpu_millis"] = quota * 1000 // period
    if actual != request["limits"]:
        raise ValueError("guest isolation differs from the registered profile")

    files = request["files"]
    if "routes.json" not in files or files.keys() - set(_NAMES):
        raise ValueError("unexpected declared files")
    for name, contents in files.items():
        decoded = base64.b64decode(contents, validate=True)
        if len(decoded) > 1024:
            raise ValueError("declared file exceeds its limit")
        (_WORKSPACE / name).write_bytes(decoded)

    routes = json.loads((_WORKSPACE / "routes.json").read_bytes())
    if set(routes) != {"ridge", "valley"} or any(
        type(distance) is not int or not 1 <= distance <= 100 for distance in routes.values()
    ):
        raise ValueError("invalid synthetic route inventory")

    selection = None
    selected = request["select"]
    if selected is not None:
        receipt = _WORKSPACE / "selection.json"
        if selected not in routes or receipt.exists():
            raise ValueError("invalid route selection")
        selection = {"route": selected, "distance": routes[selected]}
        receipt.write_bytes(_canonical(selection))

    emitted = {
        name: base64.b64encode((_WORKSPACE / name).read_bytes()).decode("ascii")
        for name in _NAMES
        if (_WORKSPACE / name).is_file()
    }
    sys.stdout.buffer.write(
        _canonical({"isolation": actual, "files": emitted, "receipt": selection})
    )
