"""Trusted, standard-library-only program executed by the pinned container image."""

import base64
import json
import os
import signal
import sys
import time
from pathlib import Path
from types import FrameType
from typing import cast

_WORKSPACE = Path("/workspace")
_FILES = {"orders.csv", "report.csv"}
_MAX_INPUT = 8192
_MAX_FILE = 1024


def _expire(_signum: int, _frame: FrameType | None) -> None:
    # A real handler also works when Python is PID 1 of the guest namespace.
    os._exit(124)


def _integer(value: object) -> int:
    if type(value) is not int:
        raise ValueError("expected integer")
    return value


def _text(value: object) -> str:
    if not isinstance(value, str):
        raise ValueError("expected string")
    return value


def _object(value: object) -> dict[str, object]:
    if not isinstance(value, dict):
        raise ValueError("expected object")
    return cast(dict[str, object], value)


def _file_state(name: str, encoded: object) -> None:
    if name not in _FILES:
        raise ValueError("undeclared fixture file")
    contents = base64.b64decode(_text(encoded), validate=True)
    if len(contents) > _MAX_FILE:
        raise ValueError("fixture file exceeds its budget")
    (_WORKSPACE / name).write_bytes(contents)


def _report_action(kind: str, method: object) -> str:
    if kind in {"inspect", "write_report"}:
        rows = (_WORKSPACE / "orders.csv").read_bytes().splitlines()
        if (
            not 2 <= len(rows) <= 65
            or rows[0] != b"quantity"
            or any(not row.isdigit() or len(row) > 3 for row in rows[1:])
        ):
            raise ValueError("orders.csv does not match the report fixture schema")
        quantities = tuple(int(row) for row in rows[1:])
        if kind == "inspect":
            return "Order quantities: " + ", ".join(map(str, quantities))
        if method not in {"sum", "count"}:
            raise ValueError("unknown report method")
        total = sum(quantities) if method == "sum" else len(quantities)
        (_WORKSPACE / "report.csv").write_text(f"total_units,{total}\n", encoding="ascii")
        return "Wrote report.csv"
    if kind == "noop":
        return "No operation"
    if kind == "submit":
        return "Submitted report"
    raise ValueError("unsupported guest action")


def _isolation() -> dict[str, object]:
    if sys.platform == "win32":
        raise RuntimeError("the report guest requires Linux")
    import resource

    status = dict(line.split(":", 1) for line in Path("/proc/self/status").read_text().splitlines())
    cgroup = Path("/sys/fs/cgroup")
    quota, period = map(int, (cgroup / "cpu.max").read_text().split())
    filesystem = os.statvfs(_WORKSPACE)
    protected_mount = os.ST_NODEV | os.ST_NOSUID | os.ST_NOEXEC
    return {
        "schema_version": 1,
        "uid": os.getuid(),
        "gid": os.getgid(),
        "no_new_privileges": int(status["NoNewPrivs"]) == 1,
        "capabilities_dropped": all(
            int(status[key], 16) == 0 for key in ("CapInh", "CapPrm", "CapEff", "CapBnd", "CapAmb")
        ),
        "seccomp_filter": int(status["Seccomp"]) == 2,
        "interfaces": sorted(os.listdir("/sys/class/net")),
        "readonly_root": bool(os.statvfs("/").f_flag & os.ST_RDONLY),
        "protected_workspace": filesystem.f_flag & protected_mount == protected_mount,
        "workspace_bytes": filesystem.f_blocks * filesystem.f_frsize,
        "cpu_quota": quota,
        "cpu_period": period,
        "memory_bytes": int((cgroup / "memory.max").read_text()),
        "swap_bytes": int((cgroup / "memory.swap.max").read_text()),
        "pids": int((cgroup / "pids.max").read_text()),
        "file_bytes": resource.getrlimit(resource.RLIMIT_FSIZE)[0],
    }


def main() -> None:
    if sys.platform == "win32":
        raise RuntimeError("the report guest requires Linux")
    deadline = int(sys.argv[1])
    if not 1 <= deadline <= 10:
        raise ValueError("invalid fixture deadline")
    signal.signal(signal.SIGALRM, _expire)
    signal.setitimer(signal.ITIMER_REAL, deadline)
    data = sys.stdin.buffer.read(_MAX_INPUT + 1)
    if len(data) > _MAX_INPUT:
        raise ValueError("fixture input exceeds its byte limit")
    request = _object(json.loads(data))
    mode = _text(request["mode"])
    expected = _object(request["limits"])
    actual = _isolation()
    actual["cpu_millis"] = _integer(actual["cpu_quota"]) * 1000 // _integer(actual["cpu_period"])
    if expected != actual:
        raise ValueError("guest isolation does not match the requested profile")
    if mode == "timeout_fixture":
        # The test process has exactly one role and exits on the pre-installed alarm.
        time.sleep(60)
        raise RuntimeError("guest deadline did not interrupt the timeout fixture")
    if mode == "probe":
        response = {"observation": None, "files": {}, "isolation": actual}
    elif mode == "action":
        files = _object(request["files"])
        for name, contents in files.items():
            _file_state(name, contents)
        observation = _report_action(_text(request["kind"]), request["method"])
        captured = {
            name: base64.b64encode((_WORKSPACE / name).read_bytes()).decode("ascii")
            for name in sorted(_FILES)
            if (_WORKSPACE / name).exists()
        }
        response = {"observation": observation, "files": captured, "isolation": actual}
    else:
        raise ValueError("unknown fixture operation")
    print(json.dumps(response, sort_keys=True, separators=(",", ":")))


if __name__ == "__main__":
    main()
