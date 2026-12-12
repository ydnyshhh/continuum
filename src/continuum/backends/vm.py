"""Pinned QEMU process and snapshot contract for the trusted M13 fixture."""

import json
import os
import platform
import socket
import subprocess
import sys
from collections.abc import Iterator
from contextlib import ExitStack, contextmanager
from dataclasses import dataclass
from pathlib import Path
from tempfile import TemporaryDirectory
from time import monotonic, sleep
from typing import Annotated, BinaryIO, Literal, cast

from pydantic import Field

from ..artifacts import MAX_ARTIFACT_BYTES, read_bounded_file
from ..core.canonical import digest, json_bytes
from ..core.errors import ArtifactIntegrityError, CapabilityError, ExecutionError
from ..core.models import Record

QEMU_PACKAGE = "Debian 1:8.2.2+ds-0ubuntu1.20"
MACHINE = "pc-i440fx-8.2"
GUEST_DIGEST = "sha256:1187981082ddbd16c33bcad7e13d5479b5886fd2e3f93582d9644dd907ee35c6"
IMAGE_BYTES = 8 * 1024 * 1024
_IO_SECONDS = 5
_VM_SECONDS = 20
_JOB = "continuum-cut"
_COMMANDS = {"state": b"s", "prepare": b"a", "work": b"w", "replace": b"e"}
VmAction = Literal["state", "prepare", "work", "replace"]
_LIB = Path("lib/x86_64-linux-gnu")
_TCG = _LIB / "qemu/accel-tcg-x86_64.so"
_PINNED = {
    Path(
        "bin/qemu-system-x86_64"
    ): "774bfda7b6e41beece5b3abff3568b08b268e0df126eb3b301c1d533a25f2510",
    Path("bin/qemu-img"): "2009372c8d815295cb54d3866cf55b045433e478fef971475b863ac3dbfb9682",
    Path(
        "share/seabios/bios-256k.bin"
    ): "1a9ea4f17bcfb27bda5728e2c21d9fa074cf7947b9b4910bb28213a735c96735",
    Path(
        "share/qemu/multiboot_dma.bin"
    ): "e01667420ee78a318ea44627d2dd68058d3377d024e6eb7237700afe2e86507d",
    Path(
        "share/qemu/multiboot.bin"
    ): "13a3f9f119797b8776105f020f36572ce6a20fa2c60d3b8112818bfaefcdd348",
    _TCG: "051ed54378891bfe91a0a0aaf40caaf853f63bb8e7365cb6082224379756f2ec",
}
_ENV = {"PATH": "/usr/bin:/bin", "LANG": "C", "LC_ALL": "C"}
_UNSHARE = ("/usr/bin/unshare", "--user", "--map-current-user", "--net", "--")


class VmState(Record):
    completed: Annotated[int, Field(ge=0, le=255)]
    pending: Annotated[int, Field(ge=0, le=255)]


COLD = VmState(completed=0, pending=0)
READY = VmState(completed=7, pending=3)
WORKED = VmState(completed=10, pending=0)
REPLACED = VmState(completed=8, pending=0)


def checked_image(data: bytes, *, captured: bool) -> None:
    """Reject external references and out-of-scope qcow2 headers before QEMU opens bytes."""
    if not 112 <= len(data) <= MAX_ARTIFACT_BYTES or data[:4] != b"QFI\xfb":
        raise ArtifactIntegrityError("invalid or oversized qcow2 fixture image")
    checks = (
        (4, 8, 3),  # version
        (8, 20, 0),  # backing file offset and length
        (20, 24, 16),  # 64 KiB clusters
        (24, 32, IMAGE_BYTES),
        (32, 36, 0),  # no encryption
        (60, 64, int(captured)),
        (72, 96, 0),  # no incompatible, compatible, or auto-clear feature flags
    )
    if any(int.from_bytes(data[start:end], "big") != value for start, end, value in checks):
        raise ArtifactIntegrityError("unsupported qcow2 fixture image header or snapshot count")


def snapshot_state_bytes(data: bytes) -> int:
    """Read the pinned qcow2 snapshot table and check its VM state size without running QEMU."""
    checked_image(data, captured=True)
    offset = int.from_bytes(data[64:72], "big")
    header_end = offset + 40
    if offset < 65_536 or offset % 65_536 or header_end > len(data):
        raise ArtifactIntegrityError("invalid qcow2 snapshot table offset")
    header = data[offset:header_end]
    id_size = int.from_bytes(header[12:14], "big")
    name_size = int.from_bytes(header[14:16], "big")
    legacy_size = int.from_bytes(header[32:36], "big")
    extra_size = int.from_bytes(header[36:40], "big")
    name_at = header_end + extra_size + id_size
    end = name_at + name_size
    state_size = int.from_bytes(data[header_end : header_end + 8], "big")
    if (
        extra_size != 24
        or id_size != 1
        or end > len(data)
        or data[name_at - 1 : name_at] != b"1"
        or data[name_at:end] != _JOB.encode("ascii")
        or state_size != legacy_size
        or not 0 < state_size <= len(data)
    ):
        raise ArtifactIntegrityError("invalid qcow2 snapshot identifier or VM state size")
    return state_size


def _run(args: tuple[str, ...], *, cwd: Path, env: dict[str, str]) -> bytes:
    try:
        process = subprocess.run(
            args,
            cwd=cwd,
            env=env,
            stdin=subprocess.DEVNULL,
            capture_output=True,
            timeout=_IO_SECONDS,
            check=True,
        )
    except subprocess.CalledProcessError as error:
        details = error.stderr[:1024].decode("utf-8", errors="replace").strip()
        raise CapabilityError(f"VM fixture prerequisite command failed: {details}") from error
    except (OSError, subprocess.TimeoutExpired) as error:
        raise CapabilityError("VM fixture prerequisite command could not complete") from error
    return process.stdout


def _assert_host() -> None:
    if sys.platform != "linux" or platform.machine() != "x86_64":
        raise CapabilityError("the pinned QEMU fixture requires Linux x86_64")
    if os.getuid() == 0:
        raise CapabilityError("the pinned QEMU fixture requires an unprivileged host user")


@dataclass(frozen=True)
class VmToolchain:
    """Trusted extraction of the exact Ubuntu packages documented for this fixture."""

    usr: Path

    @classmethod
    def check(cls, usr: Path, scratch: Path) -> "VmToolchain":
        _assert_host()
        try:
            resolved = usr.resolve(strict=True)
            for relative, expected in _PINNED.items():
                selected = (resolved / relative).resolve(strict=True)
                if not selected.is_relative_to(resolved):
                    raise CapabilityError("a pinned VM toolchain file escapes its extraction root")
                if (
                    digest(read_bounded_file(selected, limit=32 * 1024 * 1024))
                    != "sha256:" + expected
                ):
                    raise CapabilityError(f"incompatible or altered VM toolchain file {relative}")
        except (OSError, ArtifactIntegrityError) as error:
            raise CapabilityError(
                "the pinned QEMU and firmware extraction is unavailable"
            ) from error
        version = _run(
            (*_UNSHARE, str(resolved / "bin/qemu-system-x86_64"), "--version"),
            cwd=scratch,
            env=cls(resolved).env,
        )
        if not version.startswith(f"QEMU emulator version 8.2.2 ({QEMU_PACKAGE})\n".encode()):
            raise CapabilityError("the pinned QEMU version or package does not match")
        return cls(resolved)

    @property
    def env(self) -> dict[str, str]:
        return {
            **_ENV,
            "LD_LIBRARY_PATH": str(self.usr / _LIB),
            "QEMU_MODULE_DIR": str(self.usr / _LIB / "qemu"),
        }

    def blank_image(self, scratch: Path) -> bytes:
        _run(
            (
                *_UNSHARE,
                str(self.usr / "bin/qemu-img"),
                "create",
                "-f",
                "qcow2",
                "blank.qcow2",
                "8M",
            ),
            cwd=scratch,
            env=self.env,
        )
        image = read_bounded_file(scratch / "blank.qcow2")
        checked_image(image, captured=False)
        return image

    def measure_snapshot(self, scratch: Path, image: bytes) -> int:
        expected = snapshot_state_bytes(image)
        current = scratch / "captured.qcow2"
        current.write_bytes(image)
        _run(
            (
                *_UNSHARE,
                str(self.usr / "bin/qemu-img"),
                "compare",
                "-f",
                "qcow2",
                "-F",
                "qcow2",
                "blank.qcow2",
                current.name,
            ),
            cwd=scratch,
            env=self.env,
        )
        if expected != self._vm_state_size(current):
            raise ArtifactIntegrityError(
                "QEMU and the raw snapshot table disagree on VM state size"
            )
        return expected

    def _vm_state_size(self, image: Path) -> int:
        data = _run(
            (
                *_UNSHARE,
                str(self.usr / "bin/qemu-img"),
                "info",
                "-f",
                "qcow2",
                "--output=json",
                image.name,
            ),
            cwd=image.parent,
            env=self.env,
        )
        try:
            snapshot = _single_object(_json_object(data).get("snapshots"), "native snapshot")
        except ExecutionError as error:
            raise ArtifactIntegrityError(
                "native image must contain exactly one VM snapshot"
            ) from error
        size = snapshot.get("vm-state-size")
        if (
            snapshot.get("name") != _JOB
            or type(size) is not int
            or not 0 < size <= MAX_ARTIFACT_BYTES
        ):
            raise ArtifactIntegrityError("native VM snapshot tag or state size is invalid")
        return size


def build_guest(scratch: Path) -> Path:
    _run(
        ("/usr/bin/as", "--32", "-o", "guest.o", str(Path(__file__).with_name("_vm_guest.S"))),
        cwd=scratch,
        env=_ENV,
    )
    _run(
        (
            "/usr/bin/ld",
            "-m",
            "elf_i386",
            "--build-id=none",
            "-Ttext",
            "0x100000",
            "-e",
            "_start",
            "-o",
            "guest",
            "guest.o",
        ),
        cwd=scratch,
        env=_ENV,
    )
    guest = scratch / "guest"
    if digest(read_bounded_file(guest)) != GUEST_DIGEST:
        raise CapabilityError("the assembled guest does not match the registered fixture digest")
    return guest


def _object(value: object) -> dict[str, object]:
    if not isinstance(value, dict):
        raise ExecutionError("QEMU returned a malformed control object")
    return cast(dict[str, object], value)


def _single_object(value: object, label: str) -> dict[str, object]:
    if isinstance(value, list):
        entries = cast(list[object], value)
        if len(entries) == 1:
            return _object(entries[0])
    raise ExecutionError(f"QEMU must expose exactly one {label}")


def _json_object(data: bytes) -> dict[str, object]:
    if not data or len(data) > 65_536:
        raise ExecutionError("missing or oversized QEMU control response")
    try:
        return _object(json.loads(data))
    except (ValueError, RecursionError) as error:
        raise ExecutionError("invalid QEMU control JSON") from error


def _connect(path: Path, process: subprocess.Popen[bytes]) -> socket.socket:
    if sys.platform != "linux":
        raise CapabilityError("the VM fixture requires Linux private Unix sockets")
    deadline = monotonic() + _IO_SECONDS
    conn = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    conn.settimeout(_IO_SECONDS)
    try:
        while process.poll() is None and monotonic() < deadline:
            try:
                conn.connect(str(path))
                return conn
            except (FileNotFoundError, ConnectionRefusedError):
                sleep(0.01)
        raise ExecutionError(f"QEMU failed to expose its private {path.stem} socket")
    except BaseException:
        conn.close()
        raise


def _read_exact(conn: socket.socket, size: int) -> bytes:
    data = bytearray()
    while len(data) < size:
        block = conn.recv(size - len(data))
        if not block:
            raise ExecutionError("QEMU closed the serial channel before its reply")
        data.extend(block)
    return bytes(data)


class VmSession:
    """Single-controller session. Commands complete synchronously at the serial barrier."""

    def __init__(
        self,
        qmp: socket.socket,
        inbox: BinaryIO,
        serial: socket.socket,
        process: subprocess.Popen[bytes],
        image: Path,
    ) -> None:
        self._qmp = qmp
        self._inbox = inbox
        self._serial = serial
        self._process = process
        self._image = image
        self._sequence = 0

    def control(self, name: str, **arguments: object) -> object:
        self._sequence += 1
        self._qmp.sendall(
            json_bytes({"execute": name, "arguments": arguments, "id": self._sequence}) + b"\n"
        )
        for _ in range(128):
            response = _json_object(self._inbox.readline(65_537))
            if "event" in response:
                continue
            if response.get("id") != self._sequence or "return" not in response:
                details = str(response.get("error", "unexpected response"))[:1024]
                raise ExecutionError(f"QEMU {name} failed: {details}")
            return response["return"]
        raise ExecutionError(f"QEMU {name} emitted too many control events")

    def _snapshot(self, kind: Literal["snapshot-save", "snapshot-load"]) -> None:
        self.control(
            kind, **{"job-id": _JOB, "tag": _JOB, "vmstate": "state", "devices": ["state"]}
        )
        deadline = monotonic() + _IO_SECONDS
        while monotonic() < deadline:
            job = _single_object(self.control("query-jobs"), "native snapshot job")
            if job.get("id") != _JOB or job.get("type") != kind:
                raise ExecutionError("native snapshot job identity does not match")
            if job.get("status") == "concluded":
                if "error" in job or job.get("current-progress") != job.get("total-progress"):
                    raise ExecutionError(
                        f"native {kind} did not succeed: {str(job.get('error'))[:512]}"
                    )
                self.control("job-dismiss", id=_JOB)
                return
            sleep(0.005)
        raise ExecutionError(f"native {kind} exceeded its time limit")

    def start(self, *, captured: bool) -> None:
        if captured:
            self._snapshot("snapshot-load")
        self.control("cont")
        if not captured and _read_exact(self._serial, 3) != b"M13":
            raise ExecutionError("registered synthetic guest did not become ready")

    def act(self, action: VmAction) -> VmState:
        self._serial.sendall(_COMMANDS[action])
        completed, pending = _read_exact(self._serial, 2)
        return VmState(completed=completed, pending=pending)

    def capture(self) -> tuple[bytes, int]:
        start = monotonic()
        self.control("stop")
        state = _object(self.control("query-status"))
        if state.get("running") is not False or state.get("status") != "paused":
            raise ExecutionError("QEMU did not enter the requested capture barrier")
        self._snapshot("snapshot-save")
        pause_ns = round((monotonic() - start) * 1_000_000_000)
        self.quit()
        native = read_bounded_file(self._image)
        checked_image(native, captured=True)
        return native, pause_ns

    def quit(self) -> None:
        self.control("quit")
        if self._process.wait(timeout=_IO_SECONDS) != 0:
            raise ExecutionError("QEMU did not exit cleanly")

    def idle_rss(self) -> int:
        tid = _single_object(self.control("query-cpus-fast"), "virtual CPU").get("thread-id")
        if type(tid) is not int or tid < 1:
            raise ExecutionError("QEMU did not expose its virtual CPU thread ID")
        status = Path(f"/proc/{tid}/status").read_text(encoding="ascii")
        for line in status.splitlines():
            if line.startswith("VmRSS:"):
                _, kib, unit = line.split()
                if unit == "kB" and kib.isdecimal() and int(kib) > 0:
                    return int(kib) * 1024
        raise ExecutionError("QEMU idle RSS was unavailable from procfs")


@contextmanager
def open_vm(
    toolchain: VmToolchain, guest: Path, image: bytes, *, captured: bool
) -> Iterator[VmSession]:
    """Start the registered fixture in private scratch with locally produced image bytes."""
    checked_image(image, captured=captured)
    with TemporaryDirectory(prefix="continuum-vm-", dir="/tmp") as temporary:
        root = Path(temporary)
        private_image = root / "state.qcow2"
        private_image.write_bytes(image)
        guest_bytes = read_bounded_file(guest)
        if digest(guest_bytes) != GUEST_DIGEST:
            raise CapabilityError("the checked guest changed after registration")
        (root / "guest").write_bytes(guest_bytes)
        args = (
            "/usr/bin/timeout",
            "--foreground",
            "--kill-after=2s",
            f"{_VM_SECONDS}s",
            *_UNSHARE,
            str(toolchain.usr / "bin/qemu-system-x86_64"),
            "-no-user-config",
            "-nodefaults",
            "-machine",
            f"{MACHINE},accel=tcg",
            "-cpu",
            "qemu64",
            "-smp",
            "1",
            "-m",
            "32",
            "-display",
            "none",
            "-vga",
            "none",
            "-nic",
            "none",
            "-no-reboot",
            "-no-shutdown",
            "-rtc",
            "base=2000-01-01,clock=vm",
            "-L",
            str(toolchain.usr / "share/qemu"),
            "-bios",
            str(toolchain.usr / "share/seabios/bios-256k.bin"),
            "-kernel",
            "guest",
            "-serial",
            "unix:serial.sock,server=on,wait=off",
            "-qmp",
            "unix:qmp.sock,server=on,wait=off",
            "-blockdev",
            "driver=file,filename=state.qcow2,node-name=image",
            "-blockdev",
            "driver=qcow2,file=image,node-name=state",
            "-device",
            "ide-hd,drive=state",
            "-sandbox",
            "on,obsolete=deny,elevateprivileges=deny,spawn=deny,resourcecontrol=deny",
            "-S",
        )
        with (root / "qemu.stderr").open("w+b") as stderr:
            process = subprocess.Popen(
                args,
                cwd=root,
                env=toolchain.env,
                stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL,
                stderr=stderr,
                start_new_session=True,
            )
            try:
                with ExitStack() as connections:
                    qmp = connections.enter_context(_connect(root / "qmp.sock", process))
                    serial = connections.enter_context(_connect(root / "serial.sock", process))
                    inbox = connections.enter_context(qmp.makefile("rb"))
                    greeting = _object(_json_object(inbox.readline(65_537)).get("QMP"))
                    version = _object(greeting.get("version"))
                    if version.get("package") != QEMU_PACKAGE:
                        raise CapabilityError("native QMP package identity does not match")
                    session = VmSession(qmp, inbox, serial, process, private_image)
                    session.control("qmp_capabilities")
                    if session.control("query-rx-filter") != []:
                        raise CapabilityError("the fixture QEMU unexpectedly exposes a NIC")
                    session.start(captured=captured)
                    yield session
                    if process.poll() is None:
                        session.quit()
            except (OSError, subprocess.TimeoutExpired) as error:
                raise ExecutionError("VM fixture process or private channels failed") from error
            except ExecutionError as error:
                stderr.seek(0)
                detail = stderr.read(1024).decode("utf-8", errors="replace").strip()
                if detail:
                    raise ExecutionError(f"{error}: {detail}") from error
                raise
            finally:
                if process.poll() is None:
                    process.terminate()
                    try:
                        process.wait(timeout=4)
                    except subprocess.TimeoutExpired:
                        process.kill()
                        process.wait(timeout=2)
