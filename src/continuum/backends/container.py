"""Digest-pinned local Linux containers and the historical report adapter."""

from __future__ import annotations

import base64
import json
import os
import platform
import re
import shutil
import stat
import subprocess
from collections.abc import Sequence
from importlib.resources import files
from pathlib import Path
from tempfile import TemporaryDirectory, TemporaryFile
from threading import Event, RLock, Thread
from time import monotonic, time
from typing import Annotated, BinaryIO, Literal, Self, cast
from uuid import uuid4

from pydantic import Field, ValidationError, model_validator

from ..core.canonical import digest, identity, json_bytes
from ..core.errors import CapabilityError, ExecutionError, IsolationError, RestoreMismatchError
from ..core.models import (
    Action,
    Capabilities,
    Digest,
    Identity,
    Record,
    StateFragment,
    Text,
    TreeEntry,
    VersionedRecord,
    WorkspaceFragment,
)
from .logical import QUANTITIES
from .workspace import checked_tree

IMAGE = (
    "docker.io/library/python"
    "@sha256:2f17fc044b579bab302c2e8054d3a686e2cb9a83de48e70534b94cd8ebbe06a9"
)
AMD64_MANIFEST = "sha256:44ff437bba879d4941b710a369a8f19266aea34b29002807f0c487fabc9eec9b"
_WORKSPACE = "/workspace"
_WORKSPACE_BYTES = 65_536
_MEMORY = 64 * 1024 * 1024
_FILE_BYTES = 1024
_PIDS = 16
_CPU_PERIOD = 100_000
_CPU_QUOTA = 50_000
_UID = 65_534
_GUEST_OUTPUT = 8192
_CLI_OUTPUT = 131_072
_OWNER = "io.continuum.m10.owner"
_EXPIRES = "io.continuum.m10.expires"
_PREFIX = "continuum-m10-"
_HASH = re.compile(r"(?:sha256:)?[0-9a-f]{64}")
_NAMESPACE = re.compile(r"[0-9a-f]{32}")
_IMAGE_REFERENCE = re.compile(
    r"[a-z0-9][a-z0-9.-]*(?::[0-9]+)?(?:/[a-z0-9][a-z0-9._-]*)+@sha256:[0-9a-f]{64}"
)
_MODES = Literal["probe", "action", "timeout_fixture"]
_TMPFS = f"rw,nodev,nosuid,noexec,size={_WORKSPACE_BYTES},mode=1777"


class _RuntimeError(ExecutionError):
    def __init__(self, operation: str, status: int, stderr: bytes) -> None:
        self.status = status
        self.missing = b"No such container:" in stderr or b"No such object:" in stderr
        super().__init__(f"local Docker {operation} failed with status {status}")


class ContainerLimits(VersionedRecord):
    fixture_deadline_seconds: Annotated[int, Field(ge=1, le=10)] = 3
    command_deadline_seconds: Annotated[int, Field(ge=5, le=60)] = 15

    @model_validator(mode="after")
    def deadline_order(self) -> Self:
        if self.command_deadline_seconds <= self.fixture_deadline_seconds:
            raise ValueError("Docker command deadline must exceed the guest action deadline")
        return self


class PinnedContainerImage(VersionedRecord):
    """Explicit immutable image reference and selected Linux platform identity."""

    reference: Text
    platform_digest: Digest
    platform: Literal["linux/amd64"] = "linux/amd64"

    @model_validator(mode="after")
    def digest_pin(self) -> Self:
        registry = self.reference.partition("/")[0]
        if not _IMAGE_REFERENCE.fullmatch(self.reference) or (
            registry != "localhost" and "." not in registry and ":" not in registry
        ):
            raise ValueError("a fully qualified digest-pinned container image is required")
        return self


class ContainerRuntime(VersionedRecord):
    """Observed runtime bindings for one trusted guest program."""

    image: PinnedContainerImage
    docker_client: Text
    docker_engine: Text
    cgroup_version: Literal["2"] = "2"
    source_digest: Digest
    limits: ContainerLimits
    mount_policy: Literal["readonly_root_ephemeral_workspace_no_host_mounts"] = (
        "readonly_root_ephemeral_workspace_no_host_mounts"
    )
    restoration: Literal["new_process_from_declared_files"] = "new_process_from_declared_files"


_REPORT_IMAGE = PinnedContainerImage(reference=IMAGE, platform_digest=AMD64_MANIFEST)


class ContainerProfile(VersionedRecord):
    image: Text
    platform: Literal["linux/amd64"] = "linux/amd64"
    amd64_manifest: Digest
    docker_client: Text
    docker_engine: Text
    cgroup_version: Literal["2"] = "2"
    source_digest: Digest
    limits: ContainerLimits
    mount_policy: Literal["readonly_root_ephemeral_workspace_no_host_mounts"] = (
        "readonly_root_ephemeral_workspace_no_host_mounts"
    )
    restoration: Literal["new_process_from_declared_files"] = "new_process_from_declared_files"

    @model_validator(mode="after")
    def pinned_image(self) -> Self:
        if self.image != IMAGE or self.amd64_manifest != AMD64_MANIFEST:
            raise ValueError("unknown container fixture image")
        return self

    @property
    def backend_identity(self) -> Identity:
        binary = bytes.fromhex(identity(self).removeprefix("sha256:"))
        token = base64.b32encode(binary).decode("ascii").rstrip("=").lower()
        return Identity(name="container-" + token, version=1)


class IsolationProbe(VersionedRecord):
    uid: int
    gid: int
    no_new_privileges: bool
    capabilities_dropped: bool
    seccomp_filter: bool
    interfaces: tuple[str, ...]
    readonly_root: bool
    protected_workspace: bool
    workspace_bytes: int
    cpu_quota: int
    cpu_period: int
    cpu_millis: int
    memory_bytes: int
    swap_bytes: int
    pids: int
    file_bytes: int

    @property
    def verified(self) -> bool:
        return self == _REQUIRED


_REQUIRED = IsolationProbe(
    uid=_UID,
    gid=_UID,
    no_new_privileges=True,
    capabilities_dropped=True,
    seccomp_filter=True,
    interfaces=("lo",),
    readonly_root=True,
    protected_workspace=True,
    workspace_bytes=_WORKSPACE_BYTES,
    cpu_quota=_CPU_QUOTA,
    cpu_period=_CPU_PERIOD,
    cpu_millis=500,
    memory_bytes=_MEMORY,
    swap_bytes=0,
    pids=_PIDS,
    file_bytes=_FILE_BYTES,
)


class _GuestReply(Record):
    observation: Text | None
    files: dict[Literal["orders.csv", "report.csv"], str]
    isolation: IsolationProbe


def _drain(stream: BinaryIO, output: bytearray, limit: int, overflow: Event) -> None:
    while chunk := stream.read(4096):
        allowed = limit - len(output)
        output.extend(chunk[:allowed])
        if len(chunk) > allowed:
            overflow.set()
            return


def _command(
    command: Sequence[str], *, operation: str, data: bytes, timeout: int, output_limit: int
) -> bytes:
    with TemporaryFile() as input_file:
        input_file.write(data)
        input_file.seek(0)
        process = subprocess.Popen(
            command,
            stdin=input_file,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            bufsize=0,
            env={"PATH": os.defpath},
        )
        assert process.stdout is not None and process.stderr is not None
        stdout, stderr = bytearray(), bytearray()
        overflow = Event()
        drains = [
            Thread(target=_drain, args=(pipe, buffer, limit, overflow), daemon=True)
            for pipe, buffer, limit in (
                (process.stdout, stdout, output_limit),
                (process.stderr, stderr, _GUEST_OUTPUT),
            )
        ]
        try:
            for reader in drains:
                reader.start()
            deadline = monotonic() + timeout
            while process.poll() is None:
                if overflow.wait(0.025):
                    raise ExecutionError(f"local Docker {operation} exceeded its output limit")
                if monotonic() >= deadline:
                    raise ExecutionError(f"local Docker {operation} exceeded its deadline")
            for reader in drains:
                reader.join(timeout=1)
            if any(reader.is_alive() for reader in drains):
                raise IsolationError("Docker output pipes did not close after process exit")
            if overflow.is_set():
                raise ExecutionError(f"local Docker {operation} exceeded its output limit")
            if process.returncode:
                raise _RuntimeError(operation, process.returncode, bytes(stderr))
            return bytes(stdout)
        finally:
            if process.poll() is None:
                process.kill()
                try:
                    process.wait(timeout=5)
                except subprocess.TimeoutExpired as error:
                    raise IsolationError("could not terminate the local Docker client") from error
            for reader in drains:
                if reader.ident is not None:
                    reader.join(timeout=1)
            process.stdout.close()
            process.stderr.close()


def _object(value: object) -> dict[str, object]:
    if not isinstance(value, dict):
        raise IsolationError("Docker returned an invalid object")
    return cast(dict[str, object], value)


def _inspection(data: bytes) -> dict[str, object]:
    try:
        records: object = json.loads(data)
    except (ValueError, RecursionError) as error:
        raise IsolationError("Docker returned invalid inspection data") from error
    if not isinstance(records, list):
        raise IsolationError("Docker returned an invalid inspection inventory")
    items = cast(list[object], records)
    if len(items) != 1:
        raise IsolationError("Docker returned an invalid inspection inventory")
    return _object(items[0])


def _fixture_files(fragment: WorkspaceFragment) -> dict[str, str]:
    values: dict[str, str] = {}
    for entry, data in checked_tree(fragment):
        if entry.path not in {"orders.csv", "report.csv"} or entry.content_b64 is None:
            raise CapabilityError("the container fixture supports only its two declared files")
        if len(data) > _FILE_BYTES:
            raise CapabilityError("a container fixture file exceeds its declared byte limit")
        values[entry.path] = entry.content_b64
    if not values.get("orders.csv"):
        raise RestoreMismatchError("container workspace requires orders.csv")
    return values


class PinnedDockerSandbox:
    """Run bounded requests against trusted package code in fresh local containers.

    The program is supplied by registered Python code and is part of the runtime
    fingerprint. Experiment documents and action payloads have no program selector.
    """

    def __init__(
        self,
        image: PinnedContainerImage,
        program: str,
        *,
        limits: ContainerLimits | None = None,
        namespace: str | None = None,
    ) -> None:
        self.namespace = namespace if namespace is not None else uuid4().hex
        if not _NAMESPACE.fullmatch(self.namespace):
            raise CapabilityError("Docker fixture namespace must be 32 lowercase hex digits")
        docker = shutil.which("docker")
        socket = Path("/var/run/docker.sock")
        self._lock = RLock()
        self._closed = False
        self._limits = limits or ContainerLimits()
        if platform.system() != "Linux" or docker is None:
            raise CapabilityError("the fixture requires a Linux Docker client and local engine")
        try:
            if not stat.S_ISSOCK(socket.lstat().st_mode):
                raise CapabilityError("the local Docker engine socket is unavailable")
        except OSError as error:
            raise CapabilityError("the local Docker engine socket is unavailable") from error
        self._guest = program
        self._image = image
        self._config = TemporaryDirectory(prefix="continuum-docker-config-")
        self._prefix = (docker, "--config", self._config.name, "--host", f"unix://{socket}")
        try:
            self.runtime = self._open()
        except (OSError, ExecutionError, IsolationError) as error:
            self.close()
            raise CapabilityError(
                f"the pinned Linux container fixture is unavailable: {error}"
            ) from error
        except BaseException:
            self.close()
            raise

    def _call(
        self, operation: str, *arguments: str, data: bytes = b"", limit: int = _CLI_OUTPUT
    ) -> bytes:
        try:
            return _command(
                (*self._prefix, *arguments),
                operation=operation,
                data=data,
                timeout=self._limits.command_deadline_seconds,
                output_limit=limit,
            )
        except OSError as error:
            raise ExecutionError(f"local Docker {operation} could not start") from error

    def _open(self) -> ContainerRuntime:
        format_string = (
            "{{.Client.Os}} {{.Client.Version}} {{.Server.Os}} {{.Server.Arch}} {{.Server.Version}}"
        )
        version = self._call("version", "version", "--format", format_string).decode().split()
        capability = self._call("info", "info", "--format", "{{.CgroupVersion}}").decode().strip()
        if (
            len(version) != 5
            or version[0] != "linux"
            or version[2:4] != ["linux", "amd64"]
            or capability != "2"
        ):
            raise CapabilityError("the fixture requires a Linux amd64 Docker engine with cgroup v2")
        image = _inspection(
            self._call(
                "image inspection",
                "image",
                "inspect",
                "--platform",
                self._image.platform,
                self._image.reference,
            )
        )
        image_id = image.get("Id")
        digests = image.get("RepoDigests")
        references = cast(list[object], digests) if isinstance(digests, list) else []
        config = _object(image.get("Config"))
        reference = self._image.reference
        registered = reference.removeprefix("docker.io/library/")
        if (
            image.get("Os") != "linux"
            or image.get("Architecture") != "amd64"
            or image_id != self._image.platform_digest
            or not any(image_reference in (reference, registered) for image_reference in references)
            or config.get("Volumes")
        ):
            raise CapabilityError("the cached image differs from the pinned fixture image policy")
        return ContainerRuntime(
            image=self._image,
            docker_client=version[1],
            docker_engine=version[4],
            source_digest=digest(self._guest.encode("utf-8")),
            limits=self._limits,
        )

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    def close(self) -> None:
        with self._lock:
            if not self._closed:
                self._config.cleanup()
                self._closed = True

    def _owned(self, name: str) -> dict[str, object] | None:
        try:
            raw = self._call("container inspection", "container", "inspect", name)
        except _RuntimeError as error:
            if error.missing:
                return None
            raise
        info = _inspection(raw)
        labels = _object(_object(info.get("Config")).get("Labels"))
        if info.get("Name") != "/" + name or labels.get(_OWNER) != self.namespace:
            raise IsolationError("refusing to use a container outside this fixture namespace")
        return info

    def _remove(self, name: str) -> None:
        try:
            owned = self._owned(name)
            if owned is None:
                return
            identifier = owned["Id"]
            if not isinstance(identifier, str) or not _HASH.fullmatch(identifier):
                raise IsolationError("Docker returned an invalid container identity")
            self._call("teardown", "container", "rm", "--force", identifier)
        except _RuntimeError as error:
            if not error.missing:
                raise IsolationError("could not tear down the owned fixture container") from error
        except ExecutionError as error:
            raise IsolationError("could not verify teardown of the owned container") from error

    def _verify_created(self, name: str, identifier: str) -> None:
        info = self._owned(name)
        if (
            info is None
            or info.get("Id") != identifier
            or info.get("Image") != self._image.reference.rsplit("@", 1)[1]
            or _object(info.get("ImageManifestDescriptor")).get("digest")
            != self._image.platform_digest
        ):
            raise IsolationError("Docker created an unexpected fixture container")
        host = _object(info.get("HostConfig"))
        configuration = _object(info.get("Config"))
        if (
            host.get("NetworkMode") != "none"
            or host.get("ReadonlyRootfs") is not True
            or host.get("Privileged") is not False
            or host.get("AutoRemove") is not True
            or host.get("IpcMode") != "none"
            or host.get("PidMode") not in ("", "private")
            or host.get("CgroupnsMode") != "private"
            or host.get("Tmpfs") != {_WORKSPACE: _TMPFS}
            or host.get("Binds")
            or host.get("Devices")
            or host.get("Memory") != _MEMORY
            or host.get("MemorySwap") != _MEMORY
            or host.get("CpuQuota") != _CPU_QUOTA
            or host.get("CpuPeriod") != _CPU_PERIOD
            or host.get("PidsLimit") != _PIDS
            or host.get("CapDrop") != ["ALL"]
            or host.get("Ulimits") != [{"Name": "fsize", "Hard": _FILE_BYTES, "Soft": _FILE_BYTES}]
            or host.get("Mounts")
            or info.get("Mounts")
            or host.get("SecurityOpt") != ["no-new-privileges"]
            or _object(host.get("LogConfig")).get("Type") != "none"
            or _object(host.get("RestartPolicy")).get("Name") not in ("", "no")
            or host.get("PortBindings")
            or configuration.get("Image") != self._image.reference
            or configuration.get("User") != f"{_UID}:{_UID}"
        ):
            raise IsolationError("Docker did not create the requested private container boundary")

    @property
    def required_isolation(self) -> IsolationProbe:
        """The resource and isolation profile claimed by a registered guest."""
        return _REQUIRED

    def exchange(self, request: bytes) -> bytes:
        """Run one bounded request and tear down the exact owned guest before returning."""
        with self._lock:
            if self._closed:
                raise IsolationError("container backend is closed")
            name = _PREFIX + uuid4().hex
            expires = int(time()) + self._limits.command_deadline_seconds * 4 + 30
            if len(request) > _GUEST_OUTPUT:
                raise IsolationError("container input exceeds its transport limit")
            try:
                identifier = (
                    self._call(
                        "creation",
                        "container",
                        "create",
                        "--name",
                        name,
                        "--label",
                        f"{_OWNER}={self.namespace}",
                        "--label",
                        f"{_EXPIRES}={expires}",
                        "--interactive",
                        "--rm",
                        "--pull=never",
                        f"--platform={self._image.platform}",
                        "--network=none",
                        "--read-only",
                        "--ipc=none",
                        "--cgroupns=private",
                        "--tmpfs",
                        f"{_WORKSPACE}:{_TMPFS}",
                        "--memory",
                        str(_MEMORY),
                        "--memory-swap",
                        str(_MEMORY),
                        "--cpu-quota",
                        str(_CPU_QUOTA),
                        "--cpu-period",
                        str(_CPU_PERIOD),
                        "--pids-limit",
                        str(_PIDS),
                        "--ulimit",
                        f"fsize={_FILE_BYTES}:{_FILE_BYTES}",
                        "--user",
                        f"{_UID}:{_UID}",
                        "--cap-drop=ALL",
                        "--security-opt=no-new-privileges",
                        "--log-driver=none",
                        "--no-healthcheck",
                        "--workdir",
                        _WORKSPACE,
                        "--entrypoint=/usr/local/bin/python",
                        self._image.reference,
                        "-I",
                        "-B",
                        "-c",
                        self._guest,
                        str(self._limits.fixture_deadline_seconds),
                    )
                    .decode("ascii")
                    .strip()
                )
                if not _HASH.fullmatch(identifier):
                    raise IsolationError("Docker returned an invalid created container identity")
                self._verify_created(name, identifier)
                data = self._call(
                    "guest action",
                    "container",
                    "start",
                    "--attach",
                    "--interactive",
                    identifier,
                    data=request,
                    limit=_GUEST_OUTPUT,
                )
            finally:
                self._remove(name)
            return data

    def reclaim_expired(self) -> int:
        """Reclaim expired fixtures within this explicit ownership scope."""
        with self._lock:
            if self._closed:
                raise IsolationError("container backend is closed")
            names = (
                self._call(
                    "owned container listing",
                    "container",
                    "ls",
                    "--all",
                    "--filter",
                    f"label={_OWNER}={self.namespace}",
                    "--format",
                    "{{.Names}}",
                )
                .decode("ascii")
                .splitlines()
            )
            removed = 0
            for name in names:
                if not name.startswith(_PREFIX) or not _NAMESPACE.fullmatch(name[len(_PREFIX) :]):
                    raise IsolationError("refusing to reclaim an unexpected container name")
                owned = self._owned(name)
                if owned is None:
                    continue
                expiry = _object(_object(owned.get("Config")).get("Labels")).get(_EXPIRES)
                if not isinstance(expiry, str) or not re.fullmatch(r"[0-9]{1,12}", expiry):
                    raise IsolationError("owned container lacks a valid reclaim deadline")
                if int(expiry) < time():
                    self._remove(name)
                    removed += 1
            return removed


class DockerReportBackend(PinnedDockerSandbox):
    """Reconstruct report file state with the historical profile and guest bytes."""

    def __init__(
        self, *, limits: ContainerLimits | None = None, namespace: str | None = None
    ) -> None:
        guest = (
            files("continuum.backends").joinpath("_container_guest.py").read_text(encoding="utf-8")
        )
        super().__init__(_REPORT_IMAGE, guest, limits=limits, namespace=namespace)
        try:
            self.profile = ContainerProfile(
                image=IMAGE,
                amd64_manifest=AMD64_MANIFEST,
                docker_client=self.runtime.docker_client,
                docker_engine=self.runtime.docker_engine,
                source_digest=self.runtime.source_digest,
                limits=self.runtime.limits,
            )
            self.isolation_evidence = self.probe()
        except (OSError, ExecutionError, IsolationError) as error:
            self.close()
            raise CapabilityError(
                f"the pinned Linux container fixture is unavailable: {error}"
            ) from error
        except BaseException:
            self.close()
            raise

    @property
    def capabilities(self) -> Capabilities:
        return Capabilities(
            backend=self.profile.backend_identity,
            capture_method="filesystem",
            components=("workspace",),
        )

    def _invoke(
        self, mode: _MODES, file_data: dict[str, str], action: Action | None = None
    ) -> _GuestReply:
        request = json_bytes(
            {
                "mode": mode,
                "limits": _REQUIRED.model_dump(mode="json"),
                "files": file_data,
                "kind": action.kind if action else None,
                "method": action.method if action else None,
            }
        )
        data = self.exchange(request)
        try:
            reply = _GuestReply.model_validate_json(data)
        except ValidationError as error:
            raise IsolationError("container output violates its fixture schema") from error
        if not reply.isolation.verified:
            raise IsolationError("container did not verify the requested isolation profile")
        return reply

    def probe(self) -> IsolationProbe:
        reply = self._invoke("probe", {})
        if reply.observation is not None or reply.files:
            raise IsolationError("unexpected output from a read-only container probe")
        return reply.isolation

    def prepare(self) -> ContainerReportEnvironment:
        orders = ("quantity\n" + "\n".join(map(str, QUANTITIES)) + "\n").encode("ascii")
        fragment = WorkspaceFragment(
            backend=self.capabilities.backend,
            entries=(
                TreeEntry(
                    path="orders.csv",
                    kind="file",
                    content_b64=base64.b64encode(orders).decode("ascii"),
                ),
            ),
        )
        return self.restore(fragment)

    def restore(self, fragment: StateFragment) -> ContainerReportEnvironment:
        if self._closed:
            raise IsolationError("container backend is closed")
        if (
            not isinstance(fragment, WorkspaceFragment)
            or fragment.backend != self.capabilities.backend
        ):
            raise RestoreMismatchError(
                "container checkpoint belongs to a different fixture profile"
            )
        return ContainerReportEnvironment(self, _fixture_files(fragment))


class ContainerReportEnvironment:
    """File state returned by the guest, with no live process to serialize."""

    def __init__(self, backend: DockerReportBackend, contents: dict[str, str]) -> None:
        self._backend = backend
        self._files = contents.copy()
        self._closed = False

    def snapshot(self) -> WorkspaceFragment:
        if self._closed:
            raise ExecutionError("container report environment is closed")
        return WorkspaceFragment(
            backend=self._backend.capabilities.backend,
            entries=tuple(
                TreeEntry(path=path, kind="file", content_b64=content)
                for path, content in sorted(self._files.items())
            ),
        )

    def apply(self, action: Action) -> str:
        if self._closed:
            raise ExecutionError("container report environment is closed")
        reply = self._backend._invoke("action", self._files, action)  # pyright: ignore[reportPrivateUsage]
        fragment = WorkspaceFragment(
            backend=self._backend.capabilities.backend,
            entries=tuple(
                TreeEntry(path=path, kind="file", content_b64=content)
                for path, content in sorted(reply.files.items())
            ),
        )
        captured = _fixture_files(fragment)
        if (
            captured["orders.csv"] != self._files["orders.csv"]
            or (action.kind != "write_report" and captured != self._files)
            or (action.kind == "write_report" and "report.csv" not in captured)
            or reply.observation is None
        ):
            raise IsolationError("guest changed state outside the admitted fixture action")
        self._files = captured
        return reply.observation

    def close(self) -> None:
        self._closed = True
