"""Provision only the two-VM Continuum conformance environment and tear it down."""

from __future__ import annotations

import argparse
import os
import subprocess
import sys
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from datetime import UTC, datetime
from decimal import Decimal
from importlib import import_module, metadata
from pathlib import Path
from tempfile import NamedTemporaryFile
from time import monotonic, sleep
from typing import Annotated, Literal
from urllib.parse import urlsplit
from uuid import UUID, uuid4

from pydantic import BaseModel, ConfigDict, Field, StringConstraints

SDK_VERSION = "0.5.25"
CPU, MEMORY_GIB, DISK_GIB, LIFETIME_MINUTES = 4, 8, 32, 240
SERVICE_PORT = 8443
MAX_APPROVAL_USD = Decimal("5.00")
HOST_HOURLY_USD = Decimal("0.1864")
MAX_VM_COUNT = 3
VM_WORST_CASE_USD = MAX_VM_COUNT * HOST_HOURLY_USD * LIFETIME_MINUTES / Decimal(60)
# The quoted tariff is valid through December 22; stop before that calendar day.
PRICE_CUTOFF = datetime(2026, 12, 22, tzinfo=UTC)
TERMINAL = frozenset(("ERROR", "TERMINATED", "TIMEOUT"))
LAN_RULE = ("tag:worker", "tag:coordinator", (SERVICE_PORT,))
EGRESS_ALLOWLIST = ("*.sandbox.internal", "198.18.0.0/15")
STATE_ENV = "CONTINUUM_PRIME_STATE"
RUNTIME_ENV = "CONTINUUM_PRIME_RUNTIME_SECONDS"

type Key = Annotated[str, StringConstraints(pattern=r"^[a-f0-9]{32}$")]
type Identity = Annotated[str, StringConstraints(pattern=r"^[A-Za-z0-9_-]{1,128}$")]
type DigestImage = Annotated[
    str,
    StringConstraints(
        pattern=r"^(?:library/)?python(?::[A-Za-z0-9_.-]{1,80})?@sha256:[a-f0-9]{64}$"
    ),
]
type Role = Literal["coordinator", "worker", "replacement"]
type Rule = tuple[str, str, tuple[int, ...]]


class ProvisionError(RuntimeError):
    """A provisioning, scope, or confirmation check failed."""


class Shape(BaseModel):
    model_config = ConfigDict(extra="forbid")

    cpu_cores: float
    memory_gb: float
    disk_size_gb: float
    gpu_count: int
    timeout_minutes: int
    vm: bool


EXPECTED_SHAPE = Shape(
    cpu_cores=CPU,
    memory_gb=MEMORY_GIB,
    disk_size_gb=DISK_GIB,
    gpu_count=0,
    timeout_minutes=LIFETIME_MINUTES,
    vm=True,
)


class Guest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    id: Identity
    name: str
    docker_image: str
    label: str
    personal: bool
    status: str
    shape: Shape
    region: str | None = None
    egress_allowlist: tuple[str, ...] = ()


class Member(BaseModel):
    model_config = ConfigDict(extra="forbid")

    sandbox_id: Identity
    tags: tuple[str, ...]
    synced: bool


class Network(BaseModel):
    model_config = ConfigDict(extra="forbid")

    id: Identity
    name: str
    personal: bool
    synced: bool
    rules: tuple[Rule, ...]
    members: tuple[Member, ...]


class GuestState(BaseModel):
    model_config = ConfigDict(extra="forbid")

    role: Role
    id: Identity | None = None
    boot_id: UUID | None = None
    shape: Shape | None = None
    region: str | None = None
    cleanup: Literal["open", "provider-terminal", "absent"] = "open"


class NetworkState(BaseModel):
    model_config = ConfigDict(extra="forbid")

    id: Identity | None = None
    cleanup: Literal["open", "absent"] = "open"


class RunState(BaseModel):
    model_config = ConfigDict(extra="forbid")

    schema_version: Literal[1] = 1
    sdk_version: Literal["0.5.25"] = SDK_VERSION
    run_id: Key
    image: DigestImage
    approved_usd: Decimal
    service_port: Literal[8443] = SERVICE_PORT
    guests: Annotated[list[GuestState], Field(max_length=MAX_VM_COUNT)] = Field(
        default_factory=list
    )
    network: NetworkState | None = None
    lane_verified: bool = False
    cleanup_verified: bool = False
    driver_exit_code: int | None = None

    @property
    def label(self) -> str:
        return f"continuum-{self.run_id}"

    def guest_name(self, role: Role) -> str:
        return f"{self.label}-{role}"


@contextmanager
def state_lock(path: Path) -> Iterator[None]:
    """Process-owned lock. Crash recovery uses the same manifest and lock file."""
    lock_path = path.with_name(path.name + ".lock")
    path.parent.mkdir(parents=True, exist_ok=True)
    with lock_path.open("a+b") as lock:
        if lock.tell() == 0:
            lock.write(b"\x00")
            lock.flush()
        lock.seek(0)
        if os.name == "nt":
            import msvcrt

            msvcrt.locking(lock.fileno(), msvcrt.LK_NBLCK, 1)

            def release() -> None:
                msvcrt.locking(lock.fileno(), msvcrt.LK_UNLCK, 1)
        else:
            import fcntl

            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)

            def release() -> None:
                fcntl.flock(lock, fcntl.LOCK_UN)

        try:
            yield
        finally:
            release()


def _persist(path: Path, state: RunState) -> None:
    """Replace the recovery manifest after fsyncing an adjacent private file."""
    with NamedTemporaryFile(dir=path.parent, prefix=".prime-state-", delete=False) as out:
        temporary = Path(out.name)
        try:
            out.write((state.model_dump_json(indent=2) + "\n").encode())
            out.flush()
            os.fsync(out.fileno())
        except BaseException:
            out.close()
            temporary.unlink(missing_ok=True)
            raise
    try:
        temporary.replace(path)
    finally:
        temporary.unlink(missing_ok=True)


def _load(path: Path) -> RunState:
    if path.stat().st_size > 64 * 1024:
        raise ProvisionError("run manifest exceeds its size bound")
    state = RunState.model_validate_json(path.read_bytes())
    roles = [guest.role for guest in state.guests]
    if roles != ["coordinator", "worker", "replacement"][: len(roles)]:
        raise ProvisionError("run manifest contains an inconsistent VM sequence")
    identities = [guest.id for guest in state.guests if guest.id is not None]
    if len(identities) != len(set(identities)):
        raise ProvisionError("run manifest contains duplicate sandbox identities")
    _budget(state.approved_usd, price_check=False)
    return state


def _budget(approved: Decimal, price_check: bool = True) -> None:
    if not approved.is_finite() or not VM_WORST_CASE_USD <= approved <= MAX_APPROVAL_USD:
        raise ProvisionError("approved spend must cover the VM bound and be at most $5")
    if price_check and datetime.now(UTC) >= PRICE_CUTOFF:
        raise ProvisionError("published tariff window ended; refresh pricing before a new run")


def _wait[T](fetch: Callable[[], T], accept: Callable[[T], bool], name: str, seconds: int) -> T:
    deadline = monotonic() + seconds
    while True:
        value = fetch()
        if accept(value):
            return value
        if (remaining := deadline - monotonic()) <= 0:
            raise ProvisionError(f"timed out confirming {name}")
        sleep(min(2, remaining))


class PrimeCloud:
    """Adapter using only the optional pinned SDK's public methods."""

    def __init__(self) -> None:
        if metadata.version("prime-sandboxes") != SDK_VERSION:
            raise ProvisionError(
                f"install prime-sandboxes=={SDK_VERSION} in a dedicated environment"
            )
        self.sdk = import_module("prime_sandboxes")
        api = self.sdk.APIClient()
        endpoint = urlsplit(api.base_url)
        if (
            api.config.team_id
            or endpoint.scheme != "https"
            or endpoint.netloc != "api.primeintellect.ai"
        ):
            api.client.close()
            raise ProvisionError("this experiment requires the preflighted personal Prime API")
        self.api = api
        self.client = self.sdk.SandboxClient(api)

    def close(self) -> None:
        self.api.client.close()

    @staticmethod
    def _guest(value, label: str) -> Guest:
        return Guest(
            id=value.id,
            name=value.name,
            docker_image=value.docker_image,
            label=label if label in value.labels else "",
            personal=value.team_id is None,
            status=value.status,
            shape=Shape.model_validate(value, from_attributes=True),
            region=value.region,
            egress_allowlist=tuple(value.network_allowlist or ()),
        )

    @staticmethod
    def _network(value) -> Network:
        return Network(
            id=value.id,
            name=value.name,
            personal=value.team_id is None,
            synced=value.synced,
            rules=tuple((rule.from_, rule.to, tuple(rule.ports or ())) for rule in value.rules),
            members=tuple(
                Member(sandbox_id=m.sandbox_id, tags=tuple(m.tags), synced=m.synced)
                for m in (value.members or ())
            ),
        )

    def _read(self, method: Callable, resource_id: str):
        try:
            return method(resource_id)
        except self.sdk.APIError as error:
            if error.status_code != 404:
                raise
            return None

    def create_guest(self, name: str, label: str, image: str) -> Guest:
        request = self.sdk.CreateSandboxRequest(
            name=name,
            docker_image=image,
            start_command=self.sdk.StartCommand(executable="/bin/sleep", args=["infinity"]),
            cpu_cores=CPU,
            memory_gb=MEMORY_GIB,
            disk_size_gb=DISK_GIB,
            gpu_count=0,
            timeout_minutes=LIFETIME_MINUTES,
            network_allowlist=list(EGRESS_ALLOWLIST),
            labels=[label],
            idempotency_key=name,
        )
        return self._guest(self.client.create(request), label)

    def get_guest(self, resource_id: str, label: str) -> Guest | None:
        value = self._read(self.client.get, resource_id)
        return None if value is None else self._guest(value, label)

    def find_guest(self, name: str, label: str) -> Guest | None:
        page = self.client.list(labels=[label], per_page=MAX_VM_COUNT + 1, exclude_terminated=False)
        if page.has_next or len(page.sandboxes) > MAX_VM_COUNT:
            raise ProvisionError("run label returned more than the experiment VM bound")
        matches = [guest for guest in page.sandboxes if guest.name == name]
        if len(matches) > 1:
            raise ProvisionError("run label and guest name did not uniquely identify a sandbox")
        return self._guest(matches[0], label) if matches else None

    def delete_guest(self, resource_id: str) -> None:
        self._read(self.client.delete, resource_id)

    def boot_id(self, resource_id: str) -> UUID:
        result = self.client.execute_command(
            resource_id, "cat /proc/sys/kernel/random/boot_id", timeout=10
        )
        if result.exit_code != 0 or result.output_truncated:
            raise ProvisionError("guest boot identity command failed")
        return UUID(result.stdout.strip())

    def create_network(self, name: str) -> Network:
        source, destination, ports = LAN_RULE
        rule = self.sdk.LanRule(from_=source, to=destination, ports=list(ports))
        return self._network(self.client.create_lan_network(name, rules=[rule]))

    def get_network(self, resource_id: str) -> Network | None:
        value = self._read(self.client.get_lan_network, resource_id)
        return None if value is None else self._network(value)

    def find_network(self, name: str) -> Network | None:
        matches = [network for network in self.client.list_lan_networks() if network.name == name]
        if len(matches) > 1:
            raise ProvisionError("run name did not uniquely identify a private network")
        return self._network(matches[0]) if matches else None

    def delete_network(self, resource_id: str) -> None:
        self._read(self.client.delete_lan_network, resource_id)

    def add_member(self, network_id: str, guest_id: str, tag: str) -> None:
        self.client.add_lan_member(network_id, guest_id, tags=[tag])


def _own_guest(state: RunState, record: GuestState, guest: Guest) -> None:
    if (
        guest.name != state.guest_name(record.role)
        or guest.label != state.label
        or not guest.personal
        or (record.id is not None and record.id != guest.id)
    ):
        raise ProvisionError("sandbox identity did not match the private run manifest")


def _ready(guest: Guest | None) -> bool:
    if guest is None or guest.status in TERMINAL:
        raise ProvisionError("sandbox exited before completing provisioning")
    return guest.status == "RUNNING"


def _create_guest(cloud: PrimeCloud, path: Path, state: RunState, role: Role) -> GuestState:
    _budget(state.approved_usd)
    if len(state.guests) == MAX_VM_COUNT:
        raise ProvisionError("experiment exhausted its sandbox creation budget")
    record = GuestState(role=role)
    state.guests.append(record)
    _persist(path, state)
    guest = cloud.create_guest(state.guest_name(role), state.label, state.image)
    _own_guest(state, record, guest)
    record.id = guest.id
    _persist(path, state)
    current = _wait(lambda: cloud.get_guest(guest.id, state.label), _ready, "sandbox boot", 300)
    assert current is not None
    _own_guest(state, record, current)
    if (
        current.shape != EXPECTED_SHAPE
        or current.docker_image != state.image
        or sorted(current.egress_allowlist) != sorted(EGRESS_ALLOWLIST)
    ):
        raise ProvisionError("provider did not confirm the requested image, VM shape, and egress")
    record.boot_id = cloud.boot_id(guest.id)
    if any(prior is not record and prior.boot_id == record.boot_id for prior in state.guests):
        raise ProvisionError("two allocated sandboxes returned the same boot identity")
    record.shape = current.shape
    record.region = current.region
    _persist(path, state)
    return record


def _own_network(state: RunState, network: Network) -> None:
    known = {guest.id for guest in state.guests if guest.id is not None}
    if (
        network.name != state.label
        or not network.personal
        or (state.network is not None and state.network.id not in (None, network.id))
        or any(member.sandbox_id not in known for member in network.members)
    ):
        raise ProvisionError("network identity or membership differed from this experiment")


def _sync_network(
    cloud: PrimeCloud, state: RunState, network_id: str, expected: dict[str, str]
) -> None:
    def ready(network: Network | None) -> bool:
        if network is None:
            raise ProvisionError("private network disappeared before use")
        _own_network(state, network)
        if network.rules != (LAN_RULE,):
            raise ProvisionError("provider network policy differs from the approved private rule")
        return (
            network.synced
            and len(network.members) == len(expected)
            and all(
                member.synced and member.tags == (expected.get(member.sandbox_id),)
                for member in network.members
            )
        )

    _wait(lambda: cloud.get_network(network_id), ready, "private network synchronization", 60)


def _delete_guest(cloud: PrimeCloud, path: Path, state: RunState, record: GuestState) -> None:
    if record.id is None:
        discovered = cloud.find_guest(state.guest_name(record.role), state.label)
        if discovered is None:
            raise ProvisionError("unacknowledged sandbox create is not yet confirmable via the API")
        _own_guest(state, record, discovered)
        record.id = discovered.id
        _persist(path, state)
    resource_id = record.id

    def status() -> Guest | None:
        guest = cloud.get_guest(resource_id, state.label)
        if guest is not None:
            _own_guest(state, record, guest)
        return guest

    if (current := status()) is not None and current.status not in TERMINAL:
        cloud.delete_guest(resource_id)
    guest = _wait(
        status, lambda value: value is None or value.status in TERMINAL, "VM teardown", 60
    )
    record.cleanup = "absent" if guest is None else "provider-terminal"
    _persist(path, state)


def _delete_network(cloud: PrimeCloud, path: Path, state: RunState, record: NetworkState) -> None:
    if record.id is None:
        discovered = cloud.find_network(state.label)
        if discovered is None:
            raise ProvisionError("unacknowledged network create is not yet confirmable via the API")
        _own_network(state, discovered)
        record.id = discovered.id
        _persist(path, state)
    resource_id = record.id
    if (current := cloud.get_network(resource_id)) is not None:
        _own_network(state, current)
        cloud.delete_network(resource_id)
    _wait(
        lambda: cloud.get_network(resource_id),
        lambda value: value is None,
        "network teardown",
        60,
    )
    record.cleanup = "absent"
    _persist(path, state)


def cleanup(cloud: PrimeCloud, path: Path) -> None:
    """Reconcile and confirm every recorded cloud resource, even after partial failures."""
    state = _load(path)
    errors: list[str] = []
    for guest in reversed(state.guests):
        try:
            _delete_guest(cloud, path, state, guest)
        except Exception:
            errors.append(guest.role)
    if state.network is not None:
        try:
            _delete_network(cloud, path, state, state.network)
        except Exception:
            errors.append("network")
    state.cleanup_verified = not errors
    _persist(path, state)
    if errors:
        raise ProvisionError(
            f"teardown unverified for {', '.join(errors)}; retain isolated manifest"
        )


def _provision(cloud: PrimeCloud, path: Path, state: RunState) -> None:
    coordinator = _create_guest(cloud, path, state, "coordinator")
    worker = _create_guest(cloud, path, state, "worker")
    state.network = NetworkState()
    _persist(path, state)
    network = cloud.create_network(state.label)
    _own_network(state, network)
    state.network.id = network.id
    _persist(path, state)
    assert coordinator.id is not None and worker.id is not None
    _sync_network(cloud, state, network.id, {})
    cloud.add_member(network.id, coordinator.id, "coordinator")
    _sync_network(cloud, state, network.id, {coordinator.id: "coordinator"})
    cloud.add_member(network.id, worker.id, "worker")
    _sync_network(cloud, state, network.id, {coordinator.id: "coordinator", worker.id: "worker"})
    state.lane_verified = True
    _persist(path, state)


def replace_worker(cloud: PrimeCloud, path: Path) -> None:
    with state_lock(path):
        state = _load(path)
        if state.cleanup_verified or not state.lane_verified or state.network is None:
            raise ProvisionError("worker replacement requires a running experiment")
        if len(state.guests) != 2:
            raise ProvisionError("only one worker replacement is authorized")
        _budget(state.approved_usd)
        coordinator, prior = state.guests
        assert coordinator.id is not None and state.network.id is not None
        _delete_guest(cloud, path, state, prior)
        _sync_network(cloud, state, state.network.id, {coordinator.id: "coordinator"})
        new = _create_guest(cloud, path, state, "replacement")
        assert new.id is not None
        cloud.add_member(state.network.id, new.id, "worker")
        _sync_network(
            cloud, state, state.network.id, {coordinator.id: "coordinator", new.id: "worker"}
        )


def run_experiment(
    cloud: PrimeCloud,
    path: Path,
    image: str,
    amount: Decimal,
    driver: list[str],
    *,
    run: Callable = subprocess.run,
) -> int:
    _budget(amount)
    if not driver:
        raise ProvisionError("an explicit experiment driver argv is required")
    state = RunState(run_id=uuid4().hex, image=image, approved_usd=amount)
    driver_deadline = monotonic() + 60 * (LIFETIME_MINUTES - 10)
    persisted = False
    try:
        with state_lock(path):
            if path.exists():
                raise ProvisionError("run manifest already exists; use a fresh path")
            _persist(path, state)
            persisted = True
            _provision(cloud, path, state)
        remaining = driver_deadline - monotonic()
        if remaining <= 0:
            raise ProvisionError("provisioning exhausted the experiment runtime window")
        result = run(
            driver,
            env={**os.environ, STATE_ENV: str(path.resolve()), RUNTIME_ENV: str(int(remaining))},
            timeout=remaining,
            check=False,
        )
        with state_lock(path):
            state = _load(path)
            state.driver_exit_code = result.returncode
            _persist(path, state)
        return result.returncode
    finally:
        if persisted:
            with state_lock(path):
                cleanup(cloud, path)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    run = commands.add_parser("run")
    run.add_argument("--state", required=True, type=Path)
    run.add_argument("--image", required=True)
    run.add_argument("--approved-usd", required=True, type=Decimal)
    run.add_argument("driver", nargs=argparse.REMAINDER)
    for command in ("teardown", "replace-worker"):
        commands.add_parser(command).add_argument("--state", required=True, type=Path)
    arguments = parser.parse_args()
    path = arguments.state.expanduser().absolute()
    try:
        if arguments.command == "run":
            _budget(arguments.approved_usd)
            driver = arguments.driver
            if driver and driver[0] == "--":
                driver = driver[1:]
            if not driver or Path(driver[0]).suffix.casefold() in (".cmd", ".bat"):
                raise ProvisionError("use an explicit executable and argument list")
        cloud = PrimeCloud()
        try:
            if arguments.command == "run":
                return run_experiment(cloud, path, arguments.image, arguments.approved_usd, driver)
            if arguments.command == "teardown":
                with state_lock(path):
                    cleanup(cloud, path)
            else:
                replace_worker(cloud, path)
        finally:
            cloud.close()
    except (ProvisionError, metadata.PackageNotFoundError) as error:
        print(f"Prime experiment: {error}", file=sys.stderr)
        return 1
    except KeyboardInterrupt as error:
        print(
            f"Prime experiment: {type(error).__name__}; check the private run manifest",
            file=sys.stderr,
        )
        return 1
    except Exception as error:
        # Never echo provider responses, credentials or connection details.
        print(
            f"Prime experiment: {type(error).__name__}; check the private run manifest",
            file=sys.stderr,
        )
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
