"""Prime infrastructure tests use synthetic provider responses and no cloud resources."""

import importlib.util
import subprocess
import sys
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path
from uuid import UUID

import pytest

SCRIPT = Path(__file__).parents[1] / "scripts" / "run_prime_sandboxes.py"
SPEC = importlib.util.spec_from_file_location("continuum_prime_experiment", SCRIPT)
assert SPEC is not None and SPEC.loader is not None
prime = importlib.util.module_from_spec(SPEC)
sys.modules[SPEC.name] = prime
SPEC.loader.exec_module(prime)

IMAGE = f"python:3.12.11-slim@sha256:{'a' * 64}"


@pytest.fixture(autouse=True)
def approved_rate_window(monkeypatch):
    monkeypatch.setattr(prime, "PRICE_CUTOFF", datetime(2100, 1, 1, tzinfo=UTC))


class Cloud:
    def __init__(self):
        self.guests = {}
        self.network = None
        self.operations = []
        self.fail_guest_ack = False
        self.fail_network_ack = False
        self.wide_rule = False
        self.same_boot = False
        self.foreign_guest = None
        self.hide_guest = False
        self.unverified_erasure = False

    def create_guest(self, name, label, image):
        guest = prime.Guest(
            id=f"sbx_{len(self.guests) + 1}",
            name=name,
            label=label,
            docker_image=image,
            personal=True,
            status="RUNNING",
            shape=prime.EXPECTED_SHAPE,
            region="test-region",
            egress_allowlist=prime.EGRESS_ALLOWLIST,
        )
        self.operations.append(("create-guest", guest.id))
        self.guests[guest.id] = guest
        if self.fail_guest_ack:
            raise RuntimeError("sandbox response lost")
        return guest

    def get_guest(self, sandbox_id, label):
        guest = self.guests.get(sandbox_id)
        if sandbox_id == self.foreign_guest and guest is not None:
            return guest.model_copy(update={"label": "unrelated"})
        return guest

    def find_guest(self, name, label):
        if self.hide_guest:
            return None
        return next(
            (
                guest
                for guest in self.guests.values()
                if guest.name == name and guest.label == label
            ),
            None,
        )

    def delete_guest(self, sandbox_id):
        self.operations.append(("delete-guest", sandbox_id))
        if self.unverified_erasure:
            raise RuntimeError("provider refused sandbox deletion")
        self.guests[sandbox_id].status = "TERMINATED"
        if self.network is not None:
            self.network.members = tuple(
                member for member in self.network.members if member.sandbox_id != sandbox_id
            )

    def boot_id(self, sandbox_id):
        return UUID(int=1 if self.same_boot else int(sandbox_id.rpartition("_")[-1]))

    def create_network(self, name):
        rule = ("*", "*", ()) if self.wide_rule else prime.LAN_RULE
        self.network = prime.Network(
            id="net_experiment",
            name=name,
            personal=True,
            synced=True,
            rules=(rule,),
            members=(),
        )
        self.operations.append(("create-network", name))
        if self.fail_network_ack:
            raise RuntimeError("LAN response lost")
        return self.network

    def get_network(self, network_id):
        return self.network

    def find_network(self, name):
        return self.network if self.network is not None and self.network.name == name else None

    def delete_network(self, network_id):
        self.operations.append(("delete-network", network_id))
        self.network = None

    def add_member(self, network_id, sandbox_id, tag):
        assert self.network is not None and self.network.rules == (prime.LAN_RULE,)
        member = prime.Member(sandbox_id=sandbox_id, tags=(tag,), synced=True)
        self.network.members = (*self.network.members, member)
        self.operations.append(("add-member", tag))


def test_run_replaces_worker_once_and_confirms_teardown(tmp_path):
    cloud = Cloud()
    manifest = tmp_path / "private" / "prime.json"

    def driver(command, *, env, timeout, check):
        assert command == ["python", "driver.py"]
        assert env[prime.STATE_ENV] == str(manifest.resolve())
        assert int(env[prime.RUNTIME_ENV]) == int(timeout)
        assert check is False and timeout > 0
        state = prime._load(manifest)
        assert state.lane_verified
        assert len({item.boot_id for item in state.guests}) == 2
        assert all(item.shape == prime.EXPECTED_SHAPE for item in state.guests)
        assert cloud.network.rules == (("tag:worker", "tag:coordinator", (8443,)),)

        prime.replace_worker(cloud, manifest)
        replacement = prime._load(manifest).guests[-1]
        assert replacement.role == "replacement"
        assert replacement.id == "sbx_3"
        with pytest.raises(prime.ProvisionError, match="only one"):
            prime.replace_worker(cloud, manifest)
        return subprocess.CompletedProcess(command, 17)

    assert (
        prime.run_experiment(
            cloud, manifest, IMAGE, Decimal("5"), ["python", "driver.py"], run=driver
        )
        == 17
    )
    state = prime._load(manifest)
    assert state.driver_exit_code == 17
    assert state.cleanup_verified and state.network.cleanup == "absent"
    assert len({item.boot_id for item in state.guests}) == 3
    assert all(item.cleanup == "provider-terminal" for item in state.guests)
    assert sum(guest.status == "RUNNING" for guest in cloud.guests.values()) == 0
    assert cloud.network is None


@pytest.mark.parametrize("failure", ["fail_guest_ack", "fail_network_ack"])
def test_lost_provisioning_response_uses_manifest_discovery_and_confirms_teardown(
    tmp_path, failure
):
    cloud = Cloud()
    setattr(cloud, failure, True)
    manifest = tmp_path / "prime.json"

    def no_driver(*args, **kwargs):
        pytest.fail("driver ran before provider acknowledgement")

    with pytest.raises(RuntimeError, match="response lost"):
        prime.run_experiment(cloud, manifest, IMAGE, Decimal("5"), ["unused"], run=no_driver)

    assert prime._load(manifest).cleanup_verified
    assert cloud.network is None
    assert all(guest.status == "TERMINATED" for guest in cloud.guests.values())


def test_ambiguous_unlisted_resource_leaves_cleanup_pending_and_retries(tmp_path):
    cloud = Cloud()
    cloud.fail_guest_ack = cloud.hide_guest = True
    manifest = tmp_path / "prime.json"
    with pytest.raises(prime.ProvisionError, match="teardown unverified"):
        prime.run_experiment(cloud, manifest, IMAGE, Decimal("5"), ["unused"])
    assert not prime._load(manifest).cleanup_verified
    assert [item for item in cloud.operations if item[0].startswith("delete")] == []

    cloud.hide_guest = False
    prime.cleanup(cloud, manifest)
    assert prime._load(manifest).cleanup_verified


@pytest.mark.parametrize("bad_outcome", ["wide_rule", "same_boot"])
def test_network_and_boot_refuse_unverified_environment_before_driver(tmp_path, bad_outcome):
    cloud = Cloud()
    setattr(cloud, bad_outcome, True)
    manifest = tmp_path / "prime.json"

    def no_driver(*args, **kwargs):
        pytest.fail("driver ran on an unverified setup")

    with pytest.raises(prime.ProvisionError):
        prime.run_experiment(cloud, manifest, IMAGE, Decimal("5"), ["unused"], run=no_driver)
    assert prime._load(manifest).cleanup_verified
    assert not any(operation == "add-member" for operation, _ in cloud.operations)


@pytest.mark.parametrize("amount", ["0", "2.23", "5.01", "NaN"])
def test_budget_refusal_precedes_all_provider_actions(tmp_path, amount):
    cloud = Cloud()
    manifest = tmp_path / "prime.json"
    with pytest.raises(prime.ProvisionError, match="approved spend"):
        prime.run_experiment(cloud, manifest, IMAGE, Decimal(amount), ["unused"])
    assert not cloud.operations
    assert not manifest.exists()


def test_foreign_id_never_deleted_and_other_resources_are_still_cleaned_up(tmp_path):
    cloud = Cloud()
    manifest = tmp_path / "prime.json"

    def switch_identity(command, **kwargs):
        cloud.foreign_guest = "sbx_2"
        return subprocess.CompletedProcess(command, 0)

    with pytest.raises(prime.ProvisionError, match="teardown unverified for worker"):
        prime.run_experiment(cloud, manifest, IMAGE, Decimal("5"), ["unused"], run=switch_identity)

    assert ("delete-guest", "sbx_2") not in cloud.operations
    assert ("delete-guest", "sbx_1") in cloud.operations
    assert not prime._load(manifest).cleanup_verified
    assert cloud.network is None
    cloud.foreign_guest = None
    prime.cleanup(cloud, manifest)
    assert prime._load(manifest).cleanup_verified


def test_teardown_retains_failed_guest_and_finishes_independent_cleanup(tmp_path):
    cloud = Cloud()
    manifest = tmp_path / "prime.json"

    def fail_deletion(command, **kwargs):
        cloud.unverified_erasure = True
        return subprocess.CompletedProcess(command, 0)

    with pytest.raises(prime.ProvisionError, match="teardown unverified for worker, coordinator"):
        prime.run_experiment(cloud, manifest, IMAGE, Decimal("5"), ["unused"], run=fail_deletion)

    state = prime._load(manifest)
    assert not state.cleanup_verified
    assert state.network.cleanup == "absent"
    assert all(guest.cleanup == "open" for guest in state.guests)

    cloud.unverified_erasure = False
    prime.cleanup(cloud, manifest)
    assert prime._load(manifest).cleanup_verified


def test_driver_timeout_deducts_provisioning_time(tmp_path, monkeypatch):
    class SlowBoot(Cloud):
        def create_guest(self, name, label, image):
            current[0] += 90
            return super().create_guest(name, label, image)

    current = [10.0]
    monkeypatch.setattr(prime, "monotonic", lambda: current[0])

    def driver(command, *, timeout, **kwargs):
        assert timeout == 60 * (prime.LIFETIME_MINUTES - 10) - 180
        assert int(kwargs["env"][prime.RUNTIME_ENV]) == int(timeout)
        return subprocess.CompletedProcess(command, 0)

    result = prime.run_experiment(
        SlowBoot(), tmp_path / "prime.json", IMAGE, Decimal("5"), ["python"], run=driver
    )
    assert result == 0
