"""Run and audit the offline M13 full-VM snapshot fidelity pilot."""

import argparse
import platform
from pathlib import Path
from tempfile import TemporaryDirectory
from time import perf_counter_ns
from typing import Annotated, Literal, Self

from pydantic import Field, model_validator

from .artifacts import ArtifactRef, ArtifactStore, digest_leaf, staged_output
from .backends.vm import (
    COLD,
    GUEST_DIGEST,
    MACHINE,
    QEMU_PACKAGE,
    READY,
    REPLACED,
    WORKED,
    VmState,
    VmToolchain,
    build_guest,
    checked_image,
    open_vm,
    snapshot_state_bytes,
)
from .cas import BlobRef
from .core.canonical import decode, digest, encode
from .core.errors import ArtifactIntegrityError, ContinuumError, RestoreMismatchError
from .core.models import Digest, Positive, Record, VersionedRecord

MAX_TRIALS = 50


class VmCut(VersionedRecord):
    kind: Literal["continuum.qemu-fixture-cut"] = "continuum.qemu-fixture-cut"
    format: Literal["single-disk-internal-vmstate-v1"] = "single-disk-internal-vmstate-v1"
    consistency: Literal["serial-reply-then-vcpu-pause-v1"] = "serial-reply-then-vcpu-pause-v1"
    qemu: Literal["8.2.2"] = "8.2.2"
    qemu_package: str = QEMU_PACKAGE
    machine: str = MACHINE
    cpu: Literal["qemu64"] = "qemu64"
    memory_mib: Literal[32] = 32
    guest: Digest = GUEST_DIGEST
    base: BlobRef
    snapshot: BlobRef
    vm_state_bytes: Positive
    initial: VmState

    @model_validator(mode="after")
    def registered_state(self) -> Self:
        if (
            self.qemu_package != QEMU_PACKAGE
            or self.machine != MACHINE
            or self.guest != GUEST_DIGEST
            or self.initial != READY
            or self.base == self.snapshot
            or self.vm_state_bytes > self.snapshot.size
        ):
            raise ValueError("snapshot metadata or workload state is incompatible with the fixture")
        return self


class VmTrial(Record):
    index: Positive
    cut: ArtifactRef
    warm_initial: VmState
    cold_initial: VmState
    cold_next: VmState
    validation_next: VmState
    unchanged_after_probe: VmState
    original_next: VmState
    sibling_after_original: VmState
    alternative_next: VmState
    original_after_alternative: VmState
    first_cold_divergence: Literal["initial_serial_state"] = "initial_serial_state"
    pause_ns: Positive
    capture_ns: Positive
    restore_ns: Positive
    cold_attach_ns: Positive
    probe_ns: Positive
    idle_rss_bytes: Positive
    file_bytes: Positive
    changed_file_bytes: Positive

    @model_validator(mode="after")
    def control_results(self) -> Self:
        if (
            self.warm_initial != READY
            or self.cold_initial != COLD
            or self.cold_next != COLD
            or self.validation_next != WORKED
            or self.unchanged_after_probe != READY
            or self.original_next != WORKED
            or self.sibling_after_original != READY
            or self.alternative_next != REPLACED
            or self.original_after_alternative != WORKED
            or self.pause_ns > self.capture_ns
            or self.changed_file_bytes >= self.file_bytes
        ):
            raise ValueError("native VM fidelity, divergence, or sibling control failed")
        return self


class VmReport(VersionedRecord):
    kind: Literal["continuum.r2-qemu-vm"] = "continuum.r2-qemu-vm"
    probe: Literal["inventory-serial-transition-v1"] = "inventory-serial-transition-v1"
    platform: str
    os_release: str
    python: str
    trials: Annotated[tuple[VmTrial, ...], Field(min_length=1, max_length=MAX_TRIALS)]
    artifact_bytes: Positive


def _put_raw(store: ArtifactStore, value: bytes) -> BlobRef:
    ref = BlobRef(digest=digest(value), size=len(value))
    store.write_named("vm-images", digest_leaf(ref.digest), data=value)
    return ref


def _read_raw(store: ArtifactStore, ref: BlobRef, *, captured: bool) -> bytes:
    raw = store.read_named("vm-images", digest_leaf(ref.digest), limit=ref.size)
    if len(raw) != ref.size or digest(raw) != ref.digest:
        raise ArtifactIntegrityError("VM image digest or size mismatch")
    checked_image(raw, captured=captured)
    return raw


def _need(actual: VmState, expected: VmState, checkpoint: str) -> None:
    if actual != expected:
        raise RestoreMismatchError(f"VM state diverged at {checkpoint}: {actual}")


def _measure_trial(
    index: int,
    toolchain: VmToolchain,
    scratch: Path,
    guest: Path,
    blank: bytes,
    base: BlobRef,
    store: ArtifactStore,
) -> VmTrial:
    with open_vm(toolchain, guest, blank, captured=False) as source:
        _need(source.act("state"), COLD, "source boot")
        initial = source.act("prepare")
        _need(initial, READY, "source capture")
        start = perf_counter_ns()
        image, pause_ns = source.capture()
    vm_bytes = toolchain.measure_snapshot(scratch, image)
    ref = _put_raw(store, image)
    cut = store.put(VmCut(base=base, snapshot=ref, vm_state_bytes=vm_bytes, initial=initial))
    capture_ns = perf_counter_ns() - start

    start = perf_counter_ns()
    snapshot = _read_raw(store, ref, captured=True)
    with open_vm(toolchain, guest, snapshot, captured=True) as original:
        warm = original.act("state")
        restore_ns = perf_counter_ns() - start
        _need(warm, READY, "native restore")
        rss_bytes = original.idle_rss()
        start = perf_counter_ns()
        with open_vm(toolchain, guest, snapshot, captured=True) as validation:
            _need(validation.act("state"), READY, "validation restore")
            validation_next = validation.act("work")
        unchanged_after_probe = original.act("state")
        probe_ns = perf_counter_ns() - start
        with open_vm(toolchain, guest, snapshot, captured=True) as sibling:
            _need(sibling.act("state"), READY, "sibling restore")
            original_next = original.act("work")
            sibling_after_original = sibling.act("state")
            alternative_next = sibling.act("replace")
            original_after_alternative = original.act("state")
    start = perf_counter_ns()
    disk_only = _read_raw(store, base, captured=False)
    with open_vm(toolchain, guest, disk_only, captured=False) as cold:
        cold_initial = cold.act("state")
        cold_attach_ns = perf_counter_ns() - start
        cold_next = cold.act("work")
    return VmTrial(
        index=index,
        cut=cut,
        warm_initial=warm,
        cold_initial=cold_initial,
        cold_next=cold_next,
        validation_next=validation_next,
        unchanged_after_probe=unchanged_after_probe,
        original_next=original_next,
        sibling_after_original=sibling_after_original,
        alternative_next=alternative_next,
        original_after_alternative=original_after_alternative,
        pause_ns=pause_ns,
        capture_ns=capture_ns,
        restore_ns=restore_ns,
        cold_attach_ns=cold_attach_ns,
        probe_ns=probe_ns,
        idle_rss_bytes=rss_bytes,
        file_bytes=ref.size,
        changed_file_bytes=ref.size - base.size,
    )


def audit(output: Path) -> VmReport:
    """Read and verify the artifact and result graph without opening a native VM."""
    store = ArtifactStore(output)
    report = decode(VmReport, store.read_named("report.json"))
    unique_sizes: dict[str, int] = {}
    base: BlobRef | None = None
    for index, trial in enumerate(report.trials, 1):
        cut = store.get(VmCut, trial.cut)
        if base is None:
            base = cut.base
            _read_raw(store, base, captured=False)
        if (
            index != trial.index
            or cut.base != base
            or cut.snapshot.size != trial.file_bytes
            or cut.snapshot.size - base.size != trial.changed_file_bytes
            or cut.initial != trial.warm_initial
        ):
            raise ArtifactIntegrityError("VM trial does not match its published cut")
        image = _read_raw(store, cut.snapshot, captured=True)
        if snapshot_state_bytes(image) != cut.vm_state_bytes:
            raise ArtifactIntegrityError("VM state size differs from the retained snapshot table")
        unique_sizes[cut.snapshot.digest] = cut.snapshot.size
        unique_sizes[trial.cut.digest] = trial.cut.size
    if base is None or report.artifact_bytes != sum(unique_sizes.values()) + base.size:
        raise ArtifactIntegrityError(
            "VM pilot artifact total does not match its retained references"
        )
    return report


def run(output: Path, qemu_root: Path, *, trial_count: int = 30) -> VmReport:
    if not 1 <= trial_count <= MAX_TRIALS:
        raise ValueError(f"trial count must be in 1..{MAX_TRIALS}")
    with staged_output(output) as stage, TemporaryDirectory(prefix="continuum-vm-setup-") as tmp:
        scratch = Path(tmp)
        toolchain = VmToolchain.check(qemu_root, scratch)
        guest = build_guest(scratch)
        store = ArtifactStore(stage)
        blank = toolchain.blank_image(scratch)
        base = _put_raw(store, blank)
        trials = tuple(
            _measure_trial(index, toolchain, scratch, guest, blank, base, store)
            for index in range(1, trial_count + 1)
        )
        unique = {
            ref.digest: ref.size
            for trial in trials
            for ref in (trial.cut, store.get(VmCut, trial.cut).snapshot)
        }
        report = VmReport(
            platform=platform.platform(),
            os_release=platform.freedesktop_os_release()["PRETTY_NAME"],
            python=platform.python_version(),
            trials=trials,
            artifact_bytes=sum(unique.values()) + base.size,
        )
        store.write_named("report.json", data=encode(report))
        audit(stage)
    return report


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    pilot = commands.add_parser("run", help="execute and publish the local offline pilot")
    pilot.add_argument(
        "--qemu-root", type=Path, required=True, help="pinned extracted usr directory"
    )
    pilot.add_argument("--output", type=Path, required=True)
    pilot.add_argument("--trials", type=int, default=30)
    doctor = commands.add_parser("doctor", help="execute one disposable native conformance trial")
    doctor.add_argument("--qemu-root", type=Path, required=True)
    verifier = commands.add_parser("audit", help="read and verify a retained pilot directory")
    verifier.add_argument("--run", type=Path, required=True)
    args = parser.parse_args()
    try:
        if args.command == "doctor":
            with TemporaryDirectory(prefix="continuum-vm-doctor-") as temporary:
                result = run(Path(temporary) / "pilot", args.qemu_root, trial_count=1)
        elif args.command == "audit":
            result = audit(args.run)
        else:
            result = run(args.output, args.qemu_root, trial_count=args.trials)
    except (ContinuumError, OSError, ValueError) as error:
        parser.exit(2, f"{type(error).__name__}: {error}\n")
    if args.command == "audit":
        print(encode(result).decode("utf-8"))
    else:
        count = len(result.trials)
        print(
            f"{count}/{count} native restores, disk-only divergences, and sibling controls passed."
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
