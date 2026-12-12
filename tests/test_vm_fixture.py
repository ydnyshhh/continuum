"""Portable integrity checks and opt-in QEMU process conformance."""

import os
import sys
from pathlib import Path

import pytest
from pydantic import ValidationError

from continuum.artifacts import ArtifactStore, digest_leaf
from continuum.backends.vm import (
    COLD,
    IMAGE_BYTES,
    READY,
    REPLACED,
    WORKED,
    VmToolchain,
    build_guest,
    checked_image,
    open_vm,
)
from continuum.cas import BlobRef
from continuum.core.errors import ArtifactIntegrityError, CapabilityError
from continuum.vm_fixture import VmCut, audit, run

requires_native = pytest.mark.skipif(
    "CONTINUUM_QEMU_ROOT" not in os.environ,
    reason="set CONTINUUM_QEMU_ROOT to the verified Ubuntu extraction usr directory",
)


def _header(*, captured: bool) -> bytes:
    header = bytearray(112)
    header[:4] = b"QFI\xfb"
    for start, end, value in (
        (4, 8, 3),
        (20, 24, 16),
        (24, 32, IMAGE_BYTES),
        (60, 64, int(captured)),
    ):
        header[start:end] = value.to_bytes(end - start, "big")
    return bytes(header)


def test_image_header_requires_exact_snapshot_count() -> None:
    checked_image(_header(captured=True), captured=True)
    checked_image(_header(captured=False), captured=False)
    with pytest.raises(ArtifactIntegrityError, match="snapshot count"):
        checked_image(_header(captured=False), captured=True)
    with pytest.raises(ArtifactIntegrityError, match="oversized"):
        checked_image(b"QFI\xfb", captured=False)


@pytest.mark.parametrize("corrupted", [7, 15, 19, 23, 31, 35, 79, 87, 95])
def test_header_refuses_backing_file_features_and_other_profiles(corrupted: int) -> None:
    payload = bytearray(_header(captured=True))
    payload[corrupted] ^= 1
    with pytest.raises(ArtifactIntegrityError, match="unsupported qcow2"):
        checked_image(bytes(payload), captured=True)


def test_cut_requires_registered_guest_and_machine() -> None:
    base = BlobRef(digest="sha256:" + "1" * 64, size=112)
    snapshot = BlobRef(digest="sha256:" + "2" * 64, size=4096)
    valid = VmCut(base=base, snapshot=snapshot, vm_state_bytes=512, initial=READY)
    with pytest.raises(ValidationError, match="incompatible"):
        VmCut.model_validate({**valid.model_dump(), "machine": "unknown"})
    with pytest.raises(ValidationError, match="incompatible"):
        VmCut.model_validate({**valid.model_dump(), "guest": base.digest})


def test_unsupported_platform_leaves_no_result(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    output = tmp_path / "not-published"
    monkeypatch.setattr(sys, "platform", "win32")
    with pytest.raises(CapabilityError, match="Linux x86_64"):
        run(output, tmp_path / "unavailable", trial_count=1)
    assert not output.exists()


@requires_native
def test_native_snapshot_isolated_probes_and_read_only_audit(tmp_path: Path) -> None:
    output = tmp_path / "pilot"
    qemu = Path(os.environ["CONTINUUM_QEMU_ROOT"])
    result = run(output, qemu, trial_count=2)
    assert audit(output) == result
    assert len(result.trials) == 2
    assert {trial.warm_initial for trial in result.trials} == {READY}
    assert {trial.cold_initial for trial in result.trials} == {COLD}
    assert {trial.validation_next for trial in result.trials} == {WORKED}
    assert {trial.alternative_next for trial in result.trials} == {REPLACED}
    assert {trial.unchanged_after_probe for trial in result.trials} == {READY}
    store = ArtifactStore(output)
    cut = store.get(VmCut, result.trials[0].cut)
    image = output / "vm-images" / digest_leaf(cut.snapshot.digest)
    raw = image.read_bytes()
    image.write_bytes(raw[:-1] + bytes([raw[-1] ^ 1]))
    with pytest.raises(ArtifactIntegrityError, match="digest or size"):
        audit(output)
    image.unlink()
    with pytest.raises(ArtifactIntegrityError, match="could not read"):
        audit(output)


@requires_native
def test_native_setup_and_scope_refusal(tmp_path: Path) -> None:
    output = tmp_path / "bad-pin"
    with pytest.raises(CapabilityError, match="extraction is unavailable"):
        run(output, tmp_path / "absent-toolchain", trial_count=1)
    assert not output.exists()
    actual = VmToolchain.check(Path(os.environ["CONTINUUM_QEMU_ROOT"]), tmp_path)
    guest = build_guest(tmp_path)
    blank = actual.blank_image(tmp_path)
    with pytest.raises(ArtifactIntegrityError, match="snapshot count"):
        with open_vm(actual, guest, blank, captured=True):
            pytest.fail("a cold image cannot reach the native restore path")
    guest.write_bytes(b"not the registered guest")
    with pytest.raises(CapabilityError, match="guest changed"):
        with open_vm(actual, guest, blank, captured=False):
            pytest.fail("unknown guest cannot reach launch")
