"""Independent archive checks for cross-host wheel creator normalization."""

import stat
from io import BytesIO
from pathlib import Path
from runpy import run_path
from zipfile import ZIP_DEFLATED, ZipFile, ZipInfo

import pytest

_HOOK = run_path(str(Path(__file__).resolve().parents[1] / "scripts/normalize_wheel.py"))
_RECORD_MEMBER = "continuum_counterfactual-0.1.0.dev0.dist-info/RECORD"


def _wheel(creator: int) -> bytes:
    payload = BytesIO()
    with ZipFile(payload, "w", compression=ZIP_DEFLATED) as archive:
        for name, data, mode in (
            ("continuum/example.py", b"value = 42\n", 0o644),
            ("continuum/launch.py", b"#!/usr/bin/env python\n", 0o755),
            (_RECORD_MEMBER, b"preserved wheel RECORD\r\n", 0o644),
        ):
            entry = ZipInfo(name, (2020, 1, 1, 0, 0, 0))
            entry.create_system = creator
            entry.external_attr = (stat.S_IFREG | mode) << 16
            archive.writestr(entry, data, compress_type=ZIP_DEFLATED)
    return payload.getvalue()


def test_creator_normalization_preserves_exact_member_streams_and_attributes() -> None:
    windows = _wheel(0)
    unix = _wheel(3)
    normalize = _HOOK["normalize_wheel"]
    normalized = normalize(windows)
    assert windows != unix == normalized
    assert normalize(normalized) == normalized
    offsets = [
        index for index, (a, b) in enumerate(zip(windows, normalized, strict=True)) if a != b
    ]
    assert len(offsets) == 3
    assert all(windows[index - 5 : index - 1] == b"PK\x01\x02" for index in offsets)
    with ZipFile(BytesIO(windows)) as original, ZipFile(BytesIO(normalized)) as canonical:
        assert canonical.testzip() is None
        assert canonical.read(_RECORD_MEMBER) == original.read(_RECORD_MEMBER)
        for before, after in zip(original.infolist(), canonical.infolist(), strict=True):
            assert after.create_system == 3
            assert after.external_attr == before.external_attr
            assert after.CRC == before.CRC
            assert after.compress_size == before.compress_size
            assert canonical.read(after) == original.read(before)


def test_rejects_unsupported_creator_and_trailing_layout() -> None:
    normalize = _HOOK["normalize_wheel"]
    with pytest.raises(ValueError, match="central-directory member"):
        normalize(_wheel(19))
    with pytest.raises(ValueError, match="end-of-directory"):
        normalize(_wheel(0) + b"trailing")


def test_rejects_inconsistent_central_count_and_local_header() -> None:
    normalize = _HOOK["normalize_wheel"]
    bad_count = bytearray(_wheel(0))
    # Understate the count while leaving all directory bytes present.
    bad_count[-14:-10] = b"\x02\x00\x02\x00"
    with pytest.raises(ValueError, match="count or size"):
        normalize(bytes(bad_count))

    wrong_name = bytearray(_wheel(0))
    # The first local header occupies 30 bytes before the member name.
    wrong_name[30] = ord("x")
    with pytest.raises(ValueError, match="local header"):
        normalize(bytes(wrong_name))


def test_atomic_replacement_keeps_original_if_publication_fails(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    target = tmp_path / "sample.whl"
    original = _wheel(0)
    target.write_bytes(original)

    def fail_replace(self: Path, destination: Path) -> Path:
        assert self.parent == destination.parent == tmp_path
        assert self.read_bytes() == _wheel(3)
        raise OSError("injected publish failure")

    with monkeypatch.context() as context:
        context.setattr(Path, "replace", fail_replace)
        with pytest.raises(OSError, match="injected publish failure"):
            _HOOK["normalize_build"](target)
    assert target.read_bytes() == original
    assert list(tmp_path.iterdir()) == [target]
    _HOOK["normalize_build"](target)
    assert target.read_bytes() == _wheel(3)
