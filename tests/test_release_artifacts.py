"""Conformance for the local source and wheel archive checks."""

import csv
import gzip
import hashlib
import io
import runpy
import tarfile
from base64 import urlsafe_b64encode
from pathlib import Path
from zipfile import ZipFile

import pytest

ROOT = Path(__file__).resolve().parents[1]
VERIFIER = runpy.run_path(str(ROOT / "scripts/verify_install.py"))


def test_wheel_matches_source_record_and_exact_inventory(tmp_path: Path) -> None:
    project = tmp_path / "pyproject.toml"
    project.write_text(
        '[project]\nname = "continuum-counterfactual"\nversion = "0.1.0.dev0"\n'
        'requires-python = ">=3.12,<3.13"\ndependencies = ["pydantic==2.11.7"]\n'
        '[project.optional-dependencies]\nbrowser = ["playwright==1.56.0"]\n'
        '[project.scripts]\ncontinuum = "continuum.cli:main"\n',
        encoding="utf-8",
    )
    lock = tmp_path / "uv.lock"
    lock.write_bytes(b"locked")
    sources = {
        "continuum/__init__.py": b"\n",
        "continuum/backends/_vm_guest.S": b"# Repository-owned guest source\n",
        "continuum/campaign/py.typed": b"\n",
        "continuum/execution/py.typed": b"\n",
        "continuum/remote_campaign/py.typed": b"\n",
        "continuum/v2/py.typed": b"\n",
    }
    for name, data in sources.items():
        path = tmp_path / "src" / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(data)
    metadata = "continuum_counterfactual-0.1.0.dev0.dist-info"
    stem = metadata.removesuffix(".dist-info")
    payload = {
        **sources,
        "continuum/_uv.lock": lock.read_bytes(),
        f"{metadata}/METADATA": (
            b"Name: continuum-counterfactual\nVersion: 0.1.0.dev0\nRequires-Python: <3.13,>=3.12\n"
            b"Requires-Dist: pydantic==2.11.7\nProvides-Extra: browser\n"
            b"Requires-Dist: playwright==1.56.0; extra == 'browser'\n"
        ),
        f"{metadata}/WHEEL": b"Wheel-Version: 1.0\nTag: py3-none-any\n",
        f"{metadata}/entry_points.txt": b"[console_scripts]\ncontinuum = continuum.cli:main\n",
    }
    wheel = tmp_path / f"{stem}-py3-none-any.whl"
    record = f"{metadata}/RECORD"

    def build(entries: dict[str, bytes], *, corrupted_record: bool = False) -> None:
        rows = io.StringIO(newline="")
        writer = csv.writer(rows)
        for name, data in entries.items():
            digest = urlsafe_b64encode(hashlib.sha256(data).digest()).decode("ascii").rstrip("=")
            writer.writerow((name, f"sha256={digest}", len(data)))
        writer.writerow((record, "", ""))
        with ZipFile(wheel, "w") as output:
            for name, data in entries.items():
                output.writestr(
                    name,
                    b"different" if corrupted_record and name == "continuum/_uv.lock" else data,
                )
            output.writestr(record, rows.getvalue())

    verify = VERIFIER["verify_wheel_payload"]
    build(payload)
    verify(wheel, tmp_path)
    for marker in (
        "continuum/campaign/py.typed",
        "continuum/execution/py.typed",
        "continuum/remote_campaign/py.typed",
        "continuum/v2/py.typed",
    ):
        build({name: data for name, data in payload.items() if name != marker})
        with pytest.raises(RuntimeError, match="wheel payload differs"):
            verify(wheel, tmp_path)
    build(payload, corrupted_record=True)
    with pytest.raises(RuntimeError, match="wheel RECORD mismatch"):
        verify(wheel, tmp_path)
    build({**payload, "continuum/_uv.lock": b"self-consistent but not the locked source"})
    with pytest.raises(RuntimeError, match="wheel content differs from source"):
        verify(wheel, tmp_path)
    build({**payload, "continuum/evidence/native-sample.tar.gz": b"unexpected sample"})
    with pytest.raises(RuntimeError, match="wheel payload differs"):
        verify(wheel, tmp_path)
    declared_metadata = payload[f"{metadata}/METADATA"]
    build({**payload, f"{metadata}/METADATA": declared_metadata.split(b"Requires-Dist:", 1)[0]})
    with pytest.raises(RuntimeError, match="wheel dependency metadata differs"):
        verify(wheel, tmp_path)
    build(
        {**payload, f"{metadata}/entry_points.txt": b"[console_scripts]\ncontinuum = wrong:main\n"}
    )
    with pytest.raises(RuntimeError, match="wheel entry points differ"):
        verify(wheel, tmp_path)


@pytest.mark.parametrize("change", ["missing", "altered", "duplicate"])
def test_sdist_rejects_changed_protected_evidence(tmp_path: Path, change: str) -> None:
    archive = tmp_path / "sample.tar.gz"
    files = list(VERIFIER["REQUIRED_SOURCE_EVIDENCE"])
    for path in files:
        source = tmp_path / path
        source.parent.mkdir(parents=True, exist_ok=True)
        source.write_bytes(b"evidence")
    with tarfile.open(archive, "w:gz") as output:
        rows = files[1:] if change == "missing" else files
        if change == "duplicate":
            rows = [*rows, files[0]]
        for path in rows:
            data = b"different" if change == "altered" and path == files[0] else b"evidence"
            member = tarfile.TarInfo(f"sample/{path.as_posix()}")
            member.size = len(data)
            output.addfile(member, io.BytesIO(data))
    error = (
        "sdist changed verification evidence"
        if change == "altered"
        else "sdist evidence membership"
    )
    with pytest.raises(RuntimeError, match=error):
        VERIFIER["verify_source_evidence"](archive, tmp_path)


def test_sdist_keeps_local_native_sample_outside_protected_inventory(tmp_path: Path) -> None:
    archive = tmp_path / "sample.tar.gz"
    local_sample = VERIFIER["LOCAL_VM_EVIDENCE"]
    files = (*VERIFIER["REQUIRED_SOURCE_EVIDENCE"], local_sample)
    for path in files:
        source = tmp_path / path
        source.parent.mkdir(parents=True, exist_ok=True)
        source.write_bytes(b"evidence")

    def build(paths: tuple[Path, ...]) -> None:
        with tarfile.open(archive, "w:gz") as output:
            for path in paths:
                output.add(tmp_path / path, arcname=f"sample/{path.as_posix()}")

    verify = VERIFIER["verify_source_evidence"]
    build(files[:-1])
    verify(archive, tmp_path)
    build(files)
    with pytest.raises(RuntimeError, match="sdist evidence membership"):
        verify(archive, tmp_path)


def test_installed_native_sample_requires_the_measured_digest(tmp_path: Path) -> None:
    sample = tmp_path / "sample.tar.gz"
    sample.write_bytes(b"unapproved local evidence")
    verify = VERIFIER["verify_installed_native_sample"]
    with pytest.raises(RuntimeError, match="differs from the measured summary"):
        verify("unused-python", tmp_path, sample)
    assert not (tmp_path / "native-sample").exists()


@pytest.mark.parametrize("change", ["unexpected", "symlink"])
def test_native_sample_rejects_unapproved_members_before_writes(
    tmp_path: Path, change: str
) -> None:
    sample = tmp_path / "sample.tar.gz"
    with tarfile.open(sample, "w:gz") as output:
        names = ("report.json", f"artifacts/sha256/aa/{'a' * 64}", f"vm-images/{'b' * 64}")
        for name in names:
            item = tarfile.TarInfo(name)
            item.size = 1
            output.addfile(item, io.BytesIO(b"x"))
        item = tarfile.TarInfo(f"vm-images/{'c' * 64}" if change == "symlink" else "unexpected.txt")
        if change == "symlink":
            item.type = tarfile.SYMTYPE
            item.linkname = "report.json"
            output.addfile(item)
        else:
            item.size = 1
            output.addfile(item, io.BytesIO(b"x"))

    destination = tmp_path / "staged"
    with pytest.raises(RuntimeError, match="unexpected native sample archive members"):
        VERIFIER["prepare_native_sample"](sample, destination)
    assert not destination.exists()


def test_native_sample_rejects_oversized_expansion_before_parsing(tmp_path: Path) -> None:
    sample = tmp_path / "sample.tar.gz"
    with gzip.open(sample, "wb") as archive:
        archive.write(bytes(VERIFIER["NATIVE_SAMPLE_TAR_BYTES"] + 1))
    destination = tmp_path / "staged"
    with pytest.raises(RuntimeError, match="expanded native sample exceeds its size limit"):
        VERIFIER["prepare_native_sample"](sample, destination)
    assert not destination.exists()
