"""Canonical research evidence readers and a small root bootstrap."""

from collections.abc import Iterator, Sequence
from hashlib import file_digest
from math import sqrt
from pathlib import Path
from random import Random
from statistics import fmean

from ..core.canonical import decode
from ..core.errors import ArtifactIntegrityError
from ..core.models import VersionedRecord

MAX_ROW_BYTES = 1_048_576


def rows[T: VersionedRecord](path: Path, schema: type[T]) -> Iterator[T]:
    with path.open("rb") as stream:
        while line := stream.readline(MAX_ROW_BYTES + 1):
            if len(line) > MAX_ROW_BYTES or not line.endswith(b"\n"):
                raise ArtifactIntegrityError(f"unbounded or incomplete research row in {path.name}")
            yield decode(schema, line[:-1])


def file_sha(path: Path) -> str:
    with path.open("rb") as stream:
        return "sha256:" + file_digest(stream, "sha256").hexdigest()


def root_interval(
    root_values: Sequence[float], *, repeats: int, seed: int, rmse: bool = False
) -> list[float]:
    if len(root_values) < 2 or repeats < 100:
        raise ValueError("root interval needs at least two roots and 100 resamples")
    rng = Random(seed)
    estimates: list[float] = []
    for _ in range(repeats):
        estimate = fmean(rng.choices(root_values, k=len(root_values)))
        estimates.append(sqrt(estimate) if rmse else estimate)
    estimates.sort()
    return [estimates[(repeats - 1) // 40], estimates[(repeats - 1) * 39 // 40]]
