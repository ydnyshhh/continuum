"""Write and verify digest-inventoried local JSONL exports."""

from collections.abc import Container, Iterable, Iterator
from itertools import batched
from pathlib import Path
from typing import Literal

from ..artifacts import ArtifactStore
from ..core.canonical import decode, digest, encode, identity
from ..core.errors import ArtifactIntegrityError, CapabilityError
from .models import (
    REPORT_ORIGINAL,
    REPORT_PREFIX,
    ROWS_PER_SHARD,
    CriticRecord,
    Dataset,
    ExportManifest,
    ExportSource,
    PreferenceRecord,
    R0Context,
    RawRecord,
    RootAssignment,
    Shard,
    Split,
    StateLineage,
)

DatasetFormat = Literal["raw", "preference", "critic"]
ExportRow = RawRecord | PreferenceRecord | CriticRecord


def _shard_path(format: DatasetFormat, index: int) -> tuple[str, ...]:
    return "datasets", format, f"{index:04d}.jsonl"


def write_dataset(
    store: ArtifactStore, format: DatasetFormat, split: Split, rows: Iterable[ExportRow]
) -> Dataset:
    shards: list[Shard] = []
    for index, batch in enumerate(batched(rows, ROWS_PER_SHARD)):
        data = b"".join(encode(row) + b"\n" for row in batch)
        store.write_named(*_shard_path(format, index), data=data)
        shards.append(Shard(digest=digest(data), bytes=len(data), rows=len(batch)))
    return Dataset(
        format=format,
        partition=split,
        shards=tuple(shards),
        records=sum(shard.rows for shard in shards),
    )


def read_manifest(path: Path, expected_id: str | None = None) -> ExportManifest:
    """Read the inventory, optionally anchored to a trusted manifest hash."""
    manifest = decode(ExportManifest, ArtifactStore(path).read_named("manifest.json"))
    if expected_id is not None and identity(manifest) != expected_id:
        raise ArtifactIntegrityError("export manifest does not match the requested identity")
    return manifest


def verify_lineage(manifest: ExportManifest, lineage: StateLineage, split: Split) -> None:
    source = manifest.source
    _verify_lineage(source, identity(source), source.roots, lineage, split)


def _verify_lineage(
    source: ExportSource,
    source_id: str,
    roots: Container[RootAssignment],
    lineage: StateLineage,
    split: Split,
) -> None:
    if (
        lineage.source_id != source_id
        or lineage.root not in roots
        or lineage.root.split != split
        or lineage.policy != source.policy
        or lineage.evaluator != source.evaluator
    ):
        raise ArtifactIntegrityError("derived record is outside its registered source and split")


def _schema(format: DatasetFormat) -> type[ExportRow]:
    match format:
        case "raw":
            return RawRecord
        case "preference":
            return PreferenceRecord
        case "critic":
            return CriticRecord


def _key(row: ExportRow) -> tuple[str, ...]:
    match row:
        case RawRecord():
            return (row.outcome_id,)
        case PreferenceRecord():
            return (row.lineage.checkpoint_id,)
        case CriticRecord():
            return row.lineage.checkpoint_id, row.action.action


def _verify_row_content(manifest: ExportManifest, row: ExportRow) -> None:
    if isinstance(row, RawRecord):
        if manifest.source.protocol == "r0_paired_v1":
            if (
                not isinstance(row.context, R0Context)
                or row.cohort not in ("discovery", "confirmation")
                or row.candidate_source != "prespecified_fixture"
                or row.attribution != "externally_intervened"
                or row.action != row.arm
                or row.probe_id is not None
                or row.reward is None
            ):
                raise ArtifactIntegrityError("raw row differs from the R0 source protocol")
        elif (
            isinstance(row.context, R0Context)
            or row.context.transcript != REPORT_PREFIX
            or row.cohort != "fixed"
            or row.candidate_source == "prespecified_fixture"
            or row.original_action != REPORT_ORIGINAL
            or row.probe_id is None
            or row.uncertainty.interval is not None
        ):
            raise ArtifactIntegrityError("raw row differs from the validated report protocol")
    if isinstance(row, PreferenceRecord):
        policy = manifest.policy
        if policy is None or (
            row.effect < policy.minimum_effect
            or row.interval.lower < policy.minimum_interval_lower
            or row.interval.confidence != policy.confidence
            or row.n_complete_pairs < policy.minimum_repeats
        ):
            raise ArtifactIntegrityError("preference falls outside the frozen eligibility policy")


def read_rows(
    path: Path, format: DatasetFormat, *, expected_id: str | None = None
) -> Iterator[ExportRow]:
    """Read and validate JSONL rows against a committed dataset inventory."""
    manifest = read_manifest(path, expected_id)
    dataset = next((item for item in manifest.datasets if item.format == format), None)
    if dataset is None:
        raise CapabilityError(f"this export has no {format} JSONL dataset")
    source = manifest.source
    source_id = identity(source)
    roots = frozenset(source.roots)
    store = ArtifactStore(path)
    schema = _schema(format)
    seen: set[tuple[str, ...]] = set()
    for index, shard in enumerate(dataset.shards):
        data = store.read_named(*_shard_path(format, index), limit=shard.bytes)
        if len(data) != shard.bytes or digest(data) != shard.digest or not data.endswith(b"\n"):
            raise ArtifactIntegrityError("JSONL payload differs from its inventory")
        lines = data[:-1].split(b"\n")
        if len(lines) != shard.rows:
            raise ArtifactIntegrityError("JSONL payload row count differs from its inventory")
        for line in lines:
            row = decode(schema, line)
            _verify_lineage(source, source_id, roots, row.lineage, dataset.partition)
            _verify_row_content(manifest, row)
            key = _key(row)
            if key in seen:
                raise ArtifactIntegrityError("duplicate dataset record lineage")
            seen.add(key)
            yield row


def verify_datasets(path: Path, manifest: ExportManifest) -> None:
    manifest_id = identity(manifest)
    for dataset in manifest.datasets:
        for _ in read_rows(path, dataset.format, expected_id=manifest_id):
            pass
