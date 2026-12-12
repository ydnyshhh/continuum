"""Copy-forward migration of verified M2 workspace artifacts."""

import os
from pathlib import Path
from typing import Annotated, Literal, Self

from pydantic import Field, model_validator

from .artifacts import ArtifactRef, staged_output
from .cas import WorkspaceManifest, WorkspaceTerminal
from .checkpoints import CheckpointStore, EnvironmentSnapshot
from .comparison import Outcome
from .core.canonical import decode, digest, encode
from .core.errors import ArtifactIntegrityError, ConfigError
from .core.models import Digest, FrozenTerminalState, Record, RunId, VersionedRecord
from .run import Experiment, HistoricalResult, verify_run


class MigratedArtifact(Record):
    before: ArtifactRef
    after: ArtifactRef

    @model_validator(mode="after")
    def changes_only_supported_layouts(self) -> Self:
        target_types = {
            EnvironmentSnapshot.__name__: WorkspaceManifest.__name__,
            FrozenTerminalState.__name__: WorkspaceTerminal.__name__,
        }
        if target_types.get(self.before.schema_name) != self.after.schema_name:
            raise ValueError("unsupported artifact layout migration")
        return self


class MigrationReport(VersionedRecord):
    conversion: Literal["m2-inline-workspace-to-m3-file-cas"] = "m2-inline-workspace-to-m3-file-cas"
    experiment_id: RunId
    source_experiment_digest: Digest
    source_checkpoint_id: Digest
    artifacts: Annotated[tuple[MigratedArtifact, ...], Field(min_length=2, max_length=258)]

    @model_validator(mode="after")
    def complete_source_inventory(self) -> Self:
        if self.artifacts[0].before.schema_name != EnvironmentSnapshot.__name__ or any(
            entry.before.schema_name != FrozenTerminalState.__name__ for entry in self.artifacts[1:]
        ):
            raise ValueError("migration requires a workspace checkpoint and its frozen terminals")
        if len({entry.before.digest for entry in self.artifacts}) != len(self.artifacts):
            raise ValueError("migration entries must be unique")
        return self


def verify_migrated_artifacts(root: Path) -> MigrationReport:
    """Rebuild and hash the legacy bytes from every migrated reference."""
    store = CheckpointStore(root)
    report = decode(MigrationReport, store.read_named("migration.json"))
    for entry in report.artifacts:
        schema = (
            EnvironmentSnapshot
            if entry.before.schema_name == EnvironmentSnapshot.__name__
            else FrozenTerminalState
        )
        restored = encode(store.get(schema, entry.after))
        if len(restored) != entry.before.size or digest(restored) != entry.before.digest:
            raise ArtifactIntegrityError("migrated artifact differs from its legacy identity")
    return report


def migrate_workspace_artifacts(source: Path, experiment_id: str, output: Path) -> MigrationReport:
    """Copy state artifacts from a complete audited M2 run into a new CAS bundle."""
    legacy = CheckpointStore(source)
    if Path(os.path.abspath(output)).is_relative_to(legacy.root):
        raise ConfigError("migration destination must be outside the source run")
    experiment_bytes = legacy.read_named("experiment.json")
    experiment = decode(Experiment, experiment_bytes)
    verify_run(source, experiment_id)
    if experiment_bytes != legacy.read_named("experiment.json"):
        raise ArtifactIntegrityError("source experiment changed during migration")
    checkpoint = legacy.read_checkpoint(experiment.checkpoint_id)
    if (
        checkpoint.backend.components != ("workspace",)
        or checkpoint.environment.schema_name != EnvironmentSnapshot.__name__
    ):
        raise ConfigError("migration requires a workspace experiment with M2 inline state")
    data = legacy.read_named("outcomes.jsonl")
    if digest(data) != experiment.outcomes_digest:
        raise ArtifactIntegrityError("source outcomes changed during migration")
    outcomes = (decode(Outcome, line) for line in data[:-1].split(b"\n"))
    historical = legacy.get(HistoricalResult, experiment.historical)
    terminals = {historical.terminal.digest: historical.terminal}
    for outcome in outcomes:
        ref = outcome.terminal
        if ref is not None and terminals.setdefault(ref.digest, ref) != ref:
            raise ArtifactIntegrityError("source terminal descriptors disagree")
    if any(ref.schema_name != FrozenTerminalState.__name__ for ref in terminals.values()):
        raise ConfigError("migration requires M2 inline terminal artifacts")
    with staged_output(output) as stage:
        cas = CheckpointStore(stage)
        environment = legacy.get(EnvironmentSnapshot, checkpoint.environment)
        converted = [MigratedArtifact(before=checkpoint.environment, after=cas.put(environment))]
        for terminal_digest in sorted(terminals):
            ref = terminals[terminal_digest]
            terminal = legacy.get(FrozenTerminalState, ref)
            converted.append(MigratedArtifact(before=ref, after=cas.put(terminal)))
        report = MigrationReport(
            experiment_id=experiment_id,
            source_experiment_digest=digest(experiment_bytes),
            source_checkpoint_id=experiment.checkpoint_id,
            artifacts=tuple(converted),
        )
        cas.write_named("migration.json", data=encode(report))
        if verify_migrated_artifacts(stage) != report:
            raise ArtifactIntegrityError("staged migration did not reproduce its manifest")
    return report
