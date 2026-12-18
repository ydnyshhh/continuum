"""Bind the independently verified offline controller build to the frozen canary plan."""

import sys
from importlib.metadata import version
from io import BytesIO
from pathlib import Path
from typing import Annotated, Literal
from zipfile import BadZipFile, ZipFile

from pydantic import Field, StringConstraints

from ..artifacts import ArtifactStore, check_directory, digest_leaf, read_bounded_file
from ..core.canonical import decode, digest, encode, json_bytes
from ..core.errors import ArtifactIntegrityError, ConfigError
from ..core.models import Digest, Record, VersionedRecord
from ..integrations.swg_visible import VisibleTaskManifest
from ..v2 import EvaluatorDescriptor, ImplementationRef, Payload, SchemaRef, decode_record
from ..v2._json import read_json_object
from .canary_tasks import CanaryRoot, load_canary_task
from .live_plan import INPUT_LIMIT, CanaryPlan, Source, verify

REVIEWED_CANARY_PLAN = "sha256:23e93f0f5c442af33cc925b24b35cd0e6958a86382fc2ada325452924090a726"

# Independently observed canonical build and lock for the offline controller review.
_REVIEWED_REVISION = "2ffc86800f0f78b47a4294220c44557508fdf902"
_REVIEWED_TREE = "c78f45dd157998c79a003d3e2850423505d2224c"
_REVIEWED_ARCHIVE = "sha256:d2f87f17a5e3b2ece190c202b29b4bf487437688871c96843a5ad07d2dc1e188"
_REVIEWED_REPORT = "sha256:de37b1354d40fd52e947c79d9ca1ce5d715918c074664c3d8738169cbc72b450"
_REVIEWED_WHEEL = "sha256:7bba4eda3899855241cf57d990ff6fd74cfea347ab9e3314e0d281a850530311"
_REVIEWED_LOCK = "sha256:e89f3b6293b7f9fbde7f72a23dd20a35ce436dec521c624ba44b1983fff349df"
_WHEEL_NAME = "continuum_counterfactual-0.1.0.dev0-py3-none-any.whl"
_BUILD_MEMBERS = {
    _WHEEL_NAME,
    "continuum_counterfactual-0.1.0.dev0.tar.gz",
    "dependency-notice-inventory.json",
    "sbom.cdx.json",
}
_PACKAGE = Path(__file__).absolute().parents[1]
_TASK_READERS = (
    "integrations/structured_provider.py",
    "integrations/swg_visible.py",
    "research/canary_tasks.py",
    "v2/_json.py",
    "v2/codecs.py",
    "v2/records.py",
)
_CONTROLLER_MODULES = (
    "campaign/canary_controller.py",
    "campaign/runtime.py",
    "execution/runtime.py",
)
_MODULE_LIMIT = 256 * 1024
_LOCK_LIMIT = 2 * 1024 * 1024

_GitIdentity = Annotated[str, StringConstraints(pattern=r"^[0-9a-f]{40}$")]
_DigestHex = Annotated[str, StringConstraints(pattern=r"^[0-9a-f]{64}$")]
_ArtifactName = Annotated[str, StringConstraints(min_length=1, max_length=128)]


class _GitArchive(Record):
    kind: Literal["git_archive"]
    commit: _GitIdentity
    tree: _GitIdentity
    archive_sha256: _DigestHex


class _BuildVerification(Record):
    schema_version: Literal[2]
    profile: Literal["locked-offline-base-install"]
    source: _GitArchive
    lock_sha256: _DigestHex
    files: Annotated[dict[_ArtifactName, _DigestHex], Field(min_length=4, max_length=4)]


class BoundFile(Record):
    path: _ArtifactName
    sha256: Digest


class ControllerBuild(Record):
    revision: _GitIdentity
    tree: _GitIdentity
    source_archive_sha256: Digest
    wheel_sha256: Digest
    lock_sha256: Digest
    build_verification_sha256: Digest
    python_implementation: Literal["CPython"] = "CPython"
    python_version: Literal["3.12.11"] = "3.12.11"
    modules: tuple[BoundFile, ...]


class CanaryTaskBinding(Record):
    root: CanaryRoot
    root_sha256: Digest
    domain: ImplementationRef
    evaluator: EvaluatorDescriptor
    instruction_sha256: Digest
    tool_catalog_sha256: Digest
    terminal_schema: SchemaRef
    ordered_alternatives: tuple[Payload, ...]
    fixture_manifest_sha256: Digest | None
    fixture_assets: tuple[BoundFile, ...]


class CanaryBuildBinding(VersionedRecord):
    kind: Literal["canary-offline-build-binding"] = "canary-offline-build-binding"
    effective_dispatch_authorized: Literal[False] = False
    plan_sha256: Digest
    design_sha256: Digest
    catalog_sha256: Digest
    slots_sha256: Digest
    planning_source: Source
    controller: ControllerBuild
    tasks: tuple[CanaryTaskBinding, CanaryTaskBinding]


def _local(path: Path) -> Path:
    path = path.absolute()
    if path.anchor.startswith(("//", "\\\\")):
        raise ArtifactIntegrityError("canary build binding requires local artifact paths")
    return path


def _read_member(wheel: ZipFile, name: str, limit: int) -> bytes:
    if wheel.getinfo(name).file_size > limit:
        raise ArtifactIntegrityError("controller wheel member exceeds its byte limit")
    with wheel.open(name) as member:
        data = member.read(limit + 1)
    if len(data) > limit:
        raise ArtifactIntegrityError("controller wheel member exceeds its byte limit")
    return data


def _read_build(report_data: bytes, wheel_data: bytes, lock_data: bytes) -> ControllerBuild:
    if digest(report_data) != _REVIEWED_REPORT:
        raise ArtifactIntegrityError("build verification record differs from the retained evidence")
    try:
        report = _BuildVerification.model_validate(
            read_json_object(report_data, max_bytes=INPUT_LIMIT)
        )
    except (ValueError, RecursionError) as error:
        raise ArtifactIntegrityError("invalid controller build verification record") from error
    if (
        report.source.commit != _REVIEWED_REVISION
        or report.source.tree != _REVIEWED_TREE
        or "sha256:" + report.source.archive_sha256 != _REVIEWED_ARCHIVE
        or "sha256:" + report.lock_sha256 != _REVIEWED_LOCK
        or report.files.keys() != _BUILD_MEMBERS
        or "sha256:" + report.files[_WHEEL_NAME] != _REVIEWED_WHEEL
        or digest(lock_data) != _REVIEWED_LOCK
        or digest(wheel_data) != _REVIEWED_WHEEL
    ):
        raise ArtifactIntegrityError("artifacts differ from the reviewed controller build")

    modules: list[BoundFile] = []
    try:
        with ZipFile(BytesIO(wheel_data)) as wheel:
            names = wheel.namelist()
            if len(names) != len(set(names)):
                raise ArtifactIntegrityError("controller wheel contains duplicate members")
            if _read_member(wheel, "continuum/_uv.lock", _LOCK_LIMIT) != lock_data:
                raise ArtifactIntegrityError("controller wheel contains a different lock")
            for relative in sorted((*_CONTROLLER_MODULES, *_TASK_READERS)):
                name = "continuum/" + relative
                source = _read_member(wheel, name, _MODULE_LIMIT)
                if relative in _TASK_READERS:
                    local_source = read_bounded_file(_PACKAGE / relative, limit=_MODULE_LIMIT)
                    if local_source.replace(b"\r\n", b"\n") != source:
                        raise ArtifactIntegrityError(
                            "task verification reader differs from the controller wheel"
                        )
                modules.append(BoundFile(path=name, sha256=digest(source)))
    except (BadZipFile, KeyError, OSError) as error:
        raise ArtifactIntegrityError("cannot read the reviewed controller wheel") from error
    return ControllerBuild(
        revision=report.source.commit,
        tree=report.source.tree,
        source_archive_sha256=_REVIEWED_ARCHIVE,
        wheel_sha256=_REVIEWED_WHEEL,
        lock_sha256=_REVIEWED_LOCK,
        build_verification_sha256=_REVIEWED_REPORT,
        modules=tuple(modules),
    )


def _task_binding(
    root: CanaryRoot, root_sha256: str, swg_directory: Path | None
) -> CanaryTaskBinding:
    task = load_canary_task(root, swg_directory=swg_directory)
    terminal, alternatives = task.reviewed_menu()
    assets: tuple[BoundFile, ...] = ()
    fixture_manifest = None
    if swg_directory is not None:
        # The task loader verified every asset against this independently pinned manifest.
        manifest_data = ArtifactStore(swg_directory).read_named("manifest.json", limit=INPUT_LIMIT)
        fixture_manifest = digest(manifest_data)
        if fixture_manifest != task.domain.identity.configuration_digest:
            raise ArtifactIntegrityError("task fixture manifest changed during binding")
        manifest = decode_record(VisibleTaskManifest, manifest_data)
        assets = tuple(
            BoundFile(path=asset.path, sha256="sha256:" + asset.sha256) for asset in manifest.assets
        )
    tools = [
        (binding.schema.model_dump(mode="json"), binding.declaration)
        for binding in task.tools.snapshot()
    ]
    return CanaryTaskBinding(
        root=root,
        root_sha256=root_sha256,
        domain=task.domain.identity,
        evaluator=task.evaluator.descriptor,
        instruction_sha256=digest(task.instruction.encode("utf-8")),
        tool_catalog_sha256=digest(json_bytes(tools)),
        terminal_schema=terminal,
        ordered_alternatives=alternatives,
        fixture_manifest_sha256=fixture_manifest,
        fixture_assets=assets,
    )


def bind_canary_build(
    *,
    plan_root: Path,
    build_verification: Path,
    wheel: Path,
    lockfile: Path,
    swg_directory: Path,
) -> CanaryBuildBinding:
    """Describe the exact reviewed offline build and task inputs without loading the wheel."""
    plan_root, build_verification, wheel, lockfile, swg_directory = map(
        _local, (plan_root, build_verification, wheel, lockfile, swg_directory)
    )
    if (
        sys.implementation.name != "cpython"
        or sys.version_info[:3] != (3, 12, 11)
        or version("pydantic") != "2.11.7"
    ):
        raise ConfigError("canary task binding requires locked CPython 3.12.11")
    check_directory(plan_root, create=False)
    plan = verify(plan_root, REVIEWED_CANARY_PLAN)
    if not isinstance(plan, CanaryPlan):
        raise ArtifactIntegrityError("expected the reviewed amended canary plan")
    controller = _read_build(
        read_bounded_file(build_verification, limit=INPUT_LIMIT),
        read_bounded_file(wheel),
        read_bounded_file(lockfile, limit=_LOCK_LIMIT),
    )
    roots = {root.name: root.root_identity() for root in plan.roots}
    check_directory(swg_directory, create=False)
    tasks = (
        _task_binding("development-calculator", roots["development-calculator"], None),
        _task_binding(
            "development-record-lookup", roots["development-record-lookup"], swg_directory
        ),
    )
    return CanaryBuildBinding(
        plan_sha256=REVIEWED_CANARY_PLAN,
        design_sha256=plan.design_sha256,
        catalog_sha256=plan.catalog_sha256,
        slots_sha256=plan.slots_sha256,
        planning_source=plan.source,
        controller=controller,
        tasks=tasks,
    )


def verify_canary_build(
    manifest: Path,
    expected_digest: str,
    *,
    plan_root: Path,
    build_verification: Path,
    wheel: Path,
    lockfile: Path,
    swg_directory: Path,
) -> CanaryBuildBinding:
    """Check an external manifest pin and recompute all offline artifact identities."""
    digest_leaf(expected_digest)
    manifest, plan_root, build_verification, wheel, lockfile, swg_directory = map(
        _local, (manifest, plan_root, build_verification, wheel, lockfile, swg_directory)
    )
    wire = read_bounded_file(manifest, limit=INPUT_LIMIT)
    if digest(wire) != expected_digest:
        raise ArtifactIntegrityError("controller build binding differs from its external digest")
    retained = decode(CanaryBuildBinding, wire)
    rebuilt = bind_canary_build(
        plan_root=plan_root,
        build_verification=build_verification,
        wheel=wheel,
        lockfile=lockfile,
        swg_directory=swg_directory,
    )
    if encode(rebuilt) != wire:
        raise ArtifactIntegrityError("controller build binding differs from its verified inputs")
    return retained
