"""Bind audited public SWG fixture inputs to typed local execution profiles."""

import csv
import io
import json
import re
from collections.abc import Mapping
from dataclasses import dataclass
from hashlib import sha256
from pathlib import Path
from types import MappingProxyType
from typing import Annotated, Literal, cast

from pydantic import Field, ValidationError

from ..artifacts import ArtifactStore
from ..core.errors import ArtifactIntegrityError, CapabilityError
from ..execution import ComponentSlot, Deadline, Participant
from ..swg import SWG_REPOSITORY, SWG_REVISION
from ..v2 import (
    CodecRegistry,
    DomainPayload,
    EvaluatorDescriptor,
    ImplementationRef,
    Invalid,
    InvalidReason,
    ObservationStatus,
    Payload,
    PayloadCodec,
    ScalarDescriptor,
    SchemaRef,
    Scored,
    bytes_identity,
    decode_record,
)
from ..v2.records import V2Record

type Family = Literal["tabular", "retrieval_workspace"]
_INVENTORY = "data/inventory.csv"
_RESTOCKS = "data/restocks.csv"
_ALIASES = "data/warehouse_aliases.json"
_CONFIG = "config/service_config.json"
_CONTRACT = "specs/runtime_contract.md"
_SOURCE_ROOT = "src/synthetic_workspace_gym/generators/"
_PROFILES: dict[Family, tuple[str, str, str, tuple[str, ...]]] = {
    "tabular": (
        "supplier_restock_summary",
        "tabular_scenarios.py",
        "13015d0b675d1ea78a3948664b415399169821c6b320626bcbb76ed74ad4ddbc",
        (_INVENTORY, _RESTOCKS, _ALIASES),
    ),
    "retrieval_workspace": (
        "service_config_reconciliation",
        "retrieval_workspace_scenarios.py",
        "9bc695e1da0d8312ba404c9708f0d2993d2b5e82208759558ce2fb44b534f4da",
        (_CONFIG, _CONTRACT),
    ),
}

VISIBLE_COMPONENT = "visible-inputs"
SUBMISSION_COMPONENT = "submission"
_NAMESPACE = "continuum.swg-visible"
_POSITIVE = Annotated[int, Field(ge=1, le=1024)]
_ASSET_LIMIT = 8192


def _schema(name: str) -> SchemaRef:
    return SchemaRef(namespace=_NAMESPACE, name=name, version=1)


def _json(value: object) -> bytes:
    return json.dumps(
        value, ensure_ascii=False, allow_nan=False, separators=(",", ":"), sort_keys=True
    ).encode("utf-8")


class _Asset(DomainPayload):
    path: Annotated[str, Field(min_length=1, max_length=96)]
    size: Annotated[int, Field(ge=1, le=_ASSET_LIMIT)]
    sha256: Annotated[str, Field(pattern=r"^[0-9a-f]{64}$")]


class VisibleTaskManifest(V2Record):
    record_kind: Literal["swg-visible-task"] = "swg-visible-task"
    source_repository: str
    source_revision: str
    source_file: str
    source_sha256: str
    family: Family
    scenario: str
    seed: Literal[1]
    difficulty: Literal[1]
    assets: Annotated[tuple[_Asset, ...], Field(min_length=2, max_length=3)]


@dataclass(frozen=True, slots=True)
class VisibleTask:
    manifest: VisibleTaskManifest
    identity: str
    files: Mapping[str, str]


def load_visible_task(root: Path, manifest_identity: str) -> VisibleTask:
    """Authenticate a caller-pinned manifest and read exactly its supported public inputs."""
    manifest_bytes = ArtifactStore(root).read_named("manifest.json", limit=_ASSET_LIMIT)
    if bytes_identity(manifest_bytes) != manifest_identity:
        raise ArtifactIntegrityError("visible task manifest digest mismatch")
    manifest = decode_record(VisibleTaskManifest, manifest_bytes)
    scenario, source, source_digest, names = _PROFILES[manifest.family]
    if (
        manifest.source_repository != SWG_REPOSITORY
        or manifest.source_revision != SWG_REVISION
        or manifest.source_file != _SOURCE_ROOT + source
        or manifest.source_sha256 != source_digest
        or manifest.scenario != scenario
        or tuple(asset.path for asset in manifest.assets) != names
    ):
        raise CapabilityError("unsupported pinned SWG visible input profile")

    visible = ArtifactStore(root / "visible")
    files: dict[str, str] = {}
    for name, asset in zip(names, manifest.assets, strict=True):
        payload = visible.read_named(*name.split("/"), limit=asset.size)
        if len(payload) != asset.size or sha256(payload).hexdigest() != asset.sha256:
            raise ArtifactIntegrityError("visible input digest or size mismatch")
        try:
            files[name] = payload.decode("utf-8")
        except UnicodeError as error:
            raise ArtifactIntegrityError("visible input is not UTF-8") from error
    return VisibleTask(manifest, manifest_identity, MappingProxyType(files))


class ReadVisibleAsset(DomainPayload):
    path: Annotated[str, Field(min_length=1, max_length=96)]


class RestockRow(DomainPayload):
    warehouse: Literal["east", "north", "south"]
    sku_count: _POSITIVE
    total_units: _POSITIVE


class SubmitRestockSummary(DomainPayload):
    rows: Annotated[tuple[RestockRow, ...], Field(min_length=1, max_length=3)]


class SubmitServiceConfig(DomainPayload):
    service_name: Annotated[str, Field(min_length=1, max_length=64)]
    base_url: Annotated[str, Field(min_length=1, max_length=128)]
    timeout_seconds: _POSITIVE
    retry_attempts: _POSITIVE
    region: Annotated[str, Field(min_length=1, max_length=32)]
    enable_shadow_mode: bool
    cohort_limit: _POSITIVE


class _ReadObservation(DomainPayload):
    path: str
    text: str


class _SubmitObservation(DomainPayload):
    document: str


def _tabular_expected(files: Mapping[str, str]) -> bytes:
    raw: object = json.loads(files[_ALIASES])
    if not isinstance(raw, dict):
        raise ValueError("missing warehouse aliases")
    aliases: dict[str, str] = {}
    for key, value in cast(dict[object, object], raw).items():
        if not isinstance(key, str) or not isinstance(value, str):
            raise ValueError("warehouse aliases must be text pairs")
        normalized = key.strip().casefold()
        if aliases.setdefault(normalized, value) != value:
            raise ValueError("conflicting warehouse aliases")
    pending = {
        (row["sku"], aliases[row["warehouse_code"].strip().casefold()]): int(row["pending_units"])
        for row in csv.DictReader(io.StringIO(files[_RESTOCKS]))
    }
    totals: dict[str, tuple[int, int]] = {}
    for row in csv.DictReader(io.StringIO(files[_INVENTORY])):
        if row["active"] != "true":
            continue
        zone = aliases[row["warehouse_code"].strip().casefold()]
        count, units = totals.get(zone, (0, 0))
        totals[zone] = (
            count + 1,
            units + int(row["units_on_hand"]) + pending.get((row["sku"], zone), 0),
        )
    rows = [
        RestockRow.model_validate({"warehouse": zone, "sku_count": pair[0], "total_units": pair[1]})
        for zone, pair in sorted(totals.items())
    ]
    return _json([row.model_dump(mode="json") for row in rows])


def _service_expected(files: Mapping[str, str]) -> bytes:
    pairs = re.findall(r"^- `([a-z_]+)`: `([^`]+)`$", files[_CONTRACT], re.MULTILINE)
    expected: dict[str, object] = dict(pairs)
    if len(expected) != len(pairs):
        raise ValueError("duplicate authority in the public runtime contract")
    for field in ("timeout_seconds", "retry_attempts", "cohort_limit", "enable_shadow_mode"):
        expected[field] = json.loads(str(expected[field]))
    values = SubmitServiceConfig.model_validate(expected)
    return _json(values.model_dump(mode="json"))


class _Buffer:
    def __init__(self, data: bytes) -> None:
        self.data = data
        self._paused = False

    def write(self, data: bytes) -> None:
        if self._paused:
            raise CapabilityError("cannot submit across a stopped barrier")
        self.data = data

    def quiesce(self, deadline: Deadline) -> None:
        deadline.check()
        self._paused = True

    def capture(self, deadline: Deadline) -> bytes:
        deadline.check()
        if not self._paused:
            raise CapabilityError("visible task state requires a stopped barrier")
        return self.data

    def resume(self) -> None:
        self._paused = False

    def close(self) -> None:
        pass


@dataclass(frozen=True, slots=True)
class _BufferFactory:
    slot: ComponentSlot
    initial: bytes

    def prepare(self, data: bytes | None, deadline: Deadline) -> _Buffer:
        deadline.check()
        return _Buffer(self.initial if data is None else data)


def _buffer(parts: Mapping[str, Participant], component: str) -> _Buffer:
    part = parts[component]
    if not isinstance(part, _Buffer):
        raise CapabilityError("visible task uses an incompatible state participant")
    return part


def _slot(component: str, codec: str) -> ComponentSlot:
    return ComponentSlot(
        component_id=component,
        schema_ref=_schema(codec),
        backend_fingerprint=bytes_identity(b"swg-visible-buffer-v1"),
    )


class VisibleTaskDomain:
    """In-memory read and typed submission tools over one verified public SWG task."""

    def __init__(self, task: VisibleTask) -> None:
        self.identity = ImplementationRef(
            implementation=_schema(task.manifest.scenario), configuration_digest=task.identity
        )
        self.visible = _json(dict(task.files))
        self.participants = (
            _BufferFactory(_slot(VISIBLE_COMPONENT, "visible-workspace"), self.visible),
            _BufferFactory(_slot(SUBMISSION_COMPONENT, "submission-document"), b""),
        )
        self.codecs = CodecRegistry()
        self.read: PayloadCodec[ReadVisibleAsset] = self.codecs.register(
            "action", _schema("read-visible-asset"), ReadVisibleAsset
        )
        self.restock: PayloadCodec[SubmitRestockSummary] = self.codecs.register(
            "action", _schema("submit-restock-summary"), SubmitRestockSummary
        )
        self.service: PayloadCodec[SubmitServiceConfig] = self.codecs.register(
            "action", _schema("submit-service-config"), SubmitServiceConfig
        )
        self._read_result = self.codecs.register(
            "observation", _schema("asset-read"), _ReadObservation
        )
        self._submitted = self.codecs.register(
            "observation", _schema("submitted"), _SubmitObservation
        )
        self._family = task.manifest.family
        self.allowed_paths = frozenset(task.files)

    def _submission(self, action: Payload) -> bytes:
        if self._family == "tabular":
            rows = self.codecs.unpack(self.restock, action).rows
            return _json([row.model_dump(mode="json") for row in rows])
        return _json(self.codecs.unpack(self.service, action).model_dump(mode="json"))

    def validate_action(self, action: Payload) -> None:
        if action.schema_ref == self.read.schema:
            if self.codecs.unpack(self.read, action).path not in self.allowed_paths:
                raise CapabilityError("requested input is outside the pinned visible set")
        else:
            self._submission(action)

    def validate_observation(self, observation: Payload) -> None:
        if observation.schema_ref == self._read_result.schema:
            self.codecs.unpack(self._read_result, observation)
        else:
            self.codecs.unpack(self._submitted, observation)

    def apply(
        self, parts: Mapping[str, Participant], action: Payload, deadline: Deadline
    ) -> tuple[ObservationStatus, Payload]:
        deadline.check()
        if action.schema_ref == self.read.schema:
            requested = self.codecs.unpack(self.read, action).path
            visible = _buffer(parts, VISIBLE_COMPONENT).data
            if visible != self.visible or requested not in self.allowed_paths:
                raise ArtifactIntegrityError("state does not expose the pinned visible input")
            text: str = json.loads(visible)[requested]
            observation = _ReadObservation(path=requested, text=text)
            return "ok", self.codecs.pack(self._read_result, observation)

        document = self._submission(action)
        _buffer(parts, SUBMISSION_COMPONENT).write(document)
        path = "outputs/restock_summary.json" if self._family == "tabular" else _CONFIG
        return "ok", self.codecs.pack(self._submitted, _SubmitObservation(document=path))

    def terminal(self, parts: Mapping[str, Participant]) -> bool:
        return bool(_buffer(parts, SUBMISSION_COMPONENT).data)

    def probe(self, parts: Mapping[str, Participant], deadline: Deadline) -> Mapping[str, bytes]:
        deadline.check()
        visible = _buffer(parts, VISIBLE_COMPONENT).data
        return {
            "visible-digest": bytes_identity(visible).encode("ascii"),
            "submitted": str(self.terminal(parts)).encode("ascii"),
        }


class VisibleTaskEvaluator:
    """Score a frozen canonical submission against data derived from the pinned inputs."""

    def __init__(self, task: VisibleTask, domain: VisibleTaskDomain) -> None:
        try:
            self.expected_output = (
                _tabular_expected(task.files)
                if task.manifest.family == "tabular"
                else _service_expected(task.files)
            )
        except (ValueError, KeyError, csv.Error, ValidationError) as error:
            raise ArtifactIntegrityError(
                "could not derive an answer from verified visible inputs"
            ) from error
        self._visible = domain.visible
        self.descriptor = EvaluatorDescriptor(
            identity=ImplementationRef(
                implementation=_schema("visible-task-exact"),
                configuration_digest=bytes_identity(
                    _json([task.identity, bytes_identity(self.expected_output)])
                ),
            ),
            scalar=ScalarDescriptor(
                name="exact_match", unit="fraction", direction="maximize", lower=0, upper=1
            ),
        )

    def score(self, components: Mapping[str, bytes]) -> Scored | Invalid:
        submitted = components.get(SUBMISSION_COMPONENT)
        if components.get(VISIBLE_COMPONENT) != self._visible or submitted is None:
            return Invalid(reason=InvalidReason.INVALID_ARTIFACT)
        correct = submitted == self.expected_output
        return Scored(scalar=float(correct), success=correct)
