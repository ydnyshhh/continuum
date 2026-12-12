"""Explicit, typed bindings between locally selected schemas and domain models."""

from dataclasses import dataclass
from enum import StrEnum
from typing import Generic, TypeVar

from ..core.errors import ArtifactIntegrityError
from ._json import MAX_PAYLOAD_BYTES, JsonLimitError, check_size, read_canonical_object
from .canonical import bytes_identity, model_bytes
from .records import BlobRef, ComponentRef, DomainPayload, Payload, PayloadKind, SchemaRef


class CodecFailure(StrEnum):
    INVALID_CODEC = "invalid_codec"
    DUPLICATE_CODEC = "duplicate_codec"
    UNKNOWN_CODEC = "unknown_codec"
    KIND_MISMATCH = "kind_mismatch"
    SCHEMA_MISMATCH = "schema_mismatch"
    VERSION_MISMATCH = "version_mismatch"
    INVALID_PAYLOAD = "invalid_payload"
    LIMIT = "limit"
    COMPONENT_MISMATCH = "component_mismatch"
    SIZE_MISMATCH = "size_mismatch"
    DIGEST_MISMATCH = "digest_mismatch"


class CodecError(ArtifactIntegrityError):
    """A local codec registration, type binding or payload integrity check failed."""

    def __init__(self, reason: CodecFailure, message: str) -> None:
        super().__init__(message)
        self.reason = reason


# A codec fixes the same model type for both reading and writing.
_PayloadT = TypeVar("_PayloadT", bound=DomainPayload)


@dataclass(frozen=True, slots=True, eq=False)
class PayloadCodec(Generic[_PayloadT]):  # noqa: UP046
    """A typed codec handle issued by a registry for one domain schema and kind."""

    kind: PayloadKind
    schema: SchemaRef
    model: type[_PayloadT]


def _encode[T: DomainPayload](model: type[T], value: T) -> bytes:
    if type(value) is not model:
        raise CodecError(CodecFailure.INVALID_PAYLOAD, "payload model differs from its codec")
    try:
        validated = model.model_validate(value, strict=True)
        data = model_bytes(validated, max_bytes=MAX_PAYLOAD_BYTES)
    except JsonLimitError as error:
        raise CodecError(CodecFailure.LIMIT, "payload exceeds the wire limits") from error
    except (ValueError, RecursionError) as error:
        raise CodecError(CodecFailure.INVALID_PAYLOAD, "invalid domain payload") from error
    if _decode(model, data) != validated:
        raise CodecError(CodecFailure.INVALID_PAYLOAD, "JSON round trip changes the payload value")
    return data


def _decode[T: DomainPayload](model: type[T], data: bytes) -> T:
    """Decode bytes after the caller has established canonical JSON."""
    try:
        value = model.model_validate_json(data, strict=True)
        if model_bytes(value, max_bytes=MAX_PAYLOAD_BYTES) != data:
            raise ValueError("payload bytes differ from the validated model")
    except JsonLimitError as error:
        raise CodecError(CodecFailure.LIMIT, "payload exceeds the wire limits") from error
    except (ValueError, RecursionError) as error:
        raise CodecError(CodecFailure.INVALID_PAYLOAD, "invalid domain payload") from error
    return value


type _CodecKey = tuple[PayloadKind, str, str, int]


def _key(kind: PayloadKind, schema: SchemaRef) -> _CodecKey:
    return kind, schema.namespace, schema.name, schema.version


def _require_schema(actual: SchemaRef, expected: SchemaRef) -> None:
    if (actual.namespace, actual.name) != (expected.namespace, expected.name):
        raise CodecError(CodecFailure.SCHEMA_MISMATCH, "payload schema differs from the codec")
    if actual.version != expected.version:
        raise CodecError(CodecFailure.VERSION_MISMATCH, "payload version differs from the codec")


def _require_payload_model(model: object) -> None:
    if not isinstance(model, type) or not issubclass(model, DomainPayload):
        raise CodecError(CodecFailure.INVALID_CODEC, "codec requires a DomainPayload model")
    config = model.model_config
    if (
        config.get("strict") is not True
        or config.get("frozen") is not True
        or config.get("allow_inf_nan") is not False
        or config.get("extra") != "forbid"
        or config.get("revalidate_instances") != "always"
    ):
        raise CodecError(CodecFailure.INVALID_CODEC, "model weakens DomainPayload validation")


class CodecRegistry:
    """Route through explicitly registered local type handles.

    An artifact supplies routing metadata for comparison with a caller-selected
    handle. The registry does not import models or select code from those bytes.
    """

    def __init__(self) -> None:
        self._codecs: dict[_CodecKey, object] = {}

    def register[T: DomainPayload](
        self, kind: PayloadKind, schema: SchemaRef, model: type[T]
    ) -> PayloadCodec[T]:
        """Register one kind, namespace, schema name and domain schema version."""
        if kind not in ("action", "observation", "component"):
            raise CodecError(CodecFailure.INVALID_CODEC, "invalid codec kind")
        _require_payload_model(model)
        try:
            validated = SchemaRef.model_validate(schema, strict=True)
        except ValueError as error:
            raise CodecError(
                CodecFailure.INVALID_CODEC, "invalid codec schema reference"
            ) from error
        codec = PayloadCodec(kind, validated, model)
        if self._codecs.setdefault(_key(kind, validated), codec) is not codec:
            raise CodecError(CodecFailure.DUPLICATE_CODEC, "codec is already registered")
        return codec

    def _require_registered[T: DomainPayload](self, codec: PayloadCodec[T]) -> None:
        if not self.owns(codec):
            raise CodecError(CodecFailure.UNKNOWN_CODEC, "codec is not registered in this registry")

    def owns[T: DomainPayload](self, codec: PayloadCodec[T]) -> bool:
        """Check whether an explicit codec handle belongs to this registry."""
        return self._codecs.get(_key(codec.kind, codec.schema)) is codec

    def _require_component[T: DomainPayload](self, codec: PayloadCodec[T]) -> None:
        self._require_registered(codec)
        if codec.kind != "component":
            raise CodecError(CodecFailure.KIND_MISMATCH, "codec does not bind component payloads")

    def pack[T: DomainPayload](self, codec: PayloadCodec[T], value: T) -> Payload:
        """Bind validated domain content to its registered kind and schema."""
        self._require_registered(codec)
        data = _encode(codec.model, value)
        return Payload(kind=codec.kind, schema_ref=codec.schema, json_text=data.decode("utf-8"))

    def unpack[T: DomainPayload](self, codec: PayloadCodec[T], payload: Payload) -> T:
        """Compare routing metadata and strictly reconstruct the registered domain model."""
        self._require_registered(codec)
        try:
            validated = Payload.model_validate(payload, strict=True)
        except ValueError as error:
            raise CodecError(CodecFailure.INVALID_PAYLOAD, "invalid payload wrapper") from error
        if validated.kind != codec.kind:
            raise CodecError(CodecFailure.KIND_MISMATCH, "payload kind differs from the codec")
        _require_schema(validated.schema_ref, codec.schema)
        return _decode(codec.model, validated.json_text.encode("utf-8"))

    def pack_component[T: DomainPayload](
        self,
        codec: PayloadCodec[T],
        value: T,
        *,
        component_id: str,
        backend_fingerprint: str,
    ) -> tuple[ComponentRef, bytes]:
        """Return a slot-bound reference and the exact component bytes it identifies."""
        self._require_component(codec)
        data = _encode(codec.model, value)
        try:
            reference = ComponentRef(
                component_id=component_id,
                schema_ref=codec.schema,
                artifact=BlobRef(digest=bytes_identity(data), size=len(data)),
                backend_fingerprint=backend_fingerprint,
            )
        except ValueError as error:
            raise CodecError(
                CodecFailure.COMPONENT_MISMATCH, "invalid component binding"
            ) from error
        return reference, data

    def unpack_component[T: DomainPayload](
        self,
        codec: PayloadCodec[T],
        reference: ComponentRef,
        data: bytes,
        *,
        component_id: str,
        backend_fingerprint: str,
    ) -> T:
        """Check an expected slot, schema, backend, byte length and hash before decoding."""
        self._require_component(codec)
        try:
            validated = ComponentRef.model_validate(reference, strict=True)
        except ValueError as error:
            raise CodecError(
                CodecFailure.COMPONENT_MISMATCH, "invalid component binding"
            ) from error
        if (validated.component_id, validated.backend_fingerprint) != (
            component_id,
            backend_fingerprint,
        ):
            raise CodecError(CodecFailure.COMPONENT_MISMATCH, "component slot or backend differs")
        _require_schema(validated.schema_ref, codec.schema)
        try:
            check_size(data, MAX_PAYLOAD_BYTES)
            if validated.artifact.size > MAX_PAYLOAD_BYTES:
                raise JsonLimitError("declared component size exceeds the payload limit")
        except JsonLimitError as error:
            raise CodecError(CodecFailure.LIMIT, "component exceeds the byte limit") from error
        except ValueError as error:
            raise CodecError(CodecFailure.INVALID_PAYLOAD, "invalid component bytes") from error
        if len(data) != validated.artifact.size:
            raise CodecError(
                CodecFailure.SIZE_MISMATCH, "component size differs from its reference"
            )
        if bytes_identity(data) != validated.artifact.digest:
            raise CodecError(
                CodecFailure.DIGEST_MISMATCH, "component hash differs from its reference"
            )
        try:
            read_canonical_object(data, max_bytes=MAX_PAYLOAD_BYTES)
        except JsonLimitError as error:
            raise CodecError(CodecFailure.LIMIT, "component exceeds the JSON limits") from error
        except (ValueError, RecursionError) as error:
            raise CodecError(CodecFailure.INVALID_PAYLOAD, "invalid component bytes") from error
        return _decode(codec.model, data)
