"""Canonical bytes and content identities for explicit v2 record types."""

from enum import StrEnum
from hashlib import sha256

from pydantic import BaseModel

from ..core.errors import ArtifactIntegrityError
from ._json import MAX_RECORD_BYTES, JsonLimitError, read_canonical_object, write_canonical_object
from .records import Payload, V2Record


class WireFailure(StrEnum):
    MALFORMED = "malformed"
    LIMIT = "limit"
    VERSION_MISMATCH = "version_mismatch"
    KIND_MISMATCH = "kind_mismatch"
    MODEL_MISMATCH = "model_mismatch"


class WireError(ArtifactIntegrityError):
    """The bytes failed the named record's canonical wire contract."""

    def __init__(self, reason: WireFailure, message: str) -> None:
        super().__init__(message)
        self.reason = reason


def bytes_identity(data: bytes) -> str:
    """Return the prefixed SHA-256 of the exact bytes."""
    return "sha256:" + sha256(data).hexdigest()


def model_bytes(model: BaseModel, *, max_bytes: int) -> bytes:
    """Serialize a validated model for the record and codec layers."""
    return write_canonical_object(
        model.model_dump(mode="json", round_trip=True, warnings="error"), max_bytes=max_bytes
    )


def _record_kind(schema: object) -> str:
    if not isinstance(schema, type) or not issubclass(schema, V2Record):
        raise WireError(WireFailure.MODEL_MISMATCH, "expected a v2 record model")
    kind_field = schema.model_fields.get("record_kind")
    if kind_field is None or not isinstance(kind_field.default, str):
        raise WireError(WireFailure.KIND_MISMATCH, "expected a concrete v2 record type")
    return kind_field.default


def encode_record(record: V2Record) -> bytes:
    """Encode a concrete v2 record in its bounded, canonical UTF-8 representation."""
    schema = type(record)
    _record_kind(schema)
    try:
        validated = schema.model_validate(record, strict=True)
        data = model_bytes(validated, max_bytes=MAX_RECORD_BYTES)
    except JsonLimitError as error:
        raise WireError(WireFailure.LIMIT, "v2 record exceeds the wire limits") from error
    except (ValueError, RecursionError) as error:
        raise WireError(WireFailure.MODEL_MISMATCH, "invalid v2 record model") from error
    decode_record(schema, data)
    return data


def decode_record[T: V2Record](schema: type[T], data: bytes) -> T:
    """Read canonical bytes using a caller-selected concrete v2 record type."""
    expected_kind = _record_kind(schema)
    try:
        parsed = read_canonical_object(data, max_bytes=MAX_RECORD_BYTES)
    except JsonLimitError as error:
        raise WireError(WireFailure.LIMIT, "v2 record exceeds the wire limits") from error
    except (ValueError, RecursionError) as error:
        raise WireError(WireFailure.MALFORMED, "invalid canonical v2 record bytes") from error

    version = parsed.get("schema_version")
    if type(version) is not int or version != 2:
        raise WireError(WireFailure.VERSION_MISMATCH, "expected v2 schema version 2")
    if parsed.get("record_kind") != expected_kind:
        raise WireError(WireFailure.KIND_MISMATCH, "record kind differs from the expected type")

    try:
        record = schema.model_validate_json(data, strict=True)
        if model_bytes(record, max_bytes=MAX_RECORD_BYTES) != data:
            raise ValueError("v2 record bytes differ from the validated model")
    except JsonLimitError as error:
        raise WireError(WireFailure.LIMIT, "v2 record exceeds the wire limits") from error
    except (ValueError, RecursionError) as error:
        raise WireError(WireFailure.MODEL_MISMATCH, "invalid v2 record model") from error
    return record


def record_identity(record: V2Record) -> str:
    """Hash validated record bytes, including any invocation or origin fields."""
    return bytes_identity(encode_record(record))


def payload_identity(payload: Payload) -> str:
    """Hash the canonical kind, schema and payload content independently of invocation."""
    try:
        validated = Payload.model_validate(payload, strict=True)
        return bytes_identity(model_bytes(validated, max_bytes=MAX_RECORD_BYTES))
    except JsonLimitError as error:
        raise WireError(WireFailure.LIMIT, "v2 payload wrapper exceeds the wire limits") from error
    except (ValueError, RecursionError) as error:
        raise WireError(WireFailure.MODEL_MISMATCH, "invalid v2 payload wrapper") from error
