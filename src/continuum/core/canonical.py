"""Canonical v1 JSON and SHA-256 identity."""

import hashlib
import json
from typing import Never, cast

from pydantic import ValidationError

from .errors import ArtifactIntegrityError, SchemaVersionError
from .models import Record, VersionedRecord


def digest(data: bytes) -> str:
    return "sha256:" + hashlib.sha256(data).hexdigest()


def json_bytes(value: object) -> bytes:
    return json.dumps(
        value, sort_keys=True, ensure_ascii=False, separators=(",", ":"), allow_nan=False
    ).encode("utf-8")


def encode(record: Record) -> bytes:
    return json_bytes(record.model_dump(mode="json"))


def identity(record: Record) -> str:
    return digest(encode(record))


def _reject_constant(value: str) -> Never:
    raise ValueError(f"nonfinite JSON constant {value}")


def _unique_object(pairs: list[tuple[str, object]]) -> dict[str, object]:
    result: dict[str, object] = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate JSON key")
        result[key] = value
    return result


def decode[T: VersionedRecord](schema: type[T], data: bytes) -> T:
    try:
        parsed: object = json.loads(
            data.decode("utf-8"), object_pairs_hook=_unique_object, parse_constant=_reject_constant
        )
        if not isinstance(parsed, dict):
            raise ValueError("record must be a JSON object")
        version = cast(dict[str, object], parsed).get("schema_version")
        if type(version) is not int or version != 1:
            raise SchemaVersionError(f"unsupported schema version for {schema.__name__}")
        record = schema.model_validate_json(data)
        if encode(record) != data:
            raise ValueError("noncanonical record encoding")
        return record
    except (ValueError, ValidationError, RecursionError) as error:
        raise ArtifactIntegrityError(f"invalid {schema.__name__} record") from error
