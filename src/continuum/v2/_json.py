"""Bounded UTF-8 JSON primitives for the v2 wire profile."""

import json
from typing import Never, cast

MAX_PAYLOAD_BYTES = 64 * 1024
MAX_RECORD_BYTES = 512 * 1024
MAX_JSON_DEPTH = 32


class JsonLimitError(ValueError):
    """The input exceeded the JSON size or nesting limit."""


def check_size(data: bytes, max_bytes: int) -> None:
    if type(data) is not bytes:
        raise ValueError("expected immutable bytes")
    if len(data) > max_bytes:
        raise JsonLimitError(f"JSON exceeds the {max_bytes}-byte limit")


def _check_depth(data: bytes) -> None:
    """Bound nesting before parsing, ignoring structural bytes in strings."""
    depth = 0
    in_string = False
    escaped = False
    for byte in data:
        if in_string:
            if escaped:
                escaped = False
            elif byte == ord("\\"):
                escaped = True
            elif byte == ord('"'):
                in_string = False
        elif byte == ord('"'):
            in_string = True
        elif byte in (ord("{"), ord("[")):
            depth += 1
            if depth > MAX_JSON_DEPTH:
                raise JsonLimitError(f"JSON exceeds the {MAX_JSON_DEPTH}-level nesting limit")
        elif byte in (ord("}"), ord("]")):
            depth -= 1


def _unique_keys(pairs: list[tuple[str, object]]) -> dict[str, object]:
    pairs_by_key: dict[str, object] = {}
    for key, value in pairs:
        if key in pairs_by_key:
            raise ValueError("JSON objects must have unique keys")
        pairs_by_key[key] = value
    return pairs_by_key


def _reject_constant(value: str) -> Never:
    raise ValueError(f"JSON numeric constant {value} is unsupported")


def _json_bytes(value: object) -> bytes:
    return json.dumps(
        value, sort_keys=True, ensure_ascii=False, separators=(",", ":"), allow_nan=False
    ).encode("utf-8")


def write_canonical_object(value: object, *, max_bytes: int) -> bytes:
    if not isinstance(value, dict):
        raise ValueError("expected a JSON object")
    data = _json_bytes(cast(dict[str, object], value))
    check_size(data, max_bytes)
    _check_depth(data)
    return data


def read_json_object(data: bytes, *, max_bytes: int) -> dict[str, object]:
    """Read a bounded UTF-8 object before checking representation or domain fields."""
    check_size(data, max_bytes)
    _check_depth(data)
    parsed: object = json.loads(
        data.decode("utf-8"), object_pairs_hook=_unique_keys, parse_constant=_reject_constant
    )
    if not isinstance(parsed, dict):
        raise ValueError("expected a JSON object")
    return cast(dict[str, object], parsed)


def read_canonical_object(data: bytes, *, max_bytes: int) -> dict[str, object]:
    result = read_json_object(data, max_bytes=max_bytes)
    if _json_bytes(result) != data:
        raise ValueError("expected canonical UTF-8 JSON")
    return result
