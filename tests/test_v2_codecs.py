"""Wire and registry conformance exercised through the public v2 API."""

from collections.abc import Callable
from typing import cast

import pytest
from hypothesis import given
from hypothesis import strategies as st
from pydantic import BaseModel, ConfigDict, ValidationError

from continuum.v2 import (
    MAX_JSON_DEPTH,
    MAX_PAYLOAD_BYTES,
    MAX_RECORD_BYTES,
    ActionEnvelope,
    BlobRef,
    CodecError,
    CodecFailure,
    CodecRegistry,
    ComponentRef,
    DomainPayload,
    ObservationEnvelope,
    Payload,
    SchemaRef,
    WireError,
    WireFailure,
    bytes_identity,
    decode_record,
    encode_record,
    payload_identity,
    record_identity,
)

MOVE_SCHEMA = SchemaRef(namespace="example.moves", name="move", version=1)
INVOCATION = "inv_00000000000000000000000000000001"
BACKEND = bytes_identity(b"example.backend/v1")
GOLDEN_RECORD = (
    r'{"invocation_id":"inv_00000000000000000000000000000001","origin":"policy_selected",'
    r'"payload":{"json_text":"{\"distance\":2,\"label\":\"café\"}","kind":"action",'
    r'"schema_ref":{"name":"move","namespace":"example.moves","version":1}},'
    r'"record_kind":"action","schema_version":2}'
).encode()
GOLDEN_ID = "sha256:998ea0823bbe96747ea1db183e08104d0c8a553fe75272e855aeb5b7ae7df6b2"


class Move(DomainPayload):
    label: str
    distance: int


class Text(DomainPayload):
    content: str


class Permissive(DomainPayload):
    model_config = ConfigDict(extra="ignore")


class UnionKeys(DomainPayload):
    items: dict[str | int, str]


def _action(payload: Payload) -> ActionEnvelope:
    return ActionEnvelope(invocation_id=INVOCATION, origin="policy_selected", payload=payload)


def _assert_codec_error(reason: CodecFailure, operation: Callable[[], object]) -> None:
    with pytest.raises(CodecError) as caught:
        operation()
    assert caught.value.reason is reason


def test_canonical_goldens_and_identity_separation() -> None:
    registry = CodecRegistry()
    codec = registry.register("action", MOVE_SCHEMA, Move)
    move = Move(label="café", distance=2)
    payload = registry.pack(codec, move)
    record = _action(payload)

    assert payload.json_text == '{"distance":2,"label":"café"}'
    assert encode_record(record) == GOLDEN_RECORD
    assert record_identity(record) == GOLDEN_ID
    assert decode_record(ActionEnvelope, GOLDEN_RECORD) == record

    next_call = ActionEnvelope(
        invocation_id="inv_00000000000000000000000000000002",
        origin="forced_original",
        payload=payload,
    )
    assert record_identity(next_call) != GOLDEN_ID
    assert payload_identity(next_call.payload) == payload_identity(record.payload)
    assert payload_identity(payload) != bytes_identity(payload.json_text.encode("utf-8"))

    alternate_codecs = (
        registry.register("action", MOVE_SCHEMA.model_copy(update={"version": 2}), Move),
        registry.register(
            "action", MOVE_SCHEMA.model_copy(update={"namespace": "other.moves"}), Move
        ),
        registry.register("observation", MOVE_SCHEMA, Move),
    )
    for alternate in alternate_codecs:
        rebound = registry.pack(alternate, move)
        assert rebound.json_text == payload.json_text
        assert payload_identity(rebound) != payload_identity(payload)

    decomposed = registry.pack(codec, Move(label="cafe\u0301", distance=2))
    assert payload_identity(decomposed) != payload_identity(payload)


@given(label=st.text(max_size=80), distance=st.integers(min_value=-(2**63), max_value=2**63 - 1))
def test_canonical_domain_and_record_roundtrip(label: str, distance: int) -> None:
    registry = CodecRegistry()
    codec = registry.register("action", MOVE_SCHEMA, Move)
    move = Move(label=label, distance=distance)
    wire = encode_record(_action(registry.pack(codec, move)))
    decoded = decode_record(ActionEnvelope, wire)
    assert registry.unpack(codec, decoded.payload) == move
    assert encode_record(decoded) == wire


@pytest.mark.parametrize(
    "data",
    [
        b'{"a":1,"a":2}',
        b'{"a":1,"\\u0061":2}',
        b'{"a":{"k":1,"k":2}}',
        b'{"a":"\xff"}',
        b'{"a":"\\ud800"}',
        b'{"a":NaN}',
        b'{"a":Infinity}',
        b'{"a":1e999}',
        b'{"a":0 }',
        b'{"a":0,"Z":1}',
        b"[]",
    ],
)
def test_wire_refuses_malformed_and_noncanonical_json(data: bytes) -> None:
    with pytest.raises(WireError) as caught:
        decode_record(ActionEnvelope, data)
    assert caught.value.reason is WireFailure.MALFORMED


@pytest.mark.parametrize(
    ("data", "reason"),
    [
        (
            GOLDEN_RECORD.replace(b'"schema_version":2', b'"schema_version":1'),
            WireFailure.VERSION_MISMATCH,
        ),
        (
            GOLDEN_RECORD.replace(b'"schema_version":2', b'"schema_version":2.0'),
            WireFailure.VERSION_MISMATCH,
        ),
        (GOLDEN_RECORD.replace(b',"schema_version":2', b""), WireFailure.VERSION_MISMATCH),
        (
            GOLDEN_RECORD.replace(b'"record_kind":"action"', b'"record_kind":"observation"'),
            WireFailure.KIND_MISMATCH,
        ),
        (GOLDEN_RECORD.replace(b',"record_kind":"action"', b""), WireFailure.KIND_MISMATCH),
        (
            GOLDEN_RECORD.replace(b',"schema_version":2}', b',"schema_version":2,"x":0}'),
            WireFailure.MODEL_MISMATCH,
        ),
    ],
)
def test_wire_refuses_category_and_model_mismatches(data: bytes, reason: WireFailure) -> None:
    with pytest.raises(WireError) as caught:
        decode_record(ActionEnvelope, data)
    assert caught.value.reason is reason


def test_wire_refuses_a_different_expected_type_and_an_invalid_copy() -> None:
    with pytest.raises(WireError) as wrong_type:
        decode_record(ObservationEnvelope, GOLDEN_RECORD)
    assert wrong_type.value.reason is WireFailure.KIND_MISMATCH

    forged = decode_record(ActionEnvelope, GOLDEN_RECORD).model_copy(update={"origin": "wrong"})
    with pytest.raises(WireError) as invalid_copy:
        encode_record(forged)
    assert invalid_copy.value.reason is WireFailure.MODEL_MISMATCH


def test_wire_refuses_unrelated_models_even_with_matching_discriminators() -> None:
    class Unrelated(BaseModel):
        record_kind: str = "action"
        schema_version: int = 2

    expected_type = cast(type[ActionEnvelope], Unrelated)
    for operation in (
        lambda: encode_record(cast(ActionEnvelope, Unrelated())),
        lambda: decode_record(expected_type, b'{"record_kind":"action","schema_version":2}'),
    ):
        with pytest.raises(WireError) as caught:
            operation()
        assert caught.value.reason is WireFailure.MODEL_MISMATCH


def test_wire_refuses_mutable_byte_buffers() -> None:
    with pytest.raises(WireError) as caught:
        decode_record(ActionEnvelope, cast(bytes, bytearray(GOLDEN_RECORD)))
    assert caught.value.reason is WireFailure.MALFORMED


@pytest.mark.parametrize(
    "data",
    [
        b'{"a":' + b"[" * MAX_JSON_DEPTH + b"0" + b"]" * MAX_JSON_DEPTH + b"}",
        b" " * (MAX_RECORD_BYTES + 1),
    ],
    ids=("nesting", "bytes"),
)
def test_record_limits(data: bytes) -> None:
    with pytest.raises(WireError) as caught:
        decode_record(ActionEnvelope, data)
    assert caught.value.reason is WireFailure.LIMIT


def test_payload_limits_count_utf8_bytes_and_structure_only() -> None:
    registry = CodecRegistry()
    codec = registry.register("action", MOVE_SCHEMA, Text)
    bracket_text = '\\"' + "[" * (MAX_JSON_DEPTH * 2) + "}"
    assert registry.unpack(codec, registry.pack(codec, Text(content=bracket_text))) == Text(
        content=bracket_text
    )
    remaining_bytes = MAX_PAYLOAD_BYTES - len(b'{"content":""}')
    content = "é" * (remaining_bytes // 2) + "x" * (remaining_bytes % 2)
    bounded = registry.pack(codec, Text(content=content))
    assert len(bounded.json_text.encode("utf-8")) == MAX_PAYLOAD_BYTES
    _assert_codec_error(
        CodecFailure.LIMIT, lambda: registry.pack(codec, Text(content=content + "x"))
    )
    with pytest.raises(ValidationError):
        Payload(kind="action", schema_ref=MOVE_SCHEMA, json_text=bounded.json_text[:-2] + 'x"}')


def test_registry_errors_are_explicit_and_handles_do_not_cross_registries() -> None:
    registry = CodecRegistry()
    codec = registry.register("action", MOVE_SCHEMA, Move)
    payload = registry.pack(codec, Move(label="R", distance=2))
    _assert_codec_error(
        CodecFailure.DUPLICATE_CODEC, lambda: registry.register("action", MOVE_SCHEMA, Text)
    )
    _assert_codec_error(
        CodecFailure.INVALID_CODEC, lambda: registry.register("component", MOVE_SCHEMA, Permissive)
    )
    another = CodecRegistry()
    foreign = another.register("action", MOVE_SCHEMA, Move)
    _assert_codec_error(CodecFailure.UNKNOWN_CODEC, lambda: another.unpack(codec, payload))
    _assert_codec_error(CodecFailure.UNKNOWN_CODEC, lambda: registry.unpack(foreign, payload))

    incompatible = (
        (CodecFailure.KIND_MISMATCH, registry.register("observation", MOVE_SCHEMA, Text)),
        (
            CodecFailure.SCHEMA_MISMATCH,
            registry.register(
                "action", SchemaRef(namespace="example.shelves", name="move", version=1), Text
            ),
        ),
        (
            CodecFailure.VERSION_MISMATCH,
            registry.register(
                "action", SchemaRef(namespace="example.moves", name="move", version=2), Text
            ),
        ),
    )
    for reason, expected in incompatible:
        with pytest.raises(CodecError) as caught:
            registry.unpack(expected, payload)
        assert caught.value.reason is reason


@pytest.mark.parametrize(
    "inner",
    [
        '{"distance":true,"label":"R"}',
        '{"distance":"2","label":"R"}',
        '{"distance":2,"label":"R","unknown":0}',
    ],
)
def test_payload_models_reject_coercion_unknown_fields_and_bypasses(inner: str) -> None:
    registry = CodecRegistry()
    codec = registry.register("action", MOVE_SCHEMA, Move)
    payload = Payload(kind="action", schema_ref=MOVE_SCHEMA, json_text=inner)
    _assert_codec_error(CodecFailure.INVALID_PAYLOAD, lambda: registry.unpack(codec, payload))
    forged = Move.model_construct(distance="2", label="R")
    _assert_codec_error(CodecFailure.INVALID_PAYLOAD, lambda: registry.pack(codec, forged))


def test_pack_refuses_model_values_that_json_would_silently_change() -> None:
    registry = CodecRegistry()
    codec = registry.register("action", MOVE_SCHEMA, UnionKeys)
    integer_key = UnionKeys(items={1: "value"})
    string_key = UnionKeys(items={"1": "value"})
    assert registry.unpack(codec, registry.pack(codec, string_key)) == string_key
    _assert_codec_error(CodecFailure.INVALID_PAYLOAD, lambda: registry.pack(codec, integer_key))


def test_component_requires_exact_binding_and_verifies_bytes_before_model() -> None:
    registry = CodecRegistry()
    component = registry.register("component", MOVE_SCHEMA, Move)
    action = registry.register("action", MOVE_SCHEMA, Move)
    move = Move(distance=2, label="R")
    reference, data = registry.pack_component(
        component, move, component_id="counter", backend_fingerprint=BACKEND
    )

    def restore(ref: ComponentRef, data: bytes, fingerprint: str = BACKEND) -> Move:
        return registry.unpack_component(
            component, ref, data, component_id="counter", backend_fingerprint=fingerprint
        )

    assert reference.artifact.size == len(data)
    assert reference.artifact.digest == bytes_identity(data)
    assert restore(decode_record(ComponentRef, encode_record(reference)), data) == move
    _assert_codec_error(
        CodecFailure.KIND_MISMATCH,
        lambda: registry.unpack_component(
            action, reference, data, component_id="counter", backend_fingerprint=BACKEND
        ),
    )
    _assert_codec_error(
        CodecFailure.COMPONENT_MISMATCH,
        lambda: restore(reference.model_copy(update={"component_id": "other"}), data),
    )
    _assert_codec_error(
        CodecFailure.COMPONENT_MISMATCH,
        lambda: restore(reference, data, bytes_identity(b"wrong backend")),
    )
    _assert_codec_error(CodecFailure.SIZE_MISMATCH, lambda: restore(reference, data + b"!"))
    _assert_codec_error(CodecFailure.DIGEST_MISMATCH, lambda: restore(reference, b"!" + data[1:]))
    _assert_codec_error(
        CodecFailure.LIMIT, lambda: restore(reference, b"!" * (MAX_PAYLOAD_BYTES + 1))
    )
    _assert_codec_error(
        CodecFailure.INVALID_PAYLOAD, lambda: restore(reference, cast(bytes, bytearray(data)))
    )

    duplicate = b'{"distance":2,"distance":3,"label":"R"}'
    with_duplicate = reference.model_copy(
        update={"artifact": BlobRef(digest=bytes_identity(duplicate), size=len(duplicate))}
    )
    _assert_codec_error(CodecFailure.INVALID_PAYLOAD, lambda: restore(with_duplicate, duplicate))
