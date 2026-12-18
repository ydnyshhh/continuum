"""Typed public fixtures for the registered Prime development canary."""

from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from types import MappingProxyType
from typing import Annotated, Literal, cast

from pydantic import ConfigDict, Field, ValidationInfo, model_validator

from ..core.errors import ArtifactIntegrityError, CapabilityError, ConfigError
from ..execution import ComponentSlot, Deadline, Domain, Evaluator, Participant, ParticipantFactory
from ..integrations.structured_provider import ToolRegistry
from ..integrations.swg_visible import (
    ReadVisibleAsset,
    VisibleTaskDomain,
    VisibleTaskEvaluator,
    load_visible_task,
)
from ..v2 import (
    CodecRegistry,
    DomainPayload,
    EvaluationResult,
    EvaluatorDescriptor,
    ImplementationRef,
    Invalid,
    InvalidReason,
    ObservationStatus,
    Payload,
    ScalarDescriptor,
    SchemaRef,
    Scored,
    bytes_identity,
    decode_record,
    encode_record,
)
from ..v2.records import V2Record

type CanaryRoot = Literal["development-calculator", "development-record-lookup"]
type _Register = Literal["a", "b", "c"]
type _Operand = Annotated[int, Field(ge=-1_000_000, le=1_000_000)]
type _Value = Annotated[int, Field(ge=-2_000_000, le=2_000_000)]

_REGISTER_ORDER: tuple[_Register, ...] = ("a", "b", "c")
_REGISTERS: Mapping[_Register, int] = MappingProxyType({"a": 17, "b": 8, "c": 3})
_CALCULATOR_INSTRUCTION = (
    "The fixed registers are a=17, b=8, and c=3. Submit the exact integer a + b - c. "
    "Use lookup to read a register, calculate for bounded integer addition or subtraction, "
    "and submit to record the final integer. Choose one tool per reply."
)
_SWG_MANIFEST = "sha256:5f1012ddf485d657dfbb8795c4505926307c0814572b3b3de19775b16024c566"
_SWG_ASSET_ORDER = (
    "data/inventory.csv",
    "data/restocks.csv",
    "data/warehouse_aliases.json",
)
_SWG_INSTRUCTION = (
    "Reconcile the supplier restock summary. Use read_visible_asset to read data/inventory.csv, "
    "data/restocks.csv, and data/warehouse_aliases.json. Normalize warehouse "
    "codes by trimming whitespace and comparing case-insensitively using the alias map. Include "
    "only active inventory rows. For each warehouse, count its active SKUs and total their units "
    "on hand plus pending units matched by SKU and canonical warehouse. Submit the rows in "
    "canonical warehouse name order using submit_restock_summary. Choose one tool per reply."
)
_STATE_COMPONENT = "calculator-state"


def _calculator_schema(name: str) -> SchemaRef:
    return SchemaRef(namespace="continuum.canary.calculator", name=name, version=1)


class _Lookup(DomainPayload):
    model_config = ConfigDict(serialize_by_alias=True, validate_by_name=True)
    register_name: _Register = Field(alias="register")

    @model_validator(mode="before")
    @classmethod
    def _require_wire_name(cls, value: object, info: ValidationInfo) -> object:
        if not isinstance(value, dict):
            return value
        arguments = cast(dict[object, object], value)
        if info.mode == "json" and "register_name" in arguments:
            raise ValueError("lookup arguments require the declared register field")
        return arguments


class _Calculate(DomainPayload):
    operator: Literal["add", "subtract"]
    left: _Operand
    right: _Operand


class _Submit(DomainPayload):
    value: _Value


class _Number(DomainPayload):
    value: _Value


class _Accepted(DomainPayload):
    accepted: Literal[True] = True


class _CalculatorState(V2Record):
    record_kind: Literal["prime-canary-calculator-state"] = "prime-canary-calculator-state"
    seed: Literal[713] = 713
    registers: tuple[_Operand, _Operand, _Operand] = (
        _REGISTERS["a"],
        _REGISTERS["b"],
        _REGISTERS["c"],
    )
    submission: _Value | None = None


_INITIAL = _CalculatorState()
_CALCULATOR_ID = bytes_identity(encode_record(_INITIAL))


def _decode_state(data: bytes) -> _CalculatorState:
    state = decode_record(_CalculatorState, data)
    if state.registers != _INITIAL.registers:
        raise ArtifactIntegrityError("calculator state changes the registered public inputs")
    return state


class _CalculatorParticipant:
    def __init__(self, state: _CalculatorState) -> None:
        self.state = state
        self._paused = False

    def quiesce(self, deadline: Deadline, /) -> None:
        deadline.check()
        self._paused = True

    def capture(self, deadline: Deadline, /) -> bytes:
        deadline.check()
        if not self._paused:
            raise CapabilityError("calculator capture requires a stopped barrier")
        return encode_record(self.state)

    def resume(self) -> None:
        self._paused = False

    def close(self) -> None:
        pass

    def submit(self, value: int) -> None:
        if self._paused or self.state.submission is not None:
            raise CapabilityError("calculator cannot accept a submission in this state")
        self.state = _CalculatorState(submission=value)


class _CalculatorFactory:
    slot = ComponentSlot(
        component_id=_STATE_COMPONENT,
        schema_ref=_calculator_schema("state"),
        backend_fingerprint=bytes_identity(b"prime-canary-calculator-buffer-v1"),
    )

    def prepare(self, data: bytes | None, deadline: Deadline, /) -> _CalculatorParticipant:
        deadline.check()
        return _CalculatorParticipant(_INITIAL if data is None else _decode_state(data))


def _calculator_part(parts: Mapping[str, Participant]) -> _CalculatorParticipant:
    part = parts.get(_STATE_COMPONENT)
    if not isinstance(part, _CalculatorParticipant):
        raise ArtifactIntegrityError("calculator has an incompatible state participant")
    return part


class _CalculatorDomain:
    identity = ImplementationRef(
        implementation=_calculator_schema("bounded-integer-arithmetic"),
        configuration_digest=_CALCULATOR_ID,
    )
    participants: tuple[ParticipantFactory, ...] = (_CalculatorFactory(),)

    def __init__(self) -> None:
        self.codecs = CodecRegistry()
        self.lookup = self.codecs.register("action", _calculator_schema("lookup"), _Lookup)
        self.calculate = self.codecs.register("action", _calculator_schema("calculate"), _Calculate)
        self.submit = self.codecs.register("action", _calculator_schema("submit"), _Submit)
        self._number = self.codecs.register("observation", _calculator_schema("number"), _Number)
        self._accepted = self.codecs.register(
            "observation", _calculator_schema("accepted"), _Accepted
        )

    def _action(self, action: Payload) -> _Lookup | _Calculate | _Submit:
        if action.schema_ref == self.lookup.schema:
            return self.codecs.unpack(self.lookup, action)
        if action.schema_ref == self.calculate.schema:
            return self.codecs.unpack(self.calculate, action)
        return self.codecs.unpack(self.submit, action)

    def validate_action(self, action: Payload, /) -> None:
        self._action(action)

    def validate_observation(self, observation: Payload, /) -> None:
        if observation.schema_ref == self._number.schema:
            self.codecs.unpack(self._number, observation)
        else:
            self.codecs.unpack(self._accepted, observation)

    def apply(
        self, parts: Mapping[str, Participant], action: Payload, deadline: Deadline, /
    ) -> tuple[ObservationStatus, Payload]:
        deadline.check()
        part = _calculator_part(parts)
        selected = self._action(action)
        if isinstance(selected, _Submit):
            part.submit(selected.value)
            return "ok", self.codecs.pack(self._accepted, _Accepted())
        if isinstance(selected, _Lookup):
            value = _REGISTERS[selected.register_name]
        elif selected.operator == "add":
            value = selected.left + selected.right
        else:
            value = selected.left - selected.right
        return "ok", self.codecs.pack(self._number, _Number(value=value))

    def terminal(self, parts: Mapping[str, Participant], /) -> bool:
        return _calculator_part(parts).state.submission is not None

    def probe(self, parts: Mapping[str, Participant], deadline: Deadline, /) -> Mapping[str, bytes]:
        deadline.check()
        state = _calculator_part(parts).state
        return {"calculator-state-digest": bytes_identity(encode_record(state)).encode("ascii")}


class _CalculatorEvaluator:
    descriptor = EvaluatorDescriptor(
        identity=ImplementationRef(
            implementation=_calculator_schema("frozen-exact-integer"),
            configuration_digest=_CALCULATOR_ID,
        ),
        scalar=ScalarDescriptor(
            name="exact_match", unit="fraction", direction="maximize", lower=0, upper=1
        ),
    )

    def score(self, components: Mapping[str, bytes], /) -> EvaluationResult:
        if set(components) != {_STATE_COMPONENT}:
            return Invalid(reason=InvalidReason.INVALID_ARTIFACT)
        try:
            state = _decode_state(components[_STATE_COMPONENT])
        except ArtifactIntegrityError:
            return Invalid(reason=InvalidReason.INVALID_ARTIFACT)
        a, b, c = _INITIAL.registers
        correct = state.submission == a + b - c
        return Scored(scalar=float(correct), success=correct)


@dataclass(frozen=True, slots=True)
class CanaryTask:
    root: CanaryRoot
    domain: Domain
    tools: ToolRegistry
    evaluator: Evaluator
    instruction: str
    _public_candidates: tuple[Payload, ...]

    def first_alternative(self, original: Payload | None, deadline: Deadline) -> Payload | None:
        """Select the first distinct public action, or leave a missing proposal unbound."""
        deadline.check()
        if original is None:
            return None
        self.domain.validate_action(original)
        candidate = next((action for action in self._public_candidates if action != original), None)
        if candidate is not None:
            self.domain.validate_action(candidate)
        return candidate

    def reviewed_alternative(
        self, original: Payload, deadline: Deadline
    ) -> tuple[Literal["terminal_submission", "no_alternative", "eligible"], Payload | None]:
        """Interpret a visible proposal using the fixed intervention menu."""
        deadline.check()
        terminal, candidates = self.reviewed_menu()
        self.domain.validate_action(original)
        if original.schema_ref == terminal:
            return "terminal_submission", None
        candidate = next((action for action in candidates if action != original), None)
        if candidate is None:
            return "no_alternative", None
        self.domain.validate_action(candidate)
        deadline.check()
        return "eligible", candidate

    def reviewed_menu(self) -> tuple[SchemaRef, tuple[Payload, ...]]:
        """Return the final action schema and ordered public replacements."""
        domain = self.domain
        if (
            self.root == "development-calculator"
            and type(domain) is _CalculatorDomain
            and type(self.evaluator) is _CalculatorEvaluator
            and self.instruction == _CALCULATOR_INSTRUCTION
        ):
            terminal = domain.submit.schema
            candidates = tuple(
                domain.codecs.pack(domain.lookup, _Lookup(register=register))
                for register in _REGISTER_ORDER
            )
        elif (
            self.root == "development-record-lookup"
            and type(domain) is VisibleTaskDomain
            and domain.identity.configuration_digest == _SWG_MANIFEST
            and type(self.evaluator) is VisibleTaskEvaluator
            and self.instruction == _SWG_INSTRUCTION
        ):
            terminal = domain.restock.schema
            candidates = tuple(
                domain.codecs.pack(domain.read, ReadVisibleAsset(path=path))
                for path in _SWG_ASSET_ORDER
            )
        else:
            raise ArtifactIntegrityError("unexpected domain in reviewed canary selection")
        return terminal, candidates


def load_canary_task(root: str, *, swg_directory: Path | None = None) -> CanaryTask:
    """Load the registered task from its public definition and caller-pinned fixture archive."""
    if root == "development-calculator":
        domain = _CalculatorDomain()
        tools = ToolRegistry(domain.codecs)
        tools.register("lookup", domain.lookup, description="Read a fixed calculator register.")
        tools.register(
            "calculate", domain.calculate, description="Add or subtract bounded integers."
        )
        tools.register("submit", domain.submit, description="Submit the final integer.")
        candidates = tuple(
            domain.codecs.pack(domain.lookup, _Lookup(register=register))
            for register in _REGISTER_ORDER
        )
        return CanaryTask(
            root, domain, tools, _CalculatorEvaluator(), _CALCULATOR_INSTRUCTION, candidates
        )
    if root == "development-record-lookup":
        if swg_directory is None:
            raise ConfigError("the record-lookup task requires the verified SWG tabular directory")
        task = load_visible_task(swg_directory, _SWG_MANIFEST)
        visible = VisibleTaskDomain(task)
        tools = ToolRegistry(visible.codecs)
        tools.register("read_visible_asset", visible.read, description="Read one allowlisted file.")
        tools.register(
            "submit_restock_summary", visible.restock, description="Submit sorted warehouse totals."
        )
        candidates = tuple(
            visible.codecs.pack(visible.read, ReadVisibleAsset(path=asset.path))
            for asset in task.manifest.assets
        )
        return CanaryTask(
            root, visible, tools, VisibleTaskEvaluator(task, visible), _SWG_INSTRUCTION, candidates
        )
    raise ConfigError("unknown Prime development canary task")
