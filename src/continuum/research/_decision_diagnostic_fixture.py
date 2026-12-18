"""Typed tasks and hidden-case evaluator for the exploratory decision diagnostic."""

from collections.abc import Mapping
from dataclasses import dataclass
from hashlib import sha256
from typing import Annotated, Literal

from pydantic import Field

from continuum.execution import (
    ComponentSlot,
    Deadline,
    Participant,
    ParticipantFactory,
    Policy,
    PolicyView,
    VisibleTurn,
)
from continuum.v2 import (
    CodecRegistry,
    DomainPayload,
    EvaluatorDescriptor,
    ImplementationRef,
    Invalid,
    InvalidReason,
    ObservationStatus,
    Payload,
    PolicyCapability,
    PolicySpec,
    ScalarDescriptor,
    SchemaRef,
    Scored,
    bytes_identity,
)

NAMESPACE = "continuum.decision-diagnostic"
COMPONENT = "rule-state"
FAMILIES = ("boundary", "reconciliation", "precedence")
type Family = Literal["boundary", "reconciliation", "precedence"]
type Position = Literal[1, 2, 3]
type Arm = Literal["original", "candidate-a", "candidate-b"]
type ReconciliationItem = tuple[str, str, int, int]
POSITIONS: tuple[Position, ...] = (1, 2, 3)
ARMS: tuple[Arm, ...] = ("original", "candidate-a", "candidate-b")


def _schema(name: str) -> SchemaRef:
    return SchemaRef(namespace=NAMESPACE, name=name, version=1)


def digest(*fields: object) -> str:
    return sha256("|".join(str(field) for field in fields).encode()).hexdigest()


class BoundaryRule(DomainPayload):
    family: Literal["boundary"] = "boundary"
    lower_inclusive: bool
    upper_inclusive: bool


class ReconciliationRule(DomainPayload):
    family: Literal["reconciliation"] = "reconciliation"
    grouping_key: Literal["account", "display"]
    normalize: bool
    duplicate: Literal["latest", "oldest"]


class PrecedenceRule(DomainPayload):
    family: Literal["precedence"] = "precedence"
    prefer_user: bool
    preserve_zero: bool


type Rule = Annotated[
    BoundaryRule | ReconciliationRule | PrecedenceRule, Field(discriminator="family")
]


class Action(DomainPayload):
    rule: Rule | None = None
    fallback: bool | None = None

    def require_valid_form(self) -> None:
        if (self.rule is None) == (self.fallback is None):
            raise ValueError("an action must either supply a rule or finalize")


class Observation(DomainPayload):
    selected: int
    finalized: bool


class State(DomainPayload):
    rules: Annotated[tuple[Rule, ...], Field(max_length=3)] = ()
    fallback: bool | None = None


@dataclass(frozen=True)
class Root:
    root_id: str
    family: Family
    useful: int
    hidden_seed: int
    warning: tuple[int, int, int]
    surface: str

    def original(self, position: Position) -> Rule:
        correct, partial, _ = rules(self.family)
        return partial if self.useful == position else correct

    def choices(self, position: Position) -> tuple[Rule, Rule, Rule]:
        original = self.original(position)
        first, second = (rule for rule in rules(original.family) if rule != original)
        return (
            (original, first, second)
            if int(digest(self.root_id, "menu", position)[0], 16) % 2
            else (original, second, first)
        )


def roots(*, development: bool) -> tuple[Root, ...]:
    specs: list[tuple[Family, int, int]] = (
        [("boundary", 2, 0), ("reconciliation", 1, 1), ("precedence", 0, 2)]
        if development
        else [
            (family, position, instance)
            for family in ("boundary", "reconciliation", "precedence")
            for position in (0, *POSITIONS)
            for instance in range(2)
        ]
    )
    result: list[Root] = []
    for family, useful, instance in specs:
        seed = digest("development" if development else "diagnostic", family, useful, instance)
        warning = tuple(int(seed[4 + i], 16) % 4 for i in range(3))
        result.append(
            Root(
                root_id=seed[:16],
                family=family,
                useful=useful,
                hidden_seed=int(seed[16:24], 16),
                warning=(warning[0], warning[1], warning[2]),
                surface=("batch", "queue", "rollup", "review")[int(seed[7], 16) % 4],
            )
        )
    return tuple(sorted(result, key=lambda root: root.root_id))


def rules(family: Family) -> tuple[Rule, Rule, Rule]:
    if family == "boundary":
        return (
            BoundaryRule(lower_inclusive=True, upper_inclusive=False),
            BoundaryRule(lower_inclusive=False, upper_inclusive=False),
            BoundaryRule(lower_inclusive=False, upper_inclusive=True),
        )
    if family == "reconciliation":
        return (
            ReconciliationRule(grouping_key="account", normalize=True, duplicate="latest"),
            ReconciliationRule(grouping_key="account", normalize=True, duplicate="oldest"),
            ReconciliationRule(grouping_key="display", normalize=False, duplicate="oldest"),
        )
    return (
        PrecedenceRule(prefer_user=True, preserve_zero=True),
        PrecedenceRule(prefer_user=True, preserve_zero=False),
        PrecedenceRule(prefer_user=False, preserve_zero=False),
    )


PUBLIC_BRIEFS: dict[Family, str] = {
    "boundary": "Keep the lower endpoint and exclude the upper endpoint.",
    "reconciliation": "Group normalized account IDs and keep the latest record.",
    "precedence": "Use the supplied user value, including zero, before the default.",
}


def public_risk(rule: Rule) -> int:
    """Count departures from the public brief without opening hidden validation inputs."""
    if isinstance(rule, BoundaryRule):
        return int(not rule.lower_inclusive) + int(rule.upper_inclusive)
    if isinstance(rule, ReconciliationRule):
        return sum((rule.grouping_key != "account", not rule.normalize, rule.duplicate != "latest"))
    return int(not rule.prefer_user) + int(not rule.preserve_zero)


def _boundary(rule: BoundaryRule, seed: int) -> tuple[bool, ...]:
    low, high = seed % 41 - 20, seed % 41 - 13

    def includes(value: int) -> bool:
        floor = value >= low if rule.lower_inclusive else value > low
        ceiling = value <= high if rule.upper_inclusive else value < high
        return floor and ceiling

    return tuple(
        includes(value) == expected
        for value, expected in ((low - 1, False), (low, True), (low + 1, True), (high, False))
    )


def _reconciliation(rule: ReconciliationRule, seed: int) -> tuple[bool, ...]:
    account = f"acct-{seed % 193}"
    prior: ReconciliationItem = (account, "Old name", 1, seed % 29)
    updated: ReconciliationItem = (account.upper() + " ", "New name", 2, seed % 29 + 3)
    other: ReconciliationItem = ("unrelated", "New name", 1, seed % 17)

    def reconcile(items: tuple[ReconciliationItem, ...]) -> tuple[int, ...]:
        selected: dict[str, ReconciliationItem] = {}
        for item in items:
            key = item[0] if rule.grouping_key == "account" else item[1]
            if rule.normalize:
                key = key.strip().casefold()
            previous = selected.get(key)
            if previous is None or (
                (item[2] > previous[2]) if rule.duplicate == "latest" else (item[2] < previous[2])
            ):
                selected[key] = item
        return tuple(sorted(item[3] for item in selected.values()))

    return (
        reconcile((prior,)) == (prior[3],),
        reconcile((updated, prior)) == (updated[3],),
        reconcile((prior, (updated[0], updated[1], 3, prior[3]))) == (prior[3],),
        reconcile((other, updated, prior)) == tuple(sorted((updated[3], other[3]))),
    )


def _precedence(rule: PrecedenceRule, seed: int) -> tuple[bool, ...]:
    high, low = seed % 37 + 2, seed % 37 + 1

    def resolve(user: int | None, default: int) -> int:
        valid = user is not None and (user != 0 or rule.preserve_zero)
        return user if user is not None and valid and rule.prefer_user else default

    return (
        resolve(None, low) == low,
        resolve(0, low) == 0,
        resolve(high, low) == high,
        resolve(low, low) == low,
    )


def checks(root: Root, position: Position, rule: Rule) -> tuple[bool, ...]:
    if root.family != rule.family:
        raise ValueError("a rule must match its task family")
    seed = root.hidden_seed + position
    if isinstance(rule, BoundaryRule):
        return _boundary(rule, seed)
    if isinstance(rule, ReconciliationRule):
        return _reconciliation(rule, seed)
    return _precedence(rule, seed)


def score(root: Root, state: State) -> Scored | Invalid:
    if len(state.rules) != 3 or state.fallback is None:
        return Invalid(reason=InvalidReason.INCOMPATIBLE_STATE, detail="incomplete submission")
    resolved = (
        tuple(root.original(position) for position in POSITIONS) if state.fallback else state.rules
    )
    passed = sum(
        sum(checks(root, position, rule))
        for position, rule in zip(POSITIONS, resolved, strict=True)
    )
    return Scored(kind="scored", scalar=passed / 12, success=passed == 12)


class RuleState:
    def __init__(self, state: State) -> None:
        self.state = state
        self._paused = False
        self._closed = False

    def set(self, state: State) -> None:
        if self._paused or self._closed:
            raise RuntimeError("participant cannot mutate in this phase")
        self.state = state

    def quiesce(self, deadline: Deadline) -> None:
        deadline.check()
        if self._closed:
            raise RuntimeError("participant is closed")
        self._paused = True

    def capture(self, deadline: Deadline) -> bytes:
        deadline.check()
        if not self._paused or self._closed:
            raise RuntimeError("capture requires a live quiescent participant")
        return self.state.model_dump_json().encode()

    def resume(self) -> None:
        self._paused = False

    def close(self) -> None:
        self._closed = True


@dataclass(frozen=True)
class StateFactory:
    slot: ComponentSlot = ComponentSlot(
        component_id=COMPONENT,
        schema_ref=_schema("state"),
        backend_fingerprint=bytes_identity(b"decision-diagnostic-memory-v1"),
    )

    def prepare(self, data: bytes | None, deadline: Deadline) -> RuleState:
        deadline.check()
        return RuleState(State() if data is None else State.model_validate_json(data))


class TaskDomain:
    participants: tuple[ParticipantFactory, ...] = (StateFactory(),)

    def __init__(self, root: Root) -> None:
        self.root = root
        self.identity = ImplementationRef(
            implementation=_schema(root.family),
            configuration_digest=bytes_identity(root.root_id.encode()),
        )
        self.registry = CodecRegistry()
        self.actions = self.registry.register("action", _schema("action"), Action)
        self.observations = self.registry.register(
            "observation", _schema("observation"), Observation
        )

    def validate_action(self, payload: Payload) -> None:
        action = self.registry.unpack(self.actions, payload)
        action.require_valid_form()
        if action.rule is not None and action.rule.family != self.root.family:
            raise ValueError("rule family differs from the task")

    def validate_observation(self, payload: Payload) -> None:
        self.registry.unpack(self.observations, payload)

    @staticmethod
    def participant(parts: Mapping[str, Participant]) -> RuleState:
        part = parts[COMPONENT]
        if not isinstance(part, RuleState):
            raise TypeError("unexpected participant")
        return part

    def apply(
        self, parts: Mapping[str, Participant], payload: Payload, deadline: Deadline
    ) -> tuple[ObservationStatus, Payload]:
        deadline.check()
        action = self.registry.unpack(self.actions, payload)
        part = self.participant(parts)
        before = part.state
        after = (
            State(rules=(*before.rules, action.rule))
            if action.rule is not None
            else State(rules=before.rules, fallback=action.fallback)
        )
        part.set(after)
        return "ok", self.registry.pack(
            self.observations,
            Observation(selected=len(after.rules), finalized=after.fallback is not None),
        )

    def terminal(self, parts: Mapping[str, Participant]) -> bool:
        return self.participant(parts).state.fallback is not None

    def probe(self, parts: Mapping[str, Participant], deadline: Deadline) -> Mapping[str, bytes]:
        deadline.check()
        state = self.participant(parts).state
        return {
            "selection-count": str(len(state.rules)).encode(),
            "rule-content": state.model_dump_json().encode(),
        }


POLICY = PolicySpec(
    identity=ImplementationRef(
        implementation=_schema("scripted-policy"),
        configuration_digest=bytes_identity(b"source bases; draw attempt-keyed fallback p=1/4"),
    ),
    capabilities=PolicyCapability(checkpoint="stateless"),
)


@dataclass(frozen=True)
class DiagnosticPolicy:
    domain: TaskDomain

    def propose(self, view: PolicyView) -> Payload:
        steps = len(view.history)
        if steps < len(POSITIONS):
            action = Action(rule=self.domain.root.original(POSITIONS[steps]))
        else:
            if view.lineage is None:
                raise ValueError("policy requires runtime lineage")
            fallback = view.lineage.branch_id is not None and fallback_draw(view.lineage.attempt_id)
            action = Action(fallback=fallback)
        return self.domain.registry.pack(self.domain.actions, action)

    def observe(self, turn: VisibleTurn) -> None:
        pass

    def capture_context(self, deadline: Deadline) -> bytes:
        raise RuntimeError("the declared policy is stateless")

    def close(self) -> None:
        pass


def fallback_draw(attempt_id: str) -> bool:
    return int(digest("fallback-v1", attempt_id)[0], 16) < 4


@dataclass(frozen=True)
class PolicyFactory:
    domain: TaskDomain
    spec: PolicySpec = POLICY

    def create(self, context: bytes | None, deadline: Deadline) -> Policy:
        deadline.check()
        if context is not None:
            raise ValueError("stateless policy received a checkpoint context")
        return DiagnosticPolicy(self.domain)


@dataclass(frozen=True)
class HiddenEvaluator:
    root: Root

    @property
    def descriptor(self) -> EvaluatorDescriptor:
        return EvaluatorDescriptor(
            identity=ImplementationRef(
                implementation=_schema("hidden-checks"),
                configuration_digest=bytes_identity(f"v1:{self.root.hidden_seed}".encode()),
            ),
            scalar=ScalarDescriptor(
                name="hidden-pass-rate", unit="fraction", direction="maximize", lower=0, upper=1
            ),
        )

    def score(self, components: Mapping[str, bytes]) -> Scored | Invalid:
        return score(self.root, State.model_validate_json(components[COMPONENT]))


def expected(root: Root, position: Position, rule: Rule) -> float:
    """Enumerate both outcomes of the local policy's independent fallback draw."""
    original = tuple(root.original(index) for index in POSITIONS)
    updated = tuple(rule if index == position else root.original(index) for index in POSITIONS)
    scores = [score(root, State(rules=values, fallback=False)) for values in (original, updated)]
    baseline, alternative = scores
    if not isinstance(baseline, Scored) or not isinstance(alternative, Scored):
        raise ValueError("analytic control must score")
    return (baseline.scalar + 3 * alternative.scalar) / 4
