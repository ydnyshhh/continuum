from typing import Annotated, Literal, Self

from pydantic import (
    BaseModel,
    BeforeValidator,
    ConfigDict,
    Field,
    StringConstraints,
    field_validator,
    model_validator,
)

Digest = Annotated[str, StringConstraints(pattern=r"^sha256:[0-9a-f]{64}$")]
RunId = Annotated[str, StringConstraints(pattern=r"^exp_[0-9a-f]{32}$")]
AttemptId = Annotated[str, StringConstraints(pattern=r"^att_[0-9a-f]{32}$")]
Name = Annotated[str, StringConstraints(pattern=r"^[a-z][a-z0-9_-]{0,63}$")]
Text = Annotated[str, StringConstraints(min_length=1, max_length=4096)]
Positive = Annotated[int, Field(ge=1)]


def strict_integer(value: object) -> int:
    if type(value) is not int:
        raise ValueError("expected an integer")
    return value


Reward = Annotated[Literal[0, 1], BeforeValidator(strict_integer)]
Boundary = Literal[
    "before_action", "after_action", "turn_boundary", "user_approval_boundary", "quiescent_custom"
]
Component = Literal["logical", "workspace", "agent_context", "budget", "process_memory"]
Origin = Literal["policy_selected", "forced_original", "forced_alternative", "forced_noop"]
TerminalReason = Literal["submitted", "budget_exhausted"]


class Record(BaseModel):
    model_config = ConfigDict(
        strict=True, frozen=True, extra="forbid", revalidate_instances="always"
    )


class VersionedRecord(Record):
    schema_version: Literal[1] = 1

    @field_validator("schema_version", mode="before")
    @classmethod
    def strict_version(cls, value: object) -> int:
        return strict_integer(value)


class Identity(Record):
    name: Name
    version: Positive


class Action(Record):
    kind: Literal["inspect", "write_report", "submit", "noop"]
    method: Literal["count", "sum"] | None = None

    @model_validator(mode="after")
    def method_matches_kind(self) -> Self:
        if (self.kind == "write_report") != (self.method is not None):
            raise ValueError("only write_report requires a method")
        return self


class Receipt(Record):
    action: Action
    origin: Origin
    observation: Text

    @model_validator(mode="after")
    def origin_matches_control(self) -> Self:
        if self.origin == "forced_noop" and self.action.kind != "noop":
            raise ValueError("a forced no-op must use the noop action")
        return self


class Transcript(VersionedRecord):
    instruction: Text
    receipts: Annotated[tuple[Receipt, ...], Field(max_length=64)] = ()


class Budget(VersionedRecord):
    remaining_actions: Annotated[int, Field(ge=0, le=64)]


class PolicyView(Record):
    transcript: Transcript
    budget: Budget

    @model_validator(mode="after")
    def bounded_total(self) -> Self:
        if len(self.transcript.receipts) + self.budget.remaining_actions > 64:
            raise ValueError("prefix and remaining budget exceed the fixture action limit")
        return self


class Decision(VersionedRecord):
    boundary: Boundary = "before_action"
    action: Action
    generation: Annotated[int, Field(ge=0, le=64)]
    origin: Literal["policy_selected"] = "policy_selected"


class Capabilities(Record):
    backend: Identity
    capture_method: Literal["logical_serialized", "filesystem"]
    components: tuple[Literal["logical", "workspace"], ...]
    granularity: Literal["before_action"] = "before_action"
    restore_guarantee: Literal["declared_equality"] = "declared_equality"
    external_effects: Literal["fixture_only"] = "fixture_only"


class CaptureRequest(Record):
    required: Annotated[tuple[Component, ...], Field(min_length=1, max_length=5)]

    @model_validator(mode="after")
    def unique_components(self) -> Self:
        if len(set(self.required)) != len(self.required):
            raise ValueError("capture components must be unique")
        return self


class LogicalFragment(VersionedRecord):
    kind: Literal["logical"] = "logical"
    backend: Identity
    quantities: Annotated[
        tuple[Annotated[int, Field(ge=0, le=999)], ...], Field(min_length=1, max_length=64)
    ]
    report: str | None = None


class TreeEntry(Record):
    path: Annotated[str, StringConstraints(min_length=1, max_length=240)]
    kind: Literal["directory", "file"]
    content_b64: str | None = None

    @model_validator(mode="after")
    def file_has_content(self) -> Self:
        if (self.kind == "file") != (self.content_b64 is not None):
            raise ValueError("only file entries carry bytes")
        return self


class WorkspaceFragment(VersionedRecord):
    kind: Literal["workspace"] = "workspace"
    backend: Identity
    entries: Annotated[tuple[TreeEntry, ...], Field(max_length=1024)]


StateFragment = Annotated[LogicalFragment | WorkspaceFragment, Field(discriminator="kind")]


class FrozenTerminalState(VersionedRecord):
    environment: StateFragment
    transcript: Transcript
    budget: Budget
    reason: TerminalReason

    @model_validator(mode="after")
    def terminal_consistency(self) -> Self:
        receipts = self.transcript.receipts
        has_submit = bool(receipts and receipts[-1].action.kind == "submit")
        if any(receipt.action.kind == "submit" for receipt in receipts[:-1]):
            raise ValueError("terminal transcript contains actions after submit")
        if (self.reason == "submitted") != has_submit:
            raise ValueError("terminal status and submit receipt disagree")
        if len(receipts) + self.budget.remaining_actions > 64:
            raise ValueError("terminal transcript and budget exceed the fixture action limit")
        if self.reason == "budget_exhausted" and self.budget.remaining_actions != 0:
            raise ValueError("budget exhaustion requires zero remaining actions")
        return self
