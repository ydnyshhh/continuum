from typing import Protocol

from .models import (
    Action,
    Capabilities,
    FrozenTerminalState,
    Identity,
    PolicyView,
    StateFragment,
)


class Policy(Protocol):
    @property
    def identity(self) -> Identity: ...

    def propose(self, view: PolicyView) -> Action: ...


class Environment(Protocol):
    def apply(self, action: Action) -> str: ...

    def snapshot(self) -> StateFragment: ...

    def close(self) -> None: ...


class StateBackend(Protocol):
    @property
    def capabilities(self) -> Capabilities: ...

    def prepare(self) -> Environment: ...

    def restore(self, fragment: StateFragment) -> Environment: ...


class Evaluator(Protocol):
    @property
    def identity(self) -> Identity: ...

    def evaluate(self, terminal: FrozenTerminalState) -> int: ...
