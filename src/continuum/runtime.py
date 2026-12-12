"""Synchronous session state machine and quiescence barrier."""

from collections.abc import Callable, Iterator
from contextlib import contextmanager
from threading import Lock
from typing import Literal, Self

from .core.errors import BudgetExceeded, ConsistencyError, ExecutionError, InvalidBoundaryError
from .core.models import (
    Action,
    Budget,
    Decision,
    FrozenTerminalState,
    Origin,
    PolicyView,
    Receipt,
    StateFragment,
    TerminalReason,
    Transcript,
)
from .core.protocols import Environment, Policy

ForcedOrigin = Literal["forced_original", "forced_alternative", "forced_noop"]


class Session:
    def __init__(self, environment: Environment, policy: Policy, view: PolicyView) -> None:
        self._environment = environment
        self._policy = policy
        self._view = view
        self._initial_remaining = view.budget.remaining_actions
        self._pending: Decision | None = None
        self._terminal: TerminalReason | None = None
        self._closed = False
        self._failed = False
        self._lock = Lock()

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    @property
    def view(self) -> PolicyView:
        with self._lock:
            self._ensure_usable()
            return self._view

    @property
    def policy(self) -> Policy:
        return self._policy

    @property
    def progress(self) -> PolicyView:
        """Committed observations and charged actions, even after failure or cleanup."""
        with self._lock:
            return self._view

    def _ensure_usable(self) -> None:
        if self._closed or self._failed:
            raise ExecutionError("session is closed or failed")

    def _check_admission(self) -> None:
        self._ensure_usable()
        if self._view.budget.remaining_actions == 0:
            raise BudgetExceeded("no fixture action budget remains")
        if self._terminal is not None:
            raise InvalidBoundaryError("session is already terminal")

    def propose(self) -> Decision:
        with self._lock:
            self._check_admission()
            if self._pending is None:
                try:
                    action = self._policy.propose(self._view)
                    self._pending = Decision(
                        action=action, generation=len(self._view.transcript.receipts)
                    )
                except Exception as error:
                    self._failed = True
                    raise ExecutionError("policy proposal failed") from error
            return self._pending

    def step(self, decision: Decision) -> Receipt:
        with self._lock:
            self._check_admission()
            if self._pending is not decision:
                raise InvalidBoundaryError("decision is not this session's pending proposal")
            return self._apply(decision.action, "policy_selected")

    def force(self, action: Action, origin: ForcedOrigin) -> Receipt:
        with self._lock:
            self._check_admission()
            if (
                self._pending is not None
                or self._view.budget.remaining_actions != self._initial_remaining
            ):
                raise InvalidBoundaryError("a forced action must be the branch's first admission")
            if origin not in ("forced_original", "forced_alternative", "forced_noop"):
                raise InvalidBoundaryError("external actions require forced provenance")
            if origin == "forced_noop" and action.kind != "noop":
                raise InvalidBoundaryError("the no-op control requires a noop action")
            return self._apply(action, origin)

    def _apply(self, action: Action, origin: Origin) -> Receipt:
        self._pending = None
        remaining = self._view.budget.remaining_actions - 1
        budget = Budget(remaining_actions=remaining)
        self._view = PolicyView(transcript=self._view.transcript, budget=budget)
        try:
            receipt = Receipt(
                action=action, origin=origin, observation=self._environment.apply(action)
            )
            self._view = PolicyView(
                transcript=Transcript(
                    instruction=self._view.transcript.instruction,
                    receipts=(*self._view.transcript.receipts, receipt),
                ),
                budget=budget,
            )
        except Exception as error:
            self._failed = True
            raise ExecutionError("fixture action did not commit") from error
        if action.kind == "submit":
            self._terminal = "submitted"
        return receipt

    def continue_to_terminal(
        self,
        *,
        before_action: Callable[[], None] | None = None,
        before_freeze: Callable[[], None] | None = None,
    ) -> FrozenTerminalState:
        while self._terminal is None and self.view.budget.remaining_actions:
            decision = self.propose()
            if before_action is not None:
                before_action()
            self.step(decision)
        if before_freeze is not None:
            before_freeze()
        return self.freeze()

    @contextmanager
    def _capture_barrier(self, decision: Decision) -> Iterator[tuple[StateFragment, PolicyView]]:
        if not self._lock.acquire(blocking=False):
            raise ConsistencyError("session has an in-flight operation")
        try:
            self._check_admission()
            if self._pending is not decision or decision.boundary != "before_action":
                raise InvalidBoundaryError("capture requires the current before-action proposal")
            yield self._environment.snapshot(), self._view
        finally:
            self._lock.release()

    def freeze(self) -> FrozenTerminalState:
        with self._lock:
            self._ensure_usable()
            reason = self._terminal
            if reason is None and self._view.budget.remaining_actions == 0:
                reason = "budget_exhausted"
            if reason is None:
                raise InvalidBoundaryError("cannot freeze an active session")
            return FrozenTerminalState(
                environment=self._environment.snapshot(),
                transcript=self._view.transcript,
                budget=self._view.budget,
                reason=reason,
            )

    def close(self) -> None:
        with self._lock:
            if not self._closed:
                self._environment.close()
                self._closed = True
