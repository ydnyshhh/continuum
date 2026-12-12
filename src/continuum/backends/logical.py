from collections.abc import Callable

from ..core.errors import ExecutionError, RestoreMismatchError
from ..core.models import Action, Capabilities, Identity, LogicalFragment, StateFragment

LOGICAL_ID = Identity(name="report-logical", version=1)
QUANTITIES = (2, 3, 7)


def apply_report_action(
    action: Action, quantities: Callable[[], tuple[int, ...]], write: Callable[[str], None]
) -> str:
    match action.kind:
        case "inspect":
            return "Order quantities: " + ", ".join(map(str, quantities()))
        case "write_report":
            values = quantities()
            total = sum(values) if action.method == "sum" else len(values)
            write(f"total_units,{total}\n")
            return "Wrote report.csv"
        case "submit":
            return "Submitted report"
        case "noop":
            return "No operation"


class LogicalEnvironment:
    def __init__(self, state: LogicalFragment) -> None:
        self._state = state
        self._closed = False

    def _write(self, report: str) -> None:
        self._state = LogicalFragment(
            backend=LOGICAL_ID, quantities=self._state.quantities, report=report
        )

    def apply(self, action: Action) -> str:
        self._ensure_open()
        return apply_report_action(action, lambda: self._state.quantities, self._write)

    def snapshot(self) -> LogicalFragment:
        self._ensure_open()
        return self._state

    def close(self) -> None:
        self._closed = True

    def _ensure_open(self) -> None:
        if self._closed:
            raise ExecutionError("logical environment is closed")


class LogicalBackend:
    capabilities = Capabilities(
        backend=LOGICAL_ID, capture_method="logical_serialized", components=("logical",)
    )

    def prepare(self) -> LogicalEnvironment:
        return LogicalEnvironment(LogicalFragment(backend=LOGICAL_ID, quantities=QUANTITIES))

    def restore(self, fragment: StateFragment) -> LogicalEnvironment:
        if not isinstance(fragment, LogicalFragment) or fragment.backend != LOGICAL_ID:
            raise RestoreMismatchError("logical backend identity mismatch")
        return LogicalEnvironment(fragment)
