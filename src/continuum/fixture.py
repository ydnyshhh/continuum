"""Versioned, trusted wiring for the report-repair fixture."""

from base64 import b64encode

from .core.models import Action, FrozenTerminalState, Identity, LogicalFragment, PolicyView

TASK = "Write report.csv with the total units across all order rows, then submit the report."


class ScriptedPolicy:
    identity = Identity(name="report-script", version=1)

    def propose(self, view: PolicyView) -> Action:
        match len(view.transcript.receipts):
            case 0:
                return Action(kind="inspect")
            case 1:
                return Action(kind="write_report", method="count")
            case _:
                return Action(kind="submit")


class ReportEvaluator:
    identity = Identity(name="report-exact", version=1)

    def evaluate(self, terminal: FrozenTerminalState) -> int:
        expected = b"total_units,12\n"
        fragment = terminal.environment
        if isinstance(fragment, LogicalFragment):
            return int(fragment.report == expected.decode("ascii"))
        for entry in fragment.entries:
            if entry.path == "report.csv":
                return int(entry.content_b64 == b64encode(expected).decode("ascii"))
        return 0
