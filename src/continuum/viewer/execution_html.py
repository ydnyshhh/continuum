"""Read-only rendering for detached generic checkpoints and branch attempts."""

from html import escape

from .archive import PAGE_SIZE, Status
from .execution import (
    CutIndex,
    ExecutionArchive,
    ExecutionAttempt,
    ExecutionCut,
    ExecutionPage,
    Treatment,
)
from .html import frame, navigation, url

_LABELS = {
    "recorded": "Recorded trajectory",
    "original": "Original control",
    "alternative": "Alternative",
    "open": "Open control",
    "no_op": "No-op control",
}


def _fingerprint(value: str) -> str:
    return f'<code title="{escape(value, quote=True)}">{escape(value[7:19])}</code>'


def _identifier(label: str, value: str) -> str:
    return (
        f"<p><label>{escape(label)}<br>"
        f'<input readonly value="{escape(value, quote=True)}"></label></p>'
    )


def _treatment(treatment: Treatment) -> str:
    label = _LABELS[treatment.kind]
    if treatment.alternative is not None:
        label += f" {_fingerprint(treatment.alternative)}"
    if treatment.visibility is not None:
        label += f" · {escape(treatment.visibility.replace('_', ' '))}"
    if (horizon := treatment.action_horizon) is not None:
        limit = horizon.declared_limit if horizon.declared_limit is not None else "uncapped"
        label += (
            f" · limit {limit}, {horizon.effective_actions} of "
            f"{horizon.source_remaining_actions} actions available"
        )
    return label


def _raw(status: ExecutionAttempt) -> str:
    if status.scored is not None:
        return escape(str(status.scored.scalar))
    if status.invalid_reason is not None:
        reason = escape(status.invalid_reason.value.replace("_", " "))
        return f'<b class="state invalid">Invalid</b> · {reason}'
    return "Closed without outcome" if status.closed else "Outcome pending"


def _fidelity(attempt: ExecutionAttempt) -> str:
    if attempt.restore_receipt is not None:
        return "Verified restore"
    if attempt.branch_id is None:
        return "Source recording"
    return "Restore unavailable"


def _table(headers: tuple[str, ...], rows: list[str]) -> str:
    columns = "".join(f'<th scope="col">{escape(header)}</th>' for header in headers)
    return (
        f'<div class="scroll"><table><thead><tr>{columns}</tr></thead><tbody>'
        + "".join(rows)
        + "</tbody></table></div>"
    )


def _cut_link(cut_id: str) -> str:
    return f'<a href="{url(cut=cut_id)}">{_fingerprint(cut_id)}</a>'


def _slice(total: int, page: int) -> tuple[int, int, int]:
    pages = (total + PAGE_SIZE - 1) // PAGE_SIZE
    if page >= max(pages, 1):
        raise KeyError("execution view page")
    return page * PAGE_SIZE, (page + 1) * PAGE_SIZE, pages


def cut_list(
    archive: ExecutionArchive,
    rows: list[CutIndex],
    parent: str | None,
    page: int,
) -> str:
    offset, end, pages = _slice(len(rows), page)
    rendered = [
        f"<tr><td>{_cut_link(row.cut_id)}</td><td>{row.publication}</td>"
        f"<td>{len(archive.children.get(row.cut_id, ()))}</td>"
        f"<td>{row.n_attempts}</td><td>{row.n_scored}</td><td>{row.n_invalid}</td></tr>"
        for row in rows[offset:end]
    ]
    title = "Root checkpoints" if parent is None else "Child checkpoints"
    crumb = (
        f'<p><a href="{url(cut=parent)}">Back to parent checkpoint</a> · '
        '<a href="/">Root checkpoints</a></p>'
        if parent is not None
        else _identifier("Experiment ID", archive.catalog.experiment_id)
        + _identifier("Audited journal head", archive.catalog.journal_head)
    )
    body = (
        _table(
            ("Checkpoint", "Journal event", "Children", "Attempts", "Scored", "Invalid"), rendered
        )
        if rendered
        else "<p>No child checkpoints were published.</p>"
    )
    nav = navigation(page, pages, **({"parent": parent} if parent else {}))
    return frame(title, f'{crumb}<section aria-label="Checkpoints">{body}{nav}</section>')


def _cut_navigation(cut: ExecutionCut, child_count: int) -> str:
    parent = f' · <a href="{url(cut=cut.parent)}">Parent checkpoint</a>' if cut.parent else ""
    children = (
        f' · <a href="{url(parent=cut.cut_id)}">Child checkpoints ({child_count})</a>'
        if child_count
        else ""
    )
    return '<p><a href="/">Root checkpoints</a>' + parent + children + "</p>"


def _cut_details(cut: ExecutionCut) -> str:
    components = ", ".join(escape(name) for name in cut.components)
    probes = ", ".join(f"{escape(probe.name)} {_fingerprint(probe.digest)}" for probe in cut.probes)
    return (
        f'<section aria-label="Checkpoint and fidelity">{_identifier("Checkpoint ID", cut.cut_id)}'
        f"<p>Actions available at this cut {cut.remaining_actions}</p>"
        f"<p>Declared components {components}</p><p>Behavioral probes {probes}</p>"
        '<p class="note">Verified restores matched the checkpoint’s declared components '
        "and behavioral probes.</p></section>"
    )


def cut_detail(
    cut: ExecutionCut, child_count: int, rows: ExecutionPage | None, status: Status, page: int
) -> str:
    attempt_rows: list[str] = []
    for index, row in enumerate(rows.rows if rows is not None else ()):
        link = url(cut=cut.cut_id, status=status, page=page, row=index)
        attempt_rows.append(
            f'<tr><td><a href="{link}"><code>{escape(row.attempt_id[4:16])}</code></a></td>'
            f"<td>{_treatment(row.treatment)}</td><td>{row.replicate}</td>"
            f"<td>{_raw(row)}</td><td>{_fidelity(row)}</td><td>{row.admitted_actions}</td></tr>"
        )

    def selected(value: str) -> str:
        return " selected" if status == value else ""

    table = (
        _table(
            ("Attempt", "Treatment", "Repeat", "Score", "Fidelity", "Admitted actions"),
            attempt_rows,
        )
        if attempt_rows
        else "<p>No committed attempts match this filter.</p>"
    )
    recording = cut.recording
    return frame(
        "Checkpoint",
        _cut_navigation(cut, child_count)
        + _cut_details(cut)
        + '<section aria-label="Capturing trajectory"><h2>Capturing trajectory</h2>'
        + _identifier("Capture attempt ID", recording.attempt_id)
        + f"<p>{_treatment(recording.treatment)} · {_raw(recording)} · "
        + f"{recording.admitted_actions} admitted actions</p></section>"
        + '<section aria-label="Branch attempts"><h2>Branch attempts</h2>'
        + f'<p><a href="{url(cut=cut.cut_id, view="comparison")}">Compare treatments</a></p>'
        + '<form action="/" method="get">'
        + f'<input type="hidden" name="cut" value="{escape(cut.cut_id, quote=True)}">'
        + '<label>Attempt status<select name="status">'
        + f'<option value="all"{selected("all")}>All</option>'
        + f'<option value="valid"{selected("valid")}>Scored</option>'
        + f'<option value="invalid"{selected("invalid")}>Invalid</option>'
        + "</select></label><button>Filter</button></form>"
        + table
        + navigation(page, len(cut.pages[status]), cut=cut.cut_id, status=status)
        + "</section>",
    )


def attempt_detail(cut: ExecutionCut, row: ExecutionAttempt) -> str:
    metrics = ""
    if row.scored is not None and row.scored.metrics:
        metrics = _table(
            ("Metric", "Value"),
            [
                f"<tr><td>{escape(item.name)}</td><td>{escape(str(item.value))}</td></tr>"
                for item in row.scored.metrics
            ],
        )
    references = (
        ("Attempt ID", row.attempt_id),
        ("Trajectory ID", row.trajectory_id),
        ("Branch plan ID", row.branch_id),
        ("Restore receipt ID", row.restore_receipt),
        ("Outcome ID", row.outcome),
        ("Frozen result ID", row.terminal),
    )
    origins = ", ".join(
        f"{escape(origin.replace('_', ' '))} ({count})"
        for origin, count in sorted(row.origins.items())
    )
    return frame(
        "Branch attempt",
        f'<p><a href="{url(cut=cut.cut_id)}">Back to source checkpoint</a></p>'
        f'<section aria-label="Treatment and outcome"><p>{_treatment(row.treatment)}</p>'
        f"<p>{_raw(row)}</p>{metrics}</section>"
        f'<section aria-label="Fidelity and usage"><p>{_fidelity(row)}</p>'
        f"<p>Admitted actions {row.admitted_actions}{f' · {origins}' if origins else ''}</p>"
        "<p>Provider usage is unavailable in the execution journal.</p></section>"
        '<section aria-label="Evidence identities">'
        + "".join(_identifier(label, value) for label, value in references if value is not None)
        + "</section>",
    )


def comparison(cut: ExecutionCut, page: int) -> str:
    offset, end, pages = _slice(len(cut.treatments), page)
    rows: list[str] = []
    for summary in cut.treatments[offset:end]:
        mean = "Unavailable" if summary.observed_mean is None else str(summary.observed_mean)
        rows.append(
            f"<tr><td>{_treatment(summary.treatment)}</td><td>{summary.scored_count}</td>"
            f"<td>{summary.invalid_count}</td><td>{summary.pending_count}</td>"
            f"<td>{mean}</td><td>{summary.attrition_lower} to {summary.attrition_upper}</td>"
            f"<td>{summary.verified_restores}</td><td>{summary.admitted_actions}</td></tr>"
        )
    table = (
        _table(
            (
                "Treatment",
                "Scored",
                "Invalid",
                "No outcome",
                "Mean scored",
                "Attrition range",
                "Verified restores",
                "Admitted actions",
            ),
            rows,
        )
        if rows
        else "<p>This checkpoint has no branch attempts.</p>"
    )
    scalar = escape(cut.scalar.name)
    unit = escape(cut.scalar.unit)
    return frame(
        "Treatment comparison",
        f'<p><a href="{url(cut=cut.cut_id)}">Back to checkpoint attempts</a></p>'
        f'<section aria-label="Treatment comparisons"><p>Score {scalar} ({unit}), '
        f"declared range {cut.scalar.lower} to {cut.scalar.upper}</p>"
        "<p>Observed means include scored attempts only. Attrition ranges assign "
        "each invalid or missing outcome the lower or upper declared score. "
        "Repeated attempts contribute separately to these descriptive summaries.</p>"
        "<p>Provider usage is unavailable in the execution journal.</p>"
        + table
        + navigation(page, pages, cut=cut.cut_id, view="comparison")
        + "</section>",
    )
