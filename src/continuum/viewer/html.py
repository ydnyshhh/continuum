"""Render bounded pages using escaped text and standard keyboard controls."""

from base64 import b64encode
from hashlib import sha256
from html import escape
from urllib.parse import urlencode

from .archive import PAGE_SIZE, Attempt, AttemptPage, AuthorizedDetails, Group, GroupRef, Status

_CSS = """
:root{color-scheme:light;--ink:#182b28;--muted:#42605a;--paper:#eef5f1;--accent:#075e50}
*{box-sizing:border-box}body{margin:0;background:var(--paper);color:var(--ink);
font:1rem/1.55 system-ui,sans-serif} header{background:#123c33;color:#fff}
.wrap{max-width:1120px;margin:auto;padding:1rem 1.5rem}header a{color:#fff;font-weight:700}
main{padding-bottom:4rem!important}a{color:var(--accent);text-underline-offset:3px}
a:focus-visible,input:focus-visible,select:focus-visible,button:focus-visible{
outline:3px solid #086d5a;outline-offset:3px}h1,h2,h3{line-height:1.24}
section,.panel{margin:1rem 0;background:#fff;padding:1rem 1.25rem;border:1px solid #c5d9ce;
border-radius:10px} .note,figcaption{color:var(--muted)}b.state{padding:.2rem .5rem;
background:#dcece3;border-radius:4px}b.invalid{color:#872c1a;background:#fce9dc}
label,input,select,button{font:inherit}input,select,button{padding:.3rem .45rem;
border:1px solid #78958c;background:#fff;border-radius:4px;color:var(--ink)}
input[readonly]{width:min(100%,48rem);font:.83rem/1.6 ui-monospace,monospace}
form,nav.pages{display:flex;gap:.7rem 1.2rem;align-items:end;flex-wrap:wrap}
form label{display:grid}table{border-collapse:collapse;width:100%;text-align:left}
th,td{padding:.45rem;border-bottom:1px solid #d4e0da;vertical-align:top}
.scroll{overflow:auto} ul.tree{list-style:none;padding:0}ul.tree ul{list-style:none;
border-left:2px solid #78ac9d;padding-left:1.2rem;margin-left:.4rem}ul.tree li{margin:.55rem 0}
pre{white-space:pre-wrap;overflow-wrap:anywhere;padding:1rem;background:#f6f8f7;border-radius:4px}
meter{display:inline-block;width:7rem} code{overflow-wrap:anywhere} .skip{position:absolute;
left:-9999px}.skip:focus{left:1rem;top:.4rem;background:#fff;padding:.6rem;z-index:5}
@media(max-width:590px){.wrap{padding:.65rem 1rem}section,.panel{padding:.7rem .85rem}}
"""
CSS_HASH = b64encode(sha256(_CSS.encode("utf-8")).digest()).decode("ascii")


def frame(title: str, body: str) -> str:
    return (
        '<!doctype html><html lang="en"><head><meta charset="utf-8">'
        '<meta name="viewport" content="width=device-width, initial-scale=1">'
        f"<title>{escape(title)} · Continuum</title><style>{_CSS}</style></head><body>"
        '<a class="skip" href="#main">Skip to content</a><header><div class="wrap">'
        '<a href="/">Continuum / Trajectories</a></div></header><main id="main" class="wrap">'
        f"<h1>{escape(title)}</h1>{body}</main></body></html>"
    )


def url(**params: str | int) -> str:
    return "/?" + escape(urlencode(params), quote=True)


def _id(label: str, value: str) -> str:
    return (
        f"<p><label>{escape(label)}<br>"
        f'<input readonly value="{escape(value, quote=True)}"></label></p>'
    )


def _value(value: int | float | None) -> str:
    return "Unavailable" if value is None else f"{value:.3g}"


def _status(value: str, expected: str) -> str:
    return " selected" if value == expected else ""


def navigation(page: int, pages: int, **params: str) -> str:
    if pages < 2:
        return ""
    links = [f"<p>Page {page + 1} of {pages}</p>"]
    if page:
        links.insert(0, f'<a href="{url(**params, page=page - 1)}">Previous</a>')
    if page + 1 < pages:
        links.append(f'<a href="{url(**params, page=page + 1)}">Next</a>')
    return '<nav class="pages" aria-label="Pagination">' + "".join(links) + "</nav>"


def index(groups: tuple[GroupRef, ...], root: str, group_id: str, status: Status, page: int) -> str:
    matches = tuple(
        row
        for row in groups
        if (not root or row.root_id == root)
        and (not group_id or row.group_id == group_id)
        and (
            status == "all"
            or (status == "valid" and row.n_valid)
            or (status == "invalid" and row.n_invalid)
        )
    )
    pages = (len(matches) + PAGE_SIZE - 1) // PAGE_SIZE
    if page >= max(pages, 1):
        raise KeyError("comparison page")
    rendered: list[str] = []
    for ref in matches[page * PAGE_SIZE : (page + 1) * PAGE_SIZE]:
        link = url(group=ref.group_id)
        rendered.append(
            f'<tr><td><a href="{link}">{escape(ref.experiment_id)}</a></td>'
            f'<td><code title="{escape(ref.root_id)}">{escape(ref.root_id[7:19])}</code></td>'
            f'<td><code title="{escape(ref.group_id)}">{escape(ref.group_id[7:19])}</code></td>'
            f"<td>{ref.n_valid}</td><td>{ref.n_invalid}</td></tr>"
        )
    table = (
        '<div class="scroll"><table><thead><tr><th>Experiment</th><th>Root</th><th>Group</th>'
        "<th>Valid</th><th>Invalid</th></tr></thead><tbody>"
        + "".join(rendered)
        + "</tbody></table></div>"
        if rendered
        else "<p>No committed comparisons match these filters.</p>"
    )
    return frame(
        "Trajectory comparisons",
        '<form action="/" method="get">'
        f'<label>Root ID<input name="root" maxlength="71" value="{escape(root)}"></label>'
        f'<label>Group ID<input name="filter" maxlength="71" value="{escape(group_id)}"></label>'
        '<label>Attempt status<select name="status"><option value="all">All</option>'
        f'<option value="valid"{_status(status, "valid")}>Has valid attempts</option>'
        f'<option value="invalid"{_status(status, "invalid")}>Has invalid attempts</option>'
        "</select></label><button>Filter</button></form>"
        f'<section aria-label="Matching comparisons">{table}'
        f"{navigation(page, pages, root=root, filter=group_id, status=status)}</section>",
    )


def _details(value: AuthorizedDetails) -> str:
    body: list[str] = []
    if value.context is not None:
        body.append(f"<h3>Context and observations</h3><pre>{escape(value.context)}</pre>")
    if value.workspace_diff is not None:
        message = value.workspace_diff or "No change to the authorized fixture files."
        body.append(f"<h3>Workspace diff</h3><pre>{escape(message)}</pre>")
    if value.truncated:
        body.append('<p class="note">Preview reached its byte limit.</p>')
    return "".join(body)


def attempt_detail(row: Attempt, group: Group, details: AuthorizedDetails | None) -> str:
    charges = (
        f"<p>Charged actions {row.charged_actions}. Terminal action budget "
        f"{_value(row.terminal_budget)}.</p>"
    )
    actions = "".join(
        f"<li>{escape(item.action.kind)} {escape(item.action.method or '')}"
        f" · {escape(item.origin)}</li>"
        for item in row.actions
    )
    restore = "<p>No successful restore evidence was committed for this attempt.</p>"
    if row.restore is not None and row.restore_id is not None:
        restore = (
            f"<p>{escape(row.restore.guarantee)} for "
            f"{escape(', '.join(row.restore.required))}.</p>"
            + _id("Restore evidence", row.restore_id)
            + _id("Environment", row.restore.environment_digest)
            + _id("Checkpoint context", row.restore.transcript_digest)
            + _id("Checkpoint budget", row.restore.budget_digest)
        )
    terminal = _id("Frozen terminal", row.terminal_id) if row.terminal_id else ""
    observations = (
        _details(details)
        if details is not None
        else "<p>Authorized context and file details are unavailable.</p>"
    )
    return frame(
        f"{row.arm} · repeat {row.repeat + 1}",
        f'<p><a href="{url(group=group.plan_id)}">Back to comparison</a></p><section>'
        f"<p>Reward {_value(row.reward)}. Status {escape(row.invalid_reason or 'valid')}.</p>"
        f"{charges}<h2>Committed actions</h2>"
        + (f"<ol>{actions}</ol>" if actions else "<p>No action receipt was committed.</p>")
        + f"<h2>State validation</h2>{restore}</section><section><h2>Provenance</h2>"
        + _id("Attempt", row.attempt_id)
        + _id("Rollout", row.rollout_id)
        + _id("Outcome", row.outcome_id)
        + terminal
        + f"</section><section>{observations}</section>",
    )


def comparison(
    group: Group,
    page_data: AttemptPage | None,
    status: Status,
    page: int,
    details: AuthorizedDetails | None,
) -> str:
    arms: list[str] = []
    for summary in group.analysis.arms:
        reasons = ", ".join(f"{row.reason} ({row.count})" for row in summary.invalid_reasons)
        ci = summary.interval
        interval = (
            "Descriptive only" if ci is None else f"{ci.lower:.3f}–{ci.upper:.3f} ({ci.method})"
        )
        meter = (
            f'<meter max="{summary.n_valid}" value="{summary.successes}" '
            f'aria-label="{escape(summary.treatment.name)} successful outcomes"></meter> '
            if summary.n_valid
            else ""
        )
        arms.append(
            f'<tr><th scope="row">{escape(summary.treatment.name)}</th>'
            f"<td>{meter}{summary.successes}/{summary.n_valid}</td><td>{_value(summary.q)}</td>"
            f"<td>{summary.n_invalid}{' · ' + escape(reasons) if reasons else ''}</td>"
            f"<td>{escape(interval)}</td></tr>"
        )
    edges: list[str] = []
    for arm in group.arms:
        action = "Policy-selected continuation"
        if arm.action is not None:
            action = (
                "Forced "
                + arm.action.kind
                + (f" ({arm.action.method})" if arm.action.method else "")
            )
        edges.append(f"<li><b>{escape(arm.name)}</b> · {escape(arm.kind)} · {escape(action)}</li>")
    proposed = group.proposed_action.action
    recorded = ", ".join(f"{item.action.kind} ({item.origin})" for item in group.historical_actions)
    graph = (
        '<section><h2>Branch graph</h2><ul class="tree"><li><b>Source checkpoint</b>'
        f"<p>Recorded proposal {escape(proposed.kind)} {escape(proposed.method or '')}.</p>"
        f"<ul><li><b>Historical observation</b> · {escape(recorded)}</li>"
        + "".join(edges)
        + "</ul></li></ul>"
        + _id("Checkpoint ID", group.checkpoint_id)
        + "</section>"
    )
    context = (
        _details(details)
        if details is not None
        else "<p>Authorized context was not included in this archive.</p>"
    )
    validation = group.validation
    probe = "<p>No separate behavioral validation was attached.</p>"
    if validation is not None:
        failures = ", ".join(f"{key} ({count})" for key, count in validation.failed_layers.items())
        probe = (
            f"<p>Separate M9 validation cohort. {validation.n_passed}/{validation.n_checked} "
            f"passed. Layers {escape(', '.join(validation.layers))}. "
            f"First failures {escape(failures or 'none')}.</p>"
            + _id("Validation receipt", validation.validation_id)
            + _id("Probe plan", validation.plan_id)
        )
    queue_note = ""
    if (queue := group.queue) is not None:
        queue_note = (
            f"<p>Scheduled action cap {queue.action_cap}. Spent {queue.spent_actions}. "
            f"Reserved {queue.reserved_actions}. Unresolved {queue.unresolved_actions}. "
            f"Worker attempts {queue.attempts}.</p>"
        )
    rows: list[str] = []
    for index, row in enumerate(page_data.attempts if page_data is not None else ()):
        href = url(group=group.plan_id, status=status, page=page, row=index)
        display = escape(row.invalid_reason or "valid")
        badge = 'class="state invalid"' if row.invalid_reason else 'class="state"'
        rows.append(
            f'<tr><td><a href="{href}">{escape(row.arm)} · {row.repeat + 1}</a></td>'
            f"<td><b {badge}>{display}</b></td><td>{_value(row.reward)}</td>"
            f"<td>{row.charged_actions}</td></tr>"
        )
    attempts = (
        '<div class="scroll"><table><thead><tr><th>Arm and repeat</th><th>Status</th>'
        "<th>Reward</th><th>Charged actions</th></tr></thead><tbody>"
        + "".join(rows)
        + "</tbody></table></div>"
        if rows
        else "<p>No committed attempts match this status.</p>"
    )
    stats = group.analysis
    pages = navigation(page, len(group.pages[status]), group=group.plan_id, status=status)
    checkpoint = group.checkpoint
    return frame(
        group.experiment_id,
        graph + "<section><h2>Observed outcomes</h2>"
        f"<p>Historical reward {_value(stats.historical_reward)}. Repeated original Q "
        f"{_value(stats.original_q)}. Tested regret {_value(stats.tested_regret)}.</p>"
        '<div class="scroll"><table><thead><tr><th>Arm</th><th>Successes / valid</th><th>Q</th>'
        "<th>Invalid</th><th>Confidence interval</th></tr></thead><tbody>"
        + "".join(arms)
        + '</tbody></table></div><p class="note">'
        + escape(". ".join(stats.limitations))
        + ".</p></section>"
        + '<section><h2>Attempts</h2><nav aria-label="Attempt status">'
        + " | ".join(
            f'<a href="{url(group=group.plan_id, status=kind)}"'
            + (' aria-current="page"' if kind == status else "")
            + f">{kind.title()}</a>"
            for kind in ("all", "valid", "invalid")
        )
        + f"</nav>{attempts}{pages}</section>"
        + '<section><h2>State fidelity and budget</h2><b class="state">Declared state only</b>'
        + f"<p>Required components {escape(', '.join(checkpoint.required))}. "
        + "Process and external state unsupported.</p>"
        + f"<p>{group.checkpoint_budget.remaining_actions} actions remained at the checkpoint. "
        + f"Limit {group.config.settings.max_model_calls} model calls and "
        + f"{group.config.settings.max_cost_microusd} micro-USD.</p>{queue_note}{probe}</section>"
        + f"<section><h2>Authorized details</h2>{context}</section><section><h2>Provenance</h2>"
        + f"<p>{escape(group.source.title())} fixture. Policy {escape(checkpoint.policy.name)} "
        + f"v{checkpoint.policy.version}. Evaluator {escape(checkpoint.evaluator.name)} "
        + f"v{checkpoint.evaluator.version}.</p>"
        + _id("Root", group.root_id)
        + _id("Comparison group", group.plan_id)
        + _id("Source manifest", group.source_id)
        + _id("Historical terminal", group.historical_id)
        + _id("Source tree", group.config.source_digest)
        + _id("Dependency lock", group.config.dependency_lock_digest)
        + "</section>",
    )
