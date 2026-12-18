"""A checked monetary projection in the campaign database and its event order."""

import sqlite3
import time
from typing import NamedTuple, cast

from ..core.errors import ArtifactIntegrityError, BudgetExceeded, ConfigError
from .monetary import MonetaryModelLimit, MonetaryPolicy, MonetaryStatus, MonetaryTotal
from .records import CampaignEvent, ProviderAdmission, ProviderSettlement

# The event chain and existing provider rows remain authoritative. This table is
# an indexed projection for admission, updated in the same SQLite transaction.
SCHEMA = """
CREATE TABLE provider_money (
    attempt TEXT NOT NULL,
    request TEXT NOT NULL UNIQUE,
    model TEXT NOT NULL,
    operation TEXT NOT NULL,
    quote INTEGER NOT NULL CHECK (quote >= 0),
    state TEXT NOT NULL CHECK (state IN ('reserved','unresolved','settled','released')),
    exposure INTEGER NOT NULL CHECK (exposure >= 0),
    dispatched INTEGER NOT NULL CHECK (dispatched IN (0,1)),
    PRIMARY KEY (attempt,request),
    FOREIGN KEY (attempt,request) REFERENCES provider(attempt,request)
) STRICT
"""
INDEX = """CREATE UNIQUE INDEX one_funded_operation ON provider_money(operation)
           WHERE state != 'released'"""


class MonetaryAdmissionPaused(BudgetExceeded):
    """Admission is paused before dispatch pending reconciliation or an open window."""

    def __init__(self, message: str, attempt_id: str):
        super().__init__(message)
        self.attempt_id = attempt_id


class Entry(NamedTuple):
    attempt: str
    request: str
    model: str
    operation: str
    quote: int
    state: str
    exposure: int
    dispatched: int

    @property
    def key(self) -> tuple[str, str]:
        return self.attempt, self.request


_COLUMNS = "attempt,request,model,operation,quote,state,exposure,dispatched"


def entries(db: sqlite3.Connection) -> dict[tuple[str, str], Entry]:
    rows = [Entry(*values) for values in db.execute(f"SELECT {_COLUMNS} FROM provider_money")]
    return {row.key: row for row in rows}


def entry(db: sqlite3.Connection, attempt: str, request: str) -> Entry:
    row = db.execute(
        f"SELECT {_COLUMNS} FROM provider_money WHERE attempt=? AND request=?", (attempt, request)
    ).fetchone()
    if row is None:
        raise ArtifactIntegrityError("monetary admission projection is absent")
    return Entry(*row)


def limit_for(policy: MonetaryPolicy, model: str) -> MonetaryModelLimit:
    for limit in policy.models:
        if limit.model == model:
            return limit
    raise ConfigError("provider model is outside the approved monetary policy")


def check_window(policy: MonetaryPolicy, attempt_id: str) -> None:
    if not window_open(policy):
        raise MonetaryAdmissionPaused("monetary approval is outside its time window", attempt_id)


def window_open(policy: MonetaryPolicy) -> bool:
    return policy.not_before_utc_ns <= time.time_ns() < policy.expires_utc_ns


def reserved_entry(policy: MonetaryPolicy, attempt: str, admission: ProviderAdmission) -> Entry:
    request = admission.money
    if request is None:
        raise ConfigError("monetary campaign requires a metered provider admission")
    limit = limit_for(policy, admission.model)
    if (
        request.plan_digest != policy.plan_digest
        or request.approval_digest != policy.approval_digest
        or request.profile_digest != limit.profile_digest
        or request.tariff_digest != limit.tariff.identity
    ):
        raise ArtifactIntegrityError("provider request differs from its approved plan or tariff")
    if (
        not 0 < admission.input_tokens <= limit.max_input_tokens
        or not 0 < admission.output_tokens <= limit.max_output_tokens
    ):
        raise BudgetExceeded("provider request exceeds its approved token envelope")
    quote = limit.tariff.quote(admission.input_tokens, admission.output_tokens)
    return Entry(
        attempt,
        admission.client_request_id,
        admission.model,
        request.operation,
        quote,
        "reserved",
        quote,
        0,
    )


def _model_totals(
    models: tuple[MonetaryModelLimit, ...],
    counts: dict[str, MonetaryTotal],
    *,
    blocked: bool,
    policy: MonetaryPolicy,
) -> MonetaryStatus:
    totals = {model.model: counts.get(model.model, MonetaryTotal()) for model in models}
    return MonetaryStatus(
        stage=policy.stage,
        run_id=policy.run_id,
        blocked=blocked or any(item.unresolved_microusd for item in totals.values()),
        models=totals,
        admissions=sum(item.admissions for item in totals.values()),
        settled_microusd=sum(item.settled_microusd for item in totals.values()),
        reserved_microusd=sum(item.reserved_microusd for item in totals.values()),
        unresolved_microusd=sum(item.unresolved_microusd for item in totals.values()),
        in_flight=sum(item.in_flight for item in totals.values()),
    )


def status(db: sqlite3.Connection, policy: MonetaryPolicy, *, blocked: bool) -> MonetaryStatus:
    rows = cast(
        list[tuple[str, int, int, int, int, int, int]],
        db.execute(
            """SELECT model,COUNT(*),
                 SUM(CASE WHEN state='settled' THEN exposure ELSE 0 END),
                 SUM(CASE WHEN state='reserved' AND active=1 THEN exposure ELSE 0 END),
                 SUM(CASE WHEN state='unresolved' OR (state='reserved' AND active<>1)
                          THEN exposure ELSE 0 END),
                 SUM(CASE WHEN state='reserved' AND active=1 THEN 1 ELSE 0 END),
                 SUM(CASE WHEN state='unresolved' OR (state='reserved' AND active<>1)
                          THEN 1 ELSE 0 END)
               FROM provider_money JOIN attempts ON attempts.id=provider_money.attempt
               GROUP BY model"""
        ).fetchall(),
    )
    counts = {
        model: MonetaryTotal(
            admissions=count,
            settled_microusd=settled,
            reserved_microusd=reserved,
            unresolved_microusd=unresolved,
            in_flight=active,
        )
        for model, count, settled, reserved, unresolved, active, _ in rows
    }
    if counts.keys() - {item.model for item in policy.models}:
        raise ArtifactIntegrityError("monetary projection contains an unapproved model")
    return _model_totals(
        policy.models, counts, blocked=blocked or any(row[-1] for row in rows), policy=policy
    )


def check_budget(policy: MonetaryPolicy, totals: MonetaryStatus, request: Entry) -> None:
    model_limit = limit_for(policy, request.model)
    model = totals.models[request.model]
    if totals.blocked:
        raise MonetaryAdmissionPaused(
            "monetary admission is blocked pending reconciliation", request.attempt
        )
    if (
        totals.admissions >= policy.max_requests
        or model.admissions >= model_limit.max_requests
        or totals.settled_microusd + request.quote > policy.cap_microusd
        or model.settled_microusd + request.quote > model_limit.cap_microusd
    ):
        raise BudgetExceeded("monetary admission is blocked or exceeds an approved limit")
    if (
        model.in_flight >= model_limit.max_in_flight
        or totals.exposed_microusd + request.quote > policy.cap_microusd
        or model.exposed_microusd + request.quote > model_limit.cap_microusd
    ):
        raise MonetaryAdmissionPaused("model monetary capacity is reserved", request.attempt)


def admit(db: sqlite3.Connection, policy: MonetaryPolicy, request: Entry) -> None:
    check_window(policy, request.attempt)
    check_budget(policy, status(db, policy, blocked=False), request)
    if (
        db.execute(
            "SELECT 1 FROM provider_money WHERE operation=? AND state <> 'released'",
            (request.operation,),
        ).fetchone()
        is not None
    ):
        raise ArtifactIntegrityError("provider operation is already funded or dispatched")
    db.execute(f"INSERT INTO provider_money ({_COLUMNS}) VALUES (?,?,?,?,?,?,?,?)", request)


def update(db: sqlite3.Connection, request: Entry) -> None:
    db.execute(
        "UPDATE provider_money SET state=?,exposure=?,dispatched=? WHERE attempt=? AND request=?",
        (request.state, request.exposure, request.dispatched, *request.key),
    )


def dispatched(request: Entry) -> Entry:
    if request.dispatched or request.state != "reserved":
        raise ArtifactIntegrityError("provider dispatch marker is no longer available")
    return request._replace(dispatched=1)


def _prices(
    limit: MonetaryModelLimit,
    admission: ProviderAdmission,
    settlement: ProviderSettlement,
) -> tuple[int, int | None]:
    tariff = limit.tariff
    evidence = settlement.money
    inputs, outputs = settlement.input_tokens, settlement.output_tokens
    if inputs is None or outputs is None:
        return tariff.quote(
            max(admission.input_tokens, inputs or 0), max(admission.output_tokens, outputs or 0)
        ), evidence.reported_cost_microusd if evidence is not None else None
    try:
        observed = tariff.observed(
            inputs,
            outputs,
            settlement.cached_tokens,
            evidence.cache_write_tokens if evidence is not None else None,
        )
    except ValueError as error:
        raise ConfigError("provider usage categories disagree with the frozen tariff") from error
    return observed, evidence.reported_cost_microusd if evidence is not None else None


def overage(
    policy: MonetaryPolicy,
    admission: ProviderAdmission,
    settlement: ProviderSettlement,
) -> bool:
    limit = limit_for(policy, admission.model)
    quote = limit.tariff.quote(admission.input_tokens, admission.output_tokens)
    priced, reported = _prices(limit, admission, settlement)
    return max(priced, reported or 0) > quote or (reported is not None and reported > priced)


def settled(
    policy: MonetaryPolicy,
    admission: ProviderAdmission,
    request: Entry,
    settlement: ProviderSettlement,
) -> Entry:
    if settlement.billing != "tariff_estimate":
        raise ArtifactIntegrityError("metered provider settlement lacks tariff provenance")
    if settlement.status == "not_dispatched":
        if request.dispatched:
            raise ArtifactIntegrityError("a marked dispatch cannot be certified as unsent")
        if settlement.money is not None:
            raise ArtifactIntegrityError("certified non-dispatch cannot carry provider evidence")
        return request._replace(state="released", exposure=0)
    if not request.dispatched:
        raise ArtifactIntegrityError("monetary settlement has no dispatch marker")
    priced, reported = _prices(limit_for(policy, request.model), admission, settlement)
    evidence = settlement.money
    if (
        settlement.status in ("complete", "over_budget")
        and (settlement.input_tokens is not None and settlement.output_tokens is not None)
        and (evidence is None or not evidence.unverified_cost_format)
    ):
        if evidence is None or evidence.raw_usage_digest is None:
            raise ArtifactIntegrityError("priced settlement requires raw usage identity")
        return request._replace(state="settled", exposure=max(priced, reported or 0))
    return request._replace(state="unresolved", exposure=max(request.quote, priced, reported or 0))


def require_settled(db: sqlite3.Connection, attempt: str) -> None:
    if (
        db.execute(
            "SELECT 1 FROM provider_money WHERE attempt=? AND state IN ('reserved','unresolved')",
            (attempt,),
        ).fetchone()
        is not None
    ):
        raise BudgetExceeded("result has unresolved monetary provider exposure")


def audit(
    policy: MonetaryPolicy,
    events: list[CampaignEvent],
    requests: dict[tuple[str, str], tuple[ProviderAdmission, bytes | None]],
    final: dict[tuple[str, str], Entry],
) -> None:
    replayed: dict[tuple[str, str], Entry] = {}
    active: set[str] = set()
    funded: dict[str, tuple[str, str]] = {}
    stopped = False
    for event in events:
        attempt = event.attempt_id
        if event.kind == "cancellation_requested":
            stopped = True
        if attempt is None:
            continue
        if event.kind == "leased":
            active.add(attempt)
        if event.kind in (
            "succeeded",
            "invalid",
            "failed",
            "evaluator_failed",
            "cancelled",
            "retried",
            "monetary_deferred",
        ):
            if event.kind == "succeeded" and any(
                item.attempt == attempt and item.state in ("reserved", "unresolved")
                for item in replayed.values()
            ):
                raise ArtifactIntegrityError("accepted result preceded monetary reconciliation")
            active.discard(attempt)
        if event.provider_request is None:
            continue
        key = (attempt, event.provider_request)
        admission, _ = requests[key]
        if event.kind == "provider_admitted":
            current = reserved_entry(policy, attempt, admission)
            if current.operation in funded:
                raise ArtifactIntegrityError("duplicate funded provider operation")
            check_budget(policy, _replayed_totals(policy, replayed, active, stopped), current)
            funded[current.operation] = key
            replayed[key] = current
        elif event.kind == "provider_dispatch_attempted":
            replayed[key] = dispatched(replayed[key])
        elif event.kind == "provider_settled" and event.settlement is not None:
            current = settled(policy, admission, replayed[key], event.settlement)
            if current.state == "released":
                del funded[current.operation]
            replayed[key] = current
            stopped |= event.settlement.status == "over_budget"
    if replayed != final:
        raise ArtifactIntegrityError("monetary projection differs from campaign event history")


def _replayed_totals(
    policy: MonetaryPolicy,
    entries: dict[tuple[str, str], Entry],
    active: set[str],
    stopped: bool,
) -> MonetaryStatus:
    # Admission verification reads the event history independently of the SQL projection.
    counts: dict[str, list[int]] = {}
    for row in entries.values():
        count = counts.setdefault(row.model, [0, 0, 0, 0, 0])
        count[0] += 1
        if row.state == "settled":
            count[1] += row.exposure
        elif row.state == "reserved" and row.attempt in active:
            count[2] += row.exposure
            count[4] += 1
        elif row.state in ("unresolved", "reserved"):
            count[3] += row.exposure
            stopped = True
    result = {
        model: MonetaryTotal(
            admissions=count,
            settled_microusd=settled,
            reserved_microusd=reserved,
            unresolved_microusd=uncertain,
            in_flight=in_flight,
        )
        for model, (count, settled, reserved, uncertain, in_flight) in counts.items()
    }
    return _model_totals(policy.models, result, blocked=stopped, policy=policy)
