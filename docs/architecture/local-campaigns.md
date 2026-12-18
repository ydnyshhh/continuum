# Run durable local campaigns

`continuum.campaign` admits immutable job plans to bounded local workers. Each slot has a stable rollout identity and each retry receives a fresh attempt ID and lease generation. Use a distinct `CampaignPolicy.namespace` when identical plans represent separate experiments. A worker profile declares the exact implementation identities and resources it can supply.

## Schedule and audit

This example runs one deterministic, unscored job. The worker reads its verified input, records its action admission, stages evidence and accepts the result through the normal scheduler.

```python
from pathlib import Path

from continuum.campaign import (
    Attempt, AttemptResult, Campaign, CampaignJob, CampaignPolicy, Usage, WorkerProfile,
)
from continuum.v2 import ImplementationRef, SchemaRef, bytes_identity

root = Path("local-campaign")
implementation = ImplementationRef(
    implementation=SchemaRef(namespace="example.campaign", name="controlled-job", version=1),
    configuration_digest=bytes_identity(b"controlled-job-v1"),
)
store = Campaign(root).store
plan = store.put_blob(b"alpha")
allowance = Usage(actions=1)
campaign = Campaign.create(
    root,
    CampaignPolicy(budget=allowance, namespace="control"),
    (CampaignJob(slot="first", plan=plan, implementation=implementation, allowance=allowance),),
)


def execute(attempt: Attempt) -> AttemptResult:
    attempt.phase("restoring")
    data = attempt.store.get_blob(attempt.lease.job.plan)
    attempt.phase("validating")
    if data != b"alpha":
        return AttemptResult(status="invalid", reason="unexpected_input")
    attempt.phase("running")
    attempt.admit_action()
    output = data.upper()
    attempt.phase("freezing")
    artifact = attempt.store.put_blob(output)
    attempt.phase("evaluating")
    assert attempt.store.get_blob(artifact) == b"ALPHA"
    attempt.phase("cleanup")
    attempt.phase("committing")
    return AttemptResult(status="succeeded", artifact=artifact)


worker = WorkerProfile(implementations=(implementation,))
status = campaign.run(worker, execute)
assert status.succeeded == status.attempts == 1
assert status.spent == allowance
assert Campaign(root).audit()[-1].kind == "succeeded"
```

Reopen with `Campaign(root)` and call `run(worker, execute, workers=...)` to resume compatible work. `status()` reports queued and active slots, terminal dispositions and the reserved, spent and unresolved budget. A returned status can contain queued slots when no compatible capacity or budget is available. `results()` reads the immutable evidence attached to terminal attempt receipts. `audit()` validates the hash-linked journal, plan, job projections, committed references and attempt totals. Use the accepted campaign receipts as the input to a campaign analysis.

## Run a verified branch

For scored runtime work, bind the job and worker to `RUNTIME_IMPLEMENTATION` from `continuum.campaign.runtime`. Use the same `LocalStore` for the campaign and an explicitly registered `Experiment`. Capture a published checkpoint with the [local execution API](local-execution.md), and stage a `BranchSpec` containing that cut, its intervention, replicate, experiment ID and exact policy and evaluator identities. Put that record's reference in `CampaignJob.plan`, then use `execute_runtime_attempt(attempt, experiment)` as the worker callback.

This binding verifies the branch plan and restored state before action or scoring, records the campaign attempt ID in runtime lineage, and verifies the committed runtime outcome before a campaign result can be accepted. The included binding charges durable action admissions and supported offline mock provider dispatches. It uses operation deadlines and elapsed phase measurements. Select an adapter with explicit runtime charging when an experiment requires metered active or environment-time allowances.

## Leases and recovery

Low-level `claim(worker)` reserves one compatible slot, verifies its exact plan bytes and returns its current lease. Check the fence at each cooperative boundary. Use `heartbeat(lease)` to extend a fresh lease during long work. `advance` persists the ordered phases, and `admit_action(lease)` charges an action before effect. A charge can survive an interruption between admission and the effect. `complete` accepts a successful receipt only from the current attempt after all required phases and verifies the artifact bytes. The same completed receipt can be acknowledged again without a second acceptance.

`run` creates an operation deadline from `CampaignJob.timeout_ms`. Its `Attempt` checks that deadline around blocking lease operations and before effects. A successful commit checks it again after scratch teardown and within the writer transaction. A direct `claim` grants a lease, and direct `check` and `heartbeat` govern lease validity. A low-level executor can carry its own `continuum.execution.Deadline` through `advance`, `admit_action`, `admit_provider` and `complete` to apply the operation deadline at those boundaries.

`cancel()` stops new admission, marks queued slots cancelled and signals active workers through their fence checks. `recover()` expires lost leases, keeps recorded usage and removes only settled scratch whose local process owner has exited. An expired or superseded lease cannot authorize effects or a new result. An observed backwards lease clock durably fences the old grants. The chronological source for the audit is the journal sequence.

For the frozen offline canary, a terminal source result closes its unleased dependents in the same transaction. `recover()` backfills older campaigns whose failed sources left dependents queued. Cancellation reconciles those already-determined failures before cancelling the remaining queue. Use `canary_missing_sources()` to read the planned sample, exact source attempt, terminal reason and evidence digest from the audited journal. These dispositions create neither child attempts nor provider admissions. [Decision and compatibility](adr/0050-explain-terminal-canary-dependents.md)

## Provider accounting

The shipped provider binding supports the synthetic offline transport. Its admission binds the campaign, attempt, client request, model and input and output reservations before dispatch. A complete report settles measured usage. A response with missing counts establishes one dispatched request and retains the missing token exposure. An uncertain dispatch also retains the request exposure. A verified non-dispatch releases its campaign request and token reservation. An overage preserves the measured usage, including aggregate tokens without an input or output attribution, and closes new admission.

Use `provider_records(attempt_id)` to inspect admissions and their latest settlement. A trusted caller with later authoritative evidence can submit it through `settle_provider(ticket, receipt)`. Exact repetitions are idempotent, reconciliation fills previously missing facts, and a stale attempt can still settle incurred usage. Automatic retries require certified non-dispatch for all prior provider requests. Campaign result authority and usage settlement have separate fences.

Call `continuum.campaign.runtime.reconcile_runtime_provider(campaign, gateway, attempt_id=..., client_request_id=...)` to reconcile an interrupted provider settlement. It verifies the retained receipt against the exact campaign admission. For a metered Prime receipt that remains admitted, run `campaign.recover()` to settle any expired attempt before reconciling. A matching expired attempt with no committed dispatch marker closes both ledgers as `not_dispatched`. Use the same IDs to resume if reconciliation is interrupted between the two writes. Active leases, marked dispatches, and ambiguous admitted receipts retain exposure and return `False`. [Recovery decision](adr/0049-reconcile-expiry-and-publish-exclusively.md)

## Supported scope

The scheduler supports one trusted local filesystem, up to 10,000 planned slots and 32 cooperative workers per campaign. CPU, memory, disk and environment or provider slots are capacity declarations at admission. Operation deadlines and cancellation depend on the adapter returning to its cooperative checks. The billing contract covers the bill-free synthetic transport. Recovery evidence applies to process interruption. Existing fixed-report queue artifacts continue to use their original `continuum jobs` commands and readers.

The journal grows with retained admissions, phases, attempts, settlements and results. Full `audit()` materializes this history and uses memory proportional to the retained events. Plan storage and review resources for the declared workload.

[Architecture and compatibility decisions](adr/0039-fenced-local-campaigns.md)
