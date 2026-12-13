# ADR 0039 · Fence local campaigns and preserve provider exposure

Status accepted for the bounded local campaign profile.

## Context

Typed execution can capture and compare explicit branch plans across domains. Campaigns need durable admission, retries, cancellation and budget reconciliation across independent attempts. Operator interruptions and ambiguous provider responses can leave resource usage after a worker loses publication authority.

## Options

Extend the fixed report queue schema, introduce a versioned campaign ledger alongside it, or move campaign admission and settlement to an external scheduler. Adopt the separate local ledger to preserve the existing fixed-queue artifact and result identities while reusing the local execution store and attempt scratch ownership contract.

## Decision

- Freeze a named campaign namespace, policy and ordered slots before lease admission. A scoped rollout identity binds the campaign and immutable job record. Each retry gets its own attempt ID and higher generation. The worker advertises exact adapter bindings and capacity separately from cumulative usage. Job admission reserves both vectors in a single SQLite WAL writer transaction.
- The worker verifies the immutable plan before receiving a lease and binds domain execution to the exact registered plan. Explicit restoring, validating, running, freezing, evaluating, cleanup and committing phases are journaled in order. A successful result requires that full sequence and verified artifact bytes. A result transaction compares the active generation, attempt, slot and plan and commits one terminal receipt. Repeating the exact receipt can acknowledge it again.
- A tool action charge means durable admission immediately before its effect. An interruption after charging preserves the admission. The execution journal and its typed result describe the observed effect separately. The scheduler keeps private scratch under the existing process-ownership locks. Recovery removes only scratch for settled attempts whose owners have exited.
- Claims use the same-host monotonic clock. Phase and expiry decisions use persisted observations of that clock. A worker guard that observes a backwards clock durably expires active leases before returning its refusal. Recovery also fences old grants at admission on a backwards observation. Journal sequence orders events. The worker enforces operation deadlines cooperatively at declared boundaries. Noncooperating callbacks can hold local resources until their process exits.
- Synthetic provider dispatch requires a separate durable request reservation inside the lease allowance. A verified non-dispatch releases the campaign request and token reservation. The provider gateway retains its own admission counters. A partial or uncertain dispatch retains unresolved exposure. Known totals with incomplete component reporting are retained separately from input and output. An overage closes further admissions. Exact settlement can be replayed after lease loss and reconciliation can fill missing facts without rewriting measured ones.
- A worker failure can retry when policy and budget allow and each prior provider admission is certified non-dispatched. A possibly dispatched request keeps its exposure and blocks automatic retry for that attempt. Accepted results, campaign usage and individual attempt records reconcile through the journal. State and result projections have independent integrity checks.

## Consequences

The profile runs on one trusted local filesystem with at most 10,000 planned slots and 32 cooperating workers. CPU, memory, disk and environment or provider slots are scheduler admission declarations. Operation time is checked cooperatively, and adapter-reported runtime counters consume reserved campaign budget. Billing evidence covers the supplied offline provider profile with no billable calls. A local storage failure, failed restore, evaluator failure, cancellation and an ordinary scored task result retain distinct dispositions. A local process crash can leave immutable evidence without a campaign receipt and attempt scratch for recovery. Power-loss and remote coordinator guarantees require separate evidence.

## Validation

Exercise coherent resource claims, monotonic-clock reversal, durable action admission, exact generation fencing, repeated completion, cancelled or invalid restore paths, unknown and over-budget provider receipts, process interruption at publication boundaries and audit projection checks. Measure an explicitly unscored synthetic workload through the same durable scheduler. Exercise actual generic branch and synthetic registered-provider continuations separately. Keep the original fixed job CLI under its existing conformance tests.

## Compatibility and migration

Campaigns start with a separately versioned registry and the existing bounded local execution artifacts. The fixed queue uses its original reader and event schema. An old fixed plan stays reproducible through its existing command path. A new campaign references a separately validated plan and binds the exact worker implementation locally.
