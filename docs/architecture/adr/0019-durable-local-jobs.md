# ADR 0019 · Durable local orchestration

Status: Accepted for M4 implementation

## Context

A process can exit during restore, execution, artifact promotion, or status delivery. The scheduler must preserve verified results, enforce the campaign action cap under concurrency, and retain uncertainty from interrupted work.

## Options

A memory queue, one local transactional registry, or a remote broker. Worker execution may use processes or bounded threads around the existing synchronous fixture interface.

## Decision

Freeze the source plan and queue policy before admission. Use one SQLite WAL job registry per prepared comparison. Emit canonical hash-linked transition events in the same transactions as lease, budget and result changes. Each retry retains its rollout ID and acquires a fresh attempt ID and fence. Validate the lease when result promotion begins and immediately before the job outcome and action usage commit.

Use a bounded thread pool around trusted deterministic fixture execution. Each attempt restores independent state. A heartbeat maintains the lease while a tool or evaluator runs. A durable cancellation flag gates further action admissions. Eligible operational failures and expired leases receive bounded retries. One result reference per logical rollout prevents duplicate publication.

Store result bytes outside the job database. Workspace promotions write an attempt-owned CAS pin with the frozen terminal. The committed attempt keeps its pin. Recovery releases pins associated with settled attempts that published no result. Publication holds the registry writer lock through promotion and result settlement, giving a consistent lock order across SQLite and CAS.

Reserve the restored branch's full action allowance in the same transaction as claim. Settle observed usage with the result or graceful stop. Charge unresolved exposure against capacity after a hard interruption. The fixture has zero model calls and no billing.

Schedule uses the artifact store’s lexical absolute path for publication. The registry uses the same path policy for all job operations, including when reopening the scheduled directory.

The scheduled report checks a committed terminal’s retention pin in the same catalog transaction that loads the terminal.

Lease expiry and retry readiness use the host's monotonic clock. Attempt and event timestamps use the wall clock for audit. The registry records the boot identity alongside deadlines so processes sharing that clock can reopen a campaign during the same boot. Linux uses the kernel boot UUID and Windows uses the kernel boot sequence. [Windows boot sequence](https://learn.microsoft.com/en-us/windows-hardware/drivers/ddi/ntddk/ns-ntddk-kuser_shared_data)

On the first claim or cancellation in a new boot, a registry writer retires prior-boot leases inside the same SQLite transaction as recovery. It records each abandoned reservation as unresolved once. Eligible attempts can retry immediately under existing generation and action-cap limits. Pending retries from the old boot are also eligible immediately. An old lease is fenced before recovery, and completed outcomes and events remain available for audit. The supported execution scope is a trusted host with one shared monotonic clock namespace and an available boot identity.

## Consequences

Short-lived SQLite connections disable automatic WAL checkpoints. SQLite's exclusive last-close checkpoint compacts the log after overlapping readers and writers quiesce. Scope is one local filesystem and one host. The registry and CAS need a quiescent, complete backup to preserve cross-store references. A crash before a registry commit may leave unreferenced immutable record metadata. Recovery reclaims private scratch for settled attempts only after the operating system releases their advisory ownership locks. The replacement attempt uses an independent path.

On Windows, Python can return a zero link count when a file-handle lookup falls back to directory metadata. Registry inspection briefly rechecks that ambiguous result and requires either a verified single-link regular file or a confirmed missing path. A persistent unknown count, hardlink, reparse point, or nonregular file fails verification. [CPython 3.12.11 Windows stat implementation](https://github.com/python/cpython/blob/v3.12.11/Modules/posixmodule.c#L1723-L1849)

## Validation

Test lease expiry and post-promotion fencing, duplicate completion and final budget races, cooperative cancellation, bounded retries, scratch cleanup incidents, and process exit before and after result commit. Audit a scheduled fixture on both backend implementations. Run the synthetic registry benchmark with the same durable path at concurrency 1 and 32. [Implementation guide](../implementation.md#local-orchestration)

## Compatibility

The serial fixture and comparison audit keep their legacy artifact contracts. Scheduled runs use a separate prepared header and job ledger. Existing published runs remain readable through their original audit route.

Job registry version 2 stores the monotonic clock's boot identity. Status and audit can read version 1 without upgrading it. The first claim or cancellation migrates a version 1 registry transactionally, treating its wall-clock leases and retry waits like deadlines from a prior boot. Migration preserves committed results and the existing event chain. Version 2 registries require the updated registry reader.
