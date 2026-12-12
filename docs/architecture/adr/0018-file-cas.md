# ADR 0018 · File content and local reference graph

Status: Accepted for M3 implementation

## Context

The M2 workspace snapshot stores base64 file data inline. Small branch edits duplicate the rest of the workspace in each state record. M2 experiments are already auditable by content ID.

## Options

Use inline payloads, per-file objects or chunk-level objects. Coordinate catalog and collection with a local lock or an independent process service.

## Decision

Store raw SHA-256 objects under `objects/sha256`. Canonical workspace manifests describe sorted portable paths, directories and file blob descriptors. A terminal manifest points to the same workspace format and retains the terminal transcript, reason and remaining budget. The process-facing state and evaluator interfaces continue to receive verified typed snapshots.

A per-run SQLite WAL catalog tracks objects, exact child edges and roots. A local immediate transaction coordinates reads, publication and collection. Workspace capture atomically stages the tree with a temporary pin and releases it after publication. A permanent checkpoint root is committed before publishing the named checkpoint. A workspace terminal and its retention root commit in one catalog transaction. Immutable data is flushed and exclusively published before any catalog entry can reference it.

Mark and sweep uses permanent roots, explicit pins and the grace period to retain reachable content. A failed live-graph validation aborts collection. Collection operates only on reserved object namespaces.

## Rejected alternatives

Keep inline payloads solely for compatibility with M2. Chunking, delta chains, remote coordination and mutable reference counters lack a measured performance requirement for this fixture.

## Consequences

The store favors safety over reclamation after abrupt termination. A crash can leave an unregistered object, an unfinished staged file or a conservative durable pin. Grace-aged unregistered objects and CAS staging files are eligible for collection. A checkpoint pin committed before a crash in named publication stays retained. Explicit reader pins survive process death and can be released after confirming the reader is gone.

The full run directory, including the catalog, workspace objects, artifact records and published metadata, is one backup unit. Back up after writers and readers close. A missing catalog or damaged recorded graph fails verification. Separate or out-of-sync copies of these components are outside the recovery contract.

Operations use short-lived connections. Commit-time automatic WAL checkpoints are disabled to avoid a checkpoint racing a WAL reset on affected SQLite versions. The exclusive last close performs checkpointing. Continuous connection overlap can postpone this compaction. [SQLite WAL-reset notes](https://www.sqlite.org/wal.html#the_wal_reset_bug)

## Validation

Conformance covers deduplication, exact round trips, byte-corruption refusal, concurrent writers, cross-process pins, collection recovery and deliberate process exit before and after named publication. The local storage benchmark compares file bytes against the same legacy snapshot workload. [Implementation guide](../implementation.md)

## Migration

The reader checks both artifact kinds using their original canonical schema. A copy-forward migration bundle records original and derived IDs. The verifier rebuilds the original inline bytes from the new objects and checks their original SHA-256 identities. Original runs remain the authority for experiment, plan, event and outcome identities.
