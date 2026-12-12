# ADR 0006 · Event order and publication

Status: Accepted for local development

## Context

A local audit requires causal order and a visible completion boundary.

## Options

A mutable log, SQLite outbox or one immutable staged run.

## Decision

Use a synchronous hash-linked ordered ledger, fsynced record writes and a same-parent directory publish once a complete run can be audited.

## Rejected alternatives

A shared mutable append log creates torn-record recovery requirements. SQLite orchestration is later scope.

## Consequences

Failed runs stay unpublished. Abrupt termination can strand a private stage. No power-loss durability claim.

## Validation

Test ordering and corrupted ledger, and inject commit failure before publication.

## Migration

M3–M4 can add crash reconciliation and immutable multi-stream segments.
