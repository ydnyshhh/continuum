# ADR 0011 · Versioned records

Status: Accepted for local development

## Context

Format evolution must preserve auditability.

## Options

Silent coercion, mutable upgrades or version-dispatched immutable data.

## Decision

Reject unknown schema versions and extra fields. Keep canonical bytes and independent semantic identities.

## Rejected alternatives

Implicit upgrades can silently change checkpoints.

## Consequences

Only v1 is implemented. New formats require readers or explicit lineage-preserving conversion.

## Validation

Test unsupported version and malformed fields.

## Migration

Retain source artifacts and record converted object IDs when migrations are implemented.
