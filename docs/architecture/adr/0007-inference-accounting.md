# ADR 0007 · Scripted usage and retries

Status: Accepted for local development

## Context

Unknown external usage cannot be audited as zero cost.

## Options

Register provider machinery now or bound the local scripted path.

## Decision

Charge every admitted fixture action uniformly. Use zero provider calls by construction. Persist attempt identity and invalidity without retrying.

## Rejected alternatives

External gateways and operational retries have no local acceptance evidence.

## Consequences

Local counters are action counts. No billing or exactly-once provider claim.

## Validation

Test forced action budget and valid budget exhaustion.

## Migration

M4–M5 can add durable reservation and uncertainty records.
