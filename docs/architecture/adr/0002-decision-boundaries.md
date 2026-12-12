# ADR 0002 · Pre-action cut

Status: Accepted for local development

## Context

An unexecuted proposal is required for action substitution.

## Options

Before admission, after action completion or arbitrary events.

## Decision

Capture only a current pre-action proposal under the session lock. Store its digest independently of the transcript.

## Rejected alternatives

Completed actions already changed state. Arbitrary history offsets lack a quiescent cut.

## Consequences

An outstanding operation prevents a competing checkpoint. The restored source proposal serves as provenance only.

## Validation

Test busy capture, stale proposals, exact prefix and after-action rejection.

## Migration

Add explicit new boundary contracts in a versioned manifest.
