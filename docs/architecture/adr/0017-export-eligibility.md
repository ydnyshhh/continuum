# ADR 0017 · Audit data and export eligibility

Status: Deferred implementation

## Context

Forced actions and evaluator metadata cannot be mistaken for model behavior.

## Options

Export all trace content for training, or explicit eligibility policy.

## Decision

Persist raw restricted audit data and typed origins. Defer dataset exports to M15.

## Rejected alternatives

Unfiltered training exports can leak privileged data and mislabel actions.

## Consequences

Report JSON is descriptive. No training export or learning claim.

## Validation

Verify forced action provenance now. M15 requires masks, lineage, split and eligibility conformance.

## Migration

Keep derivative export schemas distinct and retain source hashes.
