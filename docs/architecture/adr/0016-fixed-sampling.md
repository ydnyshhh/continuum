# ADR 0016 · Fixed scheduling

Status: Accepted for local development

## Context

The comparison must be auditable without adaptive stopping.

## Options

Fixed serial repeats, adaptive allocation or distributed scheduling.

## Decision

Freeze ordered arms and repeat count before execution. Keep deterministic repeat index and stable rollout ID.

## Rejected alternatives

Adaptive scheduling introduces a new estimand and operational evidence requirements.

## Consequences

No adaptive or inferential claims; invalid attempts are visible.

## Validation

Verify cardinality, duplicate rejection, stable IDs and multiple repeats per arm.

## Migration

Reserve versioned plan variants for later worker and allocation protocols.
