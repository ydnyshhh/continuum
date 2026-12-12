# ADR 0013 · Native integration boundaries

Status: Deferred implementation

## Context

A native session fork may expose only a turn boundary and opaque state.

## Options

Infer state from logs, synthesize missing state or require a documented control surface.

## Decision

Reserve purpose-specific managed-harness adapters for M7 and require evidence per tier.

## Rejected alternatives

Synthesizing hidden state breaks fidelity and provenance.

## Consequences

The scripted adapter is the only bundled policy adapter.

## Validation

M7 must test actual SDK versions, approved fixture and supported interception granularity.

## Migration

Add managed harness protocols without extending the stepwise guarantee to native sessions.
