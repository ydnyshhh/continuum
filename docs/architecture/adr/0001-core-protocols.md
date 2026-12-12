# ADR 0001 · Protocol-owned seams

Status: Accepted for local development

## Context

The fixture needs a runner-controlled action boundary and interchangeable state representation.

## Options

A framework-owned agent subclass or structural protocols for policy, environment and evaluator.

## Decision

Use structural protocols and frozen Pydantic records. Keep runtime lifecycle and fixed tool authorization in the runner.

## Rejected alternatives

An agent superclass would couple adapter implementation to execution.

## Consequences

The policy's explicit view is its whole declared continuation state. Trusted Python implementations must remain pure.

## Validation

Run identical golden behavior through logical and workspace backends and check core imports.

## Migration

A later managed-harness interface can coexist with the stepwise interface.
