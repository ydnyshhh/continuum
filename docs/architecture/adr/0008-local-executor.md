# ADR 0008 · Local execution boundary

Status: Accepted for local development

## Context

The initial slice must run from immutable references and avoid distributed infrastructure.

## Options

Synchronous transaction, threaded/async executor or distributed workers.

## Decision

Use one synchronous local orchestration transaction and independent restore handles. Keep storage identifiers independent of live handles.

## Rejected alternatives

A worker pool requires bounded resources, cancellation and recovery semantics beyond this gate.

## Consequences

Serial execution is the supported mode. Failed transactions clean up on Python exception; hard kills can leave staging.

## Validation

Test independent restores, session-lock contention and fresh branch cleanup.

## Migration

An async executor can wrap isolated operations with explicit lifecycle and cleanup.
