# ADR 0003 · Canonical artifacts

Status: Accepted for local development

## Context

Comparison identities and state references must be stable and independently verifiable.

## Options

RFC 8785, pickle or a restricted canonical JSON profile.

## Decision

Use compact UTF-8 JSON with sorted keys, unescaped Unicode, no normalization, finite values and SHA-256 of the canonical bytes. Persist integer scores and rationally derived report metrics.

## Rejected alternatives

Pickle can execute code. A full RFC 8785 dependency adds complexity for the selected schema.

## Consequences

Every persisted runtime record uses JSON and explicit version. The file tree is one bounded object.

## Validation

Test canonical golden bytes, duplicate and noncanonical input, hash mismatch and missing payload.

## Migration

Add a separately identified canonical profile before accepting a new encoding.
