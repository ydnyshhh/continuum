# ADR 0009 · Frozen evaluator input

Status: Accepted for local development

## Context

Fixture assertions must stay outside the policy view.

## Options

Shared mutable runtime, frozen input in trusted process or isolated subprocess.

## Decision

Pass immutable terminal artifacts to the trusted deterministic evaluator. Keep expected output in private fixture wiring.

## Rejected alternatives

Process sandboxing needs M10 evidence. Sharing mutable state would let scoring alter treatment.

## Consequences

This controls data flow for the bundled trusted policy, with no adversarial Python isolation.

## Validation

Test terminal freeze and evaluator failure handling.

## Migration

Use the same frozen-record protocol across a later isolated evaluator process.
