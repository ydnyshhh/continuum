# ADR 0010 · Fixed estimands and invalidity

Status: Accepted for local development

## Context

Historical reward differs from repeated original-action value.

## Options

Pool historical score, impute invalid rewards or keep distinct with valid-arm means.

## Decision

Use frozen same-checkpoint arms and descriptive means, original-relative deltas and tested regret over complete decision arms. Track invalid counts and separately labeled controls.

## Rejected alternatives

Pooling history or imputation obscures restoration failures and changes the estimand.

## Consequences

Small deterministic samples support a pipeline verification only. Missing arm data suppresses tested regret.

## Validation

Assert literal independent golden expectations and invalid-record aggregation.

## Migration

M8 adds uncertainty and preregistered confirmatory analysis.
