# ADR 0015 · Offline effect surface

Status: Accepted for local development

## Context

Task and trace data must never trigger real operations.

## Options

General shell with conventions, a network proxy or capability-limited fixture tools.

## Decision

Expose fixed offline tool actions in a trusted process. Store no credentials and read no global tool config. Record the fixture-only policy.

## Rejected alternatives

A host shell or provider path changes the threat boundary.

## Consequences

Untrusted agents and secret-bearing input are outside the host trust contract.

## Validation

Run the CLI offline without credentials, assert strict config and verify authorized transcript only.

## Migration

Future isolation must enforce network and credential policy outside the agent runtime.
