# ADR 0012 · Coordinated browser cut

Status: Deferred implementation

## Context

Browser storage alone cannot restore controlled backend state.

## Options

Storage-only, coordinated participants, or native VM capture.

## Decision

Reserve coordinated participant barriers for M12, including backend and pending jobs. No browser adapter at M2.

## Rejected alternatives

Storage-only is insufficient; native VM does not guarantee external backend state.

## Consequences

Browser capabilities remain unsupported.

## Validation

M12 must include stale/missing backend negative controls and independent restore evidence.

## Migration

Introduce participant epochs in a new manifest version after conformance.
