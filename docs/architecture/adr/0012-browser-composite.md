# ADR 0012 · Coordinated browser cut

Status — M0 deferral, superseded for the controlled M12 fixture by [ADR 0027](0027-coordinated-inventory-browser-cut.md).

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
