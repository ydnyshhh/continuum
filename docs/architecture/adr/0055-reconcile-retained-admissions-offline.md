# Reconcile retained admissions offline

## Context

An interrupted execution can leave a consumed provider request with uncertain cost and no usable result. Restart must preserve its identity even after an independently verified terminal billing disposition becomes available. Financial proof and a recovered model result answer different questions.

## Decision

- Reconcile in a distinct copy of the retained admission evidence. Verify the original snapshot and its exact consumed request before accepting any proof. Use the original slot, request, model, wire digest and reservation to fence the reconciliation.
- Accept terminal financial evidence through an injected verifier. Keep the actual charge tied to its proof and within the original reservation. Absence of a response, a balance change, or a local timeout cannot establish a terminal disposition.
- Retain the consumed request after settlement. An unresolved request blocks progress. Terminal financial settlement may clear the financial gate while the semantic result remains unavailable.
- Make repeated settlement and restart readback verify the same immutable evidence. Rechecking must also compare the original retained admission to the copy so a consistent rewrite of the copied rows cannot change the authorization or quote.

## Boundaries

This primitive serves offline study replay with synthetic evidence. The injected verifier provides the provenance assertion within that boundary. The result gives no authority for network dispatch. Existing campaign approval, settlement and retry policies continue to govern campaign runs.
