# Share the offline replay guard

## Context

An interrupted offline controller must replay its retained decisions in order before evaluating any successor. Each scheduler renders its own request bytes and interprets its own replies. The replay and consumption checks apply across those packet formats.

## Decision

- Keep the replay guard independent of packet rendering and verdict parsing. The calling scheduler verifies the retained archive and supplies its entries in admission order. The guard checks each opaque slot and exact wire digest and returns the retained response bytes and client request ID, when recorded.
- Verify the held admission through its copied reconciliation before traversing the prefix. Recheck that reconciliation before admitting each successor. A verified terminal financial disposition can carry an absent reply.
- Fence each successor against previously consumed slots and recorded client request IDs. One scheduler owns each guard instance and calls it sequentially. The guard tracks successor identities in memory for that rehearsal and rechecks proof through its injected local verifier. The judge controller keeps typed slot checks, rejects ambiguous keys, and applies the frozen missing-ballot dependencies and phase validation.

The shared guard carries zero dispatch authority and operates through the existing offline reconciliation contract.
