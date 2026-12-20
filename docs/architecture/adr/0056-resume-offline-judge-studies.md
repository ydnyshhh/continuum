# Resume an interrupted offline judge study

## Context

A source trajectory can close and publish reusable checkpoints before one of its judges becomes financially unresolved. Resuming the study must preserve the consumed judge request and distinguish an absent ballot from a vote to keep the original action.

## Decisions

- Before evaluating successors, verify the retained source and its checkpoints through the existing execution journal. Reconstruct the admitted decision packets and compare their exact wires with the retained prefix. The replay reads completed decisions from the retained evidence.
- Require verified terminal reconciliation through the retained-admission primitive. A missing or invalid ballot stays explicitly unavailable. A recovered completion must validate against the same candidate menu and evidence set as its original packet.
- Use the frozen two-judge dependencies per source. Both direct and skeptic ballots are required for passes 3 and 7. Pass 6 also requires both challenger passes. Pass 7 can see discovery only after the trace decisions are committed. Missing dependencies make subsequent judge slots unavailable while other eligible slots remain runnable.
- Keep the replay output separate from the retained run. Native checkpoint validation and restore use the existing execution runtime. The public study uses synthetic inputs and calls only injected successors.

## Boundaries

The public conformance study covers interruption before the trace seal, terminal proof readback, and the missing-ballot rules. It carries zero provider authority. A verified offline outcome supplies neither a live billing disposition nor a live resumption grant.
