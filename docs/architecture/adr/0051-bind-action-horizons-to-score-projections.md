# ADR 0051 - Bind action horizons to score projections

## Context

The execution journal already records a branch's declared action limit and the source checkpoint's remaining actions. Runtime and replay audit enforce their minimum as the branch budget. Score selection previously relied on a caller-supplied resource digest. Viewer and portable summaries could put branches with different limits in one group.

## Decision

Use an `ActionHorizon` with a nullable declared limit, the source remainder, and the effective number of actions. A capped score design must declare this horizon for every planned slot. Validate both pending and completed branches against it, check the source remainder against the audited cut, and carry the horizon through discovery, confirmation, and root aggregation. Compare the complete contract, including different declared limits that resolve to the same effective budget.

Project the branch horizon into the viewer treatment key and portable attempt record. Portable summaries group on that horizon, and import verifies that the admitted-action count agrees with the action stream. An admitted action decreases the runtime remainder. Early terminal outcomes can leave part of the effective budget unused.

## Compatibility and limits

The existing branch, checkpoint, outcome, and journal bytes stay unchanged. Earlier designs continue to address uncapped attempts, and their audited samples can recover the uncapped horizon from the source checkpoint. The previously absent fields are omitted on round-trip of legacy score, viewer, and portable bytes. New detached projections include the explicit horizon even for uncapped branches.

Confirmation can validate an older uncapped sample against the other cohort's inferred horizon after the frozen design binds both to the same cut. Two known horizons must match. Root aggregation still requires a common horizon across its distinct cuts.

Legacy detached tables with no horizon field retain that unspecified grouping. A portable export carries metadata and immutable references. Verifying its complete source lineage or recomputing its checkpoint budget independently still requires the journal.

[Audited score projections](0042-audited-research-projections.md) · [Generic score analysis](../../research/generic-score-analysis.md)
