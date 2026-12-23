# ADR 0030 · Derived export provenance and eligibility

Status: Accepted. Extends ADR 0017 for the named fixture protocols.

## Context

Source experiments contain counterfactual actions, evaluator artifacts and invalid attempts. The existing logical report comparisons use deterministic repeat indices. Those repeats provide descriptive scores. M8's paired R0 fixture supplies a separate discovery stream and a frozen, independently keyed confirmation stream with simulated ground truth.

## Decision

Publish versioned local bundles with an immutable source inventory, a fixed transformation version, registered split roots, eligibility thresholds, rejection counts and SHA-256 descriptors for bounded canonical JSONL shards. Keep source files intact. Readers check canonical records, lineage, unique derived keys and payload digests. A caller can supply a retained manifest hash to anchor validation to a specific bundle.

Each dataset reader computes the source identity and indexes the full root assignments once after loading its bound manifest. Every row checks its source identity, full root assignment, dataset split, policy, and evaluator. Open-state bindings use the same lineage rules.

Use only R0 stage evidence for preferences and critic targets. Verify the registered cuts, plan bindings, disjoint attempt identities, source outcomes, frozen choice and confirmation against the existing M8 replay. Assign R0 roots by fixture ordinal across source seed changes and exclude every sibling of a held-out root before deriving candidates or targets. Preserve both source and split-root identities in each row. The synthetic context excludes transition and evaluator internals. Logical report-repair keeps its whole root in the evaluation split. It supports raw diagnostics and the open-state taskset only.

Preferences compare the fixed original and prespecified alternative within one restored R0 cut under one continuation policy and evaluator. Complete confirmation needs a measured improvement and a positive interval lower bound that both meet recorded thresholds. Preference and critic actions are `externally_intervened` labels with a zero mask across the entire action span. The interchange schema records exclusion from model-generated-token loss. Downstream objectives can interpret the attribution only if they honor that contract.

Bind each open-state taskset to an audited M9 transition-anchored execution and a fresh successful probe. The M6 loader projects the authorized prefix and one remaining action into the pinned Verifiers evaluation adapter. Its fixture samples one continuation through the public adapter and scores the resulting frozen state. The open-state training request raises a capability error because the adapter has no token alignment or trainer loss-mask integration.

## Rejected alternatives

Deterministic report repeats cannot substantiate an independently confirmed improvement. Importing a generic analysis report would also permit fabricated state and outcome bindings. Root-local R0 discovery and confirmation have an enumerated source protocol and reproducible byte-level audit.

Direct trainer exports require supported tokenizer, loss and trajectory contracts. The current Verifiers integration verifies the evaluation interface through one intercepted local request.

## Consequences

The split roster applies to the registered synthetic corpus. Separate roots are fixture instances drawn from shared synthetic scenario families. The partial R0 context serves export and analysis conformance. Learning quality and generalization require separate evidence.

The logical report raw format can retain typed failures and known-good comparison actions for analysis. The evaluation taskset requires complete valid source evidence. General imported traces, caller-defined split rosters, secret-bearing records and open-state training have no supported export path.

## Validation and migration

Verify the source and derivative negative cases in `tests/test_exports.py`. Run the pinned Verifiers optional extra for both successful and unsuccessful fresh continuations. Existing checkpoint, M8 and M9 schemas retain their original encoding. The new derivative schemas use version 1 and refer to existing immutable identities.
