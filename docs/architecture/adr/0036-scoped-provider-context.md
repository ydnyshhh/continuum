# ADR 0036 · Restore accepted provider context with scoped usage receipts

Accepted after independent review. See the milestone tracker for exact-revision platform verification.

## Context

The local runtime restores declared participant bytes, tool action lineage and an admitted action budget. Its provider integration must reconstruct only the authorized context of a continuation. The established report-specific provider remains useful for reading and reproducing prior runs. A branched provider policy also needs exact request accounting when transport returns late, delivers incomplete usage or reports uncertain dispatch.

## Options

Extend the report provider's historical record schema, introduce a typed registered-tool profile alongside it, or reconstruct a vendor-native session from the runtime action history. Compose evaluation through a public pinned scorer or reimplement its behavior in the runtime.

## Decision

- Name each visible tool explicitly and bind it to a locally owned v2 action codec. The registered-tool policy fingerprints the model ID, public instruction, tool schemas, completion limit, provider limits, context schema and transport implementation. Artifact data selects no executable code. Enforce one tool call, bounded wire shape, exact response model and strict typed arguments. Only the synthetic mock transport is shipped for this profile.
- Persist the accepted public prefix as policy context. A selected assistant tool call keeps its exact ID and arguments spelling. The next actual observation uses that ID. Keep a just-proposed assistant reply outside a before-action checkpoint and account for it in the provider ledger. Forced controller-visible actions become separately labeled user messages with real observations. An audit-only action sends an observation-only user message. This visibility is part of the experimental treatment, and no controller action becomes sampled assistant history.
- Reserve call and token exposure in the local SQLite ledger before dispatch. Include the runtime experiment, trajectory, branch and attempt in the operation scope, along with the accepted prefix digest and remaining action budget. Reuse only the same settled request within that exact scope. A trusted transport can certify non-dispatch. Missing or ambiguous usage retains exposure, and an accepted late reply settles its observed usage before the deadline or cancellation affects execution. No implicit uncertain retry or monetary estimate is performed.
- Independently record one durable acceptance per runtime invocation and selected receipt. Bind the attempt, provider request, matching action and observation digests before advancing policy context. Restore verifies accepted prefixes and their receipts without dispatch. A provider acceptance is evidence of the policy observing the action, and the execution journal establishes whether the observation and outcome committed. A ledger failure leaves any already reserved provider usage accounted for.
- Use the same generic runtime and frozen evaluation contract for the two bounded SWG visible-input families. Record exact public source provenance and use independent local projections. Exercise the public pinned Inspect scorer directly against results from verified frozen state. Keep native private checkpoint import and general SWG runtime execution outside this trust boundary.

## Rejected alternatives

Changing v1 serialization would alter historical records. A vendor response tape alone cannot establish a new result for an intervened input. Session identifiers, guessed tool-call pairs and synthetic assistant history cannot establish provider context equivalence. A controller-side ledger cannot certify exactly-once delivery or external billing.

## Consequences

Checkpoints with provider context depend on a matching retained ledger, the registered adapter settings, and the ordinary runtime artifacts. The profile supports trusted in-process adapters and cooperative cancellation. No hosted model capability, hidden provider state, billing accuracy or hard cancellation is demonstrated. Optional Inspect code loads its SDK only for evaluation under the tested pin. Historical v1 provider artifacts and the legacy SWG branch-pack reader keep their established meanings.

## Validation

Exercise typed tools and exact restored public pairs, independent matched original and alternative trajectories, declared visibility, receipt scope, mismatched and missing context, duplicate calls, late responses, in-flight uncertain cancellation, and failed decode after transport replies. Run two independent benign task families against the same generic runtime with exact native scorer parity. Preserve the historical accounting and artifact regression gates. Record exact commands, platform results, and supported boundaries in the tracker.

## Migration and rollback

Use a separate ledger for registered-tool continuations. Continue opening historical artifacts with the original provider classes. Reopen the new context alongside its usage ledger and trusted registered codecs. Changing replay-relevant settings or transport identity requires a new continuation profile.
