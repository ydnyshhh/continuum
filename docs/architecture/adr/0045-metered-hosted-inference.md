# ADR 0045 - Meter Prime requests inside the local campaign authority

Accepted for the offline modeled protocol. [Prime adapter](../../integrations/prime-inference.md) · [Frozen research design](../../research/experiments/live-credit-assignment/protocol.md)

## Context

The structured provider stores the exact outgoing wire, accepted tool pairs, and uncertain token exposure. The campaign already decides lease ownership, action admission, provider settlement, and terminal result acceptance. Hosted inference adds external monetary exposure and model-specific context requirements to that boundary.

## Decision

Bind an immutable local approval scope to one campaign stage, run ID, plan digest, approval digest, billing alias, time window, per-model profile and tariff, request allowance, and whole-stage USD cap. A metered admission identifies the exact operation and wire and reserves against the highest declared input category, bounded billed output, and declared additional charges. Arithmetic uses integer microdollars with rounding upward. A known cache count is a subset of input tokens, and reasoning tokens are a subset of output tokens. Unknown cache attribution is priced using a conservative applicable rate.

Use the same SQLite database, provider rows, transaction boundary, and hash-chained campaign events. The additional SQL projection indexes monetary reservations. The audit rebuilds its amounts and state from admitted records and ordered dispatch/settlement evidence. Optional monetary fields are omitted in legacy canonical bytes. The historical mock provider operation and remote protocol retain their original wire and event identities. Remote workers cannot claim metered campaigns or admit metered provider requests.

Commit a one-shot dispatch marker after reserving and before handing the exact request to the Prime transport. A certified stop before that marker can release its reservation. A post-marker timeout, interruption, rejected response, or missing usage retains exposure. New requests stop during unresolved exposure or overage. Late evidence can settle an expired attempt and cannot reopen its result lease. Previously observed token, cost, and cache-write facts remain immutable. Metered result acceptance requires settled exposure for that attempt.

The same execution session API records source turns and forks restored cuts. Use a nominated local lease for metered source recording. Provider rehydration uses the accepted public assistant/tool pairs, observations, and declared continuation fields. A discarded pending decision is absent from the visible prefix. The original and alternative arms use the same controller-origin message format with actual results and preserved audit provenance.

## Consequences and verification

The local controller assumes a trusted installed application, a private credential-bearing process, and one authoritative campaign store for the approved run. Operator approval binds a unique run and its planned output. Copies of registries and spending elsewhere on the wallet fall outside the local authority. The projected amount bounds client admissions. Provider delays, usage disagreements, and final invoices need provider-side limits and separate settlement evidence.

The approval digest and billing alias are controller-supplied bindings. The ledger enforces the approved run, plan, model profile, and time window. The transport enforces personal or team billing header selection. An operational approval path still needs to authenticate the approval and verify that the configured credential and team resolve to that billing alias.

Model catalog data establishes route and selected features at readback. The exact Kimi K3 entry is currently Gateway. GLM 5.4 is Hosted and its live write entitlement, complete prompt and billed-output bounds, and Prime-specific continuation dialect need additional evidence. Both proposed stages currently have zero effective paid authorization.

Offline tests cover the two modeled dialects, symmetric controller history, request/authentication bounds, cancellation, ambiguity, concurrent budget admission, restarted reconciliation, and legacy identities. The live canary retains a separate gate for a dual-model source-to-new-cut run with authoritative billing. [Acceptance evidence](../milestones.md#m31-offline-prime-verification)

Keeping a second spending service would split authoritative lease and charge state. Serializing opaque session handles would narrow portability without proving the declared context. A production deployment, large main-study roster, and multi-host inference gateway each require their own evidence. Roll back by selecting the original mock-only job and policy profile. Keep any metered database and its authoritative receipts for audit.
