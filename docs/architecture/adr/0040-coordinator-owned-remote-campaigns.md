# ADR 0040 · Keep campaign authority on the coordinator

Status proposed for the trusted local-network profile pending conformance.

## Context

The generic runtime restores declared components, validates probes and records a frozen evaluation. The campaign ledger owns admission, leases, usage and result acceptance. Independent guests need those guarantees across a network link and after process restart. They need separate scratch and artifact stores.

## Options

The legacy loopback fixture already demonstrates authenticated transport and scoped grants. Its job and evidence records are report-specific. A general queue or external object-store service could coordinate multiple hosts, but it would need to reconcile its delivery and budget decisions with the campaign ledger. A new network adapter over that ledger preserves one authority for reservations, attempt generations and accepted results. Use that adapter for the first trusted multi-VM profile. Keep the legacy fixture and local installations operational through their existing entry points.

## Decision

- The coordinator runs on one trusted host filesystem. It persists assignments and result inventories with the existing ledger, preserves uncertainty after lost acknowledgements, and uses its own monotonic clock for lease expiry. Workers receive durations for cooperative operation guards and use their own clocks only for elapsed time. An accepted admission can authorize one cooperative effect. A partition cannot revoke an effect whose authorization has already been acknowledged. A worker that loses an admission response stops without applying it. Retain any already recorded charge.
- An explicit registry binds worker credentials, capacity, package identity and declared execution profile. Compare runtime and lock digests, the exact registered domain, policy, evaluator and component descriptors before granting work. The worker initializes the same execution runtime in private scratch. It uses verified attempt evidence and campaign receipts as separate scopes.
- Transfer closed, bounded inventories of immutable artifact references over private mutual TLS. Materialize a verified source journal through the public execution store. Replay the worker's attempt evidence into an independent proof store at the coordinator before acceptance. Keep worker journal positions out of the coordinator's source journal. Tie duplicate commit acknowledgement to the same attempt and exact evidence bytes.
- Treat incomplete artifact transfers as unpublished scratch. Scope reads to the granted input inventory and writes to the staged attempt inventory. Verify digest and declared size before publication. Keep worker cache entries for the bounded experiment lifetime. Profile timeout and transport bounds are cooperative or local to the connection.
- Keep VM provisioning separate. Prime's directed private rules carry one worker-initiated TLS port. Set the private rules before joining either VM. The deployment records separate VM identities and boots, package digests and teardown. Physical placement requires a separate provider attestation. [Prime private networks](https://docs.primeintellect.ai/sandboxes/networks) · [Prime Sandboxes overview](https://docs.primeintellect.ai/sandboxes/overview)
- The controller starts each background job once. Its observation loop retries only typed Prime management timeouts against the existing job handle. It bounds per-call timeout budgets for status and output reads and accepts completed responses only when observed by the deadline. Terminal responses and other provider errors retain their original semantics. [Offline polling verification](../evidence/m26/job-poll-offline-verification.json)

## Verification

Verify authorization, exact staged bytes, restored probes and evaluator binding, stale lease refusal, result idempotency, interrupted transfer, process and VM loss, coordinator restart and cancellation. Run report-repair and scheduling reference branches locally and remotely to compare outcome and lineage semantics. Keep local fault tests and independent two-VM evidence separately labeled. Record remaining provider exposure and check teardown after each cloud experiment.

The fourth deployment verified the staged bytes and installed package set on the original Prime VMs. The Basic cohort and 17 scaling trials reconciled 2,192 accepted results against local reference fixtures and the coordinator ledger. The retained records showed zero duplicate accepted results and zero unresolved exposure. Upload retry was exercised offline. Three earlier live controls verified recovery from process loss during restoration, process loss after action admission, and a lost completion acknowledgement. [Installed bytes](../evidence/m26/fourth-install-readback.json) · [Offline retry tests](../evidence/m26/fourth-offline-upload-retry.json) · [Benchmarks and ledger audit](../evidence/m26/fourth-benchmarks.json) · [Earlier live controls](../milestones.md#m26-second-prime-campaign-on-2026-12-13)

A Prime management status poll timed out in the final warm scaling trial. The full matched sweep, live LAN isolation and whole-VM recovery, live coordinator restart and cancellation, and capacity remain open. Independent API readback confirmed two terminal VMs and an absent private LAN after the fourth deployment. The separate polling correction passed 26 offline tests. Its live revalidation is pending. These results keep the architecture proposed for the trusted local-network profile. [Polling failure](../evidence/m26/fourth-scaling-blocker.json) · [Independent teardown](../evidence/m26/fourth-teardown.json) · [Offline polling verification](../evidence/m26/job-poll-offline-verification.json)

## Compatibility

Previously created local campaigns and historical artifact readers continue through their original entry points. The remote profile requires an exact compatible worker build and uses sealed local stores per side. The protocol assumes trusted worker processes and adapters, cooperative action boundaries, and scripted offline workloads. Public endpoint exposure, arbitrary workloads, cloud-native memory restoration, and physical-host placement require separate profiles and verification.
