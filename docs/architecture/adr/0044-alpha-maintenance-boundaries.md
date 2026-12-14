# ADR 0044 - Document and verify the existing offline alpha surface

Accepted for offline preparation. [Release checks and owner decisions](../release-alpha.md)

## Context

The generic execution SDK, legacy fixture reader, portable workspace store and campaign ledger have separate authority and format boundaries. Release preparation needs a small path through the existing high-level API and a tested escape to explicit sessions.

## Decision

Start public documentation with the generic SDK and installed synthetic quickstart. Verify the installed command path and the independent scheduling consumer during the distribution gate, including two source cuts and a nested branch. Keep each legacy reader, artifact identity, and managed one-cut workflow.

Use the existing bounds for executable state. LocalStore covers bounded objects. Streaming workspace manifests and bundles cover their separately declared portable trees. A future integrated streaming participant must bind schema, namespace, and backend identity, verify complete referenced content, and pin it through capture, active restores and accepted attempts. A POSIX executable-bit profile would gain its own declared schema and restore tests. The existing portable profile preserves names, kinds, file bytes and topology.

Keep provider and evaluator integrations optional. Inspect's documented checkpoint process captures registered agent, filesystem and sample history state on eligible scaffolds. Prime's current Verifiers documentation distinguishes tasksets, harnesses, traces and model calls. The locked adapter versions remain Inspect AI 0.3.167 and Verifiers 0.1.4. Supporting successor checkpoint and steering APIs needs an independently tested compatibility profile before a lock change. [Inspect checkpointing](https://inspect.aisi.org.uk/checkpointing.html) · [Verifiers architecture overview](https://docs.primeintellect.ai/verifiers/overview)

Supply-chain verification retains local artifacts and documents observed base dependency metadata. Project licensing, redistribution, package version, disclosure and publication remain explicit release decisions.

## Validation and rollback

Run the package, navigation and historical reader gates under the locked dependency profile. Record branch coverage and profile exclusions with the exact source. If documentation or package tooling regresses, revert those changes and keep the previous development distribution and historical artifacts. Runtime records and persisted formats retain their existing readers. [Compatibility corpus](../../compatibility.md)
