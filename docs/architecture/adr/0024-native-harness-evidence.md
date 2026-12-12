# ADR 0024 Verify native harness tiers at their public boundaries

## Status

Accepted for the scoped M7 fixtures.

## Decision

Pin native verification to checked Linux AMD64 vendor executables and use the documented Codex App Server stdio and Claude Code CLI streaming contracts. Require a private synthetic profile, disposable working directories and an operating-system network namespace containing loopback alone. Supply canned responses through that namespace. Store only normalized, allowlisted events with text digests and locally observed usage.

Validate Codex session forks at completed plain-text turn boundaries by comparing source and copied history and checking the returned child identity, lineage and cwd. Provision workspace state independently through Continuum's verified snapshot store. Pair each of two branches to its own restored directory and verify the parent and sibling remain unchanged after a controlled marker write. Validate the Claude CLI fork through its separate session identity, declared cwd and observed inherited conversation in the next mock request. Restrict Claude compatibility to observation and session forking.

## Consequences

The operating-system isolation and canned endpoints make the native protocol gate reproducible without provider credentials, model charges or user session data. The normalizers remain useful for the checked protocol shapes without adding runtime SDK dependencies. Compatibility changes require a new version review and actual fixture smoke.

The verified scope covers Codex T0 through T2 and Claude Code T0 through T1. Usage values represent harness observations in a canned turn. Opaque session identities are local to the fixture run. Live providers, hidden state, arbitrary tool interventions, cross-harness state equivalence and machine migration remain outside this decision. Commands, platform details and retained evidence are in the [M7 compatibility report](../m7-native-harnesses.md).
