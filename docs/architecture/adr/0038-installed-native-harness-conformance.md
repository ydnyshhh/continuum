# ADR 0038 Installed native harness conformance

## Status

Accepted for the pinned offline integrations and the separate Claude workspace experiment.

## Context

The historical native fixtures exercised actual vendor executables and retained redacted evidence. Running them required a source checkout. Consumers need reproducible execution from the installed package and a way to compare a local executable and requested operation with the evidence-backed profile.

## Decision

Ship the fixture launchers inside the existing wheel with the `continuum.native_harnesses` Python API and its module CLI. Preserve the original scripts as thin compatibility entry points. Recognize exact CLI versions and record exact binary sizes and SHA-256 values. The public launcher requires Linux AMD64 and an unprivileged account and creates new user, mount, PID and network namespaces before building a disposable chroot. The isolated worker checks the unprivileged mapping, PID and loopback. Launcher and fixture system helpers receive only a fixed system path and locale. The launcher fingerprints the provisioned file before launch, fingerprints the private copy, and checks the reported CLI version inside the chroot. The vendor process receives a synthetic home, explicit environment, and a loopback-only canned model endpoint. Codex shell tools and web search are disabled, and the serial client rejects server requests. The ordinary Claude fixture exposes an empty tool set.

Keep the existing canonical reports and observations byte-compatible with their original schemas. Audit the report, normalized observations, branch lineage, expected usage and declared workspace objects before publishing the staged bundle. Provide the same bounded, read-only audit independently of the binaries. The audit verifies the retained bytes and their relationships. Native process execution is established separately by the gate.

Use a separate explicit Claude command for the read-only workspace experiment. Give each fork its own materialized copy of the same verified single-file snapshot and change the file in the control. Restrict the two forks to `Read` and use fixed paths inside the chroot. Require the canned endpoint to observe the correct tool call and tool result for the corresponding fork. Record canonical workspace and observed content digests, keep the ordinary Claude profile at T0–T1 and record the additional pairing as evidence for the one-file experiment.

## Consequences

Consumers can run the same native fixtures from a minimal offline wheel and audit their artifacts on Windows or Linux. Executable bytes remain separately provisioned. Static host checks identify obvious blockers before a run. The isolated run is the check for actual namespace support.

Supported tiers apply to the named public protocol boundaries. Native action replacement, running-turn interruption, compaction equivalence, session interchange and live model execution require separate evidence. [Compatibility matrix and reproduction](../native-harnesses.md)
