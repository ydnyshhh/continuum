# ADR 0035 · Explicit offline profiles and managed runs

Status: Accepted after independent implementation review. See the milestone tracker for verification status and evidence.

## Context

The local execution runtime exposes independently usable recording, capture, fork, rollout, and audit operations. A minimal wheel also supports the original commands. Extension authors need an API and a discoverable command path for configuring and reproducing a bounded experiment while preserving both surfaces.

## Decision

- Keep the low-level runtime operations public. Add artifact validation that reads the recorded scope and referenced bytes without opening participants. Add fresh restore as an explicitly recorded open branch that verifies components and probes without proposing or applying an action. Both use existing runtime validation paths.
- Resolve versioned, bounded TOML settings with defaults, file values, and explicit operator overrides. Record which fields came from each source. Accept an alias from an explicit process-local registry. The caller supplies trusted construction code and a static profile describing matching component, policy, and scoring contracts. Config data selects an installed registration through that registry and contains no executable references.
- Provide a pure planning path that checks declared capability, treatment names, and maximum action admissions. It reports a zero provider-call limit for the bundled offline profile. Trusted caller registrations must satisfy the same offline contract. Dry-run and doctor do not invoke the profile constructor or open participants.
- Give runtime-created policy views the attempt scope and cooperative operation deadline for request fencing by future trusted adapters. They are adapter-side control metadata. They do not enter model-visible messages, policy checkpoint bytes, or persisted action identity by default. Existing construction from history and action budget remains supported.
- Implement managed execution by composing the low-level APIs. Bind the resolved settings, checkpoint, and treatment definitions to a versioned, content-addressed manifest. The source attempt publishes the `managed_plan` journal event after its first committed cut and before any admission or branch creation. Managed audit checks the exact manifest bytes against this independent ordered record. Earlier low-level journals continue to use their original event kinds and bytes. Publish a complete managed run directory after a data-only audit validates the journal against the plan. Scored and invalid results stay distinct. Callers needing partial run evidence use a directly owned local store.
- Add the `continuum experiment` command group alongside the existing entry points. Versioned machine output, bounded redacted diagnostics, and documented exit classes cover the new commands independently. Use a deterministic bundled profile and a separately installed extension compiled against the public API.
- Define ordinary source line endings as LF in the root Git attributes so the same export and checkout supply identical build inputs. Keep nested byte-preservation rules for frozen compatibility evidence. The existing wheel hook normalizes creator metadata after a standard build. Evidence records the environment and input boundary for every matching artifact hash.

## Alternatives

Dynamic entry-point discovery would expand the trust boundary and make dry-run less predictable. A second workflow engine would duplicate runtime lifecycle, branch lineage, and cleanup. Reusing the old command names for distinct serialized outputs would make scripted compatibility harder to preserve.

## Consequences

Registration is explicit and a local program can offer additional profiles without modifying Continuum. Profile and result descriptions are data and can be audited without importing their implementation. The managed path covers fresh, finite, single-process offline runs. A portable archive, durable resume, external provider dispatch, and automatic discovery each require their own independently verified contract.

## Verification

Verify missing and duplicate registrations, redacted invalid settings, zero constructor calls in preflight, binding mismatches, run artifact integrity, branch counts and attribution, and low-level validation/restore behavior. Run the old demo and a separate wheel-installed extension on Windows and Ubuntu. Measure elapsed offline setup and first scored continuation on the declared host and retain exact version, commands, and output evidence. Verify ordinary source and protected historical bytes with both checkout conversion settings and measure matching builds from the declared inputs.
