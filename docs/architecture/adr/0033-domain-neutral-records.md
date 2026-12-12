# ADR 0033 · Domain-neutral records and registered codecs

Accepted for the M19 local contract after independent review. See the milestone tracker for verification.

## Context

The original offline runtime and saved evidence use report-repair actions, binary rewards and a fixed set of backend fragments. Independent domains need schemas and score contracts without editing Continuum. The historical readers must retain their original bytes and identities.

## Options

Extend the v1 unions per application, accept arbitrary dictionaries, or introduce a versioned set of neutral records resolved through explicitly registered typed codecs. Keep sync validation or make schema operations asynchronous with the future runtime.

## Decision

- Use `continuum.v2` for strict immutable records and a local typed registry. A stored envelope carries the wire version and record kind. A payload carries its own namespaced schema and version along with canonical JSON text. Canonical text prevents mutable Python payload aliases and keeps the envelope independent of the registered model. A caller must resolve a payload through the expected typed codec before use. Records reject unknown fields and versions.
- Preserve action origin and pair observations to actions through a caller-assigned invocation ID. Hash exact canonical record bytes for stored record identity. Hash the role, schema and canonical payload text for payload content identity. A repeated action can share payload identity across invocations while each persisted envelope binds its own invocation and origin. Blob identity covers its exact bytes.
- Identify an invocation within an experiment by the pair of its caller-authenticated experiment scope and invocation ID. The caller allocates invocation IDs within that scope and verifies membership before associating records. M19 persists the invocation ID in action and observation envelopes. A runtime owns the association with the experiment, trajectory, branch and attempt.
- Bind component IDs to a schema, a size and digest reference, and the expected backend fingerprint. The registered JSON path validates the component slot, compatibility, size and digest before typed decoding. A component reference describes declared content. Storage, authorization, synchronization and behavioral fidelity require separate evidence.
- Require an explicit policy implementation/configuration identity and checkpoint capability. An absent declaration or `unsupported` declaration fails closed. A checkpointed policy requires a component with the declared context slot, schema and backend fingerprint. An instance is fresh by default. Sharing is permitted only for a policy explicitly declaring both statelessness and safe instance reuse.
- Bind a finite bounded scalar, optional named metric readings and an optional success flag to the evaluator identity and frozen terminal reference. Metrics declare units, direction and any bounds and can require presence. Failed evaluation or invalid execution uses a distinct typed result without score fields.
- Keep encoding, decoding, pairing, capability matching and score validation synchronous and bounded. The same value contracts can be used by synchronous callers and future asynchronous I/O. Session lifecycle, quiescence, deadlines and cancellation belong to the generic runtime milestone.
- Trust only code registered by the caller. Artifact data never selects executable module names or registers codecs. Digest verification establishes byte integrity given a trusted expected reference, with authorization and producer trust decided by the caller.

## Rejected alternatives

Per-domain unions require core edits and could change historical decoder behavior. Untyped dictionaries leave domain fields and compatibility unchecked. Dynamic plugin discovery makes artifacts part of the code-loading trust boundary. Asynchronous value validation adds an execution convention without a corresponding I/O boundary.

## Consequences

Typed model code remains in the consuming domain. The registry uses one bounded JSON profile and a strict round trip that preserves canonical bytes and the validated payload value. Component references can describe opaque bytes while the registered M19 component codec supports bounded JSON. Record validation establishes the declared compatibility and score shape. Policy purity, successful native restoration, artifact availability and experiment eligibility require separate evidence.

The root `continuum` facade resolves existing public objects lazily. The original implementations, object identities and import paths remain available. Importing `continuum.v2` can load its neutral errors and value contracts without loading the legacy report runtime or optional integrations.

## Validation

Verify canonical cross-platform vectors and typed refusal of malformed, oversized and mismatched records. Exercise scheduling and report repair through one reusable contract suite and an installed external consumer using only `continuum.v2`. Verify v1 historical identities with the frozen corpus. Check facade identity and module import boundaries in fresh processes. Exact commands and results belong in the milestone tracker.

## Migration and rollback

Existing callers can use the same root facade and v1 readers. New extensions opt in by importing `continuum.v2` and registering their schemas. A future codec revision uses a new schema version and explicit registration. Changes in the wire encoding require a separate format version. Preserve the original v1 artifact when creating any future derived conversion.
