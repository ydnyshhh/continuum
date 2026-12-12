# ADR 0034 · Consistent local execution and verified branch lineage

Accepted after independent review. See the milestone tracker for verification status and evidence.

## Context

Typed action, observation, state and policy records describe a portable contract. An execution attempt also needs a consistent cut, trusted factories, scoped durable history and a read-only terminal evaluation. Existing report runs need byte-compatible readers and a stable Python and CLI path.

## Options

Generalize the original fixture runner in place, introduce a transactional local runtime over the v2 contracts, or start with an asynchronous executor and remote artifact backend. A branch can duplicate its parent's transcript, or preserve a content-addressed pointer to its shared prefix.

## Decision

- Expose a synchronous offline `continuum.execution` profile over the neutral v2 records. The runtime controls mutation admission for the declared participants and holds a single session operation lock. Trusted domain adapters supply typed actions and observations, participant factories and independent read-only probes. The supported profile restricts effects to controlled fixtures. The runtime resolves executable code only through the supplied adapters.
- Obtain quiescence in registration order, stage all component bytes, capture the declared policy context and probe observations, and compare declared state after probes. Always release the barriers in reverse order. A deadline uses a monotonic clock and is cooperative for trusted callbacks. Publication begins only after a final deadline check and successful component cleanup of the barriers.
- Bind each cut to the exact pending proposal event, remaining action budget, policy, domain and evaluator identities, ordered declared component references and preceding cut. Restore all referenced bytes into fresh resources, compare the complete declared components and probe readings, and publish a restore receipt before any intervention can be applied. Require explicit stateless or checkpointed policy semantics. A checkpointed policy can update its mutable context through observation, while proposing at a cut must leave its declared context unchanged.
- Persist experiment, trajectory, branch, attempt and invocation identities. A branch plan digest is stable across attempts at the same cut, treatment and replicate. Each attempt receives its own trajectory and attempt IDs. Each canonical turn points at the preceding turn. An attempt starts from its selected parent's prefix and can later publish cuts for nested branches.
- Use an append-only SQLite journal as the atomic publication marker for immutable local content-addressed files. Stage bytes through the existing bounded artifact storage path. A crash before the journal transaction leaves uncommitted objects. A committed journal entry binds the complete manifest. Local journal sequence and causal digests support deterministic audits, including experiment membership, exact cut ancestry, action budgets, paired invocations and unique attempt-local restoration and frozen evaluation references. Resolve a lost publication acknowledgement against the exact attempt, subject, event kind and invocation ID. Retry a failed outcome write from the already-computed outcome in the live session.
- Distinguish original, alternative, open and no-op treatments. Original and alternative treatment apply a forced action with explicit provenance. Open continuation asks a restored policy for a fresh proposal. A no-op consumes an action slot and emits a reserved typed control receipt with no domain transition. Policy observation inputs always contain the observation. Forced action envelopes are present only for controller-visible treatment and retain their forced origin.
- Freeze and verify the complete set of evaluator input components and pass immutable bytes to the evaluator. The evaluation's terminal ref addresses the complete frozen input manifest and records the owning attempt's lineage. Failures use typed invalid results. A cleanup failure after an existing durable score is recorded and reported independently.
- Keep source and metadata inventories in the offline package gate. Normalize only the central-directory creator OS in the pinned builder's supported wheel layout after checking the member headers, ranges and attributes. Preserve compressed streams and the RECORD payload. Verify the scoped typing markers and the detached consumer in a fresh offline installation.
- Normalize the wheel creator OS to Unix in the bounded archive profile emitted by the pinned builder. Both platforms already write the same POSIX permission attributes. The hook validates the ordinary archive layout and changes only central-directory creator bytes, preserving local headers, compressed payloads and `RECORD`. Distribution metadata outside this profile requires separate verification.

## Rejected alternatives

An in-place schema rewrite risks historical artifact identities. Embedding state or duplicated prefixes in every branch grows storage and ignores the difference between experimental lineage and equal bytes. Remote transport, hard cancellation, streaming storage and automatic plugin discovery need separately validated trust, resource and durability profiles.

## Consequences

The local profile trusts registered Python code and a private single-host filesystem. Participants declare the whole intended comparison boundary, and the probe receipt covers their configured observable evidence. The action budget covers admitted local actions. The artifact store materializes bounded blobs in memory and keeps unpublished staging objects. SQLite crash recovery applies to journal transactions. Storage coordination under power loss, external participant mutations, arbitrary workloads and opaque remote model state require separate validation.

## Validation

Run two independent domains through recording, component capture, restoration, interventions, frozen evaluation and audit. Verify large opaque components, composite probes, historical artifacts, refusal of unverified ancestry, interrupted publication, reused participants, unsupported policies, failed capture and restore cleanup. Record the repeated restore/fork and Windows and Linux evidence in the milestone tracker.

## Migration and rollback

Historical runs continue using their original readers and invocation model. New profiles opt into `continuum.execution` and the separate execution store namespace. Use a new journal version before changing persisted execution semantics.
