# ADR 0022 · Restore probes and logical historical replay

Status: Accepted

## Context

Checkpoint integrity and declared state equality already gate ordinary restoration. Research protocols also need an explicit behavioral expectation, evidence that the restored state meets it, and a way to localize divergence while reexecuting recorded effects.

## Decision

Use versioned probe plans that bind a checkpoint, fixture backend and policy identities, requested capabilities, and exact digests for the declared environment, visible transcript and budget. A plan can also bind a known next action, its expected receipt observation and the expected post-action environment digest. Experiments can use independently registered anchors. The local fixture helper obtains its behavioral anchor from the prior serial history. It requires a recorded first receipt and a terminal environment that the later recorded actions leave unchanged.

Validate each required probe before restoring the treatment branch. The behavioral action runs on a dedicated disposable environment. A separate validation restore checks the ordinary context and budget, and closes before treatment restore. The gated comparison publishes an immutable receipt linking the plan, per-attempt probe records, and outcomes. A failed required probe prevents treatment and scoring. The original execution and scheduled formats remain readable. The opt-in gated path is serial.

For an anchored probe, a failure while restoring or inspecting the disposable environment before action admission records the `environment` layer and the `restore` failure code, with zero probe actions started. Execution errors after action admission use the `transition` layer. Both classifications use the existing probe evidence schema.

Logical historical replay verifies the source ledger and reexecutes the recorded fixture actions in a fresh logical restore. A recorded-input shim supplies each checked action while preserving the recorded origin in receipts. It calls neither the original policy nor the evaluator. The request, resulting receipt and final declared state are checked in order. The report carries the first observed divergence and the reference event sequence. Corrupt or unregistered sources fail before execution.

## Alternatives

Replacing restore with an opaque validation adapter could let a probe bypass ordinary byte, transcript or budget checks. Running the probe inside the treatment branch would incorporate its effects into the experiment. Replaying observed outputs after different requests would produce an unsupported transition.

## Consequences

Probe evidence applies to the registered local fixture and its declared components. External services, hidden provider state and process state are outside this scope. The R2 pilot compares repeated restores and targeted negatives for the logical and local workspace backends. Historical replay covers the serial logical fixture and its recorded decision-to-terminal suffix. Published validation receipts can be reread without running the policy or evaluator. Probes and replay preserve the source checkpoint and source artifact identities.

## Validation

Conformance checks verified evidence linkage, clone cleanup, sibling isolation, wrong declared anchors, unsupported capabilities, corrupted artifacts, first request and receipt divergence, and final-state mismatch. [R2 methods and commands](../../research/m9-fidelity.md)
