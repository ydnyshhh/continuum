# Compose an offline experiment with the Python SDK

Use `continuum.execution` to register trusted local code and run a managed comparison. The same package exposes explicit primitives for controlling a session or assembling a comparison yourself. The package ships typing information for this interface. [Command quickstart](../experiment-quickstart.md) · [Architecture decision](adr/0035-explicit-offline-sdk.md)

## Register a profile

1. Register your action and observation schemas with the typed codec registry in `continuum.v2`. Implement `Domain` over one or more named participant factories. Each factory must return fresh resources and provide stable versioned slot metadata.
2. Implement a `PolicyFactory` with an explicit checkpoint capability and a `Policy` that consumes the authorized `PolicyView`. A checkpointed policy restores its own verified context and changes that context in `observe`, after the associated action. A proposal receives the current attempt scope and a cooperative deadline as adapter control metadata. Keep them out of model-visible messages and data used to choose actions.
3. Implement a trusted `Evaluator` over frozen component bytes. Return a finite `Scored` value within the declared metric ranges or an `Invalid` reason. A failure must stay separate from the lowest valid score.
4. Register a `ProfileSpec` with the declared bindings and named alternatives, plus a callable that accepts a workspace path and returns the matching `ProfileBinding`. An alias is scoped to one registry. Duplicate aliases are refused. The constructor runs only when the SDK executes the plan. Audit reads the stored versioned values and journal, so a reader does not need the original registration.

The standalone scheduling consumer defines its domain, policy factory, and scorer in its own package. It supplies a deliberately late schedule as a controlled alternative. The installed verifier runs the extension with the Continuum wheel in a fresh environment, outside the repository, and checks consumer types with strict Pyright. [Detached scheduling consumer](../../tests/fixtures/m19_consumer/src/m19_consumer/managed.py) · [Codec reference](v2-contracts.md)

## Resolve and execute

```python
from pathlib import Path

from continuum.execution import (
    ProfileRegistry,
    audit_experiment,
    plan_experiment,
    resolve_config,
    run_experiment,
)
from m19_consumer.managed import bind_schedule, specification

registry = ProfileRegistry()
registry.register(specification(), bind_schedule)
settings = resolve_config(default_profile="external-scheduling", repeats=1)
preview = plan_experiment(registry, settings)
output = Path("runs/managed-scheduling")
report = run_experiment(output, registry, settings)
assert report.plan == preview
assert audit_experiment(output) == report
```

Run this example with the detached consumer installed and a new output location. Config can come from a bounded 16 KiB UTF-8 TOML file. Defaults apply first, then file settings, then explicit profile, action budget or repeat overrides. The resolved value records file and override field names and omits the local configuration path. The schema admits only a profile alias and finite local execution settings. Additional properties, unsupported schema versions, unknown profile names and unknown treatments fail validation.

Planning reports the ordered treatment count, branch count, and maximum action admissions including the historical recording. A managed run has one source cut. Config selects 1–8 distinct treatments including the original action control and 1–32 repeats per treatment. The total action limit across recording and continuations is 4,096. The bundled profile is offline and carries a zero provider-call declaration. Planning neither creates a work directory nor opens resources. Trusted Python registrations are responsible for honoring the offline contract.

`run_experiment` creates and publishes a new run directory. The managed record binds the resolved settings and their canonical digest, one published checkpoint, and immutable treatment definitions. The journal binds the exact managed record before action admission and binds every planned branch and outcome to the exact attempt. Auditing verifies these digests and their causal order in the trusted local directory. The report distinguishes the historical score from branch repetitions. Every outcome has a complete reference and either its scalar score or a typed invalid reason. Branch counts exclude the historical observation. A durable restore failure can appear as an audited invalid result. A failure that prevents complete publication returns an error. A directly owned `LocalStore` supports examination of partial attempts when the operator needs those records.

## Use low-level operations

| Operation | Effect |
| --- | --- |
| `with experiment.record(actions) as session` | Opens fresh resources and starts a recorded root trajectory. |
| `session.propose()` and `session.capture(proposal)` | Record a proposal and publish a complete cut before admission. |
| `experiment.validate_checkpoint(cut)` | Verify published lineage, component bindings, and referenced bytes without creating live participants or a new attempt. |
| `with experiment.restore(cut) as session` | Verify a fresh isolated copy, run read-only probes, and make its `restore_receipt` available. Records an open branch attempt. Proposal and transition callbacks remain idle until an explicit caller operation. |
| `with experiment.fork(cut, intervention) as session` | Restore and configure the requested intervention for the first action. Capture does not change the source or sibling state. |
| `session.rollout()` | Continue within the remaining action budget and commit a frozen evaluation or typed invalidity. |
| `experiment.audit()` | Rebuild causal lineage, verify required artifact references, and return the immutable events. |

Duration bounds are cooperative for trusted in-process adapters. The managed workflow uses one trusted local filesystem. [Runtime contract and fidelity](local-execution.md) · [Known boundaries](limitations.md)
