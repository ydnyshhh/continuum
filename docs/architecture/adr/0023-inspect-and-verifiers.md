# ADR 0023: Optional evaluation bridges for Inspect AI and Verifiers

## Status

Accepted for M6.

## Context

Continuum owns the restorable fixture state and action attribution. Inspect and Verifiers each own evaluation control flow, model calls and native scoring records. An adapter needs a defined boundary between those responsibilities.

The published Inspect release 0.3.167 supports the public `Task`, solver, scorer, model and evaluation log interfaces with the existing Pydantic 2.11.7 pin. Verifiers 0.1.4 supports the public `SingleTurnEnv`, `Dataset`, rollout and rubric interfaces with that same pin. These SDKs stay in optional extras. Their locked transitive packages are installed only for integrations.

## Decision

Use a public Inspect scaffold with an explicit declared-state boundary before generation and a Continuum-backed final scorer. Compare its visible prompt and score to a separate Inspect-only run using the same model configuration and built-in exact scorer. Retain native Inspect logs and use the public attachment-resolving reader to verify model messages and normalize boundary, model and score events.

Use a versioned, self-contained open-state bundle for the Verifiers prototype. Logical checkpoints bind the input fragment, authorized prefix, single remaining action, registered evaluator and successful restore evidence. The bundle has distinct hashed evaluation and training-source partitions and rejects a root that spans both. The adapter loads the native evaluation partition, samples through `SingleTurnEnv.rollout` and scores through a public `Rubric`. The completion is the sole new policy action.

Run both adapters with synthetic offline model responses. The Verifiers transport intercepts the OpenAI SDK request in memory and verifies the projected messages. Before accepting the SDK score, require a successful Continuum evaluation of the frozen state.

## Alternatives considered

Importing private Inspect checkpoints would couple Continuum to an unverified file schema and runtime restoration behavior. The public scaffold supplies a versioned decision cut with auditable context.

Feeding open states into Prime RL or the Verifiers trainer would require verification of their token-loss masks and training-window attribution. This milestone exposes an evaluation-only projection and fails with `CapabilityError` if training export is requested.

Advancing the base Pydantic minor version would allow newer SDK releases. The current compatible releases expose the needed APIs and preserve the existing base lock contract.

## Consequences

The conformance envelope covers the single-action logical report fixture and the exact pinned SDK releases. The synthetic report reward is 1 for the sampled total and 0 for the sampled count. Every case has the same authorized context and budget as its source cut.

Native process and private checkpoint restoration, arbitrary Inspect tasks, Verifiers multi-turn environments, training masks, trainer integration and live model transport remain outside the verified envelope. See the [M6 integration guide](../m6-integrations.md).
