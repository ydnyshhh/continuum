# Public contract and initial schemas

The public facade exports `Session`, `StateBackend`, `Environment`, `Policy`, `Evaluator`, `CaptureRequest`, `CheckpointStore`, `capture`, `restore`, `create_plan` and `execute_plan` as the initial local primitives. The offline fixture and its audit command are the executable reference application. Live instances are process-local and context-managed. Persisted records are safe JSON data.

## Protocols

| Contract | Inputs and outputs |
|---|---|
| Policy | Versioned identity, `propose(PolicyView) -> Action`. The view consists of normalized immutable transcript and remaining action budget. |
| Environment | `apply(Action) -> str`, `snapshot() -> StateFragment`, `close() -> None`. Tools are the fixed report vocabulary. |
| StateBackend | Explicit capabilities, `prepare() -> Environment`, `restore(StateFragment) -> Environment`. A returned handle belongs exclusively to its session. |
| Evaluator | Versioned identity and `evaluate(FrozenTerminalState) -> int` in the registered binary reward range. |
| Session | `propose`, `step`, `continue_to_terminal`, `freeze` and `close`. Supports a single current proposal and a fixed tool-action budget. |

Local plugin implementations are trusted. They must bind version identities to their actual behavior, expose only declared mutable state and return an independent environment per prepare/restore. Policies are pure functions of their authorized view. Evaluators are pure functions of frozen state plus trusted fixture configuration.

## Persisted schemas

Every standalone record carries schema version 1. Content identity uses SHA-256 with typed artifact descriptors. Canonical bytes use compact keys in Unicode code-point sort order and preserve code points without normalization. Unicode surrogate strings, duplicate keys, and nonfinite numbers are invalid.

| Record | Semantic fields |
|---|---|
| Checkpoint | Boundary and proposal event identity, separately stored proposal, required components, backend fragment, authorized prefix, remaining budget and registered policy/evaluator/config bindings |
| State fragment | Version, backend identity, and a logical value or portable file tree |
| Plan | Experiment, checkpoint, continuation and evaluator identity, original/alternative/control treatments and fixed repeats |
| Event | Sequence, previous event digest, kind, experiment and any rollout/attempt identity, and scoped subject digest |
| Outcome | Plan/arm/repeat, rollout/attempt, restore evidence, terminal and event references, reward or typed invalid reason |
| Experiment | Run identity and root artifact digests for configuration, checkpoint, plan, historical score, outcomes and event ledger |

Rollout identities are stable over retries by construction, but M2 has one attempt per planned rollout. Checkpoint manifests are immutable children of the source trajectory; M2 does one level of branching. Version changes to identities, grants or serialized records require an ADR and explicit reader compatibility.
