# Development API and artifact contract

This contract applies to the local `continuum-counterfactual 0.1.0.dev0` development build on CPython 3.12. Its package facade uses `import continuum`. Supported extension and command surfaces are pre-1.0 and may change with an ADR and compatibility note. [Release scope and support matrix](release-0.1.0.dev0.md)

| Surface | Contract for this build |
| --- | --- |
| Python facade | `Action`, `Arm`, `CaptureRequest`, `CheckpointStore`, `Environment`, `Evaluator`, `Policy`, `Session`, `StateBackend`, `capture`, `create_plan`, `execute_plan`, `restore` |
| Versioned Python contracts | `continuum.v1` aliases the original APIs and readers. `continuum.v2` provides independent domain records, typed codecs and validation. [V2 contracts](v2-contracts.md) |
| Local execution | `continuum.execution` records trajectories, captures coordinated cuts, restores independent branches and audits scoped v2 outcomes. [Local execution](local-execution.md) |
| Managed offline experiments | `continuum.execution` exposes explicit profile registration, resolved settings, offline planning, execution and data-only audit. The `continuum experiment` command group runs the bundled profile. [Python SDK](public-sdk.md) · [Command quickstart](../experiment-quickstart.md) |
| Registered-tool provider | `continuum.integrations.structured_provider` supplies a typed tool registry, attempt-scoped usage ledger, public context restoration and a synthetic response transport. [Provider continuations](provider-continuations.md) |
| Frozen evaluation integration | `continuum.integrations.swg_visible` loads two bounded real pinned SWG visible-input families and `continuum.integrations.inspect_frozen` compares audited frozen results using an exact public Inspect scorer. [SWG and Inspect scope](swg-visible-inspect.md) |
| Base CLI | `continuum --version`, `doctor`, `demo`, `compare`, `artifacts gc`, `artifacts migrate-m2`, `artifacts verify-migration`, `jobs schedule`, `jobs status`, `jobs resume`, `jobs cancel`, `jobs report` |
| Specialized commands | Documented fixture and research module entry points. Their accepted inputs, outputs and host prerequisites are defined in the individual guides. |
| Source-only harness launchers | The native Codex and Claude Code smoke scripts live in the checkout and sdist. |

Use `continuum.__version__` for the installed distribution version. Deep module paths used by fixtures, tests and internal composition may change between development builds. The v2 and execution namespaces have an installed-wheel downstream typing gate. The repository also runs strict Pyright on its own source.

## Protocols

| Contract | Inputs and outputs |
|---|---|
| Policy | Versioned identity, `propose(PolicyView) -> Action`. The view consists of normalized immutable transcript and remaining action budget. |
| Environment | `apply(Action) -> str`, `snapshot() -> StateFragment`, `close() -> None`. Tools are the fixed report vocabulary. |
| StateBackend | Explicit capabilities, `prepare() -> Environment`, `restore(StateFragment) -> Environment`. A returned handle belongs exclusively to its session. |
| Evaluator | Versioned identity and `evaluate(FrozenTerminalState) -> int` in the registered binary reward range. |
| Session | `propose`, `step`, `continue_to_terminal`, `freeze` and `close`. Supports a single current proposal and a fixed tool-action budget. |

Local plugin implementations are trusted. They must bind version identities to their actual behavior, expose only declared mutable state and return an independent environment per prepare/restore. Policies are pure functions of their authorized view. Evaluators are pure functions of frozen state plus trusted fixture configuration.

The base TOML configuration accepts `schema_version = 1`, `backend = "logical"` or `"workspace"`, the fixture `"report-repair-v1"`, `repeats` from 2 through 32 and `max_actions` from 2 through 64. The only external-effects policy is `"fixture_only"`. `max_model_calls` and `max_cost_microusd` both equal zero. The runtime rejects extra fields and caps config reads at 16 KiB. [Runnable configuration](../../examples/quickstart/report-repair.toml)

## Persisted schemas

The original runtime's persisted records carry `schema_version: 1`. V2 records have their own bounded wire format. Nested values, SDK records and backend binary objects follow their enclosing format. Namespace, record type and version select the reader together. Readers verify digest and declared size before decoding referenced bytes. Canonical JSON uses compact keys in Unicode code-point sort order and preserves code points without normalization. Unicode surrogate strings, duplicate keys and nonfinite numbers are invalid. SHA-256 content identity detects changes to bound bytes. Trust in the source and the expected root digest remains necessary. [V2 wire format](v2-contracts.md#wire-format-and-identities)

| Record | Semantic fields |
|---|---|
| Checkpoint | Boundary and proposal event identity, separately stored proposal, required components, backend fragment, authorized prefix, remaining budget and registered policy/evaluator/config bindings |
| State fragment | Backend identity, version and a logical value, legacy inline portable file tree or file-CAS reference |
| Plan | Experiment, checkpoint, continuation and evaluator identity, original/alternative/control treatments and fixed repeats |
| Event | Sequence, previous event digest, kind, experiment and any rollout/attempt identity, and scoped subject digest |
| Outcome | Plan/arm/repeat, rollout/attempt, restore evidence, terminal and event references, reward or typed invalid reason |
| Experiment | Run identity and root artifact digests for configuration, checkpoint, plan, historical score, outcomes and event ledger |
| Job registry and CAS catalog | SQLite lifecycle, lease and budget ledgers, and the workspace root and pin inventory. The audited reports are projections of those records. |
| Fidelity evidence | Required probe plan, typed validation receipt and findings. Historical logical replay has a separate report. |
| Isolated fixture state | The container recipe, browser composite cut and QEMU checkpoint belong to their own registered backends. Browser and QEMU cut manifests are separate from the base checkpoint manifest. |
| Derived research, viewer and export data | Each writer carries the source lineage and its own schema and audit rules. Use its registered reader for these derived records. |

Rollout identities are stable across retries of a fixed campaign plan. Each attempt has its own identity. Readers reject unsupported schema versions. Changes to semantic identities, grants or serialized records require an ADR and explicit reader compatibility.

## Read and migrate existing runs

Keep each quiescent run complete, including its catalogs, event ledgers and content-addressed objects. Reopen it with the original reader first. The M2 workspace import reads and verifies the old report and writes a separate workspace CAS bundle with source lineage and exact original inline byte identity. The original run remains the location for its comparison and restore. An unsupported format needs its compatible reader or an explicit conversion. [Migration commands and recovery](implementation.md#collection-and-migration)
