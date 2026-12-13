# Continuum

Continuum records an agent decision, restores the declared state into independent branches, and measures what happens when different actions are applied at that decision. The local development build runs a deterministic report-repair fixture with a scripted policy, a frozen-state evaluator, and an auditable artifact trail.

## Quickstart

From the checkout, run the demo with CPython 3.12 and uv. Dependency installation may need registry access on first use. The fixture and its audit use local data only.

```text
uv run --locked --no-dev continuum demo --offline --output runs/demo
```

The script inspects order quantities and proposes counting rows for the total. The comparison measures continuations after forcing that action and after forcing a sum of the quantities. It also runs open and no-op controls. Each arm runs twice from the same validated checkpoint. The historical score and the original-action continuation mean appear separately in `runs/demo/report.json`.

Audit the committed experiment in PowerShell by taking its identity from the manifest.

```powershell
$experiment = (Get-Content -Raw runs/demo/experiment.json | ConvertFrom-Json).experiment_id
uv run --offline --no-sync continuum compare --experiment $experiment --run runs/demo --format json
```

The audit reads the committed evidence, checks recorded rewards against frozen terminal states, and reconstructs the report without starting new continuations. Each demo needs a fresh output path. Choose `--backend logical` for an in-memory fixture or provide the [example TOML](examples/quickstart/report-repair.toml).

Workspace runs reuse identical file content across their checkpoints and terminals. The local CLI can inspect detached artifacts or derive a separate CAS bundle from an audited M2 run. [Collection and migration](docs/architecture/implementation.md#collection-and-migration)

## Generic offline experiments

Use `continuum experiment` to inspect registered capabilities, preview action budgets, run an offline allocation experiment, and verify its committed checkpoints and results. [Experiment quickstart](docs/experiment-quickstart.md)

## Recoverable local runs

Prepare the same offline fixture with a durable queue. The run directory holds the frozen plan, the original observation, and the local job registry.

~~~text
uv run --offline --no-sync continuum jobs schedule --run runs/queued --workers 4
uv run --offline --no-sync continuum jobs resume --run runs/queued
uv run --offline --no-sync continuum jobs report --run runs/queued
~~~

Use `jobs status` to inspect attempts and the action budget, `jobs resume` to recover after an expired lease, and `jobs cancel` to stop new admission. [Local orchestration and recovery](docs/architecture/implementation.md#local-orchestration)

For domain-independent local jobs, the campaign SDK schedules immutable plans, fences attempts and audits resource usage and accepted results. [Durable local campaigns](docs/architecture/local-campaigns.md)

## Verified integrations and studies

| Area | Verified scope |
|---|---|
| Provider and task import | Local Chat Completions fixture, token-usage coverage, and pinned Synthetic Workspace Gym report fixtures. [M5 guide](docs/architecture/m5-adapters.md) |
| Evaluation SDKs | Pinned Inspect AI and Verifiers evaluation of a declared logical decision state. [M6 guide](docs/architecture/m6-integrations.md) |
| Native agents | Pinned Codex App Server and Claude Code executables with mocked model responses. Both cover observation and session forks. Codex also covers paired declared workspace restore. [Verified versions and platforms](docs/architecture/m7-native-harnesses.md) |
| Analysis and fidelity | Exact-value logical experiments, audited comparisons, restore probes, and historical effect replay for the registered logical fixture. [Analysis](docs/research/m8-analysis.md) · [Fidelity](docs/research/m9-fidelity.md) |
| Adaptive allocation and viewer | Fixed-budget offline policy comparisons and a bounded read-only trajectory viewer over audited results. [R3 and viewer guide](docs/research/m14-allocation-and-viewer.md) |
| Isolated execution | Pinned Linux Docker reconstruction, trusted TLS worker processes on one host, and a synchronized Windows Chromium, SQLite and queue fixture. [Containers](docs/architecture/m10-container-fixture.md) · [Workers](docs/architecture/m11-distributed-execution.md) · [Browser](docs/architecture/m12-browser-fixture.md) |
| Experimental VM fixture | Native snapshot and resume of one headless QEMU guest on the pinned Ubuntu WSL2 toolchain. [VM compatibility and probes](docs/architecture/m13-qemu-fixture.md) |
| Data export | Raw, preference, critic, and open-state evaluation records with source lineage, root splits and action masks. [M15 guide](docs/architecture/m15-exports.md) |

## Scope

The base runtime operates on trusted offline fixtures. Workspace checkpoints cover declared portable paths, regular file bytes and directory topology at a quiescent decision boundary. The specialized fixtures have their own declared state and verified platform scopes. Arbitrary process and external service restoration remain unsupported.

- [Implementation guide](docs/architecture/implementation.md)
- [Design and correctness invariants](DESIGN.md)
- [Public contracts and records](docs/architecture/contracts.md)
- [Local release readiness](docs/architecture/release-0.1.0.dev0.md)
- [Capability support and verification matrix](docs/support-matrix.md)
- [Historical artifact compatibility](docs/compatibility.md)
- [Milestone tracker and verification evidence](docs/architecture/milestones.md)
- [Known limitations](docs/architecture/limitations.md)
- [Research references](docs/research/related-work.md)
- [Contributor workflow](CONTRIBUTING.md)

The provisional local distribution is `continuum-counterfactual`. License selection and public distribution are pending owner review.
