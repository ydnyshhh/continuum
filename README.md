# Continuum

Continuum is a Python framework for checkpointing, branching, and experimentally evaluating AI agent decisions. Restore declared state, run alternative actions, and compare independently evaluated continuations.

Start with the generic Python SDK in `continuum.execution` or its installed `continuum experiment` command. The built-in allocation profile uses synthetic data and runs without provider credentials.

## Quickstart

~~~sh
uv sync --locked --python 3.12.11 --no-dev
uv run --offline --no-sync continuum experiment run --config examples/quickstart/allocation.toml --output runs/first-replay
uv run --offline --no-sync continuum experiment audit --run runs/first-replay
~~~

Run from the checkout root and choose a fresh output directory. The recorded action reserves one unit of a three-unit request and scores 0. The configured `fulfill_request` alternative reserves all three units and scores 1 in both repeats. The comparison restores the same cut independently for each arm, including an open policy and a no-op. The audit reconstructs the report from the stored evidence.

~~~mermaid
flowchart LR
    R[Record source] --> C[Capture declared cut]
    C --> V[Validate and restore]
    V --> A[Original action]
    V --> B[Alternative action]
    A --> E[Frozen evaluation]
    B --> E
    E --> J[Audited evidence]
~~~

Use `Experiment` and `Session` for explicit recording and nested forks, `ProfileRegistry` for managed local comparisons, and `Campaign` for durable admission and accounting. The [installed quickstart](docs/getting-started.md) covers Bash and PowerShell. The [public API reference](docs/reference/public-api.md) identifies the owner of each contract.

## Verified scope

| Profile | Evidence |
| --- | --- |
| Generic local execution | Isolated restores, declared probes, nested branches, independent typed scheduling consumer, and frozen evaluation. [Execution guarantees](docs/architecture/local-execution.md) |
| Durable campaigns | Exact local ledgers and a trusted two-VM synthetic lane with 1,024 cold jobs. [Local campaigns](docs/architecture/local-campaigns.md) · [Private remote scope](docs/architecture/distributed-execution.md) |
| State profiles | Declared portable workspaces, two controlled Chromium apps, a registered Docker guest, and an experimental headless QEMU guest. [Native and local profile matrix](docs/support-matrix.md) |
| Provider and evaluators | Structured local mock continuations, pinned SWG visible-input imports, frozen Inspect evaluation, and a pinned Verifiers fixture. [Provider contract](docs/architecture/provider-continuations.md) · [Evidence tiers](docs/support-matrix.md) |
| Research | Synthetic attribution and cost studies, native fidelity controls, and independently audited local capacity and scaling. [Measured results and reproduction](docs/research/experiments/offline-successor/report.md) |

A cut covers the registered participants and probes. External services, opaque model state and arbitrary process memory require their own capture and restore contracts. The [support matrix](docs/support-matrix.md) gives the tested versions and scope of each adapter.

## Historical report fixture

Run the original deterministic report-repair example on a separate path.

~~~sh
uv run --offline --no-sync continuum demo --offline --output runs/report-demo
~~~

The [historical reader guide](docs/compatibility.md) covers existing artifacts. The [local operations guide](docs/architecture/implementation.md) describes comparison audits, jobs, migrations, recovery, and collection.

The public repository carries development source under the provisional distribution name `continuum-counterfactual`. Packaging, licensing, and a public alpha require the [release approvals](docs/architecture/release-alpha.md).
