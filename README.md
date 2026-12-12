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

## Scope

The workspace backend covers declared portable paths, regular file bytes, and directory topology. The execution boundary is a trusted Python process with a fixed fixture tool set. The supported checkpoint is a quiescent point immediately before a proposed action. Full process state, external services, and native agent integrations are outside the declared state.

- [Implementation guide](docs/architecture/implementation.md)
- [Design and correctness invariants](DESIGN.md)
- [Public contracts and records](docs/architecture/contracts.md)
- [Milestone tracker and verification evidence](docs/architecture/milestones.md)
- [Known limitations](docs/architecture/limitations.md)
- [Contributor workflow](CONTRIBUTING.md)

The provisional local distribution is `continuum-counterfactual`. License selection and public distribution are pending owner review.
