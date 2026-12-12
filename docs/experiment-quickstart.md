# Run and audit an offline experiment

Use the installed `continuum` command with CPython 3.12 and the [allocation configuration](../examples/quickstart/allocation.toml). From a synced checkout, prefix each command with `uv run --offline --no-sync`. The built-in profile uses synthetic data in one local Python process.

```sh
continuum experiment doctor --profile allocation
continuum experiment config validate --config examples/quickstart/allocation.toml
continuum experiment plan --config examples/quickstart/allocation.toml --dry-run
continuum experiment run --config examples/quickstart/allocation.toml --output runs/allocation
continuum experiment checkpoints --run runs/allocation
continuum experiment audit --run runs/allocation
```

These commands also work in PowerShell. Copy the TOML file to a local path when working outside the checkout. Use a fresh directory for each `run`.

`doctor` reports declarations from the built-in profile registry. `config validate` resolves settings and reports each setting's origin. `plan` reports the ordered arms, branch count, and upper bound on action admissions. The three commands prepare zero participants and make zero provider calls. Planning always previews the run, and `--dry-run` makes that explicit in scripts.

The policy reserves one unit for a three-unit request. The original treatment repeats that action, and `fulfill_request` reserves three units. Open continuation lets the restored policy choose. The no-op treatment consumes one action from the original budget before the policy can continue. A matching allocation scores 1, and the evaluator also reports absolute error in units.

The example plans eight branches, using four arms and two replicates per arm. The action admission upper bound is 27 across the historical recording and branch attempts. `run` publishes verified outcomes. `checkpoints` lists verified content references, and `audit` reopens the run, verifies the journal and references, and reconstructs the report.

The registry allowlists `allocation` and its treatment names. TOML provides versioned data and never supplies a module import or executable. The precedence for profile, actions, and repeats is command-line override, TOML file, then SDK default. Extra or malformed settings fail validation.

All successful commands print one versioned JSON record to stdout. Experiment failures use the existing JSON error categories and redact untrusted argument and configuration values.

| Exit code | Meaning |
| --- | --- |
| `0` | The command completed, with valid outcomes for a run or audit. |
| `2` | Arguments, configuration, or a requested capability are invalid. |
| `3` | Audited artifacts are invalid, or the report includes an invalid outcome. |
| `4` | A local operational failure prevented completion. |

An ordinary score of zero is a valid outcome. A typed invalid outcome has no score. [Runtime boundaries](architecture/local-execution.md) · [Existing report demo](../README.md#quickstart)
