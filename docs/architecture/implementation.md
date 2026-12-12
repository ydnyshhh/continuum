# Local implementation guide

## Run and configure the fixture

```text
uv run --offline --no-sync continuum doctor --json
uv run --offline --no-sync continuum demo --offline --config examples/quickstart/report-repair.toml --output runs/demo
```

Defaults are applied first, the TOML file next, and explicit `--backend` and `--repeats` overrides last. Unknown keys, invalid values, and unsupported values fail validation. `max_actions` is the total fixture action budget. For the default budget of three, the inspection consumes one action and leaves two for each restored branch. `max_model_calls` and `max_cost_microusd` are fixed at zero. Neither the CLI nor the policy loads provider credentials.

Use a new run directory for each experiment. In a POSIX shell, the audit command can derive the ID directly from the published manifest.

```bash
experiment=$(uv run --offline --no-sync python -c \
  'import json; print(json.load(open("runs/demo/experiment.json", encoding="utf-8"))["experiment_id"])')
uv run --offline --no-sync continuum compare --experiment "$experiment" --run runs/demo --format json
```

## Execution and interpretation

The workspace starts with a synthetic `orders.csv`. The policy inspects it and then proposes writing the row count. Capture records the verified pre-action state, so the proposal has no effects and does not appear in the visible transcript at the cut. The historical session executes that original proposal.

Each branch restores independently and starts with the same transcript and remaining budget. The original arm forces the proposed count, and the alternative forces the sum. Both actions are labeled as forced. The open control asks the policy to choose from the restored state. The no-op control spends one action without changing the report and then continues.

A terminal score is computed from an immutable state record. Budget exhaustion is a terminal reason in this fixture. Infrastructure failures have an invalid status and no score. The report shows historical original score, original-action continuation mean, alternative effect relative to that mean, tested regret, and attempted outcome validity. Started branch attempts have distinct IDs, with stable logical rollout IDs bound to the plan.

The two fixed repeats per arm demonstrate reproducible behavior under a deterministic script. This setup supports a descriptive comparison on this fixture. It yields no population estimates or evidence about model behavior.

## Run artifacts

| Path | Role |
|---|---|
| `experiment.json` | Experiment identity and root references for the committed run |
| `resolved_config.json` | Resolved settings, runtime versions, framework source digest, and dependency lock digest |
| `events.jsonl` | Canonical ordered events and predecessor digests |
| `checkpoints/<id>/manifest.json` | Source boundary, declared components, and immutable state references |
| `plans/comparison.json` | Versioned arm definitions, checkpoint, policy, evaluator, and repeat count |
| `outcomes.jsonl` | Raw rollout and attempt records, result provenance, reward or invalid reason |
| `report.json` | Derived descriptive comparison |
| `artifacts/` | Content-addressed payloads, terminal states, and restore evidence |

Keep these files together when moving a run. Audit works from the committed directory and fails when a referenced object is missing, corrupt, or inconsistent. It applies the registered deterministic evaluator to frozen states to check recorded rewards. The check has no live environment or policy execution. Local content hashes detect corruption within the verified graph. Artifact authorship and protection against wholesale rewriting require external trust.

## Failure and cleanup

The runner uses temporary workspaces and publishes a complete run from a sibling staging directory. Each immutable file is flushed and published with an exclusive same-directory rename on Windows or a hard link on POSIX. The run output parent must be a trusted local filesystem with the corresponding namespace semantics. Paths with linked or reparse-point ancestors are rejected. The writer makes no power-loss durability guarantee.

If hard termination leaves a hidden staging directory, confirm there is no writer and inspect it before removing it. An interrupted stage cannot be resumed by this release. Keep any published run you intend to audit. Deleting its directory discards the run and its local artifacts.

| Exit status | Meaning |
|---|---|
| 0 | Successful command and valid comparison, when applicable |
| 2 | Invalid arguments or configuration, requested experiment ID mismatch, or unsupported capability |
| 3 | Invalid experiment or a completed report with one or more invalid attempts |
| 4 | Operational failure |

Completed reports are written to standard output, including reports with invalid attempts. Runtime errors without reports are written to standard error as JSON. Argument syntax errors use the CLI's usage output.
