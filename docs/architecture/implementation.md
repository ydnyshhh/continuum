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
| `artifacts/` | Canonical records and restore evidence. M2 workspaces also store inline state here. |
| `objects/sha256/` | Raw workspace file bytes, deduplicated within the run |
| `cas/manifests/sha256/` | Workspace trees and terminal manifests |
| `cas/registry.sqlite3` | Workspace object catalog, reference edges and retained roots |

Keep these files together when moving a run. Audit works from the committed directory and fails when a referenced object is missing, corrupt, or inconsistent. It applies the registered deterministic evaluator to frozen states to check recorded rewards. The check has no live environment or policy execution. Local content hashes detect corruption within the verified graph. Artifact authorship and protection against wholesale rewriting require external trust.

Workspace trees retain portable paths, file bytes and empty directories. The restore backend materializes independent writable copies. Permission bits, timestamps, extended attributes, hard-link sharing and sparse allocation stay outside the declared state. The existing workspace size and entry limits apply before publication and after reconstruction.

## Collection and migration

Collection defaults to a dry run and a one-hour grace period. The report gives candidate file bytes, file removals and roots. Reachability starts from checkpoint roots, terminal roots, explicit pins and detached objects still inside their grace period. Collection verifies each durable root before deleting eligible files. It coordinates with writers through the catalog lock.

```text
uv run --offline --no-sync continuum artifacts gc --run runs/demo
uv run --offline --no-sync continuum artifacts gc --run runs/demo --apply
```

Python callers can retain a detached workspace or blob for a longer read with `store.cas.pin(ref)`. A crashed reader leaves its `pin_…` root visible in the GC report. After confirming that owner has exited, release an explicit pin with `store.cas.release_pin(pin_id)`. Permanent checkpoint and terminal roots can be retired by removing the whole archived run under the owner's retention policy.

M2 workspace experiments can be audited directly. To derive a separate CAS bundle, use the experiment ID from the source run.

```powershell
$experiment = (Get-Content -Raw runs/m2-demo/experiment.json | ConvertFrom-Json).experiment_id
uv run --offline --no-sync continuum artifacts migrate-m2 --run runs/m2-demo --experiment $experiment --output runs/m2-state-cas
uv run --offline --no-sync continuum artifacts verify-migration --run runs/m2-state-cas
```

The migration covers the workspace checkpoint and all available terminal state artifacts, including the historical terminal. It validates the original run first, writes a new derived manifest, and proves exact original inline byte identity from each converted artifact. The source run remains the location for comparison and restore with its original links.

## Measured storage

```text
uv run --offline --no-sync python scripts/measure_cas.py --branches 20 --base-bytes 1048576
```

The benchmark stores and reads the same immutable fixture snapshots through both layouts. One local Windows 11 AMD64 trial on CPython 3.12.11 and SQLite 3.47.1 used 21 snapshots, each with a shared 1 MiB file and a distinct 32-byte mutation. The run used one writer and uncontrolled filesystem caches.

| Quantity | M2 inline | M3 file CAS |
|---|---:|---:|
| Logical file bytes | 22,020,768 | 22,020,768 |
| Retained file bytes, including metadata | 29,366,127 | 1,112,996 |
| Retained files | 21 | 44 |
| Ingest time | 0.507 s | 0.930 s |
| Verify and reconstruct time | 0.465 s | 0.793 s |

The file CAS saved 28,253,131 bytes, about 96.2% of retained file bytes on this workload. The CAS total includes 22 raw objects containing 1,049,248 bytes and a 53,248-byte catalog. Byte counts sum actual file lengths after closing SQLite connections. Disk allocation, cache effects and timing variability are outside this measurement.

## Failure and cleanup

The runner uses temporary workspaces and publishes a complete run from a sibling staging directory. Each immutable file is flushed and published with an exclusive same-directory rename on Windows or a hard link on POSIX. The catalog uses SQLite WAL and full synchronous commits. The run output parent must be a trusted local filesystem with the corresponding namespace semantics. Paths with linked or reparse-point ancestors are rejected. Durability after device power loss is outside the local guarantee. [SQLite write-ahead logging](https://www.sqlite.org/wal.html)

If hard termination leaves a hidden run staging directory, confirm there is no writer and inspect it before removing it. Interrupted runs require a new execution. GC can remove stale temporary object files and unregistered immutable payloads in the CAS namespaces. A checkpoint pin whose named manifest could not publish stays retained conservatively. Back up the entire run directory, including its catalog and CAS, after readers and writers have stopped. A separate or out-of-sync catalog cannot serve as a run backup.

| Exit status | Meaning |
|---|---|
| 0 | Successful command and valid comparison, when applicable |
| 2 | Invalid arguments or configuration, requested experiment ID mismatch, or unsupported capability |
| 3 | Invalid experiment or a completed report with one or more invalid attempts |
| 4 | Operational failure |

Completed reports are written to standard output, including reports with invalid attempts. Runtime errors without reports are written to standard error as JSON. Argument syntax errors use the CLI's usage output.
