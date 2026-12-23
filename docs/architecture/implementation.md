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

## Local orchestration

~~~text
uv run --offline --no-sync continuum jobs schedule --run runs/queued --workers 4
uv run --offline --no-sync continuum jobs status --run runs/queued
uv run --offline --no-sync continuum jobs resume --run runs/queued
uv run --offline --no-sync continuum jobs report --run runs/queued
~~~

Schedule captures the original observation and freezes the plan before workers run. Choose `--backend logical` for the logical fixture or leave the workspace default. Every rollout derives its ID from the plan, arm, and repeat. A separate attempt ID and increasing fence distinguish retries. The registry stores timestamps, transitions, action reservations and result references in a single transactional writer order. Status remains available when a source artifact cannot be read.

`--workers` is a campaign-wide concurrency cap of 1–32. `--lease-ms` is the renewal window and `--retry-ms` is the delay after an operational failure. Each eligible retry restores the original checkpoint and receives a fresh attempt ID. The default `--max-attempts` is two. Valid low rewards and invalid outcomes settle without retry. The default action cap reserves the full allowance of every planned continuation at every permitted attempt. An explicit lower `--action-cap` must still cover one attempt per rollout. A lost attempt retains its whole reservation as unresolved exposure, so a smaller cap can leave later work queued. The budget covers continuation actions, while the original observation remains in its own frozen artifact. All executions use zero provider calls and zero micro-USD.

Use `continuum jobs cancel --run runs/queued` to cancel queued work immediately and stop active work at its next action admission or phase boundary. An action admitted before cancellation can finish. Status shows active work until workers settle or the leases are recovered. An expired attempt releases the worker slot while its unresolved exposure remains charged against capacity. Resume verifies the frozen source before executing. A budget-blocked, cancelled, exhausted, or invalid execution reports status and returns exit code 3. Completed valid queues return 0.

Report rebuilds the comparison from SQLite commit records, the canonical job-event chain and the frozen terminal artifacts. It verifies scheduled rollout IDs, attempt IDs, action counts, result references, workspace pins and evaluator scores. A missing result produces an incomplete comparison instead of a synthetic score. A failed attempt cannot publish after losing its lease. If a process exits after CAS promotion and before the job commit, the attempt's stable pin protects the object until resume reclaims it. A committed pin stays live for the whole campaign.

A worker holds process-level ownership of its private scratch directory across restore, promotion and teardown. Resume reclaims leftover directories only when the attempt has settled and the operating system releases ownership. The next attempt always gets its own scratch directory. The empty lock files under `attempt-scratch/.owners/` remain for the life of the campaign. A cleanup error after a committed result is recorded as an incident, and repeating resume preserves the original committed result. Lease and retry deadlines use the host monotonic clock. Claim or cancellation after a reboot settles abandoned reservations under the recorded boot identity. [ADR 0019](adr/0019-durable-local-jobs.md)

## Measured local scheduling

~~~text
uv run --offline --no-sync pytest -q tests/test_jobs.py
uv run --offline --no-sync python scripts/measure_jobs.py --jobs 10000 --workers 1 32
~~~

The 14 focused Windows tests passed on CPython 3.12.11. They cover independent fixture execution and audit on both backends, pre-commit and post-commit process exit, a live fenced scratch owner, final-reservation contention, duplicate completion, and cleanup incidents. The full Ubuntu 24.04 WSL2 gate passed 202 tests with zero skips. The reproducible fresh-install gate exercised both serial and scheduled fixture reports.

The benchmark used Ubuntu 24.04 on WSL2, Linux 6.18.58.1, 16 logical CPUs, CPython 3.12.11, SQLite 3.50.4, and the Linux system temporary directory. Each job used the production registry's durable claim, lifecycle transitions, reservation, result promotion, and settlement. The synthetic work wrote one verified immutable result with one action unit per job. Each trial committed all 10,000 results with no duplicates, failed jobs, or provider calls.

| Workers | Admission (s) | Execution (s) | Audit (s) | Jobs/s | Job p50 / p95 / p99 (ms) | Retained bytes | Cumulative process peak RSS (bytes) |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 1.056 | 375.126 | 6.151 | 26.66 | 23.308 / 71.605 / 84.772 | 67,121,904 | 337,059,840 |
| 32 | 0.972 | 324.070 | 7.676 | 30.86 | 89.929 / 5,212.528 / 9,357.065 | 67,912,432 | 355,123,200 |

Each setting used a fresh registry in one trial. Filesystem cache was uncontrolled, and the concurrent run overlapped with separate conformance checks. Per-job latency includes lock and reservation waits. The benchmark audits the complete ledger, so peak RSS includes audit materialization. These figures describe the synthetic registry workload on this host.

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
