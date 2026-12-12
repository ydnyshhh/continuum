# Continuum offline research baseline

The registered offline baseline evaluates exact-value attribution, controlled workspace repair, replay fidelity, branch allocation, and systems costs. It uses synthetic fixtures and zero paid provider calls. The results describe the tested fixture populations, software versions, and hosts.

The [protocol](protocol.md), [configuration](config.toml), and [R1 fixture definitions](r1-fixtures.json) bind the intended design. The [evidence manifest](evidence/run_manifest.json) binds the assembled results and source reports. The [data manifest](evidence/data_manifest.json) inventories the full raw streams. [Research references](../../related-work.md)

## R0 · Attribution against exact values

Fifty roots each supplied one cut from each of four registered probability families. The audited execution retained 51,200 discovery and 25,600 separately keyed confirmation outcomes, all valid. The simulator charged 153,600 action units. An independent audit replayed the raw rows from 200 cuts, verified all 400 design identities and exact rational values, and confirmed that discovery and confirmation used disjoint namespaces and raw identities.

| Matched continuations per arm | Q MAE | Q RMSE | Effect RMSE | Positive-effect sign accuracy | Q interval coverage | Effect interval coverage | Top-one localization |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 2 | 0.21160 | 0.29278 | 0.18001 | 0.370 | 1.0000 | 1.000 | 0.765 |
| 4 | 0.14430 | 0.21400 | 0.15682 | 0.470 | 1.0000 | 1.000 | 0.895 |
| 8 | 0.10199 | 0.14623 | 0.09123 | 0.540 | 0.9850 | 1.000 | 1.000 |
| 16 | 0.06613 | 0.09649 | 0.05898 | 0.570 | 0.9850 | 1.000 | 1.000 |
| 32 | 0.04734 | 0.06934 | 0.05080 | 0.680 | 0.9825 | 0.995 | 1.000 |
| 64 | 0.03607 | 0.05252 | 0.03748 | 0.790 | 0.9725 | 0.995 | 1.000 |

The 64-repeat Q MAE was below the frozen 0.10 threshold. Its Q RMSE root interval was [0.04690, 0.05760] and its effect RMSE root interval was [0.02896, 0.04631]. Tied-rank Spearman correlation over cuts averaged 0.92293. The two matched controls duplicated original rewards on every discovery slot. Fifty positive state selections confirmed on the holdout and no exact-zero-effect selection confirmed. [Prefix, family, interval and exclusion data](evidence/r0.json)

The terminal-only ablation ranks original failures above original successes using the first discovery repeat. It received mean fractional top-one credit 0.5183 with root interval [0.4367, 0.6050]. Random ranking received 0.34 [0.22, 0.48]. Both ordinal position rules received 0 because the consequential family always occupies an intermediate slot. They are diagnostic fixture baselines. Nested prefixes share draws, and the bootstrap conditions on a root generator that repeats the same four probability families. No external trace judge was executed.

## R1 · Held-out report-repair variants

Twelve synthetic inventory roots ran through the filesystem backend on Ubuntu 24.04.4 under WSL2 using ext4 and CPython 3.12.11. Four roots form the development partition and eight form the held-out partition. All 24 cuts admitted one diagnostic alternative alongside original, open and no-op controls, with two actions remaining. The before-write cut uses the recorded count proposal. The before-submit cut follows a prepared correct sum and the recorded submit proposal. The evaluator compares frozen report bytes with a separately declared private expected value.

| Cohort | Repeats per arm and cut | Valid | Invalid | Charged actions |
| --- | ---: | ---: | ---: | ---: |
| Fixed discovery | 4 | 384 | 0 | 672 |
| Separately executed reference | 24 | 2,304 | 0 | 4,032 |

Across eight held-out roots, seven had an early diagnostic improvement of 1 and one had an improvement of 0. Every late improvement was 0. The root mean early-minus-late improvement was 0.875, with conditional root bootstrap interval [0.625, 1.0]. Discovery and the separate high-repetition reference agreed on every cut. The 48 plans used separate rollout and attempt identities. Both cohorts were frozen before continuations began. An independent auditor recomputed each expected value from the fixtures, checked every arm and control, and reconciled the source states, budgets and usage.

This is one deterministic report-repair family. The intervals reflect variation among these fixture roots, and repetition tests reproducibility under the fixed policy. Hosted model recovery, trace-judge ranking, general coding tasks and training remain outside the experiment. [Cut-level results and reference comparisons](evidence/r1.json)

## R2 · Fidelity by component

| Scope | Positive checks | Negative controls | Restore and probe p50 |
| --- | --- | --- | --- |
| Windows logical state, context, and budget | 30 passed | 18 detected. A changed historical request first diverged at event 4 | 14.97 ms and 31.47 ms |
| Windows workspace tree, context, and budget | 30 passed | 18 detected. No sibling mismatches | 21.15 ms and 56.46 ms |
| Pinned Linux Docker reconstruction from declared files | Eight earlier M10 outcomes plus 32 valid supplemental repetitions in four campaigns | Earlier M10 isolation and process-lifecycle tests. Deliberate omission at this boundary remains unmeasured | Unmeasured at the same boundary |
| Windows Chromium, SQLite and FIFO | 30 composite restores passed | 30 storage-only controls diverged first at the database. Stale and missing database fragments failed | 377.89 ms and 491.72 ms |
| Ubuntu WSL2 pinned QEMU TCG guest | 30 warm resumes and independent probes passed | 30 equivalent-disk cold boots diverged at the initial serial observation | 47.97 ms and 58.82 ms |

The supplemental Docker runs used the same pinned fixture and required restore probes. Their elapsed campaign times were 44.402, 39.763, 41.567 and 39.115 seconds. An independent auditor reproduced the report for every campaign. Browser controls held local profile, draft controls and queue constant while altering backend data. VM controls held virtual disk contents constant and omitted captured live RAM. Observed siblings stayed isolated. Different timing boundaries and hosts prevent speedup comparisons. [Matrix and source digests](evidence/r2.json)

## R3 · Allocation at a fixed budget

The final study uses the exact R0 reference, true uniform random choice among eligible affordable states, 24 offline allocation seeds and four fresh simulations on the same roots. Six allocators share a 960-unit pooled discovery budget per trial. The synthesis reconciles candidate and pilot charges, confirmation costs, and all 131,958 arm slots. The 67,446 discovery arms contain 2,592 invalid arms, and the 64,512 confirmation arms contain 2,470 invalid arms.

| Phase | Uniform effect RMSE | Variance/cost RMSE | Root-resampled paired difference interval |
| --- | ---: | ---: | --- |
| Offline reference | 0.14109 | 0.12858 | [-0.02226, -0.00367] |
| Fresh simulation draws | 0.13760 | 0.13586 | [-0.02342, 0.01778] |

The offline contrast favors variance/cost within the fixture. The fresh interval includes zero. These are exploratory paired intervals. The single-budget study leaves the cost-to-target curve and allocation against the separately collected R1 reference unmeasured. Policies can share a held-out namespace when they choose the same state. The synthetic uncertainty proxy and same-root fresh draws do not establish performance on unseen roots. [Policy results and reconciled costs](evidence/r3.json)

## R6 · Workload-specific systems costs

| Local workspace workers | Jobs per execution second | Claim-to-commit p95 |
| ---: | ---: | ---: |
| 1 | 10.518 | 118.042 ms |
| 4 | 16.989 | 414.655 ms |
| 8 | 16.051 | 1,312.911 ms |
| 16 | 16.211 | 2,313.982 ms |
| 32 | 15.873 | 3,927.603 ms |

Each ext4 trial ran an equivalent 128-job workspace plan under a fresh registry and CAS. The five trials committed 640 unique valid results for 1,280 action units, with zero invalid results, failures, duplicate commits, unresolved units or provider calls. Independent auditing regenerated the published raw streams and percentiles from the durable events. The controller's cumulative process high-water RSS ranged from 47.3 to 69.6 MB. Retained regular-file lengths ranged from 1,159,330 to 1,167,523 bytes. Throughput leveled around four workers as p95 delay rose. The trials did not isolate contention mechanisms, control OS cache or background load, or repeat worker settings. [Workspace source report](evidence/source-reports/r6_workspace.json)

- The earlier 10,000-job unscored registry benchmark measured 26.66 and 30.86 jobs/s at 1 and 32 workers. p95 latency rose from 71.605 to 5,212.528 ms. [Registry measurements](evidence/source-reports/r6_registry.json)
- A Windows storage comparison retained 22,020,768 logical bytes across 21 equivalent snapshots. Inline storage retained 29,366,127 bytes and CAS retained 1,112,996 including SQLite. CAS required more ingest and verification time on that workload. [Storage measurements](evidence/source-reports/r6_storage.json)
- The separate Ubuntu TLS loopback sweep ran 128 logical rollouts per worker count at 1, 4, 16 and 32. Throughput was 7.644, 14.029, 11.256 and 16.274 jobs/s. Immutable worker reuse reduced repeated downloads. [Loopback measurements](evidence/source-reports/r6_loopback.json)
- Browser and VM measurements derive from the 30-restore workloads above. The QEMU evidence held 37,574,366 artifact bytes, with 671,525 bytes of native VM state per snapshot. A concurrency sweep was outside those pilots. [Browser source](evidence/source-reports/r2_browser.json) · [VM metadata](../../../architecture/evidence/m13/ubuntu-wsl-qemu-summary.json)

The baseline leaves repeatable warm-versus-cold scaling, 64/128 distributed workers, mixed-host transport, storage limits and matched sparse-checkpoint schedules unmeasured. R4 and R5 remain unexecuted. [Reproduction commands and evidence inventory](reproduce.md)
