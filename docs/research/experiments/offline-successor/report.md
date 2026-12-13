# Continuum offline research successor

This report describes provider-free fixture measurements under protocol `continuum-offline-successor-v1`. The archived fixed-report baseline remains independently verifiable from its original [study directory](../m16/report.md). The successor uses different synthetic root populations, controls, measurements, and sampling protocols. Compare methods only within the registered cohorts and measurement boundaries below.

## Exact-value attribution calibration

The simulator assigns consequential positions across varying horizons and four held-out families. The registered test roster contains 36 roots, 161 before-action cuts, and unequal action sets. The oracle and independent enumerator agree on all 468 exact action values. Repeated discovery draws are shared across the six declared prefixes, from 2 to 64 pairs. The preregistered confirmation stream uses fresh draws after each discovery selection. The run retained 29,952 discovery outcomes and 27,648 confirmation outcomes, costing 85,760 and 75,520 synthetic action units, respectively. Historical scores charged 161 separate units. [Protocol](../r0b/protocol.md) - [Complete raw report](evidence/r0b/report.json)

At 64 pairs, the root-weighted mean absolute error was 0.04497 for replay and 0.36153 for the historical terminal-score baseline. The finite root bootstrap interval for replay minus terminal MAE was [-0.38364, -0.25645]. Rank correlation was 0.91827 versus 0.08496, and top-32 recall was 0.93750 versus 0.27273. On the 46 contrasts with a nonzero exact effect in the sign readback, replay got the sign right on 9, 21, 34, 41, 43, and 45 contrasts at K=2, 4, 8, 16, 32, and 64 respectively. The frozen machine report also retains its three-category sign metric, which scores exact ties as a separate category. These are fixture-conditional estimates. [Results and loss measures](evidence/r0b/report.json) - [Exact contrasts](evidence/r0b/exact.jsonl)

The fixed 64-pair discovery intervals covered 307/307 expected effects and excluded zero on 0/261 null contrasts. This includes 0/24 predeclared stochastic-null exclusions. Confirmation found 12 positive alternatives among 36 selected, with zero false positives and coverage of 35/36 exact selected effects. The wide discovery intervals warrant describing the null result as conservative calibration on this fixture. The causal comparison uses the declared interventions and continuation policy. No model judge participated. [Exact Q and confirmation receipts](evidence/r0b/manifest.json)

## Adaptive replay cost curves

The registered grid crossed four discovery budgets, five methods, and 20 independent allocation seeds on 12 held-out synthetic roots. The observed pilot reported 61,271 discovery pair receipts and 3,200 independently sampled confirmation pair receipts, with separate charges of 359,674 and 18,704 units. Every charged pair counts, including invalid original arms and missing alternative measurements. Selection inputs had no reference effects. The independent readback rebuilt decisions, mixtures, sampled arms, exact values, ranking, error, and cost targets from the recorded evidence. [Preregistration](../r3b/protocol.md) - [Full cell table](evidence/r3b-cells.jsonl) - [Raw inventory](evidence/r3b-raw-inventory.json)

| Method | Mean covered RMSE at discovery budget 480 | Mean total units at first qualifying budget | Reduction from uniform at that target |
| --- | ---: | ---: | ---: |
| Uniform | 0.140140 | 525.6 | 0.0000% |
| Mutation | 0.135616 | 524.2 | 0.2664% |
| Boundary | 0.128377 | 525.8 | -0.0381% |
| Variance-cost | 0.119669 | 526.9 | -0.2473% |
| Confidence priority | 0.129806 | 525.4 | 0.0381% |

All five methods first qualified at discovery budget 480. The largest observed reduction in total units was 0.2664%, below the proposed 20% yardstick. All 400 confirmation intervals contained the selected exact effect, with median width about 1.835 on [-1, 1]. This reports broad uncertainty on selected fixture states. It supplies no population precision estimate or evidence of a material cost reduction. The preserved grid includes all budgets, coverage denominators, invalidity, and the conditional selection probabilities in the reproducible raw receipts. [Machine-readable result](evidence/r3b-report.json)


## Workspace continuation with held-out draws

A recorded two-action trajectory supplied two cuts in each of 12 roots across boundary repair, data processing, and configuration repair. Discovery compared the recorded action, open policy, prespecified inspection, and a known-good diagnostic. Candidate generation was scripted. All 24 cuts froze the better discovery candidate among the two eligible alternatives, with 15 selecting inspection and nine selecting the open policy. The runner restored an isolated workspace for every arm and scored frozen terminal files with the task oracle. It recorded 384 discovery, 192 confirmation, and 288 higher-repetition reference outcomes. All 864 scored, with 1,296 admitted branch actions, 24 source-recording actions, and zero paid calls. [Frozen design](../workspace-fidelity-protocol.md) - [Report](evidence/r1b-workspace-report.json) - [Sample receipts](evidence/r1b-workspace-samples.jsonl)

On six prespecified discovery roots, the root-weighted confirmation difference for the frozen choice minus recorded action was +0.42708 over 96 complete pairs from fresh draws. The descriptive root bootstrap percentile interval was [0.35417, 0.50000]. The higher-repetition reference on three of the same roots with new draws estimated +0.48611 over 144 complete pairs, with interval [0.45833, 0.50000]. Independent readback replayed the frozen recipe, draws, selection, charges, and result linkage across 8,352 journal events. These estimates establish feasibility on deliberate synthetic tasks. The 40-root expansion and a trace-only model judge are outside this offline cohort.

## Restoration fidelity

Two synthetic workspace profiles each passed 30 matched trials per method, for 180 scored restores. Every fresh restore matched the captured tree. Repairing the treatment scored against the frozen oracle and left the source and sibling trees unchanged. Each method also ran missing-file and schema-version refusal controls outside the treatment denominator. These measurements used native Windows 11 on NTFS with co-resident WSL work.

| Profile and method | Median capture / restore | Retained payload bytes over 30 trials |
| --- | ---: | ---: |
| Boundary repair, full copy | 39.52 / 48.05 ms | 1,973,111 |
| Boundary repair, logical recipe | 16.35 / 42.50 ms | 9,911 |
| Boundary repair, streaming CAS | 182.48 / 81.59 ms | 121,980 |
| Data processing, full copy | 44.35 / 54.94 ms | 1,973,098 |
| Data processing, logical recipe | 17.60 / 45.49 ms | 9,898 |
| Data processing, streaming CAS | 195.70 / 87.68 ms | 121,904 |

The logical recipes regenerate registered fixture bytes. Streaming CAS deduplicates repeated fixtures and retains the declared file contents. Payload sizes exclude catalog and filesystem metadata. Timings include capture or materialization and boundary verification, with OS caches and co-resident work uncontrolled. The report includes p95 timing and traced Python allocation, which measure a different resource boundary from QEMU's idle process RSS. [Workspace summary](evidence/r2b-workspace-report.json) - [Trial rows](evidence/r2b-workspace-trials.jsonl)

The inventory and editorial review applications each completed 30 native Chromium treatment restores and 30 sibling restores. Each application also detected 30 durable database perturbations despite matching supplied browser state, and rejected 30 omitted-queue controls before admitting an action. Median capture and restore times were 109.36 and 480.68 ms for inventory, and 106.45 and 335.97 ms for editorial review. Their median declared cut payloads were 3,598 and 3,488 bytes. Native Windows 11 build 26300 used Playwright 1.56.0 and Chromium headless shell 141.0.7390.37. Independent readback reconciled declared browser state, SQLite state, pending queue, clock, the associated probes, and 1,320 journal events. [Chromium trials](evidence/r2b-browser-report.json)

The headless QEMU profile on Ubuntu 24.04.4 WSL2 recorded 30 warm restores and 30 isolated sibling observations. All 30 disk-only controls diverged at the initial serial state. Median capture took 87.05 ms and median warm restore took 68.98 ms, with an apparent qcow2 file size of 1,245,184 bytes per cut. Independent readback verified 61 referenced cut and image objects with 37,574,366 retained bytes. The measurements cover the pinned headless guest and serial inventory transition. Chromium and QEMU exercise separate restoration boundaries and report their timings separately. [QEMU trials](evidence/r2b-vm-report.json)

## Local execution capacity and scaling

The measured host ran Ubuntu 24.04.4 under WSL2 on ext4 with CPython 3.12.11 and SQLite 3.50.4. It exposes 16 logical CPUs on an AMD Ryzen 7 5800H. The source archive and driver identities are pinned in the [frozen protocol](../r6b/protocol.md) and [machine summary](evidence/r6b-summary.json). Every trial used a fresh ledger and separate process. The archived runtime was shared across the matched cases. Host activity and filesystem caches were uncontrolled, including overlap with the workspace and registry verification.

The 32-worker durable mock run accepted 10,000 first-attempt results, charged 10,000 actions, and retained 110,000 audit events. It recorded 32 simultaneous leases, zero duplicate accepted results, zero unresolved units, and zero model requests. Admission, execution, and timed audit took 12.074, 832.954, and 73.240 seconds respectively. Execution throughput was 12.005 jobs/s and ledger lease-to-commit p95 was 7,309.014 ms. Peak process RSS was 575,660,032 bytes and the ledger and CAS retained 9,001.43 bytes per result. Mean execution process CPU usage was 0.614 logical cores. Independent readback verified all 10,000 content-addressed outputs and reproduced the ledger timings. This single capacity observation has no matched serial case at 10,000 jobs. [Capacity report](evidence/r6b-capacity-report.json) - [Independent readback](evidence/independent-results.json)

Two original eight-worker workspace trials failed the legacy ledger's clock sanity check. A separate archived run retained the same failure and found two guest realtime steps of roughly −870 ms and −705 ms against continuously advancing monotonic time. All 128 outcomes and 256 action charges still reconciled. The initiating component remains unknown. The benchmark now anchors the workspace registry clock to realtime once per trial and advances it with monotonic elapsed time. The matched workspace cohort was measured afresh with that clock. The two discarded timing trials and three completed measurements from the original workspace clock serve as diagnostics. [Clock diagnosis](evidence/r6b-workspace-clock.json) - [Protocol amendment](../r6b/workspace-clock-amendment.md)

The 25 matched runs accepted 7,040 results and settled 8,960 actions. Independent readback reconciled 76,960 ledger events and all recorded result, protocol, and raw-receipt hashes. The table uses the median of five execution times per setting. Speedup divides the serial median by the setting median. Efficiency divides speedup by its worker count. [Trial CSV](evidence/r6b-trials.csv) - [Independent scaling audit](evidence/independent-systems-verification.json)

| Matched workload | Workers | Median execution | Min–max execution | Speedup | Efficiency |
| --- | ---: | ---: | ---: | ---: | ---: |
| Durable mock, 512 jobs | 1 | 44.67 s | 41.60–57.06 s | 1.00× | 100.0% |
| Durable mock, 512 jobs | 8 | 31.93 s | 24.81–44.05 s | 1.40× | 17.5% |
| Controlled workspace, 128 jobs | 1 | 33.03 s | 15.71–37.12 s | 1.00× | 100.0% |
| Controlled workspace, 128 jobs | 4 | 19.56 s | 9.26–19.99 s | 1.69× | 42.2% |
| Controlled workspace, 128 jobs | 8 | 15.19 s | 9.81–20.18 s | 2.17× | 27.2% |

Both tiers show overlapping timing ranges, and the workspace trials span roughly a twofold range at each worker count. Treat the observed median speedups as local regression baselines under shared-host conditions. The machine summary preserves per-trial throughput, latency, peak RSS, retained bytes, and observed resource counters. [Measurement details](evidence/r6b-summary.json)

### Unscored native registry observation

Two supplemental 512-job Windows NTFS trials each verified 512 unique results and 512 scheduler actions. Execution took 36.786 s at one thread and 17.003 s at eight, yielding 13.92 and 30.11 jobs/s. The corresponding claim-to-commit p95 values were 81.497 and 865.528 ms. Each setting has one observation. This path measures the unscored scheduler and CAS boundary under concurrent host work. Its figures are excluded from the matched scored comparisons. [Protocol](../r6b/registry-boundary.md) - [Registry metrics](evidence/r6b-registry.json) - [Registry raw inventory](evidence/r6b-registry-inventory.json)

### Scope and evidence retention

The archived two-VM result measured its original 1,024-job workload and private mTLS topology. The matched measurements here cover one local host. A new like-for-like two-host comparison and the 64- and 128-worker settings require their own gates. Cache hit rate, workspace process CPU, and browser process memory are unmeasured. [Archived two-VM result](../../../architecture/distributed-execution.md#live-two-vm-capacity-verification)

The authorized execution budget for this successor was zero paid calls. Trace-only model judging, real inference, training and R4/R5 are pending their own approvals and evidence. Compact raw rows and the frozen inventory accompany the report. Full execution stores, browser journals, VM images, and per-cell allocation receipts are retained locally and recreated by the documented runners. The published fixed-report baseline retains its original Git subtree and all 38 artifact digests. [Reproduction commands](reproduce.md) - [Publication manifest](evidence/publication-manifest.json)
