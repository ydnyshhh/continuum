# Offline decision diagnostic

This exploratory fixture uses bounded typed actions and the generic execution engine. It compares recommendations to keep or replace a recorded action on synthetic boundary, reconciliation and precedence tasks. The task rules and fallback policy are deliberately small enough to enumerate. Existing registered studies retain their own results.

## Reproduce

Use a prepared locked development environment. The output directories must be fresh for the two runs.

```sh
uv run --offline --no-sync python -m continuum.research.decision_diagnostic development --out /tmp/continuum-decision-development
uv run --offline --no-sync python -m continuum.research.decision_diagnostic audit-development --out /tmp/continuum-decision-development
uv run --offline --no-sync python -m continuum.research.decision_diagnostic run --out /tmp/continuum-decision-diagnostic --workers 8
uv run --offline --no-sync python -m continuum.research.decision_diagnostic audit --out /tmp/continuum-decision-diagnostic
```

Use writable native paths for `--out` on Windows. The development run also produces a detached viewer archive under `viewer`. Open it over loopback with `python -m continuum.viewer serve --archive <development-output>/viewer`. The archive has three before-action cuts and an invalid branch from a deliberate no-op in the boundary task.

## Excluded development traces

| Task | Decision | Original → replacement score | Source remaining → branch cap | Taken |
| --- | --- | ---: | ---: | ---: |
| Boundary | Include the lower endpoint at cut 2 | 0.916667 → 1.000000 | 5 → 4 | 3 |
| Reconciliation | Reject display-name grouping at cut 1 | 0.833333 → 0.750000 | 6 → 4 | 4 |
| Configuration precedence | Keep the original rule at cut 1 | 1.000000 → 0.916667 or 0.833333 | 6 → 4 | 4 |

The boundary replacement changes only `lower_inclusive`. Its hidden endpoint check switches from false to true and the valid branch submits with one action left. The reconciliation replacement drops normalization and selects the display name as the grouping key. It loses an additional hidden duplicate case. The precedence alternatives discard zero or give defaults priority. Both changes lose valid cases, so the trace illustrates abstention. Each development comparison uses a no-fallback draw to expose the component-level effect. These roots are excluded from the 24-root cohort.

## Design and audit

The cohort includes two independent seeded instances for each of three task families and four conditions. Exactly one of the first three decisions admits a helpful alternative for each benefit condition. In the fourth condition no intervention helps. The typed original and finite candidate menu yield two alternatives. At least one is harmful at every cut. The observed public brief, original proposal and candidate fields are the available trace inputs. Hidden evaluator records and branch outcomes are excluded from trace prediction.

Each source has six action slots. Each branch has at most four, including the forced action. Each root has three eligible decisions and three arms per decision. Two discovery and eight reference draws per arm account for 2,160 continuations. The local policy applies an independently keyed one-in-four fallback to the recorded rules. Each branch attempt uses a phase-qualified identity. The exact reference signs enumerate both outcomes of that policy. The realized gains use only separate sampled continuations.

Replay changes the highest observed positive contrast if it reaches the frozen threshold of 0.04. `replay-first` uses the identical 18 draws per root and restricts selection to cut one. The deterministic, trace-only ranker inspects potential departures from the public brief and breaks ties by a public warning. Fixed-position, uniform, state-change and trace-only paths all pick the same first candidate after selecting a cut. The stronger semantic trace control also chooses the candidate that better fits the brief and abstains when no public departure exists. It reads no secret cases, score records or branch results. The no-change control always abstains.

`plan.json` records calibration, public menus, slot identities and source digests. `sources.json`, `discovery.json`, `predictions.json` and `reference.json` bind exact execution and phase identities. The reference worker requires the committed prediction digest. Audit rebuilds predictions from discovery and recorded source proposals, then validates every reference outcome, the terminal state, budgets and root-level report. It also rejects a reference observation passed to the selector. The reported elapsed time separates execution and analysis from journal readback.

A correctly coded semantic control can solve the explicit public rules in this task family. This principally checks attribution and audit mechanics on an enumerable workload. Intervals are descriptive root bootstrap estimates. The individual continuations are correlated through their root and do not increase independent task count. A run with missing outcomes would retain its incomplete count and the score-range sensitivity interval. A process failure during the run stops completion of that evidence directory.


## Results

All 24 sources reached valid terminal scores. All 432 discovery slots and 1,728 reference slots were eligible, attempted and valid. Branches executed 1,296 discovery actions and 5,184 reference actions. There were zero missing slots, so each missing-outcome sensitivity bound collapses to its reported gain. Abstentions contribute zero to the mean. Harm uses exact calibrated effects, while the realized gain uses independent reference continuations. A change on a no-benefit root can still cause a negative realized gain.

| Method | Realized gain per root | Root bootstrap interval | Changes | Harmful | Abstentions | Changes on no-benefit roots | Discovery draws |
| --- | ---: | --- | ---: | ---: | ---: | ---: | ---: |
| Replay | +0.05773 | [0.03906, 0.07943] | 16 | 0 | 8 | 0 | 432 |
| Replay at first cut | +0.02127 | [0.00608, 0.03906] | 6 | 0 | 18 | 0 | 432 |
| Semantic trace | +0.06641 | [0.04774, 0.08767] | 18 | 0 | 6 | 0 | 0 |
| Trace location, first candidate | −0.00174 | [−0.04036, 0.03950] | 24 | 12 | 0 | 6 | 0 |
| First | −0.06944 | [−0.10720, −0.03168] | 24 | 19 | 0 | 6 | 0 |
| Middle | −0.08333 | [−0.11545, −0.05035] | 24 | 21 | 0 | 6 | 0 |
| Last | −0.07812 | [−0.11198, −0.04210] | 24 | 20 | 0 | 6 | 0 |
| Uniform | −0.10373 | [−0.13021, −0.07856] | 24 | 23 | 0 | 6 | 0 |
| State change | −0.11936 | [−0.14019, −0.10113] | 24 | 24 | 0 | 6 | 0 |
| No change | 0.00000 | [0.00000, 0.00000] | 0 | 0 | 24 | 0 | 0 |

Replay recovers more selected gain when it can rank all three cuts at the same draw cost. The semantic trace method produced higher realized gain with no discovery draws. The finite public rules make that method unusually capable here. The local fallback returns the recorded rules, so the original-arm score stays constant and each noisy alternative lies between its forced result and the original. This structure preserves the sign of the true effect. The zero harmful replay recommendations describe this known-sign fixture.

Ubuntu 24.04 under WSL2 on ext4 used locked CPython 3.12.11, Pydantic 2.11.7 and eight workers. The three development traces and viewer readback took 14.46 s. Full execution and analysis took 328.39 s and producer readback took 35.39 s. A separately prepared locked checkout ran the hardened phase-order and exact-byte auditor on the same journal in 34.65 s. Windows focused tests passed four cases in 8.34 s. Ubuntu focused tests passed four in 6.46 s. Ruff lint and formatting checks, strict Pyright and documentation navigation passed. This evidence used no provider calls.

[Raw root and method rows](evidence/root-results.json) · [Coverage and stratum summaries](evidence/summary.json) · [Development trace observations](evidence/development-examples.json) · [Commands, file hashes and timing](evidence/verification.json)
