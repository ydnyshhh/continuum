# Fixed comparison analysis

`continuum.analysis` consumes raw verified fixture outcomes and leaves the runtime `demo`, `compare` and `jobs report` formats intact. The offline adapter audits the execution run before projection. Declared research samples use the separate `FixedDesign` and `FixedSample` types. Their producer supplies the sampling assumptions and evidence provenance.

```powershell
uv run --offline --no-sync python -m continuum.analysis run --run runs/demo --output runs/demo-analysis
uv run --offline --no-sync python -m continuum.analysis run --source scheduled --run runs/scheduled --output runs/scheduled-analysis
```

Each analysis bundle holds a versioned `design.json`, raw `outcomes.jsonl` and derived `report.json`. The outcome rows preserve the original outcome digest, rollout and attempt IDs, fixed treatment slot, terminal digest when present, action charge, reward and invalid reason. The bundle retains the planned denominator even when declared sample inputs omit slots. A completed slot has frozen terminal evidence and can still fail evaluation. The audited adapters require a finished execution report. The fixture projection defaults to one root per fixture lineage. Supply `--root-id` only when independent root ancestry is known.

## Estimate and sampling contract

| Field | Meaning |
| --- | --- |
| Historical reward | Earlier observed outcome, kept separate from continuation results |
| Arm Q | Arithmetic mean over valid rewards in the arm |
| Effect | Available-arm mean difference for independent samples, mean complete-pair difference for paired samples |
| Tested regret | Largest observed decision-arm improvement with complete decision arms, including the original baseline |
| Attrition bounds | Worst-case values over all planned slots after allowing every absent reward to range over zero and one |
| Root aggregate | Mean root contrast, weighted equally by root and by complete state within root |

Deterministic fixtures publish descriptive results. For declared sampled designs, arm intervals invert the two binomial tails. Effect intervals propagate simultaneous exact marginal bounds using Bonferroni allocation across the reported contrasts. The paired method applies those bounds to wins and losses among the complete prespecified pairs. Pair coverage reports unmatched slots, wins, losses, ties and the usable repeat indices. Marginal means and complete-pair effects can differ when partners are absent. The worst-case attrition bounds then address a different denominator than the conditional confidence intervals. [NIST exact binomial confidence limits](https://itl.nist.gov/div898/software/dataplot/refman2/auxillar/exacbici.htm)

`cluster_effect` preserves all sibling states from a root when resampling. It excludes states missing valid observations on either arm of the specified contrast and reports both root and state exclusions. The seeded percentile interval requires at least eight included roots and varying root effects. This interval assumes the included roots can serve as independent resampling units and conditions on the included fixture, sampling and validity design. Range, standard deviation and standard error describe the declared binary-reward sample. [Cameron and Miller on clustered inference](https://facultysites.dss.ucdavis.edu/research/Cameron_Miller_JHR_2015_February.pdf)

Use `freeze_selection(discovery, confirmation_namespace=..., confirmation_repeats=...)` before running the holdout, then `confirmation_design` to construct its immutable plan. `confirm` checks the receipt, policy and state identity, chosen arm, disjoint outcome and attempt provenance, and fixed slot counts. A positive effect means the chosen action improved its original control on the registered holdout under the recorded interval and completeness rules. This observation concerns that choice. Maximum regret and post-selection comparisons remain exploratory. Cross-state claims require a prespecified additional correction or held-out study.

## R0 exact-value fixture

```powershell
uv run --offline --no-sync python -m continuum.analysis r0 --output .verification/m8-r0
```

The fixture restores an immutable canonical cut before each synthetic two-step trajectory. Original and alternative treatments change the probability of progress at the first step. A second aligned random draw determines the terminal reward, conditional on progress. Logical cut identity is checked before any reward is accepted. Independent rational enumeration sums the probabilities of reward-producing paths.

| Decision family | Exact original Q | Exact alternative Q |
| --- | ---: | ---: |
| Harmless | 5/8 | 5/8 |
| Delayed consequence | 1/4 | 3/4 |
| Noise dominated | 1/2 | 33/64 |
| Equivalent deterministic actions | 1 | 1 |

The M8 acceptance protocol uses 12 roots, four states per root, 64 fixed repeats, seed 8279, a disjoint confirmation stream for each state and no provider calls. The gate fixes mean absolute Q error at 0.10 or below, zero invalid trajectories and exact zero paired effects for the no-op and independently named equivalent-action controls. The raw bundle includes protocol, cuts, discovery and confirmation plans, raw outcomes, rational values, selection receipts, holdout reports and the aggregate. A shared raw repeat aligns the two exogenous draws across treatments within a stage.

The default run produced 18,432 observations across 48 states, Q MAE 0.03271484375, Q RMSE 0.04621937, effect MAE 0.01302083 and zero invalid outcomes. No-op and equivalent-action effects were exactly zero. Twelve of 48 per-state holdouts confirmed positive effects, with zero positive confirmations at exact null states. The average tested contrast was 0.130859375 against the analytical 0.12890625. These are one fixed synthetic fixture's outcomes. The larger R0 study, adaptive allocation, generalized replay fidelity, scalar rewards and dataset exports belong to their respective later gates.

## Verification

On Windows 11 AMD64 with CPython 3.12.11, `pytest -q tests/test_analysis.py` passed 12 tests. Targeted Ruff lint, Ruff format and strict Pyright passed. `python -m continuum.analysis r0 --output .verification/m8-r0-verified` emitted the default raw fixture and passed its registered gate. The retained legacy serial run also passed audit and supplied all eight rows to `.verification/m8-legacy-analysis`. A wheel built with `python -m hatchling build -t wheel` installed into a fresh locked runtime environment offline. Its isolated invocation `python -I -m continuum.analysis r0 --roots 2 --repeats 16 --output m8-wheel-fixture` produced 768 rows and passed.
