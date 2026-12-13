# R3b offline adaptive replay cost pilot

Protocol `held-out-paired-bernoulli-v1` freezes the synthetic reference, cost accounting, five baselines, target, and sampling grid. This is the provider-free feasibility design for the adaptive replay cost study. Measure actual synthetic units needed for a target error and coverage, and report null or inconclusive points. [Executable protocol](../../../../src/continuum/analysis/r3b.py) Â· [Selection and cost records](../../../../src/continuum/analysis/budget.py)

## Presets

| Preset | Discovery budgets | Allocation seeds | Roots | Total cells |
| --- | --- | --- | --- | --- |
| Smoke | 240, 480 | 701, 702 | 60â€“63 | 20 |
| Registered | 240, 480, 960, 1,920 | 4100â€“4119 inclusive | 48â€“59 | 400 |

A cell crosses one budget, seed, and method over the designated roots. Smoke is an execution and audit check on disjoint synthetic roots. Registered results require execution of the full frozen grid and its own evidence inventory. Methods at the same seed use shared candidate draws where selections and repeats coincide. Different budgets can share a discovery prefix. Treat seed comparisons and budget lines accordingly.

## Reference and available information

Each root has one prespecified alternative and one original control. The fixture assigns delayed, sparse, or interacting family by root modulo three, with pair charges 4, 6, or 8 units respectively. The exact original success probability is `(2 + root % 4) / 10`. Add the indexed entry from `(0, 3, -1, 1, 2, 0) / 10` at root modulo six to obtain the exact alternative probability. Roots with zero effect remain in the reference and denominators.

A paired draw compares both success thresholds against a shared integer drawn uniformly from 0 through 9. A separate draw from 0 through 19 gives an invalid original at 0, a missing alternative at 1, and two observed arm scores otherwise. Invalid and missing values are retained as statuses and incur the same pair charge. A complete pair has both arm scores.

Discovery selectors receive only the declared candidate identity, ancestry, family, pair charge, the mutation feature `(root * 5 + 9) % 7`, the boundary feature indicating whether `(root * 7) % 5 == 0`, and that candidate's observed discovery history. Exact effects and the confirmation readings stay outside the selector interface. The sampler derives each seed from phase, allocation seed, candidate identity, and repeat. Discovery and confirmation use disjoint phase namespaces.

## Allocation and cost

Charge one scan unit for each candidate, then fund two mandatory discovery pairs per candidate from the discovery budget. Thereafter choose from affordable candidates with fewer than 64 pairs. Let `n` be the candidate's recorded pair count plus one. The five selectors use these priorities.

| Method | Priority among affordable candidates |
| --- | --- |
| Uniform | A common priority, giving equal conditional selection probability |
| Mutation | `(1 + mutation) / n` |
| Boundary | `(1 + boundary) / n` |
| Varianceâ€“cost | Complete differences have mean `m` and count `k`. Use their sum of squared deviations from `m` plus 0.5, divided by `(k + 2) Ã— n Ã— (n + 1) Ã— pair cost` |
| Confidence | Complete-difference mean plus `sqrt(2 Ã— log(2 + n) / n)`, divided by the square root of pair cost |

Use zero for the complete-difference mean until a complete pair exists. The confidence rule is a sequential priority heuristic. At every adaptive choice explore uniformly among all affordable candidates with probability 0.1, otherwise sample uniformly from the best-priority set. Record the realized conditional probability, affordable count, best-set count, charge, and remaining units before each pair. Mandatory observations carry probability one with fixed order. Stop when no eligible pair is affordable. The coordinate on the cost curve is actual scan, charged discovery pairs, and charged confirmation pairs. Units describe synthetic compute.

## Selection, confirmation, and reporting

Estimate each covered state's effect as its mean complete difference. Choose the largest observed discovery estimate, breaking ties by canonical candidate identity. An uncovered cell has no selection. Sample exactly eight additional pairs for the selected candidate from the separate confirmation stream, with a 64-unit confirmation reserve and zero extra scan units. Charge the actual pair cost. The confirmation interval uses the fixed `[-1, 1]` domain of paired differences. Divide their observed sum by eight, widen each side by the fraction of unobserved pairs and by `sqrt(2 Ã— ln(2 / 0.05) / 8)`, then intersect with `[-1, 1]`. The sampling term uses the bounded concentration inequality for independent confirmation draws. [Hoeffding, Probability Inequalities for Sums of Bounded Random Variables](https://www.tandfonline.com/doi/abs/10.1080/01621459.1963.10500830)

Retain root and family coverage among candidates with complete pairs, unmeasured and invalid arm counts, covered-state RMSE against the exact effects, pairwise ranking agreement, rare-state recall, and empirical confirmation coverage. Ranking excludes pairs with equal oracle effects and awards half credit on a tied observed ordering. A rare state has true effect at least 0.3. It counts as recalled when its estimate is at least 0.2. Track the count of produced intervals and their coverage of the selected exact effects.

A budget reaches the preregistered target when every corresponding seed cell supplies a covered RMSE and confirmation interval, the mean covered RMSE is at most 0.15, and empirical confirmation coverage is at least 0.90. Record the first qualifying discovery budget and its mean total cost for each method. An unmet target remains unavailable. A cost ratio against uniform needs qualifying points for both methods. A 20% reduction is a proposed comparison yardstick for the registered study. These metrics describe the selected synthetic fixture states. The full grid is a research measurement and the smoke is a separate conformance run.

## Run and reproduce

```sh
python -m continuum.analysis r3b --preset smoke --output runs/r3b-smoke
python -m continuum.analysis audit-r3b --source runs/r3b-smoke
python -m continuum.analysis r3b --preset registered --output runs/r3b-registered
python -m continuum.analysis audit-r3b --source runs/r3b-registered
```

Each run publishes canonical references, one cell table, raw per-cell selection and observation streams, and a digest-bound report. The audit replays the frozen selectors and samplers and checks published evidence byte for byte. Retain both source conditions and the selected preset with the measured evidence.
