# Held-out attribution calibration

Protocol `held-out-finite-state-v1` evaluates counterfactual decision credit in a synthetic finite state model. It freezes the eligible population, continuation policy, random draws, metrics, and null check. The established R0 fixture and its published materials retain their original identities. [Frozen fixture](../../../../src/continuum/research/_r0b_fixture.py) and [Executable run and audit](../../../../src/continuum/research/r0b.py)

## Design and sampling

| Preset | Development roots | Held-out roots | Purpose |
| --- | --- | --- | --- |
| Smoke | Four, one per family | Eight, two per family | Tool conformance on separate identities |
| Registered | Twelve, three per family | Thirty-six, nine per family | Registered evaluation |

The four families are delayed, interaction, recovery, and null. Generate roots by hashing the preset, root seed 703119, split, family, and ordinal. The generator sets a horizon from three to six, a consequential position before the final slot, a signal threshold from three to five, a support threshold from four to seven, and a terminal reward floor from two to four. Candidate menus vary from two to four arms. The original and primary change are always present, followed by an equivalent control and a boost when the menu allows them. Mutation is a visible integer feature from zero through seven. Development recipes are retained as a disjoint roster. Analysis uses the held-out roots, and the fixed comparators have no fitted parameters.

Use one historical trajectory under the original policy with seed 701371. Every before-action state on that trajectory is a cut. The estimand at each cut is the expected binary terminal reward after forcing one available action at that cut and following the deterministic original policy for the remaining horizon. Both arms consume the same remaining decision budget.

At the consequential position, the draw sets the persistent signal bit. The next decision sets support. Use uniform integer draws from zero through 15 with the root threshold for the original and equivalent arms. Increase the threshold by five for the primary change and eight for the boost. Other decision positions preserve both bits. Delayed reward depends on signal, interaction reward on both bits, and recovery reward on either bit. The terminal success threshold is the reward floor plus nine when that condition is met. The null family keeps the floor for every state and reflects the terminal draw across its range when exactly one bit is set. Its equal expected outcomes can produce different realized rewards under shared draws. An exact analytical calculation and a separate draw enumerator must agree for every reported cut and candidate.

## Comparisons, uncertainty, and scope

Use paired prefixes of 2, 4, 8, 16, 32, and 64 discovery rollouts per arm. Discovery seed 390653 and confirmation seed 930553 are separate. Each tape hashes its phase, seed, root identity, cut ordinal, selection prefix, and repeat. Omit arm identity so matching arms see the same draws. Discovery tapes use selection prefix zero, and confirmation tapes use the corresponding discovery prefix. Reuse discovery prefixes across sample-size comparisons. They are nested observations.

At each prefix compare replay estimates of candidate Q to exact Q and to a baseline that predicts the observed historical reward for every candidate at that root. Report equally weighted root MAE/RMSE, with each root's observed registered candidates weighted equally within that root, and percentile intervals over 1,000 root resamples for MAE and the paired replay-minus-terminal MAE difference. The resampling seed is 292007 plus the prefix. Effect MAE, sign accuracy and interval coverage pool available alternative-original contrasts. Predicted and exact signs each have negative, zero and positive categories. Use the paired win/loss binomial interval with a Bonferroni adjustment for all contrasts at a cut.

Rank held-out cuts by tested positive regret, which is the maximum candidate Q minus original Q and includes original among the candidates. Compare five score lists. Terminal uses the historical reward, random uses an independent hash with seed 518047, mutation uses the visible mutation feature, position uses negative ordinal, and replay uses estimated tested regret. Report average-rank Spearman correlation and recall among the top fifth of cuts, with a minimum of one. For a tie across the top-k boundary use fractional inclusion rather than selecting a favorable order. The trace-only model judge requires separate authorization and has no measured result here.

For each root and discovery prefix, select the cut and changing arm with the largest observed gain. Tie-break using the cut digest and arm name. Evaluate the chosen contrast on 64 new paired draws. Report exact positive selections, positive confirmations, false positive confirmations and exact-effect coverage. Report zero-effect diagnostics for all exact zero contrasts. The primary null check at the 64-rollout prefix is the two-sided zero exclusion rate at the two consequential positions of null-family roots, over the available changing arms. Its frozen gate is 5% or less. This is a finite synthetic calibration check. The small, stratified roster and nested discovery prefixes limit extrapolation.

## Run and reproduce

```sh
python -m continuum.research.r0b run --preset registered --output runs/attribution-registered
python -m continuum.research.r0b audit --source runs/attribution-registered
```

The run publishes root and cut recipes, rational Q values, exact binary discovery and confirmation tapes, a file manifest, and the bound report. The audit regenerates the registered evidence and verifies its exact bytes without writing to the source. Each rollout carries the synthetic cost of the remaining decisions. External provider calls are zero.
