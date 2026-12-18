# Audit an offline decision diagnostic with disjoint trajectories

## Context

The existing finite-state sampling check measures ranking variance on a population with no harmful alternatives. The new diagnostic asks when a local policy should change a recorded proposal and how fresh continuations evaluate that choice.

## Decision

- Use the generic execution engine and bounded domain codecs. Keep one journal per synthetic root. Capture the first three proposals before applying them and restore each intervention into a fresh capped branch. Use the same frozen hidden-case evaluator for the source and every branch.
- Freeze a position-balanced 24-root cohort after testing three separate development roots. Derive candidate menus from the bounded public rule family and the original proposal. Calibrate the expected sign of each intervention by enumerating both states of the local fallback policy.
- Assign each continuation a root, cut position, arm, phase, repeat, physical repeat and execution attempt identity. Commit predictions from discovery before running reference. Use the actual recorded proposals to build trace inputs. Audit the reference digest binding, exact attempt and budget joins, independently recomputed frozen scores and the final root-weighted analysis.
- Compare fixed-position, public-state, trace-only and no-change methods. Add a public semantic control that applies the visible task rules and can abstain. It has no access to outcomes. Preserve this strong control even when it outperforms replay.

## Compatibility and limits

The diagnostic has its own versioned data and reports. It leaves existing registered studies and execution record definitions intact. Its scripted policy, finite task rules and hidden cases support offline conformance and exploratory comparison. The root-level intervals describe this synthetic sample. Completed runs can be audited after reopening the journals. Interrupted runs can be retained for inspection and started in a fresh output directory.

[Diagnostic walkthrough and evidence](../../research/experiments/decision-diagnostic/README.md)
