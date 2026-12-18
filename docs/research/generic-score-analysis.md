# Analyze and share audited execution evidence

The generic APIs accept v2 execution records. Start with a quiescent local run directory and its recorded experiment ID. Keep derived outputs in fresh directories outside the source run. The existing fixed report study, viewer, and export commands continue to read their original formats. [Architecture decision](../architecture/adr/0042-audited-research-projections.md)

## Declare and analyze a comparison

Create a `ScoreEstimand` from the registered domain, policy, evaluator, and measure. Bind the harness, visible context, and resource budget identities that define this continuation. Declare deterministic, independent, or paired sampling. A paired design carries the identity of the protocol that matches the randomness across arms. For each state, use `ScoreDesign` to freeze the root, cut, sample namespace, treatment identities, and repeat range. Build treatments with `ScoreTreatment.from_intervention` so their identities include both the intervention payload and visibility.

Set `ScoreDesign.action_horizon` to an `ActionHorizon` with the declared limit, actions remaining at the source cut, and effective actions. The effective budget is the smaller of the declared limit and the source balance. An explicit uncapped design uses a null declared limit and the entire source balance. The same horizon applies to every arm and repeat, including pending attempts. A design written before horizon binding can still load uncapped branches. Its original digest stays valid.

```python
from pathlib import Path

from continuum.analysis import ScoreDesign, analyze_scores, load_audited_scores
from continuum.execution import LocalStore
from continuum.v2 import decode_record

design = decode_record(ScoreDesign, Path("score-design.json").read_bytes())
source = LocalStore(Path("runs/study"), read_only=True)
report = analyze_scores(load_audited_scores(source, design), seed=31, draws=2000)
```

The source loader audits the publication chain and matches exact design slots. Duplicate attempts for one slot are rejected so an analyst cannot silently select a successful retry. The report reconciles these counts for each arm.

| Count | Meaning |
| --- | --- |
| Planned | All prespecified repeats in the design |
| Attempted | Recorded attempts with or without committed outcomes |
| Scored | Committed evaluations with a valid scored record |
| Valid measure | Scored outcomes that contain the selected scalar or metric |
| Invalid | Committed invalid outcome, with a typed reason |
| Missing measure | Scored outcome without the selected optional metric |
| Pending | Recorded attempt without a committed outcome |
| Missing | Planned slot without a recorded attempt |

Observed means use the valid selected values. Paired effects use complete matched repeats and report original-only, alternative-only, and neither coverage. Unpaired effects compare arm means. Effects are reported as alternative minus original in the declared units. Attrition bounds vary every unmeasured planned slot across the declared measure limits and preserve the measurements that exist.

Exact binary margins use Clopper-Pearson bounds. Binary contrasts combine exact bounds for independent arm marginals or paired wins and losses. Sampled numeric contrasts use seeded percentile intervals and resample complete differences or separate arm observations as declared. Simultaneous contrast intervals use a Bonferroni adjustment. Numeric bootstrap intervals require at least eight units in each resampled group, variation, and support in the requested tail. Coverage depends on the declared sampling, design, and observed data. A sensitivity range over attrition and a confidence interval describe different uncertainties. [Estimator implementation](../../src/continuum/analysis/scores.py)

For root clusters, pass comparable designs to `cluster_score_effect`. The designs must agree on the horizon contract. It weights included states equally within their roots and weights included roots equally. Point estimates and bootstrap intervals use complete state contrasts. Planned-panel attrition bounds cover all supplied states and roots. Keep repeated states from one ancestry under the same operator-assigned root.

Use `freeze_score_selection` for complete measured discovery decision arms and `score_confirmation_design` to obtain the separately named holdout design. Run that design with independent sampling, populate the designated nonoverlapping repeats, then call `confirm_scores`. Improvement requires a direction-appropriate interval excluding zero and full valid-measure coverage on both confirmation arms. Discovery ranks and tested regret describe the observed selection.

## Browse a detached checkpoint graph

```sh
python -m continuum.viewer build --execution "$RUN" --experiment-id "$EXPERIMENT_ID" --output runs/study-view
python -m continuum.viewer serve --archive runs/study-view
```

Open the printed loopback URL. Browse roots, a cut's parent and children, and pages of attempts. Each cut shows declared components and probes, capturing trajectory outcome, controls, and the source action budget. Attempts show outcome state, restore proof, action admission counts and origins, and immutable evidence IDs. The comparison page groups observations by treatment and action horizon. The admission count records actions actually admitted, including cases that completed before reaching the limit. The descriptive attrition range covers the invalid and outcome-free attempts in the projection. Retries remain visible as their own attempts. Use a separately declared analysis design for inference and planned-but-unattempted slots.

The projection supports up to 512 cuts, up to 256 branch attempts per cut, content-addressed pages of up to 16 rows, and bounded metadata and responses. It publishes evidence metadata without raw payloads, observations, or invalidity diagnostics. The detached server reads the projection only. The execution journal has local action admissions. Provider charges and usage need a separate ledger.

## Export, import, and evaluate portable rows

```sh
python -m continuum.exports execution --source "$RUN" --experiment-id "$EXPERIMENT_ID" --root-id "$ROOT_DIGEST" --output runs/study-execution
python -m continuum.exports evaluate-execution --source runs/study-execution --manifest-id "$MANIFEST_DIGEST"
```

The export prints its manifest digest for the importing operator. Keep that digest in a trusted channel if the recipient must verify the exact published bundle. The manifest binds versioned `attempts.jsonl` and `actions.jsonl`, lengths, checksums, counts, experiment identity, journal head, root, and split. The importer checks metadata provenance, action eligibility, and the recorded branch admission count against the action stream. The installed consumer summarizes observed scalars by evaluator, control, and action horizon. It retains invalid attempts and attempts without outcomes as separate counts. Older exports retain their original digests and summarize their earlier rows under an unspecified horizon.

The operator derives a stable root ancestry digest outside the export and reuses it for all related sources. A fixed hash assignment keeps the same root in the same split across exports. Use `import_execution_collection` for combined inputs. It rejects duplicate source experiments even when copies carry different declared roots. The tool cannot discover shared ancestry among separately named experiments.

Only an observed policy-selected action from a scored attempt on a training root can carry the action-loss eligibility flag. Forced, unobserved, evaluation-root, and unscored rows stay available for provenance with eligibility disabled. This is an action mask. The exported metadata does not contain the corresponding token spans, action and observation payloads, or training examples. The supported downstream check is the portable descriptive evaluator. [Format and policy](../../src/continuum/exports/execution.py)

## Exercise the bounded allocator

Run and audit the 20-cell smoke preset using the [R3b preregistration](experiments/r3b/protocol.md). The registered command has 400 separately specified cells and disjoint roots. Its measurements belong to a separate verified study.
