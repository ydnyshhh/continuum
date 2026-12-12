# Offline dataset exports

Continuum exports two registered synthetic fixture protocols. M8 R0 supplies raw diagnostic rows, preference pairs and critic values. The transition-validated logical report fixture supplies raw evaluation diagnostics and one held-out open-state evaluation task.

| Format | Input and output |
| --- | --- |
| Raw JSONL | Canonical source-linked outcomes, authorized context, original and intervention actions, evaluator and policy identity, typed attribution, score or invalidity, and arm-level uncertainty. Diagnostic use. |
| Preference JSONL | Original and prespecified alternative from a common R0 cut. Includes the discovery plan and sample, frozen selection, disjoint confirmation sample and report, effect, interval, and complete-pair count. |
| Critic JSONL | Discovery-only R0 state/action records with estimated binary terminal value, sample variance, exact marginal interval, valid and planned counts, and partial context scope. |
| Open-state taskset | Probe-positive logical report cut with its original task, prefix, remaining action budget, evaluator identity and root assignment. Evaluation through the pinned Verifiers adapter. |

## Reproduce the fixtures

```powershell
uv run --offline --no-sync python -m continuum.exports fixture --output .verification/m15
uv run --offline --no-sync python -m continuum.exports verify --source .verification/m15/r0-export
uv run --offline --no-sync python -m continuum.exports verify --source .verification/m15/evaluation
```

Use a fresh output directory for each fixture invocation. `report.json` records the derived manifest identities and the validated execution identity. The output includes the original source run directories for reproducible reference resolution and separate derived bundles `r0-export`, `raw-report`, and `evaluation`.

The pinned optional `verifiers` extra supplies the SDK. Prepare the environment from the lock before running the fixture with `--verifiers`. The fixture intercepts the one completion request with an in-process local mock and verifies the native score against the terminal evaluator.

```powershell
uv sync --locked --offline --extra verifiers
$env:HF_HUB_OFFLINE = '1'
$env:HF_DATASETS_OFFLINE = '1'
$env:HF_HUB_DISABLE_TELEMETRY = '1'
uv run --offline --no-sync python -m continuum.exports fixture --verifiers --output .verification/m15-verifiers
uv run --offline --no-sync pytest -q tests/test_exports.py
```

Derive any supported bundle from an existing source with `r0`, `report-raw`, or `open-state`. Report commands also take `--execution-id` from an M9 `execute_validated_plan` receipt for the original fixture cut. See `python -m continuum.exports COMMAND --help` for options. The importable APIs live in `continuum.exports`.

## Source integrity and splits

Each `manifest.json` binds source hashes, evaluator and policy, root roster, transformation version, output formats and shards, filter thresholds, preference rejection counts, and local synthetic access and licensing classification. Shard files are ordered and use UTF-8 canonical JSONL. Validate an entire export with `verify` before use. Pass `--manifest-id` with the recorded hash when comparing a bundle to an earlier trusted inventory. Validation checks SHA-256 integrity in the local artifact store trust model. Source directories remain necessary for independent source replay.

R0 assigns ordinal groups 4, 8, 12 and so on to evaluation. Every scenario under one group shares that immutable split. The split-root hash remains stable when a source seed changes, while the source root and cut identities bind that particular sample. The exporter reads registered root headers and hashes source files but skips held-out outcome slots before any rediscovery, preference selection or target creation. Held-out experiment records remain in the source run. The derived R0 bundle contains training-root rows only. The separate report fixture is a held-out root in both its raw and open-state bundles. These splits check root lineage within fixture protocols. Shared synthetic scenario families limit what the split can say about generalization.

## Eligibility and attribution

R0 preference construction requires the registered M8 discovery design and matching confirmation design with disjoint namespaces, outcomes and attempts. It replays eligible source cuts and verifies every computed reward and the confirmation result against the immutable source. The alternate action must improve the original by at least 0.10 and have a lower 95% paired confidence limit of at least 0.05, with at least 16 complete confirmation pairs. CLI options can tighten the two effect thresholds. Rules apply to each state's selected contrast and provide no across-state error guarantee. Critic targets use only complete discovery arm results. The synthetic policy context is a partial view containing the objective, initial stage, legal decision actions and remaining budget. It carries no oracle thresholds, expected rewards, evaluator assets or result metadata.

Forced preference and critic actions have `externally_intervened` attribution and an `action_span_loss_mask` of `0`. That mask covers the whole serialized action label. The records are suitable for inspecting measured action rankings and values in the fixture. A trainer must use a verified mapping before it applies model-generated-token loss. Continuum exposes no supported training runner or trainer-specific export for these records.

The report raw artifact keeps typed invalidity with absent reward and marks known-good fixture candidates for analysis. Its deterministic repeat indices provide descriptive statistics. An open-state task needs the same authorized logical cut, a valid transition-anchored M9 source, a fresh positive probe and exactly one remaining action. The SDK receives only the authorized policy prompt. The sampled action begins after that prefix, and the evaluator scores the frozen result. Verifiers 0.1.4 supports this evaluation path. Requests for a training-export consumer fail closed because token-level loss masking has no verified downstream mapping. Prime RL training, generic task imports, and real provider calls are outside the verified scope.
