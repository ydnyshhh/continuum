# GLM 5.4 and DeepSeek 1017 canary amendment

This canary uses the exact Prime Hosted IDs `z-ai/glm-5.4` and `deepseek/deepseek-v4.1-flash-1017`. It preserves the calculator and SWG record-lookup roots, their fixed evaluators, and the original acceptance criteria. Its sample and request identities belong to the amended cohort. The original Kimi and GLM bundle remains available at its original digest. [Amended design](design.toml) · [Original plan](../frozen-plan/plan.json)

The review bundle has external pin `sha256:23e93f0f5c442af33cc925b24b35cd0e6958a86382fc2ada325452924090a726`. It records 12 slots and binds technical revision `c92504bcca75a76a6bc6d465b538401bd185e33e` and wheel SHA-256 `14b33e37de2d5a2ddaadca92c88a8782df90c79bcfa5887b71f85ceec88f0c84`. [Frozen plan](frozen-plan/plan.json) · [Frozen request roster](frozen-plan/slots.jsonl) · [Independent readback](../../../../architecture/evidence/prime-deepseek-canary/wsl-independent.json)

The four source traces each reserve six actions and six requests. Each has one planned before-action cut and up to two continuations using the recorded action and the first legal alternative. The cut selector uses only public trajectory facts. Both interventions run through the same controller-origin interface during a fresh restore. Each continuation reserves up to four actions within the remaining source budget, including one forced action with no model request. The remaining three request admissions are ceilings. Planned absences and invalid branches retain their identities. The bundle covers the development canary only.

Both profiles propose `tool_choice="auto"`, `reasoning_effort="low"`, a single choice with at most one tool call, 2,000 maximum requested output tokens, and the usage extension. A common effort name leaves each model's reasoning consumption open to measurement. The tool protocol is non-streaming. The modeled DeepSeek continuation retains the provider-returned `reasoning_content` from accepted tool turns in private context. Actual Prime behavior must be verified. The acceptance gate requires a genuine two-turn accepted tool continuation and an audited original-and-alternative pair per model, zero inference calls while restoring historical context, frozen evaluator and action receipt parity, and fully reconciled exposure. [Exact DeepSeek encoding](https://huggingface.co/deepseek-ai/DeepSeek-V4.1-Flash-1017/blob/1bae0e1088993b9b82de08f59de5be5a34e42170/encoding/README.md#thinking-mode) · [Prime Chat Completions API](https://docs.primeintellect.ai/api-reference/inference-chat-completions)

## Scope and maximum exposure

The proposal reserves at most **24 admissions per model, 48 in total**, at one active request per model and a 30-minute stage deadline. Its input/output ceilings are 288,000/96,000 tokens in total. The proposal assumes at most 6,000 input tokens per request, including the serialized tools and prompt overhead, and at most 2,000 billed output tokens including reasoning. The planner reserves the highest observed input category and rounds every request upward to a USD microunit before summing. It uses the campaign tariff implementation. [Catalog evidence](catalog-evidence.json) · [Direct and CLI agreement](catalog-recheck.json)

| Exact model | Input and output USD/M | Cache read and write USD/M | Rounded USD per admission | 24-admission estimate |
| --- | ---: | ---: | ---: | ---: |
| `z-ai/glm-5.4` | $1.20 / $4.00 | $0.22 / $1.20 | $0.015200 | $0.364800 |
| `deepseek/deepseek-v4.1-flash-1017` | $0.04368 / $0.70 | $0.0024 / $0.04368 | $0.001663 | $0.039912 |
| Total | | | | **$0.404712** |

The conditional estimate covers the declared token categories. A final upper bound still requires a verified input envelope, billed reasoning behavior, additional charge semantics, and any provider-side fee or tax. The proposed whole-stage cap is **$5**, with **$0 approved, zero effective concurrency, and zero paid requests dispatched or authorized**. Caps apply to settled, reserved, and uncertain exposure. The current catalog metadata does not establish write entitlement, exact round-trip tool behavior, or executable source-cut-to-branch campaign binding. Those controls and separately authenticated approval must precede dispatch. [Prime Models API](https://docs.primeintellect.ai/api-reference/inference-models) · [Campaign accounting decision](../../../../architecture/adr/0045-metered-hosted-inference.md)

## Reproduce offline

The [offline controller guide](offline-controller.md) runs the reviewed roster with injected HTTP and audits selection, restart and deadlines. Its separate live preflight verifies the frozen bundle and reports a denial before any transport setup.

Use CPython 3.12.11, the exact technical revision and its installed wheel, and the matching dependency lock. The attached research specification SHA-256 remains `241d4cb0664e4d1fca8aa3c54ed8573782d2f569a6e59edb1d29d4b98a449821`. The path `DESIGN_DIRECTORY` refers to this directory from the exact source archive.

```sh
python -I -m continuum.research.live_plan plan \
  --config "$DESIGN_DIRECTORY/design.toml" \
  --catalog "$DESIGN_DIRECTORY/catalog-evidence.json" \
  --revision "$SOURCE_REVISION" --lock "$ARTIFACT_LOCK" --wheel "$ARTIFACT_WHEEL" \
  --specification-sha256 sha256:241d4cb0664e4d1fca8aa3c54ed8573782d2f569a6e59edb1d29d4b98a449821 \
  --output "$FRESH_PLAN_DIRECTORY"

python -I -m continuum.research.live_plan verify-plan \
  --plan "$FRESH_PLAN_DIRECTORY" --expected "$EXTERNAL_PLAN_DIGEST"
```

Keep the reported digest outside the four-member bundle. The verifier checks the inventory, reconstructs the scheduled rows and monetary estimate, and rechecks the retained bytes against that digest. Reproduce in a separate output directory to compare all four members. These commands perform no network requests and require no provider credential. [Original reproduction guide](../reproduce.md)
