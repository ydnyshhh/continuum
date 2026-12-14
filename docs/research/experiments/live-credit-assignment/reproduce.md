# Reproduce and verify the offline research plan

Use the pinned CPython 3.12.11 environment. From the exact implementation revision, build the local wheel with `uv build --offline --no-sources --wheel`. Keep the matching lockfile and record the research specification SHA-256. The attached plan used here has SHA-256 `241d4cb0664e4d1fca8aa3c54ed8573782d2f569a6e59edb1d29d4b98a449821`. Point `SOURCE_REVISION` at the Git commit whose wheel was built. Point `ARTIFACT_WHEEL` at that exact wheel and `CONTINUUM_ROOT` at that source archive.

~~~sh
DESIGN="$CONTINUUM_ROOT/docs/research/experiments/live-credit-assignment"
python -I -m continuum.research.live_plan plan \
  --config "$DESIGN/design.toml" \
  --catalog "$DESIGN/catalog-evidence.json" \
  --revision "$SOURCE_REVISION" \
  --lock "$CONTINUUM_ROOT/uv.lock" \
  --wheel "$ARTIFACT_WHEEL" \
  --specification-sha256 sha256:241d4cb0664e4d1fca8aa3c54ed8573782d2f569a6e59edb1d29d4b98a449821 \
  --output "$FRESH_PLAN_DIRECTORY"

python -I -m continuum.research.live_plan verify-plan \
  --plan "$FRESH_PLAN_DIRECTORY" --expected "$EXTERNAL_PLAN_DIGEST"
~~~

The first command emits the digest to retain outside the bundle. The reader requires this external pin and checks the exact member list, recomputes the request roster, and checks the retained catalog and design bytes. The verified bundle contains `plan.json`, `slots.jsonl`, `design.toml`, and `catalog.json`. It binds the wheel and dependency lock digests, interpreter, specification, root recipes, statistical rules, and tariffs. It omits credentials and wallet identifiers. A verifier can compare the scientific and cost inputs and replay the planned counts without a provider key.

For the retained bundle, use `SOURCE_REVISION=98227f10c9031461f8fbf761cde9bffddd6a5257` and `EXTERNAL_PLAN_DIGEST=sha256:78d1bc3e342a2e3262f6f936e98e8a9f16db08de3de9af90d2eb8958fa35125b`. Its wheel SHA-256 is `d2fd58483f73019419e84497bbfb39e8a68c2aabe0ac01e0623f0b1a02c2ca1a`. [Retained bundle](frozen-plan/plan.json) · [Technical verification](../../../architecture/evidence/m31/wsl-independent.json)

The calculator entry and workspace entries are immutable public fixture descriptors. Future branch binding must match the registered tool/evaluator contract and capture fresh continuation evidence before live results can be claimed. The planner neither admits requests nor invokes a runtime transport. The exact offline tests cover independent stage and sample IDs, count/cost ceilings, artifact tampering, denied substitutions and authority changes, and unavailable paid commands.

Useful read-only metadata commands are `prime --plain inference models --output json` and the authenticated GET of the Models API. Compare only exact IDs, routes, tariff fields, and published capabilities in the reviewed redacted projection. Any change requires a new plan and review. [Protocol and limits](protocol.md) · [Catalog snapshot](catalog-evidence.json)
