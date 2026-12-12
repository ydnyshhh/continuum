# Model API and SWG adapters

## Run the offline fixture

\`\`\`text
uv run --offline --no-sync python scripts/run_m5_fixture.py --output runs/m5
\`\`\`

Use a fresh output directory. This command writes a synthetic SWG-format source pack, its derived import, the matched outcome records and an independent provider-backed report-repair run.

| Fixture | Measured outcome |
|---|---|
| Provider-backed report | Score 1, three mock dispatches, two complete usage responses and one missing usage response |
| SWG-format repair group | Original \`[0, 0]\`, alternative \`[1, 1]\` |
| SWG-format ordinary failure group | Original \`[0, 0]\`, early submit \`[0, 0]\` |

The two groups use equal budgets, exact copied workspaces and the same trusted report evaluator. The alternative in the repair group is a synthetic known-good action. The outcomes test intervention semantics and evaluator isolation.

## Provider usage ledger

\`continuum.inference.ProviderPolicy\` supplies decisions to an ordinary Continuum \`Session\`. Give each fresh sample a distinct caller-owned scope. An operation combines that scope with the exact visible cut. The SQLite ledger stores the request, its wire digest, client request ID, server request ID when present, returned model and response ID, ordered tool calls, and provider-reported token usage. Existing receipts from outside the policy require an explicitly supplied visible prefix.

The ledger distinguishes complete, missing, uncertain, admitted, proven pre-dispatch failure and over-budget usage. Pending and uncertain calls hold their token reservation after a restart. Partial usage retains known token counts and the full exposure. The gateway accepts reproducible fixture mocks, credential-free loopback HTTP and explicitly gated OpenAI HTTPS. It permits a fresh attempt only following a transport-proven pre-dispatch failure. Lost responses cannot become fresh samples through retries.

The prompt reservation is explicit and the completion limit travels in the request. This bounds admission under the configured token assumption. Monetary coverage remains unobserved. The localhost smoke exercises actual HTTP serialization and errors with synthetic responses. Hosted provider compatibility and billing are outside verified scope. The current checkpoint format also excludes provider context, so a provider-backed session cannot be captured or restored with it. [ADR 0020](adr/0020-provider-and-swg-interfaces.md)

## Import a pinned SWG pack

\`continuum.swg.import_swg_pack(source, output, source_revision=SWG_REVISION)\` accepts an unpacked format 1.0 pack produced by the pinned branch compiler. The revision supplied by the caller selects the supported contract. Raw index and manifest digests and visible CAS descriptors anchor the imported data. Branch copies and visible prefixes must agree with the manifest index, files must remain within the visible workspace and declared tools must satisfy their permissions.

The loader preserves historical observations, candidate provenance, group and snapshot IDs, mode, evaluator reference, and remaining step and time limits. It reads only public pack records and visible workspaces. Hidden declarations and source reference solutions never enter imported agent state. The trusted runner currently registers the synthetic report evaluator and projects the supported read, report-write and submit actions. It uses the stored wall-time budget for admission between actions. Each repeat materializes an independent workspace and scores a frozen terminal artifact.

Independent import evidence for the [pinned public demo pack](https://github.com/ydnyshhh/synthetic-workspace-gym/tree/f9b783b2733b70539820b9fabd3fb933ae26614b/examples/counterfactual/demo-pack) covered three original-format branches and 21 public visible files. The verified source index digest was \`sha256:c176837900941b93f571544632bdeb67bd83ea8bd46fd0c773ecaec48f5b2561\`. Its historical shell observations and forced shell action were imported as data. Scored fixture runs use the synthesized pack above and the trusted Continuum evaluator.
