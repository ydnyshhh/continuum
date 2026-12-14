# Prime Hosted Inference

Continuum can run the registered-tool continuation and local campaign accounting path against an injected Prime Chat Completions HTTP boundary. Its conformance evidence is offline. The GLM and DeepSeek canary is proposed for review and its live provider gates remain open.

## Profile and read-only preflight

The integration recognizes the exact model IDs `moonshotai/kimi-k3`, `z-ai/glm-5.4`, and `deepseek/deepseek-v4.1-flash-1017`. `profile_from_catalog` validates an observed Models API document, binds its bytes and observation time to a redacted `ProviderProfile`, and keeps rates as integer USD micros per million tokens. Catalog facts include serving type, supported parameters, reasoning settings and declared limits. The profile records the catalog-default tier because the reviewed rows provided no explicit tier or region. A model revision is recorded when available. Refresh the authenticated catalog before each approved stage and compare it with the frozen profile. Changed model facts require a new plan review. [Models API](https://docs.primeintellect.ai/api-reference/inference-models)

| Exact model ID | Account catalog serving type | Input and output USD per million tokens | Current gate |
| --- | --- | --- | --- |
| `moonshotai/kimi-k3` | Gateway | $3.45 and $17.25 | The exact model currently fails the Hosted route requirement |
| `z-ai/glm-5.4` | Hosted | $1.20 and $4.00 | The catalog declares tools, tool choice and a 1,048,576-token context. The billed-output boundary and exact accepted tool context still require Prime-specific evidence |
| `deepseek/deepseek-v4.1-flash-1017` | Hosted | $0.04368 and $0.70 | The catalog declares tools, tool choice and a 1,048,576-token context. The exact retained-field wire and billed-output boundary still require Prime-specific evidence |

The authenticated catalog reads made zero inference requests. Live write eligibility, the compatible prompt envelope, and the provider's complete billing semantics remain unresolved. The original Kimi and GLM plan remains available for historical readback. [Original protocol](../research/experiments/live-credit-assignment/protocol.md) · [GLM and DeepSeek canary](../research/experiments/live-credit-assignment/deepseek-canary/protocol.md)

## The local provider contract

A `PrimeHostedTransport` gives its dialect to `StructuredProviderFactory`. The constructed policy fingerprints the exact catalog profile, tool definitions, visible instruction, output cap and retained context contract. It sends one non-streaming Chat Completions request with typed function tools, the evidenced tool choice, `max_tokens`, and the documented Prime usage extension. Sampling fields remain omitted unless configured and supported by the frozen profile. A reply must bind the exact model and a single registered function call before it can propose an action. The configured wire bound includes the full serialized messages and tools plus a verified overhead margin; a caller needs evidence for that tokenizer and template bound and for all billed output under `max_tokens`. [Chat Completions API](https://docs.primeintellect.ai/api-reference/inference-chat-completions)

The factory stores the accepted assistant call ID, argument spelling, public text and actual tool observation. The modeled retained-field dialect also stores the required provider-returned continuation field in restricted context. The before-action cut excludes the source's pending, unaccepted assistant call and keeps its charged receipt separately. Restore rechecks receipt and observation lineage without reissuing historical requests. Original and alternative treatments receive the same public controller label and a real action and observation. The internal journal preserves each action's treatment origin. A fresh branch generates a new request, and identical serialized context does not control provider sampling.

The modeled DeepSeek 1017 profile requires retained reasoning content and uses `tool_choice=auto`. Explicit reasoning effort is set to `low` in the proposed canary. DeepSeek documents automatic tool selection for thinking mode and describes how its 1017 encoding retains reasoning through tool turns. The Prime-specific implementation of those fields remains a live gate. [Thinking mode](https://api-docs.deepseek.com/api/create-chat-completion/) · [1017 encoding](https://huggingface.co/deepseek-ai/DeepSeek-V4.1-Flash-1017/blob/1bae0e1088993b9b82de08f59de5be5a34e42170/encoding/README.md#thinking-mode)

The real transport requires an authenticated `current_profile` that agrees with the frozen model, tariff, limits and protocol. The transport checks the observation timestamp at construction, before connecting and before the POST. It accepts observations from the previous five minutes through the current time. It consumes a one-use permit for the exact wire and attempt after the local campaign authority records its monetary reservation and dispatch marker. The transport limits its deadline to the approval expiry and checks the expiry again after TLS connects, immediately before POST. The HTTP path uses the fixed Prime endpoint, no redirect or automatic retry, bounded connect/read/total time, and one active dispatch per transport. A cancellation before the marker can release the reservation. Ambiguous failure after the marker remains reserved for reconciliation. Receipt status and observed tokens are distinct from final provider billing. [Campaign recovery and accounting](../architecture/local-campaigns.md)

A live stage longer than five minutes needs authenticated refresh and rebind against the same frozen profile. The offline transport check does not operate a refresh loop. A dispatch that reaches the freshness check after its marker retains the reservation on failure.

## Offline verification and credentials

```sh
uv run --offline --no-sync pytest -q tests/test_prime_inference.py
```

The fixture suite exercises both modeled response dialects through the generic runtime and frozen evaluator. It checks that independent restores leave the historical provider request count unchanged and that pending assistant responses do not enter restored context. One monetary campaign verifies a source slot and a separately leased branch from a pre-recorded cut. Those tests use the existing campaign authority and independently verify the reservation, request, dispatch marker and raw receipt join. Binding newly recorded paid cuts into a later immutable branch roster remains a separate gate.

The controller supplies credentials as process-local secret values. The authorized personal or team billing selection is explicit, and a team ID is only used on the team billing header. Neither credential belongs in provider profiles, run plans, branch artifacts, or reports. The transport rejects credential reflections in the response bytes and in decoded JSON, including escaped content within tool arguments. Raw provider ledger and retained context files require owner-restricted storage. Share sanitized projections and digests of those files. [Prime credentials and team billing](https://docs.primeintellect.ai/inference/overview)
