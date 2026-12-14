# ADR 0046 - Pin DeepSeek 1017 for the Prime Hosted development canary

Accepted for the offline canary amendment. [Canary protocol](../../research/experiments/live-credit-assignment/deepseek-canary/protocol.md)

## Decision

Use `z-ai/glm-5.4` and `deepseek/deepseek-v4.1-flash-1017` as the exact pair for a new development canary. Preserve the archived Kimi and GLM plan, its exploratory design, and their readback identities. A deployment revision is recorded only when Prime exposes one. The 1017 identifier distinguishes the requested snapshot from a rolling DeepSeek alias.

Use the existing structured provider, execution engine, and local campaign authority. Model the DeepSeek tool continuation with the returned `reasoning_content` on accepted assistant turns, exact call IDs and argument bytes, and the actual paired tool observations. The accepted prefix is restored from its recorded state. The discarded pending proposal stays outside this prefix. The two forced arms retain the existing symmetric controller projection. Returned continuation content is restricted evidence, outside the public action and evaluator payloads. [Exact upstream encoding](https://huggingface.co/deepseek-ai/DeepSeek-V4.1-Flash-1017/blob/1bae0e1088993b9b82de08f59de5be5a34e42170/encoding/README.md#thinking-mode) · [Provider protocol](../../integrations/prime-inference.md)

Use a single non-streaming choice with `tool_choice=auto` and an explicit low reasoning effort for both modeled canary profiles. Each model can choose whether to call a tool. A text-only or invalid turn counts against the declared request budget. The effort labels are vendor-specific settings. An equal label does not establish equal reasoning compute. [DeepSeek API contract](https://api-docs.deepseek.com/api/create-chat-completion/)

Freeze only the existing two development roots, the two models, their independent source and continuation slots, and the $5 proposed canary ceiling. Price each request with the highest declared applicable input tariff and the full billed-output envelope, rounding each offer to the next USD microunit when needed. Retain unknown fees and billed-token semantics as gates. This planning arithmetic prices the stated token envelope. It cannot cap Prime's final bill.

## Approval and verification

The plan carries zero effective dispatch authority. It binds the exact wheel, catalog projection, design, and slot bytes. A paid attempt requires owner approval tied to that reviewed digest and the correct billing scope, live capability and entitlement evidence, a validated prompt and billed-output envelope, and a single stage authority for binding newly recorded cuts to the declared roster. A changed route, rate, or protocol requires a fresh plan. [Campaign accounting decision](0045-metered-hosted-inference.md) · [Verification tracker](../milestones.md)
