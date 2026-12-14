# ADR 0047 - Bind newly recorded canary cuts inside the local campaign

Accepted for the offline local campaign. [Reviewed design](../../research/experiments/live-credit-assignment/deepseek-canary/protocol.md) · [Verification](../milestones.md#offline-binding-of-newly-recorded-canary-cuts)

## Context

The immutable canary roster names source traces and treatment slots before collection. Each treatment's parent cut becomes known when its source runs. The local campaign already fences attempt ownership, request accounting, and outcome publication.

## Decision

Queue source and treatment slots under one local campaign identity, with immutable definitions and disjoint request admission IDs. Bind treatments to a published cut from the exact accepted source attempt. Keep the source and treatment linkage in the campaign audit. A missing legal cut or alternative retains its original slot and typed disposition. The execution history remains authoritative for the state and action.

The campaign requires the first published cut of the accepted source and checks that its original action appears in the completed source history. The registered task helper validates the cut's domain and evaluator and chooses the first distinct legal action from its fixed public order. The controller still owns which eligible candidates it records. The joint fixture captures after one accepted step to exercise nonempty provider context. A live controller needs to apply the reviewed first-eligible rule across the source trajectory and retain evidence of its decisions. `canary_request_bindings` rebuilds the correspondence from each admission event and its ordinal within the immutable slot. Offline fixture accounting exercises the same authority and has its own cost boundary.

The branch limit is `min(4, source_remaining_actions)`. The controller-forced action consumes its first action slot. The generic execution engine stops at this limit before another policy proposal and evaluates the frozen state. An absent limit preserves the legacy branch representation and action budget. Older readers reject the new capped representation. [Local execution](../local-execution.md)

The original plan retains its digest and planning wheel. The new controller has a separate build identity. A future executable manifest must bind both the controller build and the reviewed design. The plan grants zero dispatch authority. The offline controller uses injected fixture transports and the existing accounting. [Monetary authority](0045-metered-hosted-inference.md)

## Provider gates

The authenticated catalog matched the exact Hosted routes, frozen tariffs, and capability fields on 14 December 2026. Credential scope lookup returned HTTP 401. Inference Write scope remains unknown. Prime documents a usage extension. Exact continuation handling, deployed tokenizer and template bounds, billed output under `max_tokens`, and fees remain prerequisites to dispatch within the current envelope. [Models API](https://docs.primeintellect.ai/api-reference/inference-models) · [Credential scopes](https://docs.primeintellect.ai/api-reference/api-keys) · [Usage details](https://docs.primeintellect.ai/api-reference/inference-chat-completions#usage-details)
