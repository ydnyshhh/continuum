# Registered-tool provider continuations

Use `StructuredProviderFactory` with the public `Experiment` and an explicit `ToolRegistry`. Register each tool with a typed `PayloadCodec` from its owning `CodecRegistry`. The provider profile derives the wire tool declaration from the action model and validates a returned name and arguments against that binding. Calls use bounded JSON, one assistant tool selection and no parallel tools. The shipped transport uses caller-supplied offline synthetic responses via `MockToolTransport`. [Local execution API](local-execution.md) · [Provider context decision](adr/0036-scoped-provider-context.md)

## Recording and restoring

Create a `StructuredProviderGateway` with a local SQLite path and `ProviderLimits`. Supply the gateway, tools, exact model ID and public instruction to `StructuredProviderFactory`. Then record, capture and fork with the same operations used for other trusted policies. Optional `cancelled` callbacks must be safe to check during a proposal. The runtime passes the attempt metadata and deadline independently of what is sent to the model.

Once a model-selected action is observed, the adapter stores its actual runtime invocation, settled provider receipt and provider tool-call ID. The visible continuation context contains the accepted assistant/tool pair. Before-action cuts omit the pending assistant selection and preserve its usage receipt separately. A forced action in a restored branch does not become a generated assistant message. Controller-visible and audit-only arms receive their documented projections of the true observation, with treatment attribution still retained by the execution journal.

Restore uses a new policy instance and verifies its past accepted pairs against the retained usage ledger. This check dispatches no historical provider requests. Retain the local usage ledger alongside any referenced checkpoint. An independent sibling obtains a new execution attempt even if its request bytes match. Operation reuse is exact and scoped to one attempt.

## Usage and validity

| Evidence | Settlement |
|---|---|
| Complete usage | Use the provider-reported tokens. |
| Missing or partial usage | Keep the reserved exposure and any larger known exposure. |
| In-flight interruption, uncertain dispatch or invalid response | Keep the reservation. Repeating the same operation cannot dispatch again. |
| Unusable tool selection with independently valid usage | Retain the reported tokens and at least the reservation. A known overage blocks further admission even though no completion is accepted. |
| Transport certifies no dispatch | Release token reservation. The admitted attempt remains counted and a bounded explicit retry can proceed. |
| Valid response arriving after deadline or cancellation | Settle observed usage and decline runtime action admission. |
| Reported overage | Retain exposure and block further admission. |

The limits cover 512 ledger admissions, up to 64 accepted turns, 128 KiB of request JSON and 256 KiB of stored provider context. The policy has no source of billed monetary usage. Errors produce typed invalidity through the runtime, and a task can have a valid low score. The deadline is cooperative and cannot hard-stop arbitrary trusted Python transport code. [Accounting behavior](adr/0007-inference-accounting.md) · [SWG and pinned Inspect examples](swg-visible-inspect.md) · [Verification and compatibility](milestones.md)
