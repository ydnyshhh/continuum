# ADR 0020 · Typed inference boundary and pinned SWG import

Status: Accepted for M5 implementation

## Context

Provider replies can omit usage and a connection may fail after the provider has accepted a request. SWG branch packs also carry historical tool calls, trusted evaluator references and source-specific state. Continuum needs to preserve provenance while keeping model admission, fixture execution and evaluation under its own control.

## Options

- Adopt a general agent SDK and execute imported packs through dynamic SWG evaluator imports.
- Build a bounded adapter around a documented model API and import SWG packs as data.

## Decision

Use non-streaming Chat Completions with a single controlled function. Record the exact provider-visible request, its wire SHA-256, the locally assigned request identity, the server request ID and the response ID separately. Model-selected calls retain their returned IDs and receive the matching real tool observation. The controller represents a forced action and its receipt as a separately labeled user message. [OpenAI Chat Completions](https://developers.openai.com/api/reference/resources/chat/subresources/completions/methods/create) · [Request identity](https://developers.openai.com/api/reference/overview/)

Commit the per-request token reservation in a local SQLite rollback-journal database before dispatch. Release the unused portion only upon complete reported usage or a transport-proven pre-dispatch failure. Preserve partial counts and reserve the full unknown portion. A process death can leave the admission pending. Reopening the ledger retains that reservation and prohibits replay. Reusing an accepted operation retrieves its saved response. Explicit retries consume a new attempt identity and call slot following a proven pre-dispatch failure. The ledger reports monetary coverage as unobserved.

Admission verifies prior records against their stored accounting columns and sums the verified exposure in the reservation transaction. An inconsistent ledger blocks reservation and dispatch. The ledger schema stays compatible and historical scans now decode each record.

A reported total must cover every known token count. An inconsistent partial total leaves the request uncertain, retains its full reservation, and prevents replay. Legacy ledgers keep their saved rows and expose an inconsistent result as unknown.

Read unpacked SWG format 1.0 branch packs pinned to revision \`f9b783b2733b70539820b9fabd3fb933ae26614b\`. Validate the index, branch copies, prefix copies, portable paths, budget relationships, tool permissions and paired context. Store visible workspaces in the existing CAS. Preserve evaluator identifiers and source manifest digests as restricted metadata. Model-visible prefix projection excludes evaluator manifests, hidden assets and reference solutions. [SWG branching guide](https://github.com/ydnyshhh/synthetic-workspace-gym/blob/f9b783b2733b70539820b9fabd3fb933ae26614b/docs/counterfactual-branching.md) · [Branch schema](https://github.com/ydnyshhh/synthetic-workspace-gym/blob/f9b783b2733b70539820b9fabd3fb933ae26614b/src/synthetic_workspace_gym/counterfactual/schemas.py) · [Pack compiler](https://github.com/ydnyshhh/synthetic-workspace-gym/blob/f9b783b2733b70539820b9fabd3fb933ae26614b/src/synthetic_workspace_gym/counterfactual/compiler.py)

## Rejected alternatives

SDK-managed retries can obscure individual attempts. Dynamic evaluation imports would let pack contents select host code. The existing checkpoint format carries a normalized action transcript and lacks the provider ledger, exact wire prefix and provider session scope required for model-policy restore.

## Consequences

The provider policy runs through the existing synchronous session and restores independently supplied fixture state. Capture and restore reject that policy until a provider-context checkpoint schema exists. Token exposure uses a configured prompt reservation and the requested completion limit. Actual provider counts beyond either reservation stop new admissions. A billing limit requires provider-specific pricing and reconciliation support.

SWG import handles recorded shell and Python calls as historical data. Scored execution supports the explicit synthetic report evaluator and constrained report actions. Imported historical and forced provenance remain distinct; the projection retains tool observations and maps only supported actions into the local fixture model.

## Validation

Run the credential-free localhost HTTP conformance tests, including truncated responses and HTTP errors with request IDs. Verify complete, missing, over-limit and unknown usage, process exit after admission, duplicate operation identity and concurrent reservation. Run the synthetic SWG report fixture over matched original and alternative arms, verify open mode and reject altered or unsafe source records. Independently import the pinned public demo’s index, branch metadata and visible files without evaluator assets.

## Migration

Provider ledgers are independent of M4's offline job registry. Imported SWG packs use an additive \`swg-import.json\` record and leave the source pack intact. A different source layout or wire contract needs a new version and fixture coverage.
