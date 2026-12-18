# Preserve paused work and verify builds from pinned source

## Context

The repository review reproduced checkpoint publication after cancellation, terminal failures during temporary monetary holds, and frozen continuations that remained queued after a failed source. A clean Windows checkout also produced different wheel bytes from a Git archive of the same revision. Git normalized the line endings when it computed status.

## Decisions

- Check attempt control before an uncached checkpoint capture and immediately before publishing its journal event. Use the earlier of the operation and attempt deadlines for snapshot callbacks. An already published cut remains available through an idempotent capture call. The fence is cooperative. The execution journal and campaign ledger still have separate transactions.
- Pause provider-backed scheduling during an unresolved monetary hold or outside the approved request window. A racing claim may requeue through `monetary_deferred` only when the ledger shows no local usage and no provider exposure. The deferral retains the attempt identity for audit and leaves the retry allowance available. A frozen slot with a provider admission retains its disposition even if the reservation was released before dispatch. Its frozen admission ID is consumed once. Resume a paused worker after the gate opens.
- Resolve a frozen continuation as invalid when its source has exhausted its retries with a terminal failure. The `canary_missing_source` event binds the frozen slot to the source result. A continuation that never starts has no attempt result or provider admission. Recovery applies the same rule to older campaigns with stranded slots.
- Build and verify releases from `git archive` of one captured commit in a Git checkout. Record the commit, tree, source archive, lock, and distribution digests in the build manifest. Keep explicit working-tree verification and unpacked-source verification available with their respective source labels. Include exact license file paths and bytes in wheel verification when they are present in the selected source.
- For an unsuccessful Prime response, retain only recognized error codes, parameter names, and whether the body exceeded the diagnostic limit. Observed HTTP status and the dispatch receipt retain their existing role in monetary reconciliation. Error details never settle an uncertain charge.

## Compatibility

The campaign database schema and frozen canary bundle formats retain their existing versions. Current readers can audit histories written before these changes. Readers released before this change cannot audit the two new campaign event kinds. Successful provider receipts and older receipts without error evidence retain their existing wire representation. Retained release manifests use schema 2 to identify the source. Historical manifests remain evidence for the builds that produced them.

[Campaign accounting](0045-metered-hosted-inference.md) · [Frozen roster binding](0047-bind-canary-cuts-inside-campaign.md) · [Release verification](../release-alpha.md)
