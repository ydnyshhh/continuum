# Reconcile expired reservations and publish directories exclusively

## Context

An expired attempt can leave a metered reservation between two durable ledgers. The legacy loopback fixture can close a connection before the client receives a rejection. POSIX directory rename can replace an empty directory created by a concurrent publisher.

## Decisions

- Run `Campaign.recover()` to expire a lost lease, then use `reconcile_runtime_provider()` with the original gateway, attempt ID, and client request ID. Reconciliation checks the exact admission and provider receipt, the audited expiry and terminal events, and the absence of a committed dispatch marker. It releases the campaign reservation before closing the gateway receipt. A restart between those writes can reconcile the same request again. A committed dispatch marker or ambiguous evidence keeps the reservation unresolved. The request keeps its historical admission identity and consumes its frozen roster slot.
- Share the legacy loopback request size limits between the client and server. The client rejects an oversized request before it writes. The server still verifies lengths and authorization. For a rejected request, the server sends the response and drains only a bounded, valid unread frame before closing. The client discards a rejected connection. A request with no complete acknowledgment still has an uncertain outcome.
- Publish a staged directory with the host's exclusive rename. Windows uses its existing exclusive rename. Linux uses `renameat2` with `RENAME_NOREPLACE`. A competing directory stays in place. A missing primitive or unsupported filesystem stops publication and removes the temporary stage.

## Compatibility and limits

The campaign uses the existing admission, dispatch, and settlement evidence. Independent campaign recovery still retains unmarked exposure until the matching gateway evidence is available. The loopback changes apply to the trusted fixture protocol. The generic remote campaign protocol has separate verification. Directory publication covers the Windows and Linux local filesystems in the project's support scope.

[Metered campaign authority](0045-metered-hosted-inference.md) · [Review corrections](0048-preserve-work-and-build-from-pinned-source.md)
