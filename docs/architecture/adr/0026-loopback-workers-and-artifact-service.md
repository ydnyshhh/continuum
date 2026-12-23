# ADR 0026. Loopback workers and artifact service

Status: accepted for the registered offline logical report fixture.

## Context

M4 stores leases, retries, action reservations, and committed result references in a private local SQLite database. M11 needs workers to execute outside that database's filesystem boundary while preserving the existing lifecycle, score audit, and accounting guarantees. The available environment is a single user-owned machine. The first distributed slice requires no hosted storage, external provider, or cluster deployment.

## Decision

Run a control service and an artifact service in distinct processes. Both endpoints bind IPv4 loopback and use TLS with a fixture certificate pinned by the client. Worker subprocesses restore the registered logical checkpoint in private scratch. Their declared fixture profile includes the backend, adapter, software version, platform, architecture, one execution slot, byte limit, and cached checkpoint identity where available.

Control requests carry job and artifact descriptors. Checkpoint and outcome bytes travel only on the artifact endpoint. Both services access the trusted server-side run directory on a local filesystem. SQLite transactions remain inside the existing `JobRegistry`, with shared bounded admission, canonical lifecycle events, and compare-and-set settlement. Worker processes receive service addresses and scoped credentials. Their protocol has no filesystem path, metadata-query, artifact-listing, or arbitrary execution operation.

Each worker gets a distinct bearer token. A grant HMAC binds its principal to the campaign, immutable job, attempt ID, and generation. The artifact service checks the live lease and permits reads only for the six descriptors in the admitted bundle. A worker claiming the same bundle again reuses one verified checkpoint cache. All jobs in this fixture have the same locality key.

Service credentials and worker settings are validated at startup through a shared file-reading boundary. Startup failures report a fixed diagnostic for the affected file and exit with status 1. The credential reader discards the underlying file and validation errors because they can contain credential bytes or field names supplied by the input.

Uploads use three immutable, size-limited typed slots per attempt. The artifact service checks canonical encoding and hashes before staging. The coordinator verifies the referenced staged objects, rollout provenance, and evaluation against the frozen terminal, then promotes valid artifacts by digest. The authoritative final write is the M4 registry commit. A permitted exact duplicate acknowledgement checks the previously committed reference and leaves the ledger intact. No receipt is granted for a different result, attempt, or cross-worker request.

Expired work can be retried from the verified checkpoint under a fresh attempt ID and higher generation. M4 conservatively moves the dead worker's full action reservation to unresolved exposure. The scope enforces zero provider calls and zero monetary exposure. A receipt published before claim delivery records worker and capability information for the granted attempt. If the coordinator dies before delivery, the undelivered attempt can expire under the same rule.

An attempt interrupted by a local artifact write failure uses the existing operational failure settlement and keeps its full reservation as unresolved exposure. The same worker can claim eligible retries under the ordinary generation and action-cap rules.

The worker closes its artifact TLS connection when each attempt ends and opens a fresh connection on the next artifact transfer. A worker can wait longer for an expired lease than the artifact service keeps an idle connection open. Closing at the attempt boundary prevents that idle socket from consuming a replacement attempt. The verified checkpoint cache is reused across connections.

The worker also closes the heartbeat TLS connection at the attempt boundary, after the heartbeat thread has joined. The next attempt establishes a fresh heartbeat connection on its first renewal.

## Consequences

- The network worker and coordinator share job semantics and audit formats with M4. The existing SQLite and outcome schemas retain compatibility. The versioned network messages and dispatch receipts are new.
- Control and artifact services trust the run-directory owner and each other. The fixture runs trusted registered Python code under one host account. It does not constitute OS isolation between mutually untrusted identities.
- SQLite WAL and immutable artifact publication require a supported local filesystem. A shared network filesystem, multiple controller hosts, external or multi-tenant access, and high availability remain outside this acceptance scope.
- Running staged artifact slots are bounded by the admitted rollout count and retry policy. Attempt slots are kept in the private run directory as evidence. The experiment can outlive its disposable connection settings and scratch directories.

The implementation, reproduction commands, verified behavior, and remaining limitations are documented in [M11 distributed execution](../m11-distributed-execution.md).
