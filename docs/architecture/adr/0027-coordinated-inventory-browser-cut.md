# ADR 0027 · Coordinated inventory browser cut

Status — Accepted for the controlled M12 fixture.

## Context

The inventory page reads a service whose SQLite rows change when users edit an item or a worker completes a reservation. Browser profile data cannot recover the generation of either service participant. ADR 0012 deferred composite capture until the fixture could reject missing and stale participants and demonstrate independent browser restores.

## Decision

- Introduce typed inventory-composite manifest and participant records at schema version 1. Publish their canonical JSON through the immutable local artifact store. The manifest hashes the normalized database, FIFO queue and browser fragments and binds dependency digests in that order. Each fragment carries the same source namespace and generation.
- Keep one branch-owned SQLite database. Store completed reservations and inventory as the database participant and the FIFO ledger as the queue participant. Use one transaction for each admissions or completion change, including the generation update. Acquire the shared barrier between completed browser actions. Reject active browser actions and running worker jobs. Serialize pending FIFO entries that have yet to begin.
- Pin Playwright 1.56.0 and its Chromium headless shell 141.0.7390.37. Capture the fixture’s allowlisted cookie and local storage preference through `BrowserContext.storage_state()`. Rebase the normalized profile on the target loopback origin through `Browser.new_context(storage_state=...)`. Reconstruct the page and declared draft controls, including navigation to the fixture route. Check the current DOM summary against the restored generation. [Playwright browser context API](https://playwright.dev/python/docs/api/class-browsercontext) · [Pinned Playwright distribution](https://pypi.org/project/playwright/1.56.0/)
- Restore and validate the database and queue before opening a fresh browser context. Check exact normalized state equality before yielding a branch. Execute the FIFO behavioral probe on an independent validation clone. Close its context, revoke its route, finish admitted requests, stop its worker and delete its database on exit.

## Alternatives considered

Playwright storage alone recovers the scoped cookie and display setting. The live database remains authoritative and can expose changed inventory after storage restoration. Capturing browser or database process internals would add runtime-specific state outside the present fixture contract.

## Consequences

- The cut represents one declared fixture boundary. External state, other sites, additional pages, browser history, IndexedDB, session storage, opaque JavaScript state, background timers, open sockets, active workers and arbitrary databases are outside the verified profile.
- Each sibling gets a new browser context, route namespace, database and worker. Playwright routing and loopback attachment are scoped to trusted fixture code. They provide no untrusted-agent or multi-tenant security boundary.
- A source epoch identifies the capture lineage. The new branch receives the captured generation and its own namespace. Its next capture creates a new epoch in that namespace.

## Validation and compatibility

R2 verifies structural integrity, normalized state equivalence, and a deterministic single-job transition on a disposable clone. The storage-only control starts with the same declared profile and default UI controls while its live database title has changed. The separate conformance case restores nondefault transient controls and an explicit synthetic cookie into a new local service.

The composite artifacts use a new inventory-specific record family. Core snapshot version 1 and existing backend and CLI contracts retain their existing schemas. A future change to the fixture protocol or state schema needs explicit version handling. The Playwright extra is opt-in for runtime installations.
