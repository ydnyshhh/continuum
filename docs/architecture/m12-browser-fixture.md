# M12 controlled inventory browser fixture

The fixture starts an ephemeral HTTP service on `127.0.0.1` and a pinned headless Chromium process. The page edits a synthetic inventory title and submits reservations. A worker executes the next FIFO entry only when explicitly dispatched. Each branch has a separate SQLite database, pending queue, worker, route namespace, and Playwright browser context.

## Installation and offline verification

Install the pinned Playwright Python extra and its matching Chromium headless shell once. These setup commands may fetch dependencies. Run the pilot and tests offline once the assets are available. `PLAYWRIGHT_BROWSERS_PATH` opts into a separate local browser cache.

```powershell
$env:PLAYWRIGHT_BROWSERS_PATH = Join-Path $PWD '.verification\m12-browsers'
uv sync --locked --extra browser
uv run --no-sync python -m playwright install --only-shell chromium

$env:CONTINUUM_TEST_BROWSER = '1'
uv run --offline --no-sync pytest -q tests/test_browser_fixture.py
uv run --offline --no-sync python -m continuum.browser_fixture --trials 30 --output runs/m12-browser
```

Use a fresh output directory. The CLI publishes the report and immutable artifacts together after a complete run. The opt-in browser tests fail if enabled and Chromium is unavailable. The participant graph test also runs in the minimal environment. [Playwright browser installation](https://playwright.dev/python/docs/browsers)

## Cut and restore

| Participant | Declared state | Restore dependency |
| --- | --- | --- |
| Database | Current title, stock, reserved units, completed jobs in serial order | None |
| Queue | Next serial number and up to four pending FIFO entries | Database |
| Browser | One fixture page, a synthetic HttpOnly cookie, one local storage preference, panel and draft controls, and a DOM observation | Database and queue |

Every successful backend update increments the SQLite generation in the mutation transaction. The writer lock covers user writes and job dispatch, and worker activity is admitted before the worker thread begins. The capture coordinator holds the lock while checking app readiness and snapshotting all three participants. It accepts serializable pending jobs and rejects active jobs, unfinished browser actions, and browser observations behind the current backend generation. The app has no background timers or autonomous refresh.

The v1 manifest is a content-addressed record separate from existing Continuum run checkpoints. Its source namespace and generation occur in every fragment. Its ordered dependency digests identify the exact prerequisite records. Canonical SHA-256 checks precede materialization. Validation checks end-to-end reservation sequence continuity and stock accounting, plus the page’s reported generation, title, available stock, and queue count. The app digest covers the served HTML and JavaScript. The fixture digest binds the initial state and the v1 service contract. The build also records Chromium, Playwright, viewport, locale, and timezone. Database normalization uses logical rows and sorted serials.

On restore, the target first initializes and validates the declared database and FIFO, then mounts the app inside a new browser context. A new context gets only the synthetic cookie and display preference before navigation. Playwright opens the same fixture route under the new namespace and restores the declared controls. The Playwright context allowlist restricts each branch's browser requests to its assigned routes. The trusted loopback service dispatches by namespace. A storage-only negative arm opens a fresh storage-seeded context against the changed source service and observes the live database.

## Conformance coverage

- The restore test uses a different local service and namespace, with a nondefault synthetic cookie, display preference, panel, draft, and quantity. It dispatches the restored pending job and checks its effect in SQLite and the browser.
- The probe exercises a deterministic FIFO transition on a disposable second restore. The treatment, its sibling, and the source use distinct contexts and files. Cross-namespace requests from a branch context are blocked. Closing a branch removes its route and database.
- Negative coverage includes missing and corrupted artifacts, invalid or cyclic dependencies, foreign and stale epochs, a causal queue mismatch, stale DOM, queued and active work, extra pages, browser action in progress, inadmissible stock or queue size, and cleanup after restore validation failure.
- The R2 pilot checks exact normalized equality with version `inventory-r2-v1`. In the negative arm, the synthetic profile, default draft controls, and FIFO remain equal and the changed database title is the first divergent component. The DOM shows that new title. The report carries expected and observed state and their SHA-256 digests. The control manifests are available as artifact references.

## Scope

Support is verified for the pinned headless Chromium and the Windows reference run. These fixture artifacts cover a single declared page and do not represent browser history, JS heap, service workers, IndexedDB, session storage, caches, open sockets, external state, arbitrary sites, database engines, or real accounts. In-flight operations are rejected. The loopback routes and browser controls require trusted fixture code and an isolated local test host. They are outside the scope of a security sandbox. The fixture is a standalone conformance and research entry point. Its artifacts do not enter Continuum comparison scoring.

Capability boundaries and compatibility decisions are recorded in [ADR 0027](adr/0027-coordinated-inventory-browser-cut.md).

## Native reference evidence

The Windows 11 AMD64 build 26300 fixture ran on an AMD Ryzen 7 5800H with 16 logical processors, CPython 3.12.11, SQLite 3.47.1, uv 0.7.15, Playwright 1.56.0 and Chromium headless shell 141.0.7390.37, Playwright build 1194. The focused suite passed seven tests in 16.84 seconds, with no skips. The 30-trial pilot passed all composite state and sibling checks, detected all 30 browser-storage-only divergences, and rejected both missing and stale database controls. Each cut used 1,989 canonical bytes, including its manifest and three fragments. The full local evidence directory used 138,043 logical file bytes.

| Phase | p50 ms | p95 ms | p99 ms |
| --- | ---: | ---: | ---: |
| Cut capture and artifact writes | 28.35 | 48.96 | 71.74 |
| Composite restore and required state validation | 377.89 | 610.74 | 625.53 |
| Storage-only context against the live service | 287.18 | 399.94 | 444.17 |
| Disposable clone, FIFO transition and sibling check | 491.72 | 887.06 | 1,037.34 |

Timings are inclusive interpolated percentiles over 30 serial trials in one warm Chromium process, with a fresh source database per trial and fresh contexts for every restore. Process startup, asset download, peak RSS, filesystem allocation and cold-cache timings are outside these measurements.

The versioned report contains all 30 raw rows. Its SHA-256 is `c0b37bd3f93e7c3e16e0ce05256835b34e6cca0bb8611abaf23e1c6592397121`. The checked-in evidence includes the first trial’s complete cut, the stale cut, and the separate missing-database store. A complete replay of the example command emits all 30 cuts. [Native Windows R2 report](evidence/m12/windows-native/report.json)

A clean wheel install of the `browser` extra from the offline package cache also passed a one-trial pilot with the existing verified Chromium binary.
