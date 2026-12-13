# Restore declared state in browser and container profiles

The composite browser and native route profiles use the public execution engine to publish a before-action checkpoint, restore fresh resources, verify declared components and probes, and score immutable frozen state. Their inputs are synthetic and their native work stays on the local host. The milestone tracker records the measured runs and the support matrix records the verified platform boundaries. [Architecture decision](adr/0041-declared-composite-and-container-state.md) · [Milestone tracker](milestones.md) · [Support matrix](../support-matrix.md)

## Controlled Chromium applications

The inventory application queues and dispatches a stock reservation. The editorial review application independently queues a decision and publishes it into its review ledger. They share a composite adapter and browser isolation setup. Each has its own state schema, service transition rules, and validation against its rendered page. [Composite adapter](../../src/continuum/browser_fixture/composite.py) · [Inventory adapter](../../src/continuum/browser_fixture/inventory_application.py) · [Editorial review adapter](../../src/continuum/browser_fixture/review_application.py)

| Component | Declared state |
| --- | --- |
| `service` | The application's logical generation used to check a coordinated cut. |
| `database` | Normalized durable SQLite records for that application. |
| `queue` | Serialized pending work and sequence state. |
| `browser` | One allowed page with scoped profile, declared UI controls, and observable state. |

The service, database, and queue bytes precede browser construction. Capture holds the application barrier while checking the page and declared components, then releases it before the engine publishes the cut. A restore recreates the logical state in a private branch namespace and opens a fresh browser context on the corresponding loopback page. The engine checks each component and probe before admitting a transition. The evaluator retains a pure registered projector and an immutable descriptor. It receives only frozen component bytes. Each trial restores another sibling after the treatment to check that the original cut remains valid. [Public execution engine](../../src/continuum/execution/runtime.py) · [Browser experiment and audit](../../src/continuum/browser_fixture/composite_pilot.py)

The paired storage-only control supplies the same declared browser state with a changed SQLite title. It confirms that the change reaches the real page, records the database as the first declared divergence, and requires typed refusal without a restore receipt or score. A separate read view withholds the required queue artifact to exercise rejection of an incomplete manifest while preserving the original evidence store. [Browser negative controls](../../src/continuum/browser_fixture/composite_pilot.py)

Use CPython 3.12.11, the locked `browser` extra with Playwright 1.56.0, and the matching Chromium headless shell 141.0.7390.37. Set `PLAYWRIGHT_BROWSERS_PATH` to the prepared browser cache. If provisioning a fresh cache, the Playwright installation command can download a binary. The pilot and audit use the prepared local dependencies. [Pinned browser installation](https://playwright.dev/python/docs/browsers)

```powershell
$env:PLAYWRIGHT_BROWSERS_PATH = Join-Path $PWD '.verification\playwright-browsers'
uv sync --locked --offline --python 3.12.11 --extra browser
# Run this setup command when the browser cache must be prepared.
uv run --offline --no-sync python -m playwright install --only-shell chromium

$output = Join-Path $PWD '.verification\composite-browser-pilot'
$env:CONTINUUM_TEST_BROWSER = '1'
uv run --offline --no-sync python -m pytest -q -rs tests/test_browser_composite.py
uv run --offline --no-sync python -m continuum.browser_fixture.composite_pilot run --output $output --trials 30
uv run --offline --no-sync python -m continuum.browser_fixture.composite_pilot audit --output $output
```

Use a fresh output path for `run`. Retain `browser-composite.json` and both application stores for audit. The audit reads recorded evidence and requires the Python extra without launching Chromium. Each measured restore interval covers the public restore call through the verification receipt. `cut_bytes` counts the manifest and all declared component payload lengths per trial. It describes the logical bytes referenced by that cut. [Report and audit implementation](../../src/continuum/browser_fixture/composite_pilot.py)

Support is bounded to registered fixture page state and trusted loopback applications. Browser contexts use per-app route allowlists and reject service workers, downloads, and WebSocket traffic at the fixture boundary. Background browser internals, real sessions and credentials, arbitrary websites, and in-flight work are outside this capture profile. The application barrier and branch ownership establish the tested isolation scope. [Browser context construction](../../src/continuum/browser_fixture/browser.py) · [Historical inventory fixture](m12-browser-fixture.md)

## Native Docker route selection

The route profile registers a typed selection against a trusted guest program and a digest-pinned image. The guest recreates the immutable `routes.json` and optional `selection.json` in a private workspace, reads or applies the declared request, returns verified declared files, and is removed. The engine publishes those bytes as the single `route-workspace` component. The evaluation scores the verified frozen route receipt in the host process. Each positive trial compares a deliberately longer original route against the declared shorter alternative. The restore control materializes an extra, well-formed selection receipt at a pre-action cut. The engine rejects that valid but divergent state before an action or score. [Registered route profile](../../src/continuum/backends/container_route.py) · [Native conformance tests](../../tests/test_container_route.py)

Run on Linux/amd64 with CPython 3.12.11, ext4 for the retained run, and an accessible local Docker Engine Unix socket with cgroup v2. Prepare the exact image in the cache separately. The controller uses `--pull=never`. The declared image index and selected amd64 manifest are both verified before launching the guest. [Pinned image and historical Docker setup](m10-container-fixture.md#requirements-and-commands)

```sh
docker --host unix:///var/run/docker.sock image inspect --platform linux/amd64 --format '{{.Id}}' \
  docker.io/library/python@sha256:2f17fc044b579bab302c2e8054d3a686e2cb9a83de48e70534b94cd8ebbe06a9
CONTINUUM_DOCKER_CONFORMANCE=1 CONTINUUM_ROUTE_PILOT_REPEATS=15 \
  python -m pytest -q -rs tests/test_container_route.py
```

The image inspection must report `sha256:44ff437bba879d4941b710a369a8f19266aea34b29002807f0c487fabc9eec9b`. Run the tests from the exact checkout with the locked virtual environment active. The native pilot performs two positive branches per repeat and twice the repeat count in deliberate drift attempts. It checks restore receipts, frozen state, local journal invalidity, and an independent Docker listing for zero remaining containers owned by the pilot. [Test and parity checks](../../tests/test_container_route.py)

The adapter verifies the requested network, process identity, root mount, scratch size, and resource controls in Docker metadata and through an effective Linux guest readback. Every request starts a fresh process. The engine deadline is cooperative across a container exchange, with separately bounded Docker commands and a guest alarm. The verified profile covers the registered declared files on the cached image. The underlying Docker Engine and packaged guest code are trusted. [Docker exchange](../../src/continuum/backends/container.py) · [Historical isolation controls](m10-container-fixture.md#isolation-evidence)

## VM and hosted state

The existing QEMU reference remains an experimental headless full-snapshot profile with its own native evidence. A GUI and incremental snapshot profile require independent validation on their declared platforms. The Prime native state design remains a proposal with a separate scope from the verified two-VM campaign operator. [QEMU profile](m13-qemu-fixture.md) · [Prime backend proposal](../integrations/prime-sandbox-backend-design.md)
