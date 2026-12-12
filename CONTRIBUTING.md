# Contributing

Use CPython 3.12 and the checked-in dependency lock. Verification uses CPython 3.12.11. Keep fixture inputs synthetic, avoid external services, and document any new state boundary or artifact format in an architecture decision record.

Install Node.js on `PATH` for Pyright. Set `PYRIGHT_PYTHON_IGNORE_WARNINGS=1` in your shell before running Pyright offline to disable the wrapper's version check.

```text
uv python install 3.12.11
uv sync --locked --python 3.12.11 --extra browser
uv run --offline --no-sync ruff check .
uv run --offline --no-sync ruff format --check .
uv run --offline --no-sync pyright
uv run --offline --no-sync pytest -q
uv run --offline --no-sync continuum doctor --json
uv run --offline --no-sync python scripts/verify_install.py
```

The installation check starts from the populated uv cache and development environment. It builds an sdist and a wheel from that sdist twice, compares the distribution bytes, verifies the included evidence, installs the hash-locked runtime dependencies and wheel into a fresh virtual environment, and verifies the execution, adapter and analysis fixtures outside the source tree.

The development setup installs the optional browser SDK for strict type checking. To run the controlled Chromium tests on Windows, use `uv run --no-sync python -m playwright install --only-shell chromium`, set `CONTINUUM_TEST_BROWSER=1`, and run `uv run --offline --no-sync pytest -q tests/test_browser_fixture.py`. Installing the browser uses the Playwright download service. The tests use a synthetic application bound to loopback.

Install the OpenSSL command-line tool for the distributed fixture tests. Those tests generate disposable local certificates for their loopback services.

Hosted conformance also syncs `--extra inspect --extra verifiers` to exercise the pinned evaluation SDKs with local mock completions. Use those extras to run the same integration cases locally. The clean installation check continues to install the base runtime.

Add conformance tests for behavior changes, including a failure case when relevant. Keep expected fixture scores independent of the runner. Record the exact verification commands and supported platform in the [milestone tracker](docs/architecture/milestones.md).
