# Contributing

Use CPython 3.12 and the checked-in dependency lock. Keep fixture inputs synthetic, avoid external services, and document any new state boundary or artifact format in an architecture decision record.

```text
uv sync --locked
uv run --offline --no-sync ruff check .
uv run --offline --no-sync ruff format --check .
uv run --offline --no-sync pyright
uv run --offline --no-sync pytest -q
uv run --offline --no-sync continuum doctor --json
uv run --offline --no-sync python scripts/verify_install.py
```

The installation check starts from the populated uv cache and development environment. It builds an sdist and a wheel from that sdist twice, compares the distribution bytes, installs the hash-locked runtime dependencies and wheel into a fresh virtual environment, and runs the installed offline demo and audit outside the source tree.

Add conformance tests for behavior changes, including a failure case when relevant. Keep expected fixture scores independent of the runner. Record the exact verification commands and supported platform in the [milestone tracker](docs/architecture/milestones.md).
