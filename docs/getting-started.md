# First offline replay

Continuum requires CPython 3.12. The reproducible development and release checks pin 3.12.11. Begin with a fresh working directory and only use the verified distribution and example files from the same source revision.

## From a source checkout

~~~sh
uv sync --locked --python 3.12.11 --no-dev
uv run --offline --no-sync continuum experiment doctor --profile allocation
uv run --offline --no-sync continuum experiment run --profile allocation --output runs/first-replay
uv run --offline --no-sync continuum experiment audit --run runs/first-replay
~~~

The commands also work in PowerShell. Dependency setup can use a package registry or a populated offline cache. The experiment itself uses synthetic local data. Its audit reopens committed outcomes without running new branch actions.

## From a local wheel outside the checkout

Create a new directory. Copy the locally verified wheel, `pyproject.toml`, `uv.lock`, and `examples/quickstart/allocation.toml` into it. Use the lockfile from the wheel's source revision to resolve the offline cache. The locked sync installs the base dependencies, and the following command installs the verified wheel without a second dependency resolution.

### Bash

~~~sh
uv sync --locked --offline --no-dev --no-install-project --python 3.12.11
uv pip install --offline --no-deps --python .venv/bin/python ./continuum_counterfactual-0.1.0.dev0-py3-none-any.whl
.venv/bin/continuum experiment plan --config allocation.toml --dry-run
.venv/bin/continuum experiment run --config allocation.toml --output first-replay
.venv/bin/continuum experiment checkpoints --run first-replay
.venv/bin/continuum experiment audit --run first-replay
~~~

### PowerShell

~~~powershell
uv sync --locked --offline --no-dev --no-install-project --python 3.12.11
uv pip install --offline --no-deps --python .venv/Scripts/python.exe ./continuum_counterfactual-0.1.0.dev0-py3-none-any.whl
& .venv/Scripts/continuum.exe experiment plan --config allocation.toml --dry-run
& .venv/Scripts/continuum.exe experiment run --config allocation.toml --output first-replay
& .venv/Scripts/continuum.exe experiment checkpoints --run first-replay
& .venv/Scripts/continuum.exe experiment audit --run first-replay
~~~

The preview declares the treatments, eight branches, action admission upper bound, and zero provider calls. The result distinguishes the historical outcome from repeat attempts. An ordinary zero is a valid result. Infrastructure invalidity has a typed reason and no scalar score. Keep the whole `first-replay` directory together when moving audited evidence. After the process exits, remove only a disposable run directory you own. Keep any evidence you need for a later audit. [Command and output details](experiment-quickstart.md)

## Record multiple cuts and branch from a branch

The [installed scheduling example](../examples/quickstart/nested-scheduling.py) uses the independent [scheduling consumer](../tests/fixtures/m19_consumer), which owns its typed domain, policy and evaluator. Build its wheel using the locked development environment, install it alongside the local Continuum wheel, and copy the example outside the checkout. The [distribution verifier](../scripts/verify_install.py) performs this setup. The script takes a fresh output path such as `nested-scheduling`.

It captures two cuts on one root, takes an alternative from the first, captures a cut on that branch, restores it into a child, and scores the child. The script verifies the resulting cut lineage and audits its journal. A managed run still uses one source cut. Use explicit sessions when you need multiple cut and branch decisions. [Python SDK guide](architecture/public-sdk.md)

## Continue from verified guides

- [Custom domains and intervention semantics](architecture/local-execution.md)
- [Provider context and usage accounting](architecture/provider-continuations.md)
- [Trusted private remote campaigns](architecture/distributed-execution.md)
- [Declared browser and container profiles](architecture/composite-sandbox-profiles.md)
- [Build and publication decisions](architecture/release-alpha.md)
