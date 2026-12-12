# Milestones

| Milestone | Status | Evidence or dependency |
|---|---|---|
| M0 Contract | VERIFIED | Design, ADRs, threat model and locked 3.12 package import |
| M1 Logical core | VERIFIED | Logical conformance, deterministic golden fixture and strict type checking |
| M2 Local runtime | VERIFIED | Native workspace conformance, audited demo and clean offline wheel install |
| M3 Artifact store | NOT_STARTED | M2 gate |
| M4 Local orchestration | NOT_STARTED | M3 gate |
| M5 Custom provider and SWG | NOT_STARTED | M4 gate |
| M6 Inspect and Verifiers | NOT_STARTED | M5 gate |
| M7 Native harnesses | NOT_STARTED | M4–M5 gates |
| M8 Research analysis | NOT_STARTED | M4 gate |
| M9 Fidelity validation | NOT_STARTED | M3 and M8 gates |
| M10 Container backend | NOT_STARTED | M4 and M9 gates |
| M11 Distributed execution | NOT_STARTED | M4, M9 and M10 gates |
| M12 Composite and browser | NOT_STARTED | M9 and M10 gates |
| M13 VM and other backends | NOT_STARTED | Applicable M9–M12 gates |
| M14 Adaptive analysis and viewer | NOT_STARTED | M8, M9 and M11 gates |
| M15 Training exports | NOT_STARTED | M6, M8 and M9 gates |
| M16 Research validation | NOT_STARTED | Applicable M8–M15 gates |
| M17 Public release | NOT_STARTED | Release-scoped gates and owner approval |

The initial audit found an empty workspace with no Git metadata, license, dependency lock or prior tests. The source specification is revision 0.1 dated 2026-12-12. Public licensing and publication require owner review.

M0 verification on Windows 11 AMD64 with CPython 3.12.11 and uv 0.7.15 resolved 21 packages with `uv lock`, installed with `uv sync --locked` and imported version `0.1.0.dev0` with `uv run --no-sync python -c "import continuum; print(continuum.__version__)"`. The ADRs document the provisional naming decision and the public contract is available for owner review.

M1 verification used the locked venv executables. The initial `pytest -q tests/test_logical.py` gate passed 12 tests, `ruff check src tests` passed, and `pyright` reported zero errors and warnings. The golden test independently asserts a historical score of 0, a forced replacement score of 1, exact visible history and distinct action origins. The final suite adds a first-admission intervention test and 60 generated logical action sequences.

## Implementation sequence

1. M0 establishes `DESIGN.md`, ADRs, security model, versioned record and protocol design, packaging and locked dependencies. Verify a minimal 3.12 build and import.
2. M1 adds records, canonical data, strict config, causal events, logical backend, scripted policy, evaluator and bounded execution. Verify deterministic record-to-score behavior, provenance and infrastructure failure behavior.
3. M2 adds portable workspace trees, barriers, restore evidence, fixed plans, audited terminal records and CLI. Verify golden values, controls, file and budget isolation, corruption rejection, cleanup, repeated restores and clean installation.

## M2 verification on 2026-12-12

The reference host ran Windows 11 build 26300 on AMD64 with CPython 3.12.11 and uv 0.7.15. The demo used a local filesystem and a warm dependency cache. The offline fixture made zero provider calls.

```powershell
uv sync --locked --offline
uv run --offline --no-sync ruff check .
uv run --offline --no-sync ruff format --check .
uv run --offline --no-sync pyright
uv run --offline --no-sync pytest -q --basetemp E:\continuum\.verification\m2-native-conformance
uv run --offline --no-sync continuum doctor --json
uv run --offline --no-sync continuum demo --offline --output runs/demo
$experimentId = (Get-Content -Raw runs/demo/experiment.json | ConvertFrom-Json).experiment_id
uv run --offline --no-sync continuum compare --experiment $experimentId --run runs/demo --format json
uv run --offline --no-sync python scripts/verify_install.py
```

- Ruff passed lint and format checks. Strict Pyright reported zero errors and warnings.
- pytest passed **170 tests in 22.17 s**, with zero skips on native Windows. The suite includes 100 deterministic workspace fork trials, native link and junction rejection, checkpoint corruption and missing payloads, in-flight and after-action rejection, budget and transcript fidelity, injected storage and evaluator failures, cleanup, and concurrent publication. The restricted AppContainer runner cannot create the two native link fixtures. The native run covers both.
- The installed distribution gate passed in **11.61 s**. It built the sdist and wheel twice from the same input, compared bytes, installed the wheel and hash-locked runtime dependencies into a fresh environment, verified the embedded lock, and exercised the CLI outside the checkout. The installed audit reproduced all four arms and the committed report.
- The documented `uv run --locked --no-dev continuum demo --offline` quickstart also passed in a separate fresh project environment with the dependency cache already populated. It took **2.92 s** including environment creation and produced eight valid outcomes.
- The retained [demo report](../../runs/demo/report.json) belongs to experiment `exp_35d38a52a64543f5b86f80ec2da453be`. Historical score 0, original-action mean 0, sum alternative mean 1, open and no-op control means 0, and tested regret 1. There were two repeats per arm, eight valid outcomes and zero invalid outcomes. Demo and audit JSON matched exactly. This single run took **2.76 s** to produce and **1.31 s** to audit, and wrote 17 files totaling 42,727 bytes. These observations describe the fixture and host.

Windows is the verified platform. The configured Ubuntu CI job and POSIX publication path await a hosted run. The [implementation boundaries](limitations.md) describe the trusted fixture, declared state, storage and statistical scope. M3 remains the next milestone for file-level CAS, durability and lifecycle work. Public licensing and distribution approval remain open.
