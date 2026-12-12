# Milestones

| Milestone | Status | Evidence or dependency |
|---|---|---|
| M0 Contract | VERIFIED | Design, ADRs, threat model and locked 3.12 package import |
| M1 Logical core | VERIFIED | Logical conformance, deterministic golden fixture and strict type checking |
| M2 Local runtime | VERIFIED | Native workspace conformance, audited demo and clean offline wheel install |
| M3 Artifact store | VERIFIED | File CAS, process-crash and GC conformance, M2 migration and measured bytes |
| M4 Local orchestration | VERIFIED | Durable recovery and 10,000-job trials. Added Windows sidecar race conformance |
| M5 Custom provider and SWG | VERIFIED | Local HTTP conformance, audited usage and matched pinned-format SWG continuations |
| M6 Inspect and Verifiers | VERIFIED | Pinned public SDKs, frozen-state score parity and fresh offline extra install |
| M7 Native harnesses | VERIFIED | Real offline native forks with Codex T0–T2 and Claude T0–T1 |
| M8 Research analysis | VERIFIED | Audited raw comparisons, exact-value fixture and clean-install conformance |
| M9 Fidelity validation | VERIFIED | Durable probe evidence, logical replay divergence and R2 pilots on two backends |
| M10 Container backend | VERIFIED | Real pinned Linux Docker fixtures, isolation quotas, teardown and audit |
| M11 Distributed execution | VERIFIED | Trusted loopback TLS workers, recovery, artifact scope and measured 1–32 worker trials |
| M12 Composite and browser | VERIFIED | Real Chromium, synchronized SQLite and queue cut, 30 matched negative controls |
| M13 VM and other backends | VERIFIED | Experimental rootless QEMU TCG guest with 30 warm restores and disk-only controls |
| M14 Adaptive analysis and viewer | VERIFIED | Reproduced fixed-budget R3, audited detached viewer and real Chromium navigation |
| M15 Training exports | VERIFIED | Audited offline exports, held-out roots and explicit action attribution and masks |
| M16 Research validation | NOT_STARTED | Applicable M8–M15 gates |
| M17 Public release | NOT_STARTED | Release-scoped gates and owner approval |

The initial audit found an empty workspace with no Git metadata, license, dependency lock or prior tests. The source specification is revision 0.1 dated 2026-12-12. Public licensing and publication require owner review.

M0 verification on Windows 11 AMD64 with CPython 3.12.11 and uv 0.7.15 resolved 21 packages with `uv lock`, installed with `uv sync --locked` and imported version `0.1.0.dev0` with `uv run --no-sync python -c "import continuum; print(continuum.__version__)"`. The ADRs document the provisional naming decision and the public contract is available for owner review.

M1 verification used the locked venv executables. The initial `pytest -q tests/test_logical.py` gate passed 12 tests, `ruff check src tests` passed, and `pyright` reported zero errors and warnings. The golden test independently asserts a historical score of 0, a forced replacement score of 1, exact visible history and distinct action origins. The final suite adds a first-admission intervention test and 60 generated logical action sequences.

A later Windows integration run hit Hypothesis's data-generation speed advisory during a single delayed draw. The affected property now suppresses that advisory locally. Independent ordinary and deliberately delayed reruns both passed all 60 cases with the same ordered input fingerprint and unchanged assertions. The full logical test file passed 14 tests.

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

The [initial hosted run](https://github.com/ydnyshhh/continuum/actions/runs/48988540008) stopped during Python setup on both runners. GitHub's Python tool cache lacked CPython 3.12.11 for Ubuntu 26.04 and Windows 2025. The revised workflow installs the pinned interpreter through uv. Hosted conformance remains unverified.

The checked-in M2 commit `1e4836a` also passed **170 tests in 5.14 s** with zero skips on Ubuntu 24.04 under WSL2, on the Linux filesystem. CPython 3.12.11 and uv 0.11.4 ran `uv python install 3.12.11`, `uv sync --locked --python 3.12.11`, offline Ruff checks, `uv run --offline --no-sync pytest -q`, and `uv run --offline --no-sync python scripts/verify_install.py`. This verified POSIX hard-link publication and the offline installed CLI on that host. Strict type checking was verified on Windows. The [implementation boundaries](limitations.md) describe the trusted fixture, declared state, storage and statistical scope. Public licensing and distribution approval remain open.

A second Ubuntu preflight used uv 0.7.15, CPython 3.12.11 and a fresh cache. It reproduced a package-cache miss in the old install verifier, which tried to resolve exported requirements offline. The revised verifier syncs the existing lock directly to a separate environment with `--no-dev --no-install-project` and installs the built wheel there. The same cold-cache preflight then passed **170 tests in 6.65 s** and reproduced the offline installed report.

## M3 implementation plan

Implement a file-level content-addressed workspace format with typed manifests and descriptor verification. Preserve reads of v1 checkpoints and terminal artifacts. Verify atomic publication and restore before exposing a checkpoint, retain the reference graph needed to protect current and pinned data, and implement a dry-run-first collection path. Test round trips, corrupted and missing references, interrupted publication, concurrent pins and reclamation. Report measured logical and stored bytes on the same fixture for the original and deduplicated formats.

## M3 verification on 2026-12-12

- Windows 11 AMD64, CPython 3.12.11, SQLite 3.47.1 and uv 0.7.15. The focused `pytest -q tests/test_cas.py tests/test_checkpoints.py tests/test_offline_run.py` gate passed **38 tests in 36.73 s**. The final native `uv run --offline --no-sync pytest -q` gate with an isolated Windows base temp passed **188 tests in 31.98 s with zero skips**. Ruff and strict Pyright passed.
- An independent Ubuntu 24.04 WSL2 snapshot on the Linux filesystem used CPython 3.12.11 and uv 0.11.4. Locked offline sync, both Ruff checks, `pytest -q` with **188 passed in 14.60 s and zero skips**, and the reproducible build and clean-install audit passed after the migration guard. The same install gate passed independently on Windows.
- An independent Windows CLI smoke reproduced the report of the retained M2 experiment `exp_35d38a52a64543f5b86f80ec2da453be`, migrated five state artifacts to a fresh bundle, and verified that all 17 original file hashes stayed identical. A fresh M3 workspace run produced eight valid outcomes and matched its audited report. Its zero-grace GC dry run found no collection candidates.
- `uv run --offline --no-sync python scripts/measure_cas.py --branches 20 --base-bytes 1048576` verified 21 equivalent snapshots with 22,020,768 logical file bytes. Retained file bytes were **29,366,127 inline and 1,112,996 with CAS**, including the 53,248-byte catalog. The reduction was **96.2%** in this single fixture. [Method and measurements](implementation.md)

The gate covers interrupted local processes, pin and publication races, verified reads, and additive migration. Copy the complete quiescent run directory including its catalog as one unit. OS power-loss durability and whole-run stage resumption remain outside the supported boundary. [ADR 0018](adr/0018-file-cas.md)

## M4 implementation plan

Persist local jobs, scheduler-owned attempt IDs, lease generations, state transitions and usage in SQLite. Execute the real fixture rollouts through bounded local workers and preserve existing serial audit behavior. Verify fenced commits across process loss and restart, bounded retry and cancellation, final-budget races, and exact outcome cardinality. Measure 10,000 durable lightweight jobs against a serial baseline with zero provider calls.

## M4 conformance on 2026-12-12

- Native Windows 11 AMD64, CPython 3.12.11 and uv 0.7.15. `uv run --offline --no-sync pytest -q` with an isolated Windows base temp passed **202 tests in 51.02 s and zero skips**. Ruff lint and format checks passed and strict Pyright reported zero errors and warnings. The clean-install verifier passed on a separate source snapshot and reproduced both serial and scheduled fixture reports.
- Independent Ubuntu 24.04 WSL2, Linux filesystem, CPython 3.12.11 and uv 0.11.4. Locked offline sync, both Ruff checks, `pytest -q` with **202 passed in 42.37 s and zero skips**, and `python scripts/verify_install.py` passed. A fresh wheel install reproduced both serial and scheduled fixture reports outside the checkout. This test run overlapped the benchmark on the same WSL host.
- Independent Windows CLI smoke used `continuum jobs schedule`, `jobs resume` twice and `jobs report` on both the logical and workspace backends. Both campaigns produced eight valid and zero invalid outcomes, with eight distinct attempts, 16 charged actions, zero reservations or unresolved actions, and zero model calls. A second resume returned an identical completed status. Fresh and retained serial runs still audited. Cancellation of a fresh campaign remained available after deliberately damaging its synthetic source ledger, and persisted eight cancellations with zero attempts.
- `uv run --offline --no-sync python scripts/measure_jobs.py --jobs 10000 --workers 1 32` used Ubuntu 24.04 WSL2 x86_64, CPython 3.12.11, SQLite 3.50.4 and 16 logical CPUs. Each trial committed **10,000 unique results** with zero duplicate commits, failed jobs or provider calls. Serial execution took **375.126 s** (26.66 jobs/s), with p50/p95/p99 of 23.308/71.605/84.772 ms. The 32-worker run took **324.070 s** (30.86 jobs/s), with p50/p95/p99 of 89.929/5,212.528/9,357.065 ms. This is one uncontrolled-cache registry workload and the 32-worker trial overlapped other conformance execution.

The local queue gate covers subprocess death before and after a result commit, stale and duplicate settlement, lease expiration during promotion, cancellation, and concurrent reservation. Restart retains settled scores, conservatively accounts for lost attempts, and reclaims scratch only after taking its ownership lock.

M5 and M8 have independent implementation owners and started after M4 passed its initial gate. Their provider and analysis work proceeds independently, with central runtime changes coordinated through the milestone gate.

The added M8 integration test surfaced an intermittent Windows failure while the registry inspected SQLite sidecar metadata under concurrent access. Native probing confirmed that a sidecar filename can disappear while an original Windows file handle remains live. Missing authoritative link counts are a probable trigger of the original error. The M3 and M4 registries now recheck ambiguous metadata within a bounded interval and require a verified private file or confirmed absence. The native Windows combined gate passed **57 tests in 28.48 s with zero skips**, including 14 new sidecar tests, using `pytest -q tests/test_sqlite_sidecars.py tests/test_jobs.py tests/test_cas.py tests/test_analysis.py`. Hardlinks, nonregular files and reparse points remain rejected. Ruff and strict Pyright passed.

## M5 verification on 2026-12-12

- Windows 11 AMD64, CPython 3.12.11 and uv 0.7.15. The focused `pytest -q tests/test_m5.py tests/test_checkpoints.py tests/test_offline_run.py` gate passed **43 tests in 15.24 s**, including 23 new adapter cases. Native full `pytest -q` passed **251 tests in 44.82 s with zero skips**. Ruff lint and format checks and strict Pyright passed.
- Independent Ubuntu 24.04 WSL2 with CPython 3.12.11 and uv 0.11.4 passed locked offline sync, Ruff lint and format checks, **251 tests in 22.75 s with zero skips**, reproducible package builds and the clean-install gate. Native Windows also passed the expanded clean-install verifier, including installed provider/SWG fixtures and the installed R0 analysis, in addition to serial and scheduled execution.
- `python scripts/run_m5_fixture.py --output <fresh-directory>` independently reproduced a reward of 1 for the offline provider fixture, with three dispatches, two complete usage records, one missing usage record, and 1,220 tokens of recorded plus reserved exposure. Monetary coverage is unobserved. Credential-free localhost HTTP tests covered success, HTTP 429, and a truncated HTTP 200 response. Hosted inference was outside these runs.
- The public SWG import used revision `f9b783b2733b70539820b9fabd3fb933ae26614b` and verified three branch environments and 21 declared visible files. In the synthesized pinned-format fixture, two repeats per arm scored original `[0, 0]` and alternative `[1, 1]` in the repair group. The ordinary failure group scored `[0, 0]` in both arms. These scores use Continuum's registered fixture evaluator. [Adapter scope, commands and source provenance](m5-adapters.md)

Provider-context checkpointing, hosted-provider certification and monetary billing guarantees remain outside the verified surface. The SWG importer handles data and the registered report-fixture projection. [ADR 0020](adr/0020-provider-and-swg-interfaces.md)

## M6 verification on 2026-12-12

- Windows 11 AMD64 with CPython 3.12.11. The isolated `inspect` and `verifiers` extras used Inspect AI **0.3.167**, Verifiers **0.1.4**, and the unchanged base Pydantic **2.11.7**. Locked dependency verification reported 125 compatible installed packages with the development group and both extras.
- `pytest -q tests/test_m6.py` passed **10 tests in 22.54 s** with both SDKs installed. The base environment passed four tests and skipped the six SDK cases. The independent native Windows suite with both extras passed **277 tests in 65.79 s**, with zero skips and six upstream Inspect/Tenacity deprecation warnings. Ruff, strict Pyright, and `uv lock --check --offline` passed.
- `python -I -m continuum.integrations --output <fresh-directory>` passed outside the checkout after fresh wheel-and-extras installation. The same registered logical cut and one-action budget fed both adapters. `sum` scored 1 and `count` scored 0 in both; the independent Inspect-only scorer and frozen-state scorer agreed. The Verifiers fixture recorded one local intercepted completion with training export disabled. Checkpoint, dataset, sample, root and split identities were preserved. [Public interface scope and commands](m6-integrations.md)

The supported interfaces are the public Inspect solver/scorer and the public Verifiers single-turn environment and rubric. Opaque Inspect checkpoint import, sandbox restoration, multi-turn tasks, hosted inference and trainer integration are outside this gate. [ADR 0023](adr/0023-inspect-and-verifiers.md)

## M7 verification on 2026-12-12

- Real native smoke on Ubuntu 24.04.4 WSL2 x86_64, kernel `6.18.58.1-microsoft-standard-WSL2`, CPython 3.12.11 and uv 0.11.4. The pinned Codex App Server **0.145.0** completed a source turn and two forks against a synthetic loopback Responses server. Both reported the same fork parent and inherited visible history and used independently restored working directories. Native observations, paired declared workspace state and fixture scores of 0 and 1 verified T0–T2.
- Claude Code CLI **2.1.235**, bundled with `claude-agent-sdk` **0.2.140**, completed a source turn and a native `--resume --fork-session` continuation against a synthetic loopback Messages server. The actual request contained the source user prompt, source assistant answer and the new prompt, and the fork reported a distinct session UUID. This verified T0–T1. Neither native check made a paid call or contacted a hosted model.
- On Windows, `pytest -q tests/test_native.py tests/test_cas.py tests/test_checkpoints.py --basetemp .verification/m7-neighbor-tests` passed **62 tests in 16.11 s**, including 34 native parser and protocol cases. Ruff, strict Pyright and an offline wheel integrity check passed. Windows also generated Codex schemas for 0.145.0 and 0.177.1.
- A separate read-only audit parsed 20 Codex observations and two Claude records, verified distinct native identities and retained history, and reopened the Codex workspace CAS bytes. [Native commands, scope and retained evidence](m7-native-harnesses.md)
- An independent Windows run of `pytest -q tests/test_native.py` passed **34 tests in 1.58 s** and rechecked the exact pinned executable digests and retained workspace bytes.

Windows verification covers schema generation, parsing and protocol contracts. Native turns were verified on the isolated Linux host. Claude paired workspace restoration and arbitrary native tool replacement remain outside the verified tiers. [ADR 0024](adr/0024-native-harness-evidence.md)

## M8 verification on 2026-12-12

- Windows 11 AMD64 and CPython 3.12.11. `pytest -q tests/test_analysis.py` passed **12 tests in 6.46 s** after the SQLite fix. Ruff checks and strict Pyright passed. A fresh locked offline wheel install ran `python -I -m continuum.analysis r0 --roots 2 --repeats 16 --output m8-wheel-fixture` and passed with 768 outcomes.
- `python -m continuum.analysis r0 --output .verification/m8-r0-verified` passed with **12 roots, 48 states and 18,432 outcomes**, zero invalid outcomes and zero provider calls. Q mean absolute error against the enumerated oracle was **0.03271484375** and effect mean absolute error was **0.013020833333333334**. The root-aggregate estimate was 0.130859375 against exact 0.12890625. Both negative controls had zero observed effect. There were 12 positive holdout confirmations and zero positive null holdout confirmations.
- Independently rerunning the default R0 fixture reproduced 18,432 outcomes, the Q error and the zero negative-control effects on Windows. Auditing the actual retained M2 serial run and the M4 workspace scheduled run reproduced the historical score of 0, original mean of 0, alternative mean of 1 and tested regret of 1.
- On Ubuntu 24.04 WSL2 with CPython 3.12.11 and uv 0.11.4, the independent analysis gate passed **12 tests in 2.19 s** and reproduced the default fixture's 48 states, 18,432 outcomes, Q error and zero negative-control effects. The WSL verification wrapper exited successfully.

The analysis scope covers fixed binary rewards, explicit sampled designs and complete-case root aggregates. Observed R0 effects concern the synthetic fixture and its oracle. [Research method, results and limitations](../research/m8-analysis.md)

## M9 verification on 2026-12-12

- Windows 11 AMD64, CPython 3.12.11 and uv 0.7.15. The focused validation, checkpoint, offline-run, job and provider suites passed **73 tests in 62.43 s**, including 16 new validation cases. The complete native Windows suite through M9 passed **267 tests in 62.85 s**, with zero skips. Ruff, strict Pyright on the changed runtime and validation modules, and the whitespace check passed.
- `python -m continuum.validation r2 --output .verification/m9-r2-verified` passed **30 positive restores and 18 negative controls per backend** on Windows. There were zero false acceptances, false rejections and sibling mismatches. The valid logical replay matched both recorded actions and its frozen terminal. An altered request stopped at event sequence 4 before the divergent effect. Independent Windows runs reproduced the gate and replayed the retained M2 logical experiment.
- Independent Ubuntu 24.04 WSL2 with CPython 3.12.11 and uv 0.11.4 passed **16 validation tests in 3.73 s**, then reproduced the positive, negative, sibling and replay checks with the default R2 pilot. The pilot records platform, declared components, and restore and probe latency distributions for each backend.
- A fresh locked offline wheel install passed `python -I -m continuum.validation r2 --trials 2 --control-repeats 1 --output installed-pilot` and `python -I -m continuum.validation replay --run installed-pilot/logical --output installed-replay` outside the source tree.

Required probes gate scoring in the opt-in serial execution path. The behavioral probe runs on a disposable clone, and the published receipt binds each attempt to its evidence. Historical effect replay is limited to the registered serial logical fixture. [R2 method, commands and evidence](../research/m9-fidelity.md) · [ADR 0022](adr/0022-restore-probes-and-logical-replay.md)

## M10 verification on 2026-12-12

- Ubuntu 24.04 WSL2, Linux AMD64, CPython 3.12.11 and Docker **29.8.2** with cgroup v2. `CONTINUUM_DOCKER_CONFORMANCE=1 pytest -q tests/test_container_backend.py` passed **six tests in 67.22 s**, including guest timeout, interrupted active-container teardown, scoped orphan reclaim, and workspace sibling independence. The portable Windows suite passed three and skipped the three Linux execution cases. Ruff and strict Pyright passed.
- The cached Python image and the selected AMD64 manifest were pinned and checked. Live evidence verified 0.5 CPU, 64 MiB memory, no swap, 16 PIDs, 64 KiB workspace tmpfs, 1 KiB per-file limit, UID/GID 65534, read-only root, loopback alone, dropped capabilities, seccomp and no new privileges. The fixture passes two declared CSV files over bounded stdin. It reconstructs file state in a new guest process for each action.
- `python -m continuum.container_fixture run --output .verification/m10-container-run` produced **eight valid and zero invalid outcomes** in about **39.5 s**. Original-action mean 0, alternative mean 1, both control means 0, and tested regret 1. The retained experiment is `exp_c2bd97ab17614628a999700e5c0e1485`. An independent Windows `python -m continuum.container_fixture audit --run .verification/m10-container-run` reproduced the report from the retained evidence without executing a container.
- A fresh offline no-dev WSL wheel install passed `uv pip check`, the live isolation probe, and audit outside the checkout. Docker Desktop was initially stopped and was started for this gate. Its Linux engine remains running for dependent milestones. An abrupt controller kill can leave an unpublished host stage or an unstarted container eligible for scoped reclaim. [Fixture commands and exact limits](m10-container-fixture.md) · [ADR 0025](adr/0025-isolated-container-report-fixture.md)
- A separate Windows regression through M10 with the pinned Inspect/Verifiers extras passed **314 tests in 78.69 s**, with the three Linux-only container cases skipped and the six known upstream Inspect warnings. The skipped container cases ran in the separate Linux gate.

## M11 verification on 2026-12-12

- The real fixture used separate coordinator, artifact service and worker processes over certificate-verified IPv4 loopback TLS. Windows and Ubuntu tests covered wrong certificates, cross-worker grants, invalid artifact transfers, stale lease fencing, worker loss, cancellation, acknowledgement loss followed by coordinator restart, and the final-budget race. An interrupted worker left its full lease allowance unresolved. Exact repeated completion observed one committed result and charge.
- Native Windows CPython 3.12.11 passed 47 combined distributed, orchestration, CAS and offline-run tests in 120.33 s. The added active worker cancellation case passed separately in 9.01 s. On Ubuntu 24.04 WSL2 with ext4 and CPython 3.12.11, `pytest -q tests/test_distributed.py tests/test_jobs.py` passed **20 tests in 31.26 s**. Ruff and strict Pyright passed.
- With **1, 4, 16 and 32 workers**, four separate Ubuntu TLS trials each audited **128 distinct valid rollouts**, 256 settled actions, zero invalid or duplicate results and zero provider calls. Observed throughput was **7.644, 14.029, 11.256 and 16.274 jobs/s**. All launched workers received work. At 32 workers the verified base was reused 96 times, and p95 job latency was 3.428 s. The trials cover one shared immutable base on one trusted host. [Machine-readable sweep](evidence/m11/loopback-scale-ubuntu.json)
- A fresh no-dev offline Ubuntu wheel install passed `uv pip check` and reproduced eight valid outcomes and tested regret 1 with `python -I -m continuum.distributed_fixture --output installed --workers 4` outside the checkout. An independent Windows read-only CLI audit reproduced the expected eight valid outcomes from `.verification/m11-smoke-v1`. [Protocol, commands and limits](m11-distributed-execution.md) · [ADR 0026](adr/0026-loopback-workers-and-artifact-service.md)

## M12 verification on 2026-12-12

- Windows 11 AMD64 build 26300, CPython 3.12.11, SQLite 3.47.1, Playwright **1.56.0** and Chromium headless shell **141.0.7390.37** build **1194**. `CONTINUUM_TEST_BROWSER=1 python -m pytest -q tests/test_browser_fixture.py` passed **seven tests in 16.84 s**, with zero skips. A separate native run passed all seven in 20.84 s. Ruff, strict scoped Pyright, the dependency lock check and an offline-installed browser-wheel pilot passed.
- `python -m continuum.browser_fixture --trials 30 --output <fresh-directory>` passed **30 composite restores and 30 sibling-isolation checks**. All **30 storage-only controls** preserved the browser profile, declared UI and queue while revealing the changed database. The durable missing-object and stale-participant controls were rejected. The disposable validation clone processed the captured FIFO head. The separate native pilot reproduced all 30 positive and 30 negative results.
- Each measured canonical cut was 1,989 bytes. Pilot capture p50/p95/p99 was **28.35/48.96/71.74 ms**, validated restore was **377.89/610.74/625.53 ms**, and the disposable behavioral probe was **491.72/887.06/1037.34 ms**. The checked-in report includes observations, digests, the initial divergent component and the required control outcomes. [Raw Windows R2 report](evidence/m12/windows-native/report.json)
- An independent read-only audit reopened all 30 retained cuts and the published sample through the public reader. It verified the build digests, exact participant equality, FIFO transitions, and both durable negative controls. All 136 file hashes across the retained and checked-in bundles stayed identical.
- The fixture verifies declared browser storage, draft controls, SQLite inventory and pending queue against one coherent cut. The hosted workflow now installs the locked SDK for type checking and opts Windows into the pinned browser cases. That workflow change is pending a hosted run. [Reproduction and scope](m12-browser-fixture.md) · [ADR 0027](adr/0027-coordinated-inventory-browser-cut.md)

## M13 verification on 2026-12-12

- Ubuntu 24.04.4 WSL2 x86_64, kernel `6.18.58.1-microsoft-standard-WSL2`, CPython 3.12.11 and pinned QEMU **8.2.2** with TCG. `pytest -q tests/test_vm_fixture.py` passed **14 tests**, including live native cases. Native Windows passed 12 portable tests with the two Linux QEMU cases skipped. The optional fixture doctor rejected the native Windows host with a capability error. Strict Pyright on both targets, Ruff, and a fresh offline no-dev Linux wheel test passed.
- The full pilot captured a quiescent synthetic guest, shut down the source, and resumed private native image copies in separate QEMU processes. All **30 warm restores** observed `(completed=7, pending=3)`. All **30 disk-only cold boots** diverged at the initial serial observation despite equivalent virtual disk bytes. The disposable probe processed pending work to `(10, 0)`, the replacement action reached `(8, 0)`, and sibling checks stayed independent in all trials. Each native image was 1,245,184 bytes. The complete retained report and bound artifacts occupied 37,574,366 artifact bytes.
- Capture p50/p95/p99 was **85.89/135.00/149.78 ms**, and warm restore was **47.97/93.94/113.27 ms**. The machine-readable summary includes the cold attach, probe, VM state size and RSS measurements. [Native measurements](evidence/m13/ubuntu-wsl-qemu-summary.json)
- The final local bundle is `.verification/m13-vm-r2-final-verified`, report SHA-256 `435f5b7176bddcbc8e6e82e53c3105d24c0b6d04a4a99fc507810e6aa41d3726`. Its portable reader verifies native snapshot metadata and content digests without executing QEMU. The pinned stock packages were extracted into disposable user-owned directories. No system packages, virtualization settings or group memberships changed. The compatibility matrix records hardware-assisted KVM, Firecracker, native Windows VM and arbitrary desktop scope. [Fixture, measurements and host matrix](m13-qemu-fixture.md) · [ADR 0028](adr/0028-qemu-full-fixture-snapshot.md)

## M14 verification on 2026-12-12

- The final R3 protocol evaluates **six** policies across **24 offline allocation seeds and four fresh simulation seeds** on the same 12 exact-value R0 roots. All trials used 960 pooled discovery units. The independent audit verified 67,446 discovery and 64,512 confirmation arm slots, including 5,062 invalid arms that retained their full charges. The uniform comparator sampled uniformly across all eligible affordable states. Discovery and confirmation use disjoint outcomes, and provider calls were zero.
- Variance per cost had offline effect RMSE **0.12858** versus **0.14109** for uniform, with paired root interval **[−0.02226, −0.00367]** for the difference. The fresh comparison was **0.13586** versus **0.13760**, with interval **[−0.02342, 0.01778]**. Both phases use the same fixture roots with separately drawn simulation outcomes. The one-budget study estimates error and coverage on those roots. It does not establish cost savings. [Frozen protocol](evidence/m14/r3-protocol.json) · [Canonical report](evidence/m14/r3-report.json)
- Windows 11 AMD64 with CPython 3.12.11 passed **28 focused tests in 16.53 s**. A fresh locked no-dev wheel reproduced the canonical R3 report byte for byte. Real Chromium **141.0.739.0.37** exercised keyboard navigation, filtering, pagination, authorized details, and CSP. An independent Chromium run navigated two audited eight-outcome source comparisons and verified that the source and viewer archive bytes stayed identical. A full 128-attempt fixture and a maximum-size synthetic catalog verified bounded page retrieval. [Reproduction and viewer scope](../research/m14-allocation-and-viewer.md) · [ADR 0029](adr/0029-adaptive-allocation-and-viewer.md)

## M15 verification on 2026-12-12

- Windows 11 AMD64, CPython 3.12.11 and pinned Verifiers 0.1.4. `python -m pytest -q tests/test_exports.py` in the isolated extra environment passed **25 tests in 26.67 s**. Ruff, formatting and strict Pyright passed. A combined base regression of exports, analysis, validation and M6 passed 55 tests with eight optional-SDK cases skipped.
- A fresh offline wheel and pinned Verifiers install passed `python -I -m continuum.exports fixture --output installed --verifiers` and independently verified all three derived bundles. The four-root fixture produced 4,608 R0 raw rows, three eligible preferences and 24 critic rows. It excluded four sibling states belonging to held-out roots and rejected nine weak-effect states. The validated logical source yielded eight raw report rows and one held-out open-state evaluation task. The real Verifiers SDK produced fixture reward 1, with training disabled.
- Reusing the published M8 gate artifact with `python -m continuum.exports r0` and then `python -m continuum.exports verify` validated **13,824 raw records, nine independent-confirmation preference pairs and 72 critic records**. The derived manifest is `sha256:af10e98ff5892c83eba1756fac82c50928abf8cb65d5972e2f48973c6f03d45d`. An independent read-back verified the final installed fixture's three bundles, all eight M9 source probes, the open-state lineage and mask, and the one-call native evaluation. The final fixture is retained at `.verification/m15-final-wheel-e331b5a98d3d4843922769ca55e59cfb/installed`.
- The combined native Windows rerun of the then-verified milestones after the focused Hypothesis advisory fix passed **339 tests in 91.42 s**, with three Linux-only container cases skipped and six known upstream Inspect warnings. The Linux container cases were verified separately.
- A separate Ubuntu 24.04 WSL2 run with the pinned Inspect and Verifiers extras passed **35 tests in 22.41 s** with `pytest -q tests/test_m6.py tests/test_exports.py`. Six upstream Inspect warnings remained. Strict Pyright passed for the integration, export and browser SDK modules with the locked extras installed.

Forced actions carry explicit externally intervened attribution and zero action-span loss masks. Trainers that require an unavailable token-loss mapping are refused. The scope covers the registered offline protocols and evaluation-only Verifiers integration. [Export contract and commands](m15-exports.md) · [ADR 0030](adr/0030-export-eligibility-and-partitions.md)
