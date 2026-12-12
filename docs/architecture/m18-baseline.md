# M18 compatibility and release baseline

M18 audits the source at Git commit `510972e5979554cb5fd16a939d620c37ddcbc926` and freezes a historical v1 reader corpus. The reviewed tree contains M0–M16 and the local M17 release gate. The M18 change adds the audit, documentation and test fixtures. It makes no changes to the shipped runtime, dependency lock, packaging metadata or artifact readers. The primary development checkout was at `1e4836a` with uncommitted work when the review began. The audit used a separate checkout of the pinned revision. [Reviewed source](https://github.com/ydnyshhh/continuum/tree/510972e5979554cb5fd16a939d620c37ddcbc926)

## Inventory and dependency boundaries

The pinned tree has 252 tracked paths, 86 Python source modules, 32 ADRs and 21 test modules. The static inventory identifies 245 Pydantic record classes and 24 protocol classes by inheritance. Those counts include internal classes. The 128 lock entries cover the distribution itself, development tools, optional extras and platform-conditional dependencies. They represent the lock's resolution, which can differ from the distribution set installed on one machine. [Source inventory and import graph](evidence/m18/baseline-inventory.json)

| Surface | Pinned contract |
| --- | --- |
| Distribution | `continuum-counterfactual==0.1.0.dev0`, CPython `>=3.12,<3.13`, locked Pydantic 2.11.7. Source builds use Hatchling 1.27.0. |
| Python façade | `Action`, `Arm`, `CaptureRequest`, `CheckpointStore`, `Environment`, `Evaluator`, `Policy`, `Session`, `StateBackend`, `capture`, `create_plan`, `execute_plan`, `restore`. The package has no PEP 561 marker. |
| Artifact readers | Canonical v1 events, inline and CAS checkpoints, attempts/outcomes, comparison plans, audits, reports, raw exports and open-state records. [Python and artifact contracts](contracts.md) |
| Commands | `continuum` and the documented module CLIs for analysis, browser fixtures, exports, SDK integrations, research, validation and the viewer. Native fixture runners have separate host requirements. [Release command inventory](release-0.1.0.dev0.md) |
| Optional adapters | Playwright 1.56.0, Inspect AI 0.3.167, Verifiers 0.1.4, Datasets 5.0.1, HTTPX 0.29.0 and OpenAI 2.54.0. [Evidence by adapter](../support-matrix.md) |

The import graph reads Python syntax from Git objects without importing project modules. It covers explicit imports in the project source, including conditional imports. Module-name matches and syntactic class bases are discoverable from the graph. Dynamic loading, type aliases and runtime dispatch must be audited in source.

- `continuum.core.models` encodes the report-repair vocabulary directly. `Action` is a strict record with fixed inspect, write-report, submit and no-op kinds and argument validation. `StateFragment` is a closed logical/workspace union, and `Reward` is binary. Core reaches none of the standalone fixture modules by explicit import.
- `continuum.core.protocols` imports those v1 models, so its protocol signatures carry the report-repair types. The façade imports the v1 runtime, comparison and checkpoint modules. The checkpoint module imports the concrete workspace backend. Standalone fixture modules depend on this substrate.
- The v1 checkpoint path defaults missing `supports_checkpoint` to true. Existing fixture policies rely on the old contract. The provider adapter refuses checkpoints and preserves separate disclosures and provenance for forced continuations. New policy contracts require an affirmative declaration of state semantics before generic checkpoint support can be added.
- The v1 comparison has one original action, up to eight arms, 2–32 repeats and a fixed metric. Its intervention replaces only the first pending action. The synchronous runner holds a lock around proposal and application. Future execution work needs explicit phases, cancellation and quiescence contracts while preserving charge-before-effect and isolation.
- The v1 workspace caps capture at 4 MiB and 1,024 entries. CAS is local, and browser and VM records use separate artifact boundaries. A later shared component manifest must retain the declared scope and backend-specific exclusions.
- SDK, Docker, browser and QEMU adapters have pinned fixture boundaries and empirical reach recorded separately. Their results do not extend v1 report contracts to arbitrary domains. [Limitations](limitations.md) · [Capability evidence](../support-matrix.md)

The inventory is reproducible with Python 3.12.11 and Git history containing the pin. The source archive includes the saved inventory. Regeneration uses a Git checkout with line-ending conversion disabled. The recorded SHA-256 is `abaa3c130f23a454859a98f91eb90d79a777518629ea1fe5e3ad57605c66b803`.

```text
python scripts/m18_baseline_inventory.py --output baseline-inventory-reproduced.json
git diff --no-index -- docs/architecture/evidence/m18/baseline-inventory.json baseline-inventory-reproduced.json
```

## Hosted evidence at the reviewed revision

GitHub Actions run `49007654975` completed successfully for the exact pinned SHA on a push to main. Both jobs ran locked setup with the browser, Inspect and Verifiers extras, Ruff lint and format checks, strict Pyright, the offline test suite, and the fresh offline install verification with uv 0.7.15 and CPython 3.12.11. The native Docker and QEMU runners were absent from this workflow. The Windows-only pinned Chromium provisioning step was skipped on Ubuntu. [Hosted run](https://github.com/ydnyshhh/continuum/actions/runs/49007654975)

| Hosted runner | Test outcome | Repeatable sdist and wheel SHA-256 within job |
| --- | --- | --- |
| Windows | 393 passed, 5 skipped, 6 warnings in 145.62 s. [Windows job](https://github.com/ydnyshhh/continuum/actions/runs/49007654975/job/150738939336) | `ab10638ef3e22a5bc9a6f7b4b1f46488486a10745a75c6282685340ae1dd9c78` and `cb86d7abfca1bc25ee370d0114b73f1e0c4f7b65aa43fc4f3d07fea9d4796a30` |
| Ubuntu | 387 passed, 11 skipped, 6 warnings in 31.91 s. [Ubuntu job](https://github.com/ydnyshhh/continuum/actions/runs/49007654975/job/150738939795) | `fdd8b83952c46dbb6ef3de8bc2c4bfc0b3568bb57b6e436b6475dbd020ffc438` and `f36176d6e776efeea7636f623f546ef07cc26e605f3cf736ae94010071094f9a` |

The pytest logs show skip counts. The local commands use `-rs` to expand reasons. Six Inspect AI warnings on each hosted job refer to the deprecated `initial` argument in `_retry.py` and recommend `multiplier`. The hosted runner also reported forcing the pinned checkout and setup-uv actions from Node 20 to Node 24, with `DEP0040` for punycode and `DEP0169` for `url.parse()`. The two runners produced different archive digests. Package reproducibility at this revision means repeated equal builds within each recorded environment.

## Independent local conformance

Both hosts used CPython 3.12.11 and the pinned optional SDKs. Windows used uv 0.7.15 and Ubuntu WSL2 used uv 0.11.4. Both passed whole-tree Ruff lint and format checks, strict Pyright, the offline test suite with detailed skip reporting, and the clean base-wheel gate including a read-only audit of the explicitly supplied local M13 sample.

| Host and profile | Tests | Scope limits |
| --- | --- | --- |
| Windows 11 AMD64, pinned Chromium | 393 passed, 5 skipped and 6 Inspect deprecations in 373.29 s. | Three Linux Docker fixture cases and two Linux QEMU extraction cases skipped. Six native Chromium tests ran. |
| Ubuntu 24.04.4 WSL2, ext4, Docker 29.8.2 and pinned QEMU 8.2.2 | 392 passed, 6 skipped and 6 Inspect deprecations in 234.36 s. | Six Windows Chromium cases skipped. The Linux Docker and QEMU controls ran. |

The historical compatibility suite independently passed on both hosts. A Windows candidate checkout with the M18 additions passed all 19 combined package and historical artifact tests. The independent M16 evidence verifier also reconciled all 38 published evidence payloads. The machine-readable report retains exact commands, host setup, tool versions, skip reasons, exit codes and raw report digests. [Local conformance and coverage evidence](evidence/m18/local-verification.json) · [Milestone tracker](milestones.md)

### Install, memory and artifact measurements

The base package install used a fresh environment and populated caches. The build-and-install gate includes both builds and offline smokes. Each row is a single observed sample per host. Peak RSS is sampled every 50 ms across the command process tree, so shared pages can be counted multiple times and brief peaks can go unobserved.

| Measurement | Windows elapsed and sampled peak RSS | Ubuntu WSL2 elapsed and sampled peak RSS |
| --- | --- | --- |
| Warm-cache offline base install | 1.515 s and 66,662,400 bytes | 1.1721 s and 66,371,584 bytes |
| Repeated build, fresh install and smokes | 36.875 s and 113,123,328 bytes | 21.3486 s and 119,709,696 bytes |
| Offline suite command including process startup | 388.047 s and 630,935,552 bytes | 239.7549 s and 457,379,840 bytes |

The retained wheel occupied 305,977 bytes and the source archive 592,423 bytes per host. Audited fixture output occupied 72,420 bytes in 23 workspace-run files and 42,274 bytes in 17 logical-run files on Windows. Ubuntu produced 72,456 and 42,310 bytes with the same respective file counts. Both demos recorded eight valid outcomes per run.

### Branch coverage

Coverage.py 7.10.7 instrumented the pinned Ubuntu WSL2 profile with the real Docker and QEMU controls. The suite passed 392 tests, skipped six Chromium cases and emitted the same six Inspect deprecations in 154.83 s. It covered 1,644 of 2,600 branches (63.23%) and 8,192 of 10,313 measured statements (79.43%). The measurement covers the main pytest process. It excludes separately spawned Python CLI and worker processes and measures no Windows Chromium branches.

| Pinned module | Covered branches |
| --- | ---: |
| `runtime.py` | 28/34 |
| `orchestration.py` | 37/54 |
| `checkpoints.py` | 33/40 |
| `events.py` | 7/8 |
| `cas.py` | 71/90 |
| `jobs.py` | 53/72 |

The measured critical paths remain below the original 90% branch-coverage target. The report preserves the tested behavior, coverage boundaries and per-file counts for follow-up.

## Release owner decisions

| Decision | Evidence for review |
| --- | --- |
| Distribution, CLI, version and publication target | The current name and version are provisional. ADR 0014 records a PyPI collision for `continuum`. Verify availability, ownership and trademark clearance for the chosen name and version before release. Choose the compatibility and release scope. [Provisional naming decision](adr/0014-package-license.md) |
| Project licensing and dependencies | Choose project license and SPDX metadata. Review full transitive notices and separately provisioned binaries against the chosen distribution scope. Existing observed metadata is an inventory. [Local security and redistribution inventory](release-0.1.0.dev0.md#security-and-redistribution-inventory) |
| Fixture and evidence redistribution | Approve the selected synthetic records, citations, and separate native/downloaded assets. The package excludes the retained M13 raw native snapshot archive from the source distribution. |
| Maintenance and disclosure | Name maintainers, support lifetime and private vulnerability reporting channel. Provide the approved author and citation metadata. Scope any broader security review to the intended operator and deployment model. [Security policy](../../SECURITY.md) |
| Release candidate | Approve the exact candidate and publication mechanism. Record scope, candidate digests, passing hosted gate, signed provenance where applicable and any checks requiring dedicated hosts. [M17 release checklist](release-0.1.0.dev0.md#release-checklist) |

M17 stays blocked on owner decisions. The recorded hosted gate applies to the reviewed revision. M18 confirms the audit scope and supplies a compatibility baseline for M19.

## M19 prerequisites

Document these decisions in ADR 0033 before extending generic contracts. New public contracts must be domain independent while the v1 façade and historical readers continue to satisfy the corpus.

1. Define an explicit namespace, schema version and content identity for payloads and component configuration. Resolve codecs and references from a local opt-in registry and reject unknown registrations.
2. Define typed synchronous boundaries for environment observation/step/freeze, policy state semantics and scoring. Require explicit policy opt-in for stateless or captured-state operation. Preserve the checkpoint restrictions for unsupported policies.
3. Define finite metric ranges and separate invalidity from scores. Record metric and evaluator identities with the required compatibility dimensions.
4. Use two independently implemented synthetic domains and one reusable conformance suite. Test downstream typing independently of the repository's report fixture.
5. Stop at the generic public contract. Generalized capture/restore, orchestration and storage integration follow their own dependency gates.

[Milestone tracker](milestones.md) · [Historical artifact contract](../compatibility.md)
