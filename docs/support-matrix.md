# Support and verification matrix

This matrix covers the M18 pinned baseline at `510972e5979554cb5fd16a939d620c37ddcbc926`. The base runtime uses CPython 3.12.11, the locked dependencies, Windows 11 AMD64 with a local filesystem or Ubuntu 24.04 AMD64 under WSL2 on the Linux filesystem. Native and optional rows have narrower host and dependency requirements. [Exact baseline and verification results](architecture/m18-baseline.md)

| Evidence tier | Qualification |
| --- | --- |
| Unit or mock | Tests with in-process models, synthetic fixture inputs, parsers, injected faults or intercepted transport. |
| Native binary with mocked response | The actual pinned vendor executable participates. Its model responses come from a local canned endpoint. |
| Controlled real runtime | The implementation drives the actual declared local environment, persistence layer, SDK or binary with synthetic inputs. |
| Actual model-generated tool interaction | A real model emits tool actions and the documented harness boundary executes or intercepts them in a controlled fixture. |
| Multi-host verification | The implementation is exercised across separate hosts with the advertised transport, isolation and failure model. |
| Production verification | An approved operational deployment meets its release, support, security and workload gates. |

| Capability | Evidence tier and verified configuration | Scope limit |
| --- | --- | --- |
| Logical and workspace recording, restore and branch comparison | Controlled real runtime. Windows and WSL2, deterministic report fixtures, explicit action provenance and frozen evaluation. [Contracts](architecture/contracts.md) · [M1–M2 gates](architecture/milestones.md#m2-verification-on-2026-12-12) | Logical state or declared workspace contents, policy-visible history and budget. |
| Local CAS, v1 migration and scheduled work | Controlled real runtime. File-level CAS and SQLite, integrity, recovery, stale-writer and single-host lease controls. [Operations](architecture/implementation.md) · [M3–M4 gates](architecture/milestones.md#m3-verification-on-2026-12-12) | Trusted operator and local storage. The M4 worker benchmark used a lightweight fixture. |
| Provider adapter and SWG import | Unit or mock. Local mocked Chat Completions and the registered SWG source schema and fixtures. [M5 adapter evidence](architecture/m5-adapters.md) | The provider exposes neither strong checkpoints nor live provider guarantees. Imports require the documented report fixture shape. |
| Inspect AI and Verifiers evaluation | Controlled real SDK runtime with unit or mock model input. Inspect AI 0.3.167 and Verifiers 0.1.4 on Windows and WSL2, frozen report scoring and open-state export. [M6 SDK evidence](architecture/m6-integrations.md) | Adapter implementation uses pinned public APIs and a controlled scoring fixture. Inspect private checkpoint import and actual training remain unverified. |
| Codex App Server | Native binary with mocked response. 0.145.0 on pinned Ubuntu WSL2, T0 observations, T1 fork and T2 paired workspace restoration. Windows verified schema and parser paths. [M7 native evidence](architecture/m7-native-harnesses.md) | Completed foreground plain-text turns. T3 action replacement, paid inference, real tool execution and session portability are unverified. |
| Claude Code | Native binary with mocked response. CLI 2.1.235 from SDK 0.2.140 on pinned Ubuntu WSL2, T0 observations and T1 native fork. [M7 native evidence](architecture/m7-native-harnesses.md) | Completed foreground single-turn sessions. Paired workspace restoration and direct Python SDK execution are unverified. |
| Analysis and fidelity | Controlled real runtime plus unit or mock controls. Exact-value R0 reference, independent confirmation and root-cluster intervals, logical/workspace probes, logical recorded-effect replay and divergence controls. [Analysis](research/m8-analysis.md) · [Probe scope](research/m9-fidelity.md) | Fidelity is bounded by declared components and covered probes. Native replay and process restoration require separate evidence. |
| Docker fixture | Controlled real runtime. Pinned image and Linux AMD64 cgroup v2 Docker, with controlled quota, capture, restoration and teardown evidence. Portable stored-artifact audit on Windows. [Docker prerequisites and evidence](architecture/m10-container-fixture.md) | Capture covers declared file state. Docker fixture availability depends on the host. |
| TLS worker transport | Controlled real runtime. Coordinator, artifact service and workers as separate processes on one Windows or WSL2 host, including 1–32-worker trials. [M11 transport evidence](architecture/m11-distributed-execution.md) | IPv4 loopback and trusted workers only. |
| Coordinated Chromium fixture | Controlled real runtime. Pinned headless Chromium and Playwright 1.56.0 on Windows with synthetic local inventory app, SQLite and pending job queue. [M12 evidence and negative controls](architecture/m12-browser-fixture.md) | One registered coordinated application, with platform-specific browser provisioning. |
| Experimental QEMU fixture | Controlled real runtime. QEMU 8.2.2 TCG on Ubuntu 24.04.4 WSL2 and one pinned headless AMD64 guest. Portable stored-artifact audit on Windows. [M13 host and probe scope](architecture/m13-qemu-fixture.md) | Guest state and RAM probe cover the registered fixture. Desktop, KVM, production workloads and arbitrary guests remain outside scope. |
| Fixed-budget allocation and viewer | Controlled real runtime. Offline allocation comparisons over synthetic data, detached read-only viewer audits and pinned Chromium navigation on Windows. [M14 evidence](research/m14-allocation-and-viewer.md) | Local loopback viewing only. The R3 result covers the recorded budget and study distribution. |
| Training-oriented exports and open-state evaluation | Controlled real runtime for audits and export generation, with unit or mock model input for the evaluation smoke. Raw, preference, critic and open-state outputs preserve source lineage and forced-action provenance. [M15 format and eligibility evidence](architecture/m15-exports.md) | Training, production serving and general downstream compatibility require separate gates. |
| Registered offline research | Controlled real runtime plus scripted simulation. Reproduced R0–R3 and R6 under the frozen protocols and fixture bounds. [M16 report](research/experiments/m16/report.md) | R4/R5 were unexecuted. Measurements are limited to the documented designs and hosts. |
| Actual model-generated tool interaction | Unverified. | No qualifying evidence at this pin. |
| Multi-host verification | Unverified. | Separate processes on IPv4 loopback are verified within the M11 single-host fixture. |
| Production verification | Unverified. | M17 remains blocked on release decisions. [Release checklist](architecture/release-0.1.0.dev0.md#release-checklist) |

The [pinned baseline report](architecture/m18-baseline.md) records suite and package-gate results. A skipped test gives no evidence of the omitted capability. [Known limitations](architecture/limitations.md) · [Historical compatibility and reader evidence](compatibility.md)

## Post-baseline remote campaign conformance

| Capability | Observed configuration | Scope |
| --- | --- | --- |
| Generic private remote campaign adapter | Controlled local and independent-VM runtime. Detached Continuum and consumer wheels, authenticated private TCP, seven 16-job Prime cohorts with local score and restore parity, and exact duplicate acknowledgements. The fifth campaign verified live injected upload recovery, all 18 scaling trials across nine matched pairs, and six live faults including coordinator restart, cancellation and whole-VM replacement. [Architecture and conformance](architecture/distributed-execution.md) | Trusted synthetic profiles with separately booted coordinator and worker VMs. The eighth campaign localized the detached worker's TLS closure upstream of the coordinator listener and stopped at a loopback health-probe mismatch. The full network recovery gate, the 1,024-job capacity gate and physical host placement remain unverified. [Paired live trace readback](architecture/evidence/m26/eighth-benchmarks.json) |

The remote campaign adapter retains the existing local and legacy loopback entry points. [Current verification state](architecture/milestones.md)
