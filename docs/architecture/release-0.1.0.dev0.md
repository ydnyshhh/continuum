# Local release readiness for 0.1.0.dev0

`continuum-counterfactual` is a provisional local distribution. It installs the `continuum` import and command on CPython 3.12. The checked-in lock and the verification commands use CPython 3.12.11. Public distribution awaits owner approval of the name and version, license, redistribution scope, disclosure channel and release destination. [Provisional naming and licensing ADR](adr/0014-package-license.md)

## Supported surfaces

The verified hosts are Windows 11 AMD64 on a local filesystem and Ubuntu 24.04 AMD64 under WSL2 on a Linux filesystem. Optional adapters and native fixtures have narrower scopes. The package facade and base commands are pre-1.0. Evidence formats have independent versions. [API, config and artifact contract](contracts.md)

| Surface | Entry point or guide | Verified boundary |
| --- | --- | --- |
| Local runtime, persistence and worker recovery | `continuum doctor`, `demo`, `compare`, `artifacts`, `jobs`. [Operations](implementation.md) | Trusted logical and declared workspace report fixtures on Windows and Ubuntu WSL2. Local SQLite and CAS with a single trusted host and experimental data only. |
| Provider adapter and SWG import | [M5 adapter and import guide](m5-adapters.md) | Local mocked Chat Completions, usage evidence and the registered SWG report fixture on Windows and Ubuntu WSL2. Hosted provider behavior and arbitrary SWG tasks remain outside the verified scope. |
| Inspect AI and Verifiers evaluation | `python -m continuum.integrations --output DIRECTORY`. [M6 setup and exact versions](m6-integrations.md) | Pinned Inspect AI 0.3.167 and Verifiers 0.1.4 with an open-state fixture and deterministic or intercepted mock completions. Windows and Ubuntu WSL2. |
| Native harnesses | [M7 source launchers](m7-native-harnesses.md) | On the pinned Ubuntu 24.04.4 WSL2 setup, Codex App Server 0.145.0 reached T0–T2 and Claude Code CLI 2.1.235 reached T0–T1 against synthetic endpoints. Windows verified parser and schema paths. |
| Analysis and fidelity | `python -m continuum.analysis` and `python -m continuum.validation`. [Analysis](../research/m8-analysis.md) · [Probes and replay](../research/m9-fidelity.md) | Fixed binary outcomes, independently sampled confirmation and root-cluster intervals. Logical and workspace restore probes, and historical effect replay for the registered logical fixture. |
| Container reconstruction | `python -m continuum.container_fixture probe\|run\|audit\|reclaim`. [M10 setup and pinned image](m10-container-fixture.md) | Linux AMD64 Docker with cgroup v2 and the preloaded registered digest. Windows can audit retained fixture artifacts. The cut covers declared file state. |
| Trusted loopback workers | `python -m continuum.distributed_fixture --output DIRECTORY`. [M11 TLS and worker limits](m11-distributed-execution.md) | Coordinator, artifact service and worker processes on one Windows or Ubuntu WSL2 host. IPv4 loopback TLS, scoped grants and a 32-worker fixture limit. |
| Coordinated browser fixture | `python -m continuum.browser_fixture --output DIRECTORY`. [M12 Chromium setup](m12-browser-fixture.md) | Windows verification with Playwright 1.56.0 and the pinned Chromium headless shell. One synthetic inventory app with a coordinated browser, SQLite and pending queue cut. |
| Experimental native VM fixture | `python -m continuum.vm_fixture run\|doctor\|audit`. [M13 toolchain and matrix](m13-qemu-fixture.md) | The pinned QEMU 8.2.2 TCG toolchain and headless AMD64 guest on Ubuntu 24.04.4 WSL2. Portable retained audit on Windows. The registered guest RAM probe bounds the fidelity claim. |
| Allocation and viewer | `python -m continuum.analysis r3` and `python -m continuum.viewer build\|serve`. [M14 scope](../research/m14-allocation-and-viewer.md) | Six policies on a fixed synthetic budget. Read-only paginated local viewer for audited serial and scheduled results. Browser dependency applies to native browser conformance and the M12 fixture. |
| Data export | `python -m continuum.exports`. [M15 formats and inputs](m15-exports.md) | Audited raw, preference, critic and open-state evaluation exports. Optional Verifiers evaluation uses an intercepted mock completion. Actual model training stays outside the contract. |
| Registered studies | `python -m continuum.research`. [M16 reproduction](../research/experiments/m16/reproduce.md) | Frozen R0 and R1 protocols and evidence composition for R2, R3 and R6. Synthesis audits retained inputs. R4 and R5 await approved resources. |

Each native or optional command runs with the versions, credentials, fixtures and controls described in its guide. Initial dependency provisioning can contact package, browser or image distribution services. Fixture execution and reproducibility gates use pinned local dependencies. A general multi-host service, hosted inference, arbitrary guest or desktop restoration, production databases, Firecracker, KVM, actual training and public sharing of viewer data are outside this build's tested scope. [Known boundaries](limitations.md)

## Reproduce the package gate

Use a populated uv cache and a locked development environment with CPython 3.12.11. Run from the checkout or an unpacked source distribution.

```text
uv sync --locked --offline --python 3.12.11 --extra browser --extra inspect --extra verifiers
uv run --offline --no-sync pytest -q tests/test_release_artifacts.py
uv run --offline --no-sync python scripts/verify_install.py
```

The verifier builds an sdist and a wheel from that sdist twice and compares their SHA-256 digests. It checks unique protected architecture and research members byte for byte, the exact wheel source inventory including the inert QEMU guest assembly, and the wheel RECORD sizes and digests. Verified metadata covers name, version, Python constraints, dependencies, extras and the console entry point. The local wheel contains the package source, the embedded lock and generated metadata. The sdist contains recorded reports, source fixtures and development scripts. Raw native snapshots stay in local evidence. [Wheel format](https://packaging.python.org/en/latest/specifications/binary-distribution-format/) · [Source distribution format](https://packaging.python.org/en/latest/specifications/source-distribution-format/)

The verifier creates a fresh virtual environment, installs only locked base dependencies and the wheel, and runs from outside the source tree. The offline smoke verifies the CLI, comparison and job audits, provider and synthesized SWG fixtures, and the exact-value analysis. It also exercises the installed M16 and QEMU audit command parsers. Set `CONTINUUM_VM_EVIDENCE_ARCHIVE` to the path of the separately retained compact native sample to verify it with the installed QEMU evidence reader. This opt-in audit runs without starting QEMU. The bounded sample archive admits one report, one content-addressed cut and two raw images. Its compressed digest and the full trial report digest must match the retained summary. The reader's one-trial result must reproduce the first measured trial. The independent research evidence check is `python docs/research/experiments/m16/analysis.py verify docs/research/experiments/m16/evidence`. [Contributor verification commands](../../CONTRIBUTING.md)

Record local artifact digests beside the retained archive files, outside the archive inputs. Build on identical source bytes when comparing digests. Hosted CI passed for the M18 reviewed revision. The approved public candidate still requires its own gate. [Pinned verification](m18-baseline.md) · [Milestone tracker](milestones.md) · [Capability matrix](../support-matrix.md)

## Security and redistribution inventory

The base runtime trusts the operator, checkout, plugins and local directories. Keep traces, workspace data, snapshots and receipts private. Review the declared evaluator boundary, environment state, provider credentials and loopback listeners before choosing any wider use. Use disposable fixture directories and stop writers before taking backups. GC and migration are local operations. The viewer accepts audited evidence on loopback and never grants access to a remote consumer. [Threat boundary and disclosure status](../../SECURITY.md) · [Recovery, retention and migration](implementation.md)

| Distribution material | Local inventory and release review |
| --- | --- |
| Project code, tests, docs and checked-in fixture definitions | Source and wheel follow the package inventories above. Project licensing, name clearance, notice text and citation metadata remain owner decisions. |
| Base dependencies | Installed metadata reports MIT for Pydantic 2.11.7, Pydantic Core 2.33.2, annotated-types 0.8.0 and typing-inspection 0.4.5, and PSF-2.0 for typing-extensions 4.16.0. The package declares these through its dependency graph. |
| Optional SDK dependencies | Installed direct dependencies report MIT for Inspect AI, Verifiers, BSD-3-Clause for HTTPX and Apache-2.0 family metadata for Playwright, Datasets and OpenAI. A complete transitive inventory and notices must follow the owner-selected release scope. |
| External tools and staged dependencies | Chromium, image layers, Codex and Claude Code executables, QEMU/firmware and stock Ubuntu archives are separately provisioned. Review their own runtime and redistribution terms before distributing any of these assets. |
| Retained architecture and research evidence | The source archive includes selected synthetic result records. The separately retained M13 compact sample contains native guest state and a resolved base disk image. Owner review covers that archive separately from the Python package. The SWG wheel smoke generates a synthetic fixture; external format and pinned import provenance are recorded separately in the M5 guide. |

These are observed package metadata fields and a content inventory. They do not approve project licensing or third-party redistribution. A public distribution decision also needs the full dependency notices review, named maintainers, a private disclosure destination, approved citation metadata and a publication method with provenance or signing where available.

## Release checklist

- Verify the exact candidate on the documented Windows and Linux hosts. Review skips and warnings against the advertised matrix, including native browser, container and experimental VM gates.
- Run the fresh-install gate and verify the M16 publication manifest locally. Preserve the locked source revision and external archive digests with the retained development artifacts.
- Check the versioned contract, migration commands, operations and limitations against actual readers. Keep incompatible state with its source and original reader.
- Record a passing hosted run for the exact public candidate. Record any scope exclusions explicitly.
- Obtain owner approval for version and name, license and notices, evidence redistribution, supported scope, private disclosure destination, citation metadata and publication target.
- After owner authorization, record the approved source, release checksums and provenance before making public artifacts available.
