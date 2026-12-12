# M13 full VM snapshot fixture

Continuum can save the running state of one registered headless guest with QEMU 8.2.2 software emulation and resume it in fresh QEMU processes. This is an experimental Linux x86_64 backend. The host must support unprivileged user and network namespaces, seccomp, private Unix sockets and procfs. The Linux fixture uses stock Ubuntu 24.04 packages and needs no changes to WSL or Windows virtualization settings.

## Compatibility

| Configuration | Observed status | Boundary |
| --- | --- | --- |
| Ubuntu 24.04.4 WSL2 x86_64, kernel `6.18.58.1-microsoft-standard-WSL2`, QEMU `1:8.2.2+ds-0ubuntu1.20` with TCG | Verified experimental | Headless i440FX 8.2 guest, one `qemu64` vCPU, 32 MiB RAM, SeaBIOS, private serial and QMP, one 8 MiB internal qcow2 disk |
| Hardware-assisted QEMU/KVM under this WSL distribution | Blocked for the task user | `/dev/kvm` exists as `root:kvm` with mode `0660`; the unprivileged user has no read/write access and is outside the `kvm` group |
| Firecracker on this WSL host | Blocked | The executable was absent and the task user cannot open `/dev/kvm` |
| Native Windows 11 build 26300, AMD64 | Portable artifact reading verified | The VM launcher refuses the OS. `Get-VM`, `vmms`, and `vmcompute` were unavailable to the task. WSL runs separately |
| Other host distributions, QEMU packages, CPU architectures, desktop/hypervisor combinations | Unverified | A compatible toolchain and platform must pass the disposable doctor trial |

The QEMU binary, image tool, TCG module, firmware and option ROM hashes are checked before use. The guest assembles with GNU Binutils 2.42 preinstalled on the verified Ubuntu host. The generated 4,996-byte ELF is hash-pinned. The [package lock](evidence/m13/qemu-package-lock.tsv) lists the 28 downloaded package versions and archive SHA-256 values. Other shared libraries come from the host Ubuntu installation.

## Run and audit

On the documented Ubuntu host, run the initial setup with its package metadata and dependency cache available. The staging script fetches stock archives and extracts them into a fresh private directory. It does not install a package, change an account, or start a host service.

```bash
uv sync --locked --python 3.12.11
stage=$(mktemp -d /tmp/continuum-qemu.XXXXXXXX)
bash scripts/stage_qemu_fixture.sh "$stage/extracted"
export CONTINUUM_QEMU_ROOT="$stage/extracted/toolchain/usr"
uv run --offline --no-sync python -m continuum.vm_fixture doctor --qemu-root "$CONTINUUM_QEMU_ROOT"
uv run --offline --no-sync pytest -q tests/test_vm_fixture.py
uv run --offline --no-sync python -m continuum.vm_fixture run \
  --qemu-root "$CONTINUUM_QEMU_ROOT" --trials 30 --output runs/m13-qemu
uv run --offline --no-sync python -m continuum.vm_fixture audit --run runs/m13-qemu
```

Provisioning needs the exact versions to remain available in the configured Ubuntu archives. The command fails on unavailable versions or archive checksum differences. Use a fresh output directory. The VM run, conformance suite, and audit use no network beyond private Unix sockets. The doctor executes one disposable full trial. On an incompatible host it exits with a `CapabilityError` and an explanation. The audit works without a QEMU installation, validates every bound byte and the native snapshot table, and never runs an image.

## State and controls

The synthetic guest stores completed work and a pending amount in RAM. The source boots at `(0, 0)` and prepares `(7, 3)`. It returns the complete serial reply before capture. The controller pauses the vCPU, saves the VM state into the single qcow2 disk, waits for the job status and clean source exit, then verifies that the disk's virtual data is unchanged. Snapshot images and versioned cut records are content-addressed. A completed report is published atomically from a fresh stage.

Each fresh restore must read `(7, 3)`. A disposable validation copy processes the queue to `(10, 0)`. Its sibling stays at `(7, 3)`. The original branch subsequently processes the same queue to `(10, 0)`. An alternative branch consumes a replacement action to reach `(8, 0)`. The controller checks both surviving branch states after the other branch acts. A cold boot with equivalent disk contents reads `(0, 0)` and processing yields `(0, 0)`. Its first divergence from native restore is the initial serial observation. The independent disk equivalence uses QEMU's image comparison on virtual data. The guest performs no disk writes.

The QMP interface checks that the running fixture exposes no NIC. QEMU runs with isolated user and network namespaces, a fixed empty virtual disk, seccomp restrictions, no guest display, and no guest-visible host filesystem mounts. The process uses the host mount and PID namespaces. The private process wrapper enforces a 20-second watchdog, then sends a forceful kill after a two-second grace period when needed. The launcher reaps QEMU and removes private socket and disk directories on ordinary success or errors. Abrupt host/controller termination can leave temporary directories. This scope assumes a trusted account, pinned package extraction, host shared libraries, and Python code.

Full QEMU snapshots here carry guest RAM and native device state. The observed probe covers the two application RAM fields and the next registered transition. It does not certify external dependencies, general hardware/device restoration, a desktop or guest OS, time-based workloads, or restoration across different QEMU builds. Each branch uses a complete private copy. The standalone qcow2 path has no backing file or external data-file features. No native differential snapshot path is advertised. Firecracker differential layers have their own compatibility, merge and disk handling requirements and remain unevaluated at runtime on this host. Historical replay also remains outside this backend. [QEMU QMP `snapshot-save` and `snapshot-load`](https://manpages.ubuntu.com/manpages/noble/man7/qemu-qmp-ref.7.html#snapshot-save_(Command)) · [QEMU disk snapshots](https://www.qemu.org/docs/master/system/images.html#vm-snapshots) · [Firecracker snapshot support](https://github.com/firecracker-microvm/firecracker/blob/main/docs/snapshotting/snapshot-support.md)

## Verified results on 2026-12-12

The final Ubuntu WSL2 run used the ext4 guest volume, CPython 3.12.11, uv 0.11.4 and an AMD Ryzen 7 5800H with 16 visible logical CPUs and 8,327,655,424 bytes of WSL memory. It recorded 30 successful full-state captures and restorations, 30 detected cold disk-only paths, 30 isolated two-branch controls and 30 disposable probes. The cold paths first diverged in the initial serial state. All positive captures and restores used fresh processes and private disk copies. The package and filesystem caches were warm. No provider calls were made.

| Measurement | p50 | p95 | p99 |
| --- | ---: | ---: | ---: |
| Pause and complete native save job | 52.98 ms | 76.21 ms | 90.66 ms |
| Capture, exit, disk comparison and artifact write | 85.89 ms | 135.00 ms | 149.78 ms |
| Read and verify snapshot, launch, restore and observe | 47.97 ms | 93.94 ms | 113.27 ms |
| Cold read, launch and initial observation | 83.93 ms | 123.60 ms | 157.97 ms |
| Disposable restore, transition, teardown and sibling observation | 58.82 ms | 85.37 ms | 94.44 ms |
| QEMU RSS at readiness while waiting for the next command | 38.30 MiB | 42.84 MiB | 42.90 MiB |

The table uses the median and inclusive quantiles across the 30 trials. RSS is a single reading per trial at the restored serial boundary. Each full snapshot file occupied 1,245,184 apparent bytes. The serialized VM state accounted for 671,525 bytes and the snapshot file grew 1,048,568 bytes relative to the base. The 30-trial bundle retained 37,574,366 unique referenced bytes. The full ext4 tree, including directory allocation and report, used 37,847,040 allocated bytes according to `du --block-size=1`. There was no cross-trial latency or storage comparison against a different hypervisor or native layer. [Raw trial report](evidence/m13/ubuntu-wsl-qemu-report.json) · [Measured summary and digests](evidence/m13/ubuntu-wsl-qemu-summary.json)

The focused Linux conformance gate passed 14 tests with zero skips in 3.68 seconds. Windows passed all 12 portable cases in 0.97 seconds with the two Linux-only cases skipped. Ruff and strict Pyright for Windows and Linux passed. The WSL no-dev CPython 3.12.11 wheel installation ran `uv pip check` and reproduced one complete native trial with `python -I -m continuum.vm_fixture run` outside the checkout. The 30-trial artifact is retained locally at `.verification/m13-vm-r2-final-verified`. Its SHA-256 is `435f5b7176bddcbc8e6e82e53c3105d24c0b6d04a4a99fc507810e6aa41d3726` for `report.json`.

The compact native sample is retained as local evidence because it contains the first trial's native RAM and disk images. The repository carries the measured report and the summary with the sample's SHA-256. To check the complete evidence, run the portable auditor on a locally generated or retained trial directory. The audit reads artifacts without running the saved images. [Measured summary and digests](evidence/m13/ubuntu-wsl-qemu-summary.json)
