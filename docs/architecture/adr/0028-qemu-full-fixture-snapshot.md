# ADR 0028 · Full VM snapshots for the registered QEMU fixture

Status — experimental backend with live Linux conformance.

## Context

Logical, workspace, container and browser restores have declared state cutoffs. The M13 fixture needs evidence for saving running guest state and starting a fresh continuation from it. The available WSL user cannot open `/dev/kvm` and has an unprivileged Linux user and network namespace.

## Options

QEMU software emulation with an internal full-state snapshot, QEMU or Firecracker with KVM acceleration, a desktop VM managed by the host, or logical reconstruction.

## Decision

Run the pinned Ubuntu QEMU 8.2.2 TCG build, i440FX 8.2 machine, qemu64 CPU, one vCPU, 32 MiB RAM, SeaBIOS, fixed RTC configuration and one locally created qcow2 IDE disk. The guest is a tiny registered assembly fixture. It exposes four fixed serial commands. A complete reply marks the supervised boundary. The controller pauses the vCPU, waits for a successful QMP snapshot job and clean process exit, then publishes the full qcow2 and versioned metadata. Each restoration verifies the exact bytes and gives a fresh process its own writable copy. The artifact store checks the raw backing-file and feature exclusions, expected QEMU and guest identity, snapshot table and SHA-256. Portable audit opens the artifact graph without calling QEMU.

Run native activity as an unprivileged user in a fresh user and network namespace, with no guest NIC, display, shared directory, or dynamic plugin input. Enable QEMU's seccomp restrictions. Keep the QMP and serial sockets in each process's private directory. The runner accepts the fixture toolchain and a new evidence directory. It only boots the built-in guest and the images produced by the run.

## Rejected alternatives

KVM, Firecracker and Windows desktop snapshots remain outside verified support on this host. Logical reconstruction can demonstrate the declared values but cannot establish native restoration of RAM. Overlay-only disk copying leaves RAM absent. External qcow2 backing chains and incremental memory snapshots would add compatibility and lifecycle dependencies that this fixture does not test. A historical QEMU replay records nondeterministic inputs for an existing future. This fixture uses normal execution after the snapshot for new branch actions. [QEMU record/replay documentation](https://www.qemu.org/docs/master/system/replay.html)

## Consequences

Each branch duplicates the small qcow2 file. The result is a deliberately narrow Linux x86_64 TCG capability. It has no public VM image import, support for guest-network restoration, cross-build migration, arbitrary guest boot, stable snapshot ABI, production guest security, or native simulator protocol. A frame contains QEMU device state alongside memory. The measured behavioral probe addresses the boot fixture's RAM and its next serial transition. The guest performs no disk writes, and the control compares the virtual disk content independently with `qemu-img compare`.

## Validation

Run the Linux native suite, 30 positive restores, 30 disk-only omissions and 30 sibling and disposable-clone probes. Reject malformed raw metadata, missing or corrupted objects, mismatched pins and unsupported hosts. Audit all artifacts after running QEMU and execute the pinned guest from a fresh locked wheel install. [M13 fixture and measured evidence](../m13-qemu-fixture.md)

## Migration and rollback

This experimental schema starts at version 1 and uses a dedicated artifact namespace. It leaves existing runtime and browser records readable. To adopt another QEMU build or guest, register a new compatibility profile and rerun the native gates. Existing snapshots remain linked to their exact profile and the audit reader can still inspect them independently of QEMU.
