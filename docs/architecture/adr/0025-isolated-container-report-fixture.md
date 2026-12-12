# ADR 0025 Restore declared report state in isolated Linux containers

## Status

Accepted for the M10 report fixture.

## Decision

Use Docker Engine with Linux/amd64, cgroup v2 and the locally cached official Python image. Pin both the image index and platform manifest. Record the runtime versions, effective execution policy and packaged runner digest in a versioned artifact. Encode its SHA-256 in the backend identity so cross-profile restores fail without changing existing checkpoint schemas or stored encodings.

Restore only the declared `orders.csv` and optional `report.csv` bytes. Execute each typed action in a fresh container with a private tmpfs and a read-only root. The controller owns only its named containers, verifies the engine isolation configuration before start and requires the guest to verify the effective resource limits and isolation before executing an action. Communication uses bounded stdin and stdout. The image and controller are trusted components, and the container receives no host files, engine socket or provider credentials.

Keep evaluation on the trusted host. Reuse the stored comparison plan, pre-branch probes, validation receipts, report and event ledger. Persist the isolation evidence in the run inventory. Verify checkpoint identity, execution receipts and frozen terminal outcomes during an offline audit.

## Consequences

The supported restore boundary contains declared file bytes. Process memory, open handles, live activities and container writable-layer state are outside that boundary. Linux/amd64, cgroup v2, a local Docker socket and the pinned cached image are runtime prerequisites. Runtime or runner version drift changes checkpoint compatibility. The evaluator and artifact auditor can run without Docker. [Fixture reference and verification](../m10-container-fixture.md)
