# Streaming workspace storage and portable evidence

Use the streaming profile to capture regular-file workspaces, share identical bytes across local runs, restore independent writable copies, and retain selected evidence separately from the source store.

```python
from pathlib import Path

from continuum.streaming_bundle import audit_bundle, restore_backup
from continuum.streaming_store import StreamingStore, WorkspaceProfile

store = StreamingStore(
    Path("local-store"),
    profile=WorkspaceProfile(
        max_entries=5_000,
        max_depth=12,
        max_entry_bytes=32 * 1024 * 1024,
        max_total_bytes=128 * 1024 * 1024,
    ),
)

# Pause the writer to source_tree before capturing it.
ref = store.capture_workspace(Path("source_tree"), root="experiment-a")
store.restore_workspace(ref, Path("branch-a"))
store.restore_workspace(ref, Path("branch-b"))

# Write the digest to a separate trusted run or inventory record.
receipt = store.backup(Path("portable-evidence"), roots=("experiment-a",))
manifest = audit_bundle(Path("portable-evidence"), expected_digest=receipt)

reopened = restore_backup(
    Path("portable-evidence"),
    Path("independent-store"),
    expected_digest=receipt,
)
reopened.restore_workspace(reopened.root_reference("experiment-a"), Path("recovered-workspace"))
```

## Storage boundaries

- The default and hard maximum workspace limits are 10,000 combined files and directories, 24 path components, 128 MiB per file, and 128 MiB of logical file bytes per tree. A smaller configured profile can restrict any dimension. The canonical workspace manifest has an independent 8 MiB encoded limit.
- The identity covers portable relative names, the directory and file kinds, preserved empty directories, and exact regular-file bytes. Permissions, executable bits, ownership, timestamps, extended attributes, sparse allocation, and process state are outside the stored profile.
- Symlinks, reparse points, hardlinks, special files, cross-filesystem source entries, and ambiguous names are rejected. Capture requires the source writer to remain quiescent. Stat checks detect changes observed during capture and cannot establish an atomic cut against an independent writer.
- Each materialization requires a fresh path in a trusted destination namespace and becomes visible only after digest and graph checks pass. Preserve this boundary by calling scoring or other workspace consumers after a successful restore. A successful workspace restore is evidence about the declared tree.
- The store and source or output must be separate directory trees. Use one store under the same trusted owner to deduplicate across runs. The profile uses the local filesystem and SQLite catalog. Raw content streaming uses a 1 MiB buffer. Manifest and GC metadata scale with the declared entries and indexed objects.

## References and collection

`put_blob(binary_stream)` returns an immutable reference. `open_blob(ref)` verifies size and hash before yielding a readable stream and holds the catalog transaction for the context lifetime. Close it promptly. `put_manifest(manifest, root=...)` validates a workspace graph composed from existing references. `get_manifest(ref)` verifies metadata and the catalog edge set. Call `verify_workspace(ref)` to check all of the referenced file bytes without materializing the tree.

Create a named retention root with `capture_workspace(..., root=name)` or `retain_workspace(name, ref)`. Retaining the same name and reference is idempotent. A different workspace requires a new root name or explicit release of the current root. One run can release its root without affecting other roots.

`stage_workspace(source)` atomically captures and pins a tree for the duration of its context. Call `retain_workspace` inside the context to publish a run root. `pin_refs` creates a durable pin ID that can be released later with `release_pin`. Use the context-managed `pin` when the reader's lifetime fits a local context. Interrupted explicit pins remain safe to remove after the operator confirms the reader is gone.

`collect()` reports candidates using a one-hour grace period. Apply a sweep explicitly with `collect(apply=True)`. It verifies protected roots and their graph before removing detached content. The collector shares the publication lock and can remove grace-aged stages left after a process interruption. Explicit zero grace skips age checks even after a wall-clock adjustment. Live roots and pins still protect their reachable objects. Rooted corruption stops collection and requires recovery from verified evidence. The catalog write lock covers capture, restore, and collection, so concurrent operations may wait or reach the lock timeout.

Stream ingestion, capture, workspace restore, and portable export, audit, and import accept a cooperative `cancelled` predicate. It is checked between bounded operations and before workspace publication. A cancelled operation raises `JobCancelled`. A capture can leave unreferenced objects for collection, and cancelled materialization cleans its unpublished directory.

## Backup and recovery

Backups contain the complete verified workspace graph reachable from the explicitly named run roots. A bundle supports up to 32 roots, 30,000 total entries, and 512 MiB of logical file bytes across its roots. The canonical inventory reports logical file bytes, unique file bytes, and unique blob count. Filesystem allocation and catalog space are recorded separately by measurements.

Audit works with the portable tree alone and requires no catalog. The optional independently retained digest verifies that the bundle matches the intended inventory. If no expected digest is supplied, audit checks internal integrity. Import creates a new store and preserves retained root names and workspace identities. An archive can be verified and imported without rewriting it or the source store.

The streaming profile covers standalone workspace evidence. Historical runs continue to use their existing formats. Back up their checkpoint, journal, and execution records using their documented run-directory boundaries. The new profile has no power-loss or cross-host coordination guarantee.

See [ADR 0037](adr/0037-streaming-workspace-storage.md) for the compatibility and retention decisions.
