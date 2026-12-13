# ADR 0037 · Streaming workspace storage and portable root evidence

Status: Accepted for the local streaming workspace profile

## Context

The legacy workspace capture path encodes a bounded in-memory tree before the file CAS splits it into raw objects. That keeps the historical record formats and replay identities stable. A repository-like tree needs capture, verification, and restoration that do not retain its file contents in memory. A portable backup must remain readable when the source SQLite catalog and local run directory are unavailable.

## Options

Raise the limits of the Base64 representation, introduce a separate streaming workspace format on the existing local object graph primitives, or adopt chunk deduplication and an independent storage service.

## Decision

Use a separate streaming profile under the caller's store root. Reuse the local CAS catalog's immediate transactions, root and edge semantics, marked-graph collection, and digest paths. The streaming manifest is canonical JSON with a distinct format tag and schema name. It binds sorted portable names, directory and file kinds, and each file's SHA-256 and length. Capture and restore operate directly on regular-file streams. The legacy CAS keeps its original root paths, manifest types, limits, and reader semantics.

A capture requires a trusted workspace whose writer has quiesced. It checks the directory tree, portable path rules, same filesystem, regular-file and single-link constraints, and before and after metadata for each entry. Path and open-handle metadata are checked independently for changes. On Windows those two APIs can report different ctime values for the same file, so the cross-API comparison uses device, inode, mode, link count, length, and mtime. Neither capture nor audit normalizes or preserves extra metadata.

New object bytes are written to a same-volume stage, hashed, flushed, and renamed while holding the catalog transaction. Existing content is read and verified before deduplication. The manifest and its complete reference graph are registered before a named run root becomes visible. Identical content can be shared by runs within one explicitly chosen local store. A root name is idempotent for its current reference and rejects a different reference until released. Independent permanent roots and explicit durable pins protect objects from collection.

The portable directory bundle stores a canonical root inventory and its transitive manifest and blob bytes with no SQLite dependency. A supplied independent bundle digest binds the expected inventory. Audit derives and verifies the exact complete file layout and its logical and unique byte counts using filesystem reads. Import verifies all referenced content, recreates roots using a new catalog in a fresh staging directory, verifies the result, and then publishes the store.

## Rejected alternatives

Increasing the legacy Base64 limits would keep payload-sized intermediate allocations and change the interpretation of prior limits. Exposing a copy of SQLite as the portable backup would require a writable catalog and version-compatible SQLite recovery. Chunk manifests, replication, and remote storage introduce additional semantics outside the measured workload.

## Consequences

The memory bound on raw payload streaming is bounded 1 MiB reads. Tree metadata is bounded by the workspace profile and manifest codec. The portable bundle has additional aggregate limits. Catalog collection holds metadata proportional to the indexed and candidate objects. It remains a local maintenance operation.

The catalog serializes upload, capture, verified reads, restore, export, and collection for a store. Long operations can contend with the catalog's bounded lock acquisition. Restores use fresh independent writable files, with no hardlink to immutable storage. The caller owns the source quiescence and the destination namespace for the duration of each operation.

An interrupted writer may leave detached files, stage files, or an explicitly durable pin. The collector reclaims eligible stages and detached objects under the same catalog lock and fails closed if a protected reference is missing or corrupt. Filesystem and SQLite ordering has process-crash verification. Power-loss recovery depends on the underlying filesystem and has no verification contract in this profile.

## Validation

Conformance exercises source mutation detection, limits, canonical tree integrity, cross-run retention, cancellation, staged publication, durable process recovery, pinned and detached collection, portable read-only audit, fresh import, and corruption refusal before scoring. The paired full-copy comparison reports timings, resident memory, payload bytes, filesystem bytes when measurable, and independent sibling isolation.

## Migration

Continue to use the existing readers for historical workspace artifacts and replay evidence. Capture a new declared tree explicitly to opt in. The new store does not reinterpret existing run roots or automatically extend the execution journal, provider context, or scoring record formats.
