# ADR 0005 · Portable workspace envelope

Status: Accepted for local development

## Context

Copying a live or adversarial host tree cannot establish a coherent state boundary.

## Options

Full copies, file-level CAS or OS-native snapshots.

## Decision

Use bounded full-tree values of portable regular files and empty directories. Reject unsafe names, case collisions, links and special files. Assume a sole trusted writer.

## Rejected alternatives

Native snapshots are platform-specific. File CAS belongs to M3.

## Consequences

No metadata restoration, no external-writer guarantee, no writable aliases to artifact contents.

## Validation

Test Unicode, hidden/binary/long files, empty directories, aliases, mutation and cleanup.

## Migration

File-level CAS can retain the workspace comparison envelope under a new encoding.
