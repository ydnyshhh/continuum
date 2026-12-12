# Historical v1 artifact compatibility

Continuum's distribution version and artifact schema versions are independent. The v1 Python façade and existing package readers cover the report-repair fixture and its documented artifacts. Preserve the original serialized bytes, references and provenance when adding domain-independent contracts. [Public Python and artifact contracts](architecture/contracts.md)

## Frozen reader corpus

The capture used the runtime at `510972e5979554cb5fd16a939d620c37ddcbc926` on Windows 11 with CPython 3.12.11 and SQLite 3.47.1. It retains 59 files totaling 163,205 bytes, with an SHA-256 inventory of each file. The fixtures use synthetic offline data. [Capture recipe and byte inventory](../tests/fixtures/v1_corpus/README.md)

| Sample | Retained behavior |
| --- | --- |
| Workspace v1 run | Restores a before-action checkpoint with file CAS and a v1 SQLite catalog. Re-audits the event ledger, comparison plan, outcomes, report and content references. |
| Logical v1 run | Restores a before-action checkpoint, verifies the deterministic arm outcomes and validates the associated probe and execution records. |
| Raw v1 export | Reads and binds eight held-out records to the retained validation execution, with historical identities and forced-action attribution. |
| Open-state v1 export | Reads the held-out evaluation task with its probe, checkpoint, prefix, budget and lineage bindings. |

The positive gate verifies ledger and plan identities, report outcomes, restores, CAS blobs and export provenance. Its negative controls alter temporary copies and check that the readers reject a torn ledger even with a matching parent digest, a checkpoint with an unsupported schema at its own digest, a missing CAS blob, a same-size substituted CAS blob and a torn export shard. Use the locked development environment to reproduce the gate.

```text
python -m pytest -q tests/test_v1_compatibility.py
```

Keep canonical historical records and raw payloads byte-for-byte. A new capture can produce a physically different SQLite catalog because it records creation times. The checked-in capture remains fixed, including its database bytes. The verification suite makes a temporary copy before operations that can affect a SQLite catalog.

## Reader and migration boundaries

Current readers check the artifact version and the digest of its defined bytes before using it as evidence. A verified digest binds bytes to an identity. It neither grants permission to access the artifact nor authenticates its producer. Unsupported versions fail closed. Preserve the original records alongside any explicitly migrated derivative and use the old reader to inspect historical state outside the current contract.

The original inline workspace format and the file-CAS workspace format have separate restore paths. The registered migration creates a new CAS-derived checkpoint ID and receipt, preserving the old inline artifact. The frozen workspace sample exercises the CAS reader. Inline migration is covered by separate v1 tests. M18 changes no schemas and requires no migrations. [Migration and recovery commands](architecture/implementation.md) · [CAS tests](../tests/test_cas.py)
