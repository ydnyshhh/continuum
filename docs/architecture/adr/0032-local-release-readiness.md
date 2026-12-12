# ADR 0032 · Local release readiness

Status: Accepted for the local `0.1.0.dev0` build. Public distribution awaits owner approval.

## Context

The package has one base offline runtime and several independently gated commands, adapters and native fixtures. A reproducible local wheel must preserve the narrow base dependency graph. The source archive also carries evidence that has its own redistribution and integrity boundary.

## Options

Publish all milestone artifacts together, build a narrow wheel with separately inventoried source evidence, or keep using checkout-only verification.

## Decision

Keep the provisional development version and the package facade. Publish the local compatibility contract in versioned documentation. Test the wheel and sdist as separate artifacts. Compare the wheel source inventory and RECORD digests with the approved package payload. Preserve the repository-owned VM guest assembly and keep QEMU tools and non-runtime files outside the wheel. The sdist contains measurement records and reproduction scripts. The native QEMU sample stays in local evidence. The installed command parser is part of the default gate. With `CONTINUUM_VM_EVIDENCE_ARCHIVE` set to the separately retained archive, the fresh wheel verifies the native sample through the portable auditor.

## Consequences

The candidate carries exact dependency and evidence provenance within its declared boundary. The host and repository remain trusted. The evidence checks verify bytes and typed lineage. They provide no signer identity or approval to redistribute. Public naming, licensing, notice and evidence decisions, maintainers, disclosure and publication require owner authorization.

## Validation

Test exact wheel inventory, RECORD hash and source mismatch rejection, and rejection of extra files and non-regular native sample members. Verify two clean builds and the installed demo and evidence checks outside the checkout. Check host-dependent features against the milestone gates. [Release checklist and support matrix](../release-0.1.0.dev0.md)

## Migration and rollback

Keep the original run and the reader for its version. Use the explicit M2 workspace migration for that supported format and verify the new bundle separately. Preserve evidence and revision-linked archive digests outside build inputs when preparing a successor. Reassess the distribution inventory if the owner approves a broader release.
