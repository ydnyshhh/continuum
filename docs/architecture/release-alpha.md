# Offline alpha preparation

The proposed first alpha version is `0.1.0a1`. The verified local distribution still identifies as `continuum-counterfactual==0.1.0.dev0`. This page records the build, installation, and review path for the narrow offline scope.

## Reproduce the verified candidate

Use CPython 3.12.11, uv 0.7.15, and a populated cache. Check out the same intended source revision on Windows and Ubuntu. On both hosts perform the following operations with fresh output paths.

~~~sh
uv sync --locked --offline --python 3.12.11 --extra browser --extra inspect --extra verifiers
uv run --offline --no-sync ruff check .
uv run --offline --no-sync ruff format --check .
uv run --offline --no-sync pyright
uv run --offline --no-sync pytest -q -rs --junitxml=alpha-tests.xml
uv run --offline --no-sync python scripts/verify_docs.py
uv run --offline --no-sync python scripts/verify_install.py --retain-to /tmp/continuum-candidate
~~~

On PowerShell use a fresh volume-appropriate path such as `$env:TEMP/continuum-candidate` in the final command. Enable the documented native profiles when checking the applicable rows of the [support matrix](../support-matrix.md). The ordinary offline workflow uses pinned Chromium on Windows. Docker and QEMU have separately verified profiles and prerequisites.

In a Git checkout, the verifier builds from an archive of the commit at `HEAD`. It builds twice, compares distribution bytes, checks protected historical evidence, and runs the installed CLI and scheduling example outside the source checkout. With `--retain-to` it writes the verified artifacts, a CycloneDX SBOM for the installed base dependencies, a dependency notice inventory, and a manifest with source identity and file digests. Use `--working-tree` for local edits. That mode labels its source as a working tree. Compare wheel and sdist digests from the same committed source on each host. Release attestation and trusted publishing identity require separate owner approval. [Build verification and original package scope](release-0.1.0.dev0.md) · [Source identity decision](adr/0048-preserve-work-and-build-from-pinned-source.md)

Dependency notice metadata and recorded license-file hashes cover the installed base environment. Optional extras, external binaries, image layers and research artifacts have separate review scopes. Re-run the notice inventory for whatever distribution scope the owner chooses. [Supply-chain inventory](release-0.1.0.dev0.md#security-and-redistribution-inventory)

## Owner decisions and publication gate

| Decision | Current evidence and open choice |
| --- | --- |
| Package name and version | PyPI's JSON endpoints gave HTTP 404 for `continuum-counterfactual` and `continuum-counterfactual/0.1.0a1` on 2026-12-14. The short distribution name belongs to a different project. Confirm availability and import namespace clearance again before publication. [Short name](https://pypi.org/project/continuum/) · [Proposed project](https://pypi.org/pypi/continuum-counterfactual/json) · [Proposed version](https://pypi.org/pypi/continuum-counterfactual/0.1.0a1/json) |
| Project license and notices | Choose project terms, SPDX metadata and notice text. Review transitive dependencies and distribution rights separately. [Provisional naming and licensing ADR](adr/0014-package-license.md) |
| Artifact redistribution | Decide which checked-in synthetic evidence, external documents, fixture data and native binaries can be distributed. Confirm raw provider evidence and external images separately. |
| Maintainers and citation | Approve author and citation metadata and a private vulnerability disclosure contact. [Current reporting policy](../../SECURITY.md) |
| Supported release scope | Review verified platform and feature tiers and required checks before publication. Live inference, training, arbitrary service recovery and arbitrary desktop snapshots need separate evidence. [Support matrix](../support-matrix.md) |
| Publication operation | Approve exact version, Git revision, destination, provenance, and trusted publishing method. Approve protected-branch and required-check changes separately. |

Before publication reconcile wheel and sdist repro checks, exact CI, docs, schema and compatibility cases, optional integration gates, notices, and the review scope above. Approve the release operation separately from any inference budget. Keep rollback reproducible by retaining the previous verified development build, original artifacts and migration readers.

The final status and checked commands are recorded in the [milestone tracker](milestones.md). [Historical compatibility](../compatibility.md)
