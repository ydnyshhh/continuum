# ADR 0014 · Provisional package and license

Status: Accepted for local development

## Context

The plain distribution and import name collide with an existing continual-learning package.

## Options

Use continuum for both, use a prefixed import, or publish under another project name.

## Decision

Build local artifacts as continuum-counterfactual with import continuum and CLI continuum. Keep licensing unset pending owner approval. Do not publish.

## Rejected alternatives

Publishing or asserting Apache-2.0 before approval exceeds this milestone.

## Consequences

Use an isolated environment. The PyPI continuum collision is confirmed. Candidate registry/repository ownership and trademark clearance remain open release checks.

The locked local metadata reports MIT for Pydantic 2.11.7, Pydantic Core 2.33.2 and Hatchling 1.27.0. Hypothesis 6.135.20 is an MPL-2.0 development tool. A full review of the distribution name, repository ownership, license text and transitive notices remains a public-release prerequisite.

## Validation

Build wheel/sdist and verify import and entry point in a fresh environment. See [existing PyPI project](https://pypi.org/project/continuum/).

## Migration

Owner can approve a distribution/import rename and license before release. Record decision in a superseding ADR.
