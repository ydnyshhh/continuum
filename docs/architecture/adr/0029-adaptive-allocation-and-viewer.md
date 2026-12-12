# ADR 0029. Finite allocation studies and read-only trajectory pages

Status: accepted for the offline R0 allocation study and audited fixed fixture viewer.

## Context

Selecting promising interventions and adding repeats can affect both the measured effect and its precision. The offline study needs equal budget accounting and a confirmation stream that cannot influence selection. The viewer needs a fixed disclosure boundary and predictable reads even when an experiment has many attempts.

## Decision

Keep candidate metadata, immutable reference values, policy decisions, raw paired outcomes, charges and confirmation plans as separate records. The allocator receives only the committed candidate features and outcomes it has charged. Every policy funds candidate inspection and two attempted pairs per state before extra allocation. Candidate prices and selection reasons are explicit. The uniform comparator chooses from every affordable state with remaining capacity. An uncertainty policy requires an exposed probability. Every additional selection records its conditional probability among currently tied priorities. These are conditional allocation probabilities and supply no population weighting guarantee.

Measure discovery error against rational R0 values frozen before execution. Use independent fresh fixture draws under the same frozen model and an additional 16-slot holdout for each selected root in each trial. State selection and its discovery evidence are recorded before holdout execution. Inferences use fixed holdout samples, and the discovery performance comparison resamples complete root clusters. Candidate and rollout charges are experimental units independent of machine runtime.

Build viewer archives with the runtime's existing independent audit. Keep one bounded catalog and content-addressed descriptors for comparison summaries, status-specific attempt pages and optionally authorized detail. Serving only opens the detached archive, with one group and one attempt page per route. Explicit authorized-detail export includes bounded visible text and fixture-file diffs, both rendered as escaped text. HTTP binds literal loopback, supports GET and checks the request origin signals available on local browsers. The archive is an analysis projection with runtime provenance and no ability to restore or execute a branch.

## Consequences

- Analysis still retains the previous versioned JSON and JSONL formats by default. Optional CSV comes from the same audited raw outcome stream. Shared source audit access does not change execution artifacts.
- Paired results can reuse synthetic exogenous draws across policies. Coverage, invalidity, incomplete confirmation and recorded choices remain visible. Fixed-budget differences are evidence about this fixture at one budget.
- The archive assumes a trusted local filesystem owner. Canonical digests detect accidental or inconsistent edits. A party able to replace the whole archive can replace its trust anchor. HTTP is a local report transport with no remote authentication or access management.
- The viewer accepts audited fixed logical or workspace runs and compatible scheduled runs. Arbitrary archives, generalized trace import, remote viewing and telemetry export remain outside this capability.

Protocol, code paths, reproduction and observed results are in [M14 allocation and viewer](../../research/m14-allocation-and-viewer.md).
