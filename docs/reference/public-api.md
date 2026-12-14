# Public API and contract boundaries

## Recommended local interfaces

| Entry point | Use |
| --- | --- |
| `continuum.execution.Experiment`, `Session`, `Intervention` | Record, capture a before-action cut, validate references, restore, fork, and independently roll out. |
| `continuum.execution.LocalStore` | Persist immutable component and evidence objects and append journal events. The local component bound is 8 MiB. |
| `continuum.execution.ProfileRegistry`, `ProfileSpec`, `ProfileBinding` | Declare an allowlisted managed profile and bind trusted constructors at execution time. |
| `resolve_config`, `plan_experiment`, `run_experiment`, `audit_experiment` | Resolve bounded TOML and explicit overrides, preview without dispatch, run one managed source cut, or re-audit its durable state. |
| `continuum.campaign.Campaign`, `CampaignJob`, `CampaignPolicy`, `Attempt` | Admit work and exposure, fence each attempt, persist results, and audit accepted outcomes and settlement. |
| `continuum.analysis` score-design and estimation exports | Read declared cohorts, report missingness and use the estimand matching the sampling design. |

A complete inventory of facade exports is maintained in the declared `__all__` lists for [execution](../../src/continuum/execution/__init__.py), [v1](../../src/continuum/v1.py), [v2](../../src/continuum/v2/__init__.py), [campaign](../../src/continuum/campaign/__init__.py), [remote campaign](../../src/continuum/remote_campaign/__init__.py), [analysis](../../src/continuum/analysis/__init__.py), and [exports](../../src/continuum/exports/__init__.py). Underscored implementation modules are internal. Optional and fixture modules maintain the narrower contracts in the [support matrix](../support-matrix.md).

## One owner per responsibility

| Responsibility | Owner and artifact boundary |
| --- | --- |
| Quiescence, capture, restore, and behavior probe | The execution runtime coordinates participant factories. Each participant declares a versioned slot and capture pattern. |
| Immutable object publication | The selected local artifact store publishes verified bytes. A digest plus size identifies content. Availability, authorization, and fidelity need separate checks. |
| Policy context | The policy factory declares whether and how it restores required context. Execution binds this context and the action/observation prefix to the cut. |
| Lease, exposure, and acceptance | The campaign owns mutable authority. A remote worker uses bounded grants and submits candidate receipts. An expired attempt can settle usage under its own recorded identity. |
| Evaluation and outcome validity | Only the registered evaluator scores frozen terminal components. A score, invalid outcome and failed publication have distinct handling. |
| Viewer, exports, and analysis | Derived readers consume verified evidence and retain lineage and format identity. |

The original fixture facade, generic execution and campaign scheduler solve different layers. The legacy `jobs` CLI owns one fixed comparison. A generic campaign owns its job ledger without replacing per-experiment execution or journals. The portable workspace CAS uses bounded streaming for standalone manifests and bundles, while generic runtime state uses bounded local objects. A manifest-backed participant still requires closure, retention and profile conformance before larger state is advertised. [Storage profile](../architecture/streaming-workspaces.md) · [Campaign recovery](../architecture/local-campaigns.md)

## Formats, configuration and migrations

- Historical v1 artifacts include the report fixture's manifest, hash-linked event ledger, comparison plan, CAS or inline workspace checkpoint, outcomes, and exported records. Use the [v1 reader corpus](../compatibility.md) and migration commands.
- Version 2 `record_kind` and schema identity cover proposals, turns, checkpoint and restore records, evaluator outcomes, lineage, runtime events, and the managed plan. [Record and codec policy](../architecture/v2-contracts.md)
- The campaign journal and the remote protocol use their own identity and versioned records. A coordinator verifies the artifact bundle against a leased job and immutable runtime build identity. [Remote conformance and operations](../architecture/distributed-execution.md)
- Streaming workspace manifests, portable bundles, research exports, allocation receipts, and the detached viewer are each scoped projections. Keep originals and derive a new versioned output when the shape or meaning changes. [Streaming formats](../architecture/streaming-workspaces.md) · [Analysis and export formats](../research/generic-score-analysis.md)
- Managed TOML uses explicit aliases and checked bounds. Unknown settings or unsupported schema versions fail closed. [Configuration and CLI statuses](../experiment-quickstart.md)

## Command families

The installed CLI exposes `doctor`, `demo`, `compare`, `experiment`, `jobs`, and `artifacts`. The Python modules for analysis, research, exports, viewer, native harnesses, container, browser and VM fixtures expose their own help commands and typed limits. The [operations guide](../architecture/implementation.md) covers historical CLI operations. The [public SDK guide](../architecture/public-sdk.md) covers extension setup and the independently tested consumer.
