# Continuum design

Continuum captures a declared decision state and runs controlled local comparisons from it. A historical observation, a restore, and a forced continuation have distinct provenance. A score is meaningful only within the frozen experiment protocol.

## Architecture

```mermaid
flowchart LR
    CLI --> Fixture
    Fixture --> Runtime
    Runtime --> Protocols[Core protocols and records]
    Runtime --> State[Backend and session barrier]
    Runtime --> Policy[Scripted policy]
    Runtime --> Store[Local records and workspace CAS]
    Runtime --> Score[Frozen terminal evaluator]
    Store --> Audit[Verified comparison reader]
```

Core defines frozen data and structural protocols. Runtime owns proposal, admission, charging, tool execution and context order. Backends implement a narrow deterministic report environment and its snapshot boundary. A policy receives a read-only view limited to task information, transcript and remaining action budget. An evaluator receives an immutable terminal value. The CLI and fixture assemble these parts. Filesystem work runs as one bounded synchronous transaction, and the initial APIs are synchronous. A future async executor can adapt the entire transaction without blocking its event loop or cancelling in the middle of a commit.

Python 3.12 is the initial compatibility target. Pydantic 2.11.7 validates frozen records and resolved TOML. Standard-library argparse, threading, pathlib and tempfile cover the CLI, locking and local I/O. uv records the exact dependency graph and Hatchling builds the sdist and wheel. Ruff, strict Pyright, pytest and Hypothesis are development tools. This keeps the runtime dependency surface at Pydantic and its locked dependencies. [Pydantic strict mode](https://docs.pydantic.dev/2.11/concepts/strict_mode/) · [uv project lock workflow](https://docs.astral.sh/uv/concepts/projects/sync/) · [Python 3.12 filesystem API](https://docs.python.org/3.12/library/os.html)

## Execution contract

- A session lock serializes proposal, transition, capture and terminal freeze. A nonblocking capture fails if an admitted operation holds the lock. Capture requires an unexecuted proposal and explicit requested components. The runtime records the proposal independently of the authorized prefix.
- State consists of backend fragment and identity, normalized transcript, remaining action budget, terminal flag, declared absence of other scripted state, and frozen policy/evaluator/config identities. The local clock never participates in execution. No external state or randomness enters the reference policy.
- Restore reads and verifies versioned content, allocates fresh state, checks equality by recapture, and binds context and budget before exposing the session. Plain restore invokes neither policy transitions nor tools.
- Forced original and alternative actions are separately labeled external actions. An open control asks the same policy to select again. A legal no-op consumes one action and has no environment effect. Every admitted tool action, including forced actions, consumes one unit. Budget exhaustion freezes a valid terminal state unless an infrastructure error occurred.
- Scoring occurs on a frozen artifact after cleanup. An evaluation or validation error produces an explicit invalid outcome without reward. Fixed rollout identity is derived from experiment, plan, arm and repeat. Each actual attempt has its own identity.
- Immutable file payloads precede their workspace manifests and published roots. A local SQLite catalog tracks reachability from permanent roots and active pins. A completed run publishes once from a sibling stage. The event ledger records one canonical sequence with causal hash links. Audit reopens and verifies artifacts before reconstructing the descriptive comparison. [File content and local reference graph](docs/architecture/adr/0018-file-cas.md)

## Correctness invariants

| Specification | Enforcement at M0–M3 |
|---|---|
| I1, I2, I12 | Canonical content digests, exclusive writes, verified references and staged publication. Restore leaves parent artifacts read-only. |
| I3, I14 | Independent backend state and budget per rollout, fixed plan and verified checkpoint binding. |
| I4, I7, I10, I11 | Stable plan identities, separate attempt IDs, deterministic scoring of frozen state and invalid attempts without scores. |
| I5, I6 | Explicit capability admission, boundary checks, equality evidence and side-effect-free restore. |
| I8, I13 | Explicit transcript and decision attribution. Evaluator inputs and run metadata stay outside the policy view. |
| I9, I15 | Scripted tool-action accounting; no provider calls, no external effects, synchronous cleanup before publication. |
| I16 | Persisted config, protocol, raw outcomes, event ledger, verified artifacts and reproducible report. |

The disk and process are trusted local boundaries. Integrity checks detect corruption and inconsistent references. They provide neither author authentication nor defense against a privileged actor rewriting an entire run. See [implementation boundaries](docs/architecture/limitations.md).
