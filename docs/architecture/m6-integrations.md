# M6: Inspect AI and Verifiers

The adapters evaluate a frozen logical report checkpoint with a one-action budget. The source records the inspection and has a pending proposal to count rows. Both adapters resample a method through their SDK. The Continuum scorer applies the sampled action to newly materialized logical state and evaluates its frozen terminal snapshot.

| Adapter | Pinned release | Verified path | Scope boundary |
| --- | --- | --- | --- |
| Inspect AI | 0.3.167 | Public `Task`, solver, scorer, `mockllm/model` and eval logs. Separate Inspect-only exact scoring check. | Declared logical state. Native Inspect checkpoint import and sandbox restoration are outside this scaffold. |
| Verifiers | 0.1.4 | Public `SingleTurnEnv`, evaluation dataset, one rollout and a `Rubric`. The OpenAI client uses an in-process mock transport. | Text completion with one action. Training and provider-backed execution are outside the verified adapter. |

The version guard requires the matching SDK release for each adapter. The Inspect scaffold uses `inspect_ai.solver`, `inspect_ai.scorer`, `inspect_ai.model` and `inspect_ai.log` public interfaces. The Verifiers adapter uses the release's documented dataset and rubric contracts. [Inspect solver documentation](https://inspect.aisi.org.uk/solvers.html) · [Inspect transcript documentation](https://inspect.aisi.org.uk/agent-custom.html#transcripts) · [Verifiers 0.1.4 release documentation](https://pypi.org/project/verifiers/0.1.4/)

## Run the fixture

From a clean checkout, install the extras into an isolated environment. The first sync downloads the locked dependencies. The evaluation then runs offline.

```powershell
$env:UV_PROJECT_ENVIRONMENT = "$PWD/.verification/m6-venv"
uv sync --locked --extra inspect --extra verifiers
$env:INSPECT_DISPLAY = "none"
$env:HF_HUB_OFFLINE = "1"
$env:HF_DATASETS_OFFLINE = "1"
uv run --offline --locked --extra inspect --extra verifiers python -m continuum.integrations --output .verification/m6-fixture
uv run --offline --locked --extra inspect --extra verifiers python -m pytest -q tests/test_m6.py
```

The output directory contains the source comparison, portable open-state artifact bundle, both native Inspect logs and a combined `report.json`. The default sum fixture scores 1. A fresh run with `--method count` scores 0. Each adapter issues one mocked completion per evaluated sample. The Inspect-only baseline issues its own independent mocked completion and evaluates the same sample with Inspect's exact scorer.

## Verification

The focused conformance suite passed all 10 cases on Windows with CPython 3.12.11 and both extras installed. It checks successful and unsuccessful sampled actions with both SDKs, artifact tampering, split leakage, a mismatched restore, and a Verifiers rubric error that must fail the run. The base environment passed four cases and skipped the six SDK-dependent cases. Inspect AI 0.3.167 emitted six upstream retry-configuration deprecation warnings in the extras suite.

A wheel built with `uv build --wheel --offline --no-build-isolation` was installed in a fresh no-dev environment with both locked extras. `python -I -m continuum.integrations --output <fresh-path>` ran from a separate verification working directory with Hugging Face offline settings. Imports resolved from the fresh environment's `site-packages`. The installed package produced the same sample, checkpoint and root identities across both adapters. The Inspect-only, Inspect scaffold and Verifiers scores were 1, with one Verifiers fixture call and training export disabled. `uv lock --check --offline` and `uv pip check` passed.

## Open-state contract

- `export_open_state` validates the source checkpoint and restores it once to obtain declared-equality evidence. It checks that the stored prefix contains the authorized inspection and that the pending source proposal has not been executed.
- `write_taskset` commits an inventory and separate content-addressed split artifacts. `read_taskset` verifies the digests, inventory order, source bindings and split assignment. The explicit source split is supplied by the caller. Root IDs derive from the fixture and immutable order quantities, so sibling cuts cannot cross splits within the same inventory. Group all intended source splits into one inventory to exercise that check.
- Both SDKs receive the original instruction, recorded inspect call and observation, and a final budget instruction. The tool-call identifier is a stable projection label. Scoring provenance and task identifiers stay in framework metadata outside the messages. The evaluator reference and pending proposal stay in the protected task record.
- The sampled action is recorded as `policy_selected`. Training export fails closed because no downstream token-mask and attribution contract has been verified. Training-source partitions are provenance records. The Verifiers adapter loads the explicit evaluation dataset and refuses requests for other samples.
- The terminal score comes from the same Continuum evaluator used for local comparisons. The Verifiers bridge requires a successful frozen-terminal evaluation before it accepts a rubric score. Inspect model events are reread from the native logs with attachments resolved and checked against the authorized prompt.

M6 covers one remaining action with a fixed synthetic objective and binary reward. The visible prefix and frozen terminal describe declared logical state. Full process state, live tools, remote services and arbitrary imported logs fall outside this boundary. [Architecture decision](adr/0023-inspect-and-verifiers.md)
