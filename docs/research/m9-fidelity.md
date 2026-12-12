# M9 fidelity validation and local R2 pilot

M9 adds an opt-in fidelity requirement for local serial comparisons and historical effect reexecution for the controlled logical fixture. Evidence covers the checkpoint's declared capabilities, environment, visible transcript, remaining action budget and any registered next-transition anchor.

## Run the probes and replay

```powershell
uv run --offline --no-sync continuum demo --offline --backend logical --output runs/m9-logical
uv run --offline --no-sync python -m continuum.validation probe --run runs/m9-logical --output runs/m9-probe
uv run --offline --no-sync python -m continuum.validation replay --run runs/m9-logical --output runs/m9-replay
uv run --offline --no-sync python -m continuum.validation r2 --trials 30 --control-repeats 3 --output runs/m9-r2
```

The `probe` command verifies either serial fixture backend. The `replay` command starts from the committed pre-action checkpoint and supports the serial logical fixture. Supply `--experiment` to check the requested experiment identity. Reports are written to fresh output directories. Exit 3 indicates a reported mismatch, and exit 2 indicates inadmissible input or an integrity failure before a report can be constructed.

The replay inventories its source ledger, then checks requests and receipts in sequence. The recorded-input shim supplies the historical actions. The original policy, evaluator and provider are outside replay execution. The first mismatch identifies the event sequence and expected and observed digests. The final frozen state is checked against the recorded terminal anchor. This records verification evidence for past execution. A later counterfactual action starts a new branch with a new execution identity.

## Require validation before scoring

`plan_for_checkpoint(store, checkpoint_id, transition=...)` freezes declared-state expectations. A `TransitionAnchor` supplies an action, its expected observation and the canonical digest of its post-action `EnvironmentSnapshot`. For the report-repair fixture, `fixture_probe_plan` obtains the anchor from a previously recorded serial history. When those historical records lack the needed observation or state anchor, this helper refuses to derive the transition.

`execute_validated_plan(store, comparison, probes, backend, policy, evaluator, ledger)` runs the normal serial comparison with the additional requirement. Each attempt first executes any behavioral probe on a disposable clone, checks ordinary restore on a validation instance, and then performs a separate treatment restore. The probe takes one local action when a transition is registered. This action is counted in evidence outside the treatment's charged action budget. A failed probe produces an infrastructure-invalid attempt without a reward. A successful probe report records the plan version, expected and observed exact digests, the observed transition, and the validation timestamp. The original schema for `Outcome` remains unchanged.

The returned `ValidatedExecution` is committed under `validations/<execution digest>/manifest.json`. Use `read_validated_execution(store, identity(execution))` to verify the plan, per-attempt evidence and referenced artifacts without invoking the evaluator. Ordinary serial and scheduled execution remain available with their existing formats and restore guarantees.

## Pilot design

The fixture writes a report from three known order quantities. The two measured capture methods are logical serialization and a local workspace file CAS. Each positive trial performs an ordinary restore, checks a behavioral clone against the recorded next transition, and checks a simultaneously restored sibling for contamination. The sibling submits without writing a report, so a leaked probe mutation would appear in its frozen environment.

Each negative-control repetition changes the expected environment, transcript or budget independently, or injects different next-transition state behind the same receipt text. Two other controls remove a committed budget artifact in a disposable copy and request process-memory fidelity. The logical pilot also substitutes a divergent request and verifies its first event location. Raw observations, false acceptance and rejection counts, sibling mismatches, regular-file bytes, and nearest-rank latency percentiles are retained with the two reference runs. `reference_setup_ns` measures the complete reference fixture setup, including capture. Restore-only and probe timings measure their respective calls on fresh instances.

The pilot covers the registered report fixture. Its results apply to the declared local components and registered next action. The behavioral probe measures one step, without making claims about hidden runtime state, external effects or other tasks. The recorded source runs were local and synthetic. The probe and replay paths made zero provider calls.

## Measured pilot

The reference run used Windows 11 build 26300, AMD64, 16 logical CPUs and CPython 3.12.11. `uv run --offline --no-sync python -m continuum.validation r2 --output .verification/m9-r2-verified` used a local filesystem and an uncontrolled filesystem cache. Timings are descriptive nearest-rank percentiles over 30 trials per backend.

| Backend | Positive trials | Negative controls detected | False rejections or sibling mismatches | Restore p50 / p95 / p99 (ms) | Probe p50 / p95 / p99 (ms) |
|---|---:|---:|---:|---|---|
| Logical serialization | 30 / 30 | 18 / 18 | 0 | 14.97 / 18.29 / 19.06 | 31.47 / 38.50 / 42.04 |
| Local workspace file CAS | 30 / 30 | 18 / 18 | 0 | 21.15 / 34.59 / 51.12 | 56.46 / 95.69 / 104.33 |

The logical reference setup took 1.43 s and retained 42,274 regular-file bytes. The workspace setup took 1.12 s and retained 72,420 bytes. Logical replay matched two actions and the terminal anchor in 78.74 ms. The changed request was rejected at event 4 before applying it. These are measurements of the fixture and host. The test does not compare the economic or behavioral cost of the backend types on a broader task population.

## Verification

- `uv run --offline --no-sync pytest -q tests/test_validation.py tests/test_checkpoints.py tests/test_offline_run.py tests/test_jobs.py tests/test_m5.py` passed 73 tests in 62.43 s without skips.
- `ruff check src/continuum/validation src/continuum/comparison.py tests/test_validation.py`, the corresponding Ruff format check, and strict Pyright on the changed runtime modules passed.
- A locally built wheel passed locked offline installation and `uv pip check` in a fresh environment. From outside the source tree, its isolated interpreter passed `python -I -m continuum.validation r2 --trials 2 --control-repeats 1 --output installed-pilot` and `python -I -m continuum.validation replay --run installed-pilot/logical --output installed-replay`. The installed replay verified both actions and the terminal anchor.
