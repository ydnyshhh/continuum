# Offline canary controller

The controller runs the 12 planned slots for the amended GLM and DeepSeek canary with injected HTTP. Four source slots reserve six requests each. Eight sibling slots reserve three requests each because their four-action budget includes one controller-forced action. The report keeps all 48 request identities and distinguishes unused ones from consumed ones.

## Run and reopen

`OfflineCanaryController` takes an existing campaign, the reviewed plan digest, and a `CanaryExecution` registration for each of the four source samples. Each registration supplies the registered task, the source experiment sharing the campaign store and its injected `PrimeHostedTransport`. Keep the campaign path and the exact private provider ledger paths across restarts. The registered integration and fault tests show the setup with synthetic HTTP responses.

`run_sources()` records eligible before-action cuts and commits source outcomes. `bind_sources()` reconstructs or verifies the sibling bindings from accepted source journals. `run_branches()` rechecks those bindings before claiming siblings. `run()` performs all three operations and returns the report. `audit()` reconstructs decisions, dispositions and admission provenance from stored evidence and does not dispatch.

An accepted immediate submission has no eligible cut. The report retains its score, records the public exclusion and identifies both missing continuations. A source that times out or loses its lease retains its terminal reason. A request marked as dispatched stays counted against the frozen roster while its charge is uncertain. The controller reconciles matching local evidence after expiry before claiming further work.

## Reproduce with a prepared offline environment

```sh
uv run --offline --no-sync python -m pytest -q tests/test_offline_canary_controller.py tests/test_prime_canary_workflow.py tests/test_prime_canary_binding.py
uv run --offline --no-sync python -m pytest -q tests/test_canary_preflight.py tests/test_prime_live_plan.py
uv run --offline --no-sync python -m continuum.research.canary_preflight --plan docs/research/experiments/live-credit-assignment/deepseek-canary/frozen-plan
```

The final command emits a canonical denial report and exits with status 1. Status 2 means the bundle could not be verified. The report retains the proposed $5 ceiling, zero authorized spend and zero effective live concurrency. Use the [verified build binding](build-binding.md) to include offline controller, lock and task evidence in that denial report. This test evidence leaves the canary dispatch and pilot on hold. [Decision and compatibility](../../../../architecture/adr/0053-audit-the-offline-canary-controller.md)
