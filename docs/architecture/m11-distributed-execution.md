# M11 distributed execution

The offline fixture runs a durable queue coordinator, artifact service, and logical branch workers as separate processes on one machine. Workers communicate over certificate-verified IPv4 loopback TLS. The output is a normal scheduled Continuum comparison with canonical events, immutable outcome records, leased attempts, and action accounting. An operator can audit it after the services and fixture credentials have been removed.

## Run and audit

Use Python 3.12.11 and a supported local filesystem for the run directory. Place `openssl` on `PATH` for the launcher to create a disposable loopback certificate. The runtime uses the Python standard library for network transport and TLS.

```text
uv sync --locked --offline --python 3.12.11
uv run --offline --no-sync python -m continuum.distributed_fixture --output runs/m11-example --workers 4
uv run --offline --no-sync continuum jobs report --run runs/m11-example
uv run --offline --no-sync pytest -q tests/test_distributed.py tests/test_jobs.py
```

Choose a fresh output directory for each comparison. The default workload admits two repeats per arm. The fixture should produce eight valid continuations, with historical reward 0, original and both controls 0, alternative 1, and tested regret 1. The fixture reserves the two remaining actions before assigning each attempt, settles 16 total actions on a successful run, and performs zero provider calls. Each JSON report includes the experiment ID, arm scores, process IDs, queue and work timings, cache hits, and bytes transferred. The lower-level `python -m continuum.distributed --help` shows the individual coordinator, artifact, and worker entry points. The fixture launcher supervises their lifetime and generates unique worker and server credentials. They are stored in disposable private fixture directories and are never required for later audit.

## Protocol and durability

1. The operator admits a registered logical `report-repair-v1` campaign using the existing scheduler. A worker sends its capability profile to the loopback TLS coordinator. M4 atomically reserves the attempt allowance. The coordinator publishes a dispatch receipt and returns the signed grant with the plan and five checkpoint descriptors.
2. The worker fetches these objects on the separate artifact endpoint. The endpoint verifies the grant, principal, live lease, and read allowlist. Both sides verify size and SHA-256. The worker verifies each schema, the plan/checkpoint relationship, and the reference graph when materializing the bundle. A worker keeps one fixed verified bundle in local scratch. Each branch restore rechecks its declared state, context, and action budget.
3. The worker renews its lease and sends lifecycle updates from the branch runner. The fork uses the scheduler's attempt ID and restores sibling-independent logical state. The terminal is frozen before the registered evaluator runs. Worker evaluation and coordinator verification use the existing trusted fixture evaluator.
4. The worker uploads the outcome, optional restore evidence, and optional terminal to fixed immutable attempt slots on the artifact endpoint. It sends only the outcome descriptor to the coordinator. The coordinator checks the lease, exact rollout and attempt identifiers, canonical staged bytes, and registered outcome invariants. It verifies the terminal score and promotes the content-addressed records before the fenced SQLite result commit. An exact duplicate completion after lost acknowledgement observes the original committed reference and does not charge again.
5. The durable audit reads the retained run directory locally. It verifies the event chain, budget balance, committed result cardinality, raw outcomes, and the scores reproduced from frozen state. Dispatch receipts retain the assigned principal and self-reported capability profile, without the bearer token or grant signature.

If a worker dies before verified settlement, its reservation remains in force until server-side expiry. The next claim expires the lease and moves that worker's full action allowance to unresolved exposure. A retry starts from the original immutable checkpoint and receives a new attempt ID and incremented generation. Signed grants authorize an identity and generation, and live registry state fences mutations and artifact access. Lost-response retry is checked with the exact committed descriptor. An upload racing expiry may leave an immutable staged slot that cannot be promoted by a superseded lease. Operator cancellation stops new admission and live workers observe it at their next lifecycle, action, or heartbeat check.

The client rejects request bodies above the method's size limit before writing to TLS. The server enforces the same bound independently. It sends a rejection before discarding a valid, bounded unread frame and closing the connection. The next valid request can open a fresh connection. An incomplete acknowledgment leaves the request's disposition uncertain. [Protocol decision](adr/0049-reconcile-expiry-and-publish-exclusively.md)

## Verified coverage

The conformance suite launches real subprocesses and sockets, with fresh test certificates. It covers peer certificate rejection, bad worker credentials, crossed worker credentials and grants, altered grants, unsupported worker capabilities, out-of-scope object reads, oversized uploads, unknown upload slots, hash mismatch, and corrupted admitted content. It kills a worker while a persisted lease is active, then verifies its replacement, two unresolved actions, and stale access rejection for both services. It races four authenticated workers against the final two action units while eight jobs remain eligible. Another control cancels a worker between actions and verifies one known charge, zero unresolved exposure, and no scored result. The suite discards a completion acknowledgement after the transaction, checks the idempotent response, then kills the worker and coordinator and verifies the original commit after restart. It also exercises the audited treatment/control outcomes and cache reuse.

- Native Windows 11 build 26300 AMD64, CPython 3.12.11, uv 0.7.15, SQLite 3.47.1, and Python OpenSSL 3.0.16 with OpenSSL CLI 3.3.1. `uv run --offline --no-sync pytest -q tests/test_distributed.py` passed the initial five cases in 34.58 seconds. The combined `pytest -q tests/test_distributed.py tests/test_jobs.py tests/test_cas.py tests/test_offline_run.py` passed 47 cases in 120.33 seconds. A separate `pytest -q tests/test_distributed.py -k running_worker_observes` passed the sixth, live cancellation case in 9.01 seconds. Ruff and strict Pyright passed for the new runtime modules.
- Independent Ubuntu 24.04 WSL2 kernel 6.18.58.1, x86_64, ext4, CPython 3.12.11, uv 0.11.4, and SQLite 3.50.4. `uv run --offline --no-sync pytest -q tests/test_distributed.py tests/test_jobs.py` passed 20 tests in 31.26 seconds. Python used OpenSSL 3.5.4 and certificate generation used OpenSSL 3.0.13.
- `uv build --offline --no-build-isolation --wheel --out-dir dist-m11` built the Ubuntu-tested snapshot. A fresh locked environment synced without dev dependencies or the editable project. Installing the wheel with `uv pip install --offline --no-deps` and running `uv pip check` succeeded. Outside the checkout, `python -I -m continuum.distributed_fixture --output installed --workers 4` reproduced eight valid outcomes, zero duplicates, and tested regret 1.

See [Milestone tracker](milestones.md) for integrated status and prerequisites.

## Scaling measurement

The sweep used Ubuntu 24.04 WSL2 on an AMD Ryzen 7 5800H with 16 logical CPUs. It placed the server run and worker caches on WSL ext4. Each configuration started a fresh campaign, both TLS services, and cold per-worker caches. The OS page cache and host load were uncontrolled. Every run used 128 real logical rollouts, with 32 repeats for each of four arms, 256 settled action units, zero unresolved actions, zero provider calls, and zero duplicate, invalid, or failed jobs. This is one trial per configuration, with no estimate of run-to-run variability.

```bash
for workers in 1 4 16 32; do
  uv run --offline --no-sync python -m continuum.distributed_fixture \
    --output "runs/m11-$workers" --repeats 32 --workers "$workers" > "m11-$workers.json"
done
```

| Workers | Execution seconds | Jobs/s | Job p50/p95/p99 (ms) | Download bytes | Cache hits |
| ---: | ---: | ---: | --- | ---: | ---: |
| 1 | 16.746 | 7.644 | 124.026 / 160.011 / 182.128 | 3,083 | 127 |
| 4 | 9.124 | 14.029 | 196.126 / 545.138 / 863.884 | 12,332 | 124 |
| 16 | 11.372 | 11.256 | 870.833 / 2,970.282 / 4,224.873 | 49,328 | 112 |
| 32 | 7.865 | 16.274 | 1,011.472 / 3,428.218 / 4,082.553 | 98,656 | 96 |

All launched workers received work. Every trial uploaded 307,512 bytes of canonical result bodies. Execution time includes worker process startup and excludes service startup. Per-job latency includes claim, artifact traffic, execution, and commit acknowledgement. The observed throughput varied non-monotonically with concurrency and higher worker counts had higher job tail latency. The sweep records no peak RSS or wire overhead. It covers four 128-rollout campaigns, with the separately measured M4 10,000-job registry workload retained as a different experiment.

[Machine-readable scale evidence](evidence/m11/loopback-scale-ubuntu.json)

## Scope and limitations

- The coordinator and artifact service share a trusted local ext4 or NTFS run directory. Worker processes use scratch outside that run directory. The fixture has no multi-host connection, private network namespace, replication, multi-tenant isolation, or high availability guarantee. On one host account, operating-system permissions do not isolate mutually untrusted processes. The fixture accepts its known Python policy and evaluator, with no downloaded code or arbitrary worker job payloads.
- Transport is restricted to `127.0.0.1` and time-bounded socket inactivity. No public listener, provider endpoint, storage credentials, or deployment is configured. Credentials are synthetic. The packaged launcher starts and reaps its own children within the configured experiment timeout.
- Dispatch permits up to 32 identities and the M4 per-campaign concurrency limit. The registered worker uses one slot. Sharing a bearer token among independent clients is outside the supported contract. Worker capability and locality advertisements are claims by trusted fixture workers. The coordinator confirms software protocol compatibility, and checkpoint reuse is accepted only after local artifact verification.
- The workload has one immutable base. Locality evidence measures repeated use of that verified bundle and actual downloaded payload bytes. There is no heterogeneous worker placement policy, multi-base cache, capacity-aware prefetch, or cross-campaign affinity. Wire totals omit HTTP and TLS overhead.
- Each endpoint bounds active connections, each control request is capped at 16 KiB, and each artifact transfer is capped at 64 KiB. There are at most six input objects and three staged result slots per attempt. The fixed logical fixture has no physical workspace transfer, browser, container, native harness, RAM state, or provider traffic. The fixture uses declared equality during restore. M9's opt-in behavior probes retain their separate serial entry point.
- Submitted worker outputs come from a trusted implementation. The coordinator verifies their provenance and re-evaluates frozen terminal state. This does not attest that a malicious host executed the worker protocol. Network handlers and staged slots are intended for disposable authorized fixtures, with no remote release or hostile client certification.
- Invalid, cancelled, or failed attempts cannot overwrite committed outcomes. Stage slots are retained in the private run until the operator discards the experiment. The launcher removes credentials and worker scratch after its child processes exit. Abrupt launcher or host termination may leave the private fixture directory for owner cleanup.

See [ADR 0026](adr/0026-loopback-workers-and-artifact-service.md) for the transport, storage, and compatibility decisions.
