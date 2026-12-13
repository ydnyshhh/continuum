# Run distributed campaigns on a private network

The remote campaign adapter runs the existing generic execution runtime on enrolled workers. The coordinator uses the campaign ledger on its local filesystem. It owns capacity, jobs, attempt generations, admissions and accepted results. Each worker opens a separate scratch directory and creates its own execution store from authenticated immutable artifacts. The transport uses mutually authenticated TLS with explicit leaf-certificate enrollment. [Architecture decision](adr/0040-coordinator-owned-remote-campaigns.md)

Each worker dispatch thread can reuse one TLS connection across fully drained control and artifact requests. Admission, scoped streaming and per-request deadlines remain separate checks. A failed or interrupted exchange closes the connection and leaves the caller responsible for resolving its outcome. The transport never resends an unacknowledged mutation.

## Lease, effect and result authority

The coordinator issues and expires leases using its own monotonic clock. Workers use local elapsed time to refuse authorization that arrives too late and check again before starting controlled operations. A completed action admission can authorize its one effect. A network partition cannot withdraw an authorization that reached the worker before the effect began. After an ambiguous admission response, the worker abandons that attempt and any committed charge stays in the ledger. The coordinator decides whether to retry under the finite budget and existing provider-exposure rules. [Local campaign guarantees](local-campaigns.md)

The coordinator grants a worker access to the chosen immutable input inventory. The worker restores the cut, verifies its declared bindings and independent probes, and submits a staged result inventory. Transfers to that inventory can stage bytes, while result publication still requires a current lease, a matching action admission count and exact outcome evidence. An exact duplicate completion acknowledges the original durable result. Subsequent transients can leave partial usage with no accepted outcome.

## Artifacts and deterministic lineage

An input bundle contains a branch plan and a bounded, hash-linked source journal ending at a published checkpoint. Its object inventory is the exact typed dependency closure of the journal and plan. It includes proposal and turn records, component and policy-context bytes, and previous cuts in the same root recording. The result bundle carries one closed attempt suffix and the additional objects that its outcome requires. A detached proof store on the coordinator replays both pieces and verifies the branch, restoration, frozen evaluation and accepted attempt identity. The worker suffix remains separate from the coordinator's other journal sequences.

Every transferred object uses its SHA-256 identity and declared byte length. An incomplete transfer stays in temporary scratch. Publication rechecks the whole artifact and reuses the streaming CAS. The transport spools local verified reads so a slow peer does not hold a catalog writer transaction. The bounded profile permits 256 events, 512 distinct objects and 128 MiB of aggregate object bytes per bundle, with at most 8 MiB per individual execution object. Private transport caches and accepted proof objects remain available over the experiment lifetime. Stop all consumers before removing an experiment's cache or state.

Each cold-cache download or staged upload checks the worker's local deadline and renews a due lease before making its authorized request. The coordinator validates the worker's assignment and inventory while preparing a verified download. It requires the committing phase for an upload and checks the lease through verified publication. This removes a separate lease-check round trip per transferred object while preserving the remote authority decisions.

Local and remote branches from the same plan should agree on the deterministic score, exact restored component and probe evidence, and frozen component bytes. Each branch attempt allocates its own lineage and invocation identities. Its frozen history and resulting artifact hashes can differ from the separately executed local control.

## Run the synthetic guest

Use `scripts/run_remote_campaign.py` from detached installations of the Continuum and fixture wheels. `prepare` and `worker` compare installed package bytes to both supplied wheels and use the Continuum wheel digest, revision and packaged lock to identify the runtime. The guest records a digest of Linux's boot identifier. `--boot-id-file` exists for local harnesses that need to supply a test identifier.

1. Run `prepare --root <new-campaign-dir> --wheel <continuum-wheel> --fixture-wheel <consumer-wheel> --revision <git-sha> --jobs 16 --workers 4`. The command records independent local references for the report-repair and scheduling profiles and prepares a persistent campaign. Optional lease, timeout and attempt limits apply to that campaign.
2. Run `serve --root <campaign-dir> --bind <private-address> --port 8443 --server-cert <server-cert> --server-key <server-key> --client-ca <client-trust> --worker-cert <enrolled-cert> --grant-key <grant-key> --ready-file <fresh-ready-file>`. Preserve the campaign directory and grant key across restarts. Repeat `--worker-cert` for other enrolled worker identities. Optional `--timings` appends coordinator transaction acquisition and hold times.
3. Run `worker --host <private-dns-name> --port 8443 --server-ca <server-trust> --client-cert <worker-cert> --client-key <worker-key> --wheel <continuum-wheel> --fixture-wheel <consumer-wheel> --revision <git-sha> --cache <cache-dir> --scratch <scratch-dir> --workers 4 --target 16 --output <new-worker-jsonl>`. Successful attempts append usage-independent timing and transfer diagnostics. `--duplicate-complete` verifies exact acknowledgement replay. A controlled fault harness can wait for a marker from `--barrier` and then release it with the sibling `.release` file. One execution stops at the selected boundary and retains any earlier ledger charges.
4. Run `audit --root <campaign-dir> --grant-key <grant-key> --require-complete --output <new-audit-json>` to reconcile the campaign and compare accepted evidence with the local references. Use `inspect` with `--recover` or `--cancel` for controlled recovery and cancellation. [Prime sandbox deployment](../integrations/prime-sandboxes.md)

The worker reports cache hits and misses, transport byte counts and durations, local source materialization, restoration and branch duration. The coordinator reports queue-to-lease, queue-to-commit and lease-to-commit latency. Cold-start comparisons can use a fresh worker cache. Warm-cache comparisons should reuse the exact immutable input refs, using a copy of the quiescent campaign when trials need fresh ledgers. Cache mode describes the worker's artifact store. Host filesystem caches are outside that switch. A warm copy retains the durable enqueue timestamps from before the cold trial. Its queue intervals include the preceding cold trial and the delay before warm activation. Use worker throughput, lease-to-commit latency and transfer metrics for the cache comparison.

## Conformance scope

During development, two separate processes on one Ubuntu WSL2 host ran the guest through independently installed Continuum and consumer wheels with private loopback TLS. Both domains matched their local controls. Four accepted jobs charged exactly four actions and all four duplicate submissions acknowledged the original result. A second local run halted a worker after its durable action admission, restarted the coordinator and recovered the remaining work. Two jobs reached exact results with three total action admissions and a verified successor generation. These are local conformance observations.

The Windows artifact suite covers exact source and result closure in both domains, incomplete, corrupt and cancelled transfers, and a separate process exiting during transfer. The covered local storage and execution regressions also passed.

Before the fifth deployment, three independent Prime VM pairs each ran a 16-job Basic cohort with verified restoration, frozen evaluation and score parity. The second deployment also verified worker-process loss during restoration, loss after action admission, and loss of a completion acknowledgement. Its provider-rule change failed to establish a TCP interruption. The third deployment stopped at a management upload timeout before Basic. The fourth deployment verified the asset publication and exact installed bytes on both VMs. Bounded upload retry was exercised in offline fault controls. [Milestone verification record](milestones.md) · [Live install](evidence/m26/fourth-install-readback.json) · [Offline upload controls](evidence/m26/fourth-offline-upload-retry.json)

The fourth deployment used one 4-vCPU worker VM and a separate coordinator VM. It reconciled 17 of 18 scaling trials with 128 jobs each. Basic and scaling together accepted 2,192 results with 2,192 charges, zero duplicate accepted results and zero unresolved exposure. The median rates below use complete cold/warm pairs. The controller worker phase includes management polling and has separate preparation and audit timings. [Benchmark readback and quantiles](evidence/m26/fourth-benchmarks.json)

| Worker threads | Matched pairs | Worker cold / warm jobs per second | Controller cold / warm jobs per second | Cold / warm lease-to-commit p95 in seconds |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 3 | 1.032 / 1.173 | 0.997 / 1.140 | 1.345 / 1.274 |
| 4 | 3 | 2.142 / 2.518 | 1.963 / 2.339 | 2.651 / 2.416 |
| 8 | 2 | 1.607 / 1.932 | 1.522 / 1.753 | 7.392 / 5.512 |

The eight completed warm trials downloaded zero bytes. At 8 threads, the median per-trial p95 SQLite writer wait was 51.65 ms cold and 56.72 ms warm. The instrument measures transaction lock acquisition separately from lock hold and queue latency. The local M25 callback benchmark ran on a 16-logical-CPU WSL2 ext4 host with different work and timing boundaries. Its rates are workload context. [Remote measurements](evidence/m26/fourth-benchmarks.json) · [Local worker sweep](evidence/m25/ubuntu-campaign-worker-sweep.json)

A Prime management status poll configured with a 15-second timeout stopped the fourth deployment during the last 8-thread warm trial. The background worker's outcome remains unverified. That deployment did not reach the live fault suite or capacity. Independent readback confirmed both exact VMs terminal and their LAN absent. [Polling failure](evidence/m26/fourth-scaling-blocker.json) · [Teardown](evidence/m26/fourth-teardown.json)

The fifth deployment exercised the revised background job waiter and completed Basic and all 18 scaling trials. The 2,304 scaling results formed nine matched cold/warm pairs on one 4-vCPU worker VM. Median rates use the three complete pairs per thread count. Warm queue intervals use the enqueue record from before the cold trial. [Fifth benchmarks and raw evidence digests](evidence/m26/fifth-benchmarks.json)

| Worker threads | Matched pairs | Worker cold / warm jobs per second | Controller cold / warm jobs per second | Cold / warm lease-to-commit p95 in seconds |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 3 | 1.571 / 1.718 | 1.511 / 1.641 | 0.867 / 0.814 |
| 4 | 3 | 2.512 / 2.026 | 2.325 / 1.911 | 2.188 / 2.811 |
| 8 | 3 | 2.037 / 3.176 | 1.916 / 2.928 | 6.497 / 3.469 |

All nine warm trials downloaded zero bytes. At 8 threads, the median per-trial p95 SQLite writer wait was 35.95 ms cold and 33.41 ms warm. The live upload control used real Prime management transfers and a client-injected timeout on an isolated synthetic asset. It verified retry in a fresh private stage and exact publication of the full bytes. [Benchmark quantiles](evidence/m26/fifth-benchmarks.json) · [Live upload control](evidence/m26/fifth-live-upload-control.json)

Six live fault controls passed, including durable coordinator restart, cancellation and whole-worker-VM replacement. Basic, scaling and the six audited fault cohorts together reconciled 2,330 accepted outcomes, 2,333 charges, two cancellations, zero duplicate accepted results and zero unresolved exposure. The LAN control retained successful TCP probes before detachment and after restoration. Its in-isolation probes did not produce the joint proof of worker TCP denial and a live coordinator listener, so the failing subprobe and stale-result rejection after reconnection remain unverified. This control had no final ledger audit. The fault gate kept the 1,024-job capacity trial from starting. Independent readback confirmed teardown of all three VMs and their network. Physical host placement remains unverified. [Fault audits](evidence/m26/fifth-basic-and-faults.json) · [Network blocker](evidence/m26/fifth-network-blocker.json) · [Teardown](evidence/m26/fifth-teardown.json)

The sixth deployment ran the fail-closed authenticated probe first after Basic. That Basic cohort verified 16 accepted outcomes, 16 charged actions and exact duplicate acknowledgement replay with zero unresolved exposure. The worker's raw socket probes reported a successful TCP connection before, during and after detachment. The coordinator's local listener probe also succeeded during detachment. The authenticated worker probe returned 404 before detachment and after reattachment. During detachment it returned `tls_transport_error`, which leaves the reason for the failed authenticated request unverified. [Network blocker](evidence/m26/sixth-network-blocker.json) · [Benchmarks and Basic audit](evidence/m26/sixth-benchmarks.json)

The isolation gate stayed closed. The network cohort retained neither a final ledger audit nor evidence of stale-result refusal. The explicit ordering stopped before the remaining six faults, worker replacement, scaling and capacity. Independent readback confirmed both exact VMs terminal and the LAN absent. The fifth deployment remains the source of full scaling and whole-worker-VM recovery evidence. [Fault and stage dispositions](evidence/m26/sixth-basic-and-faults.json) · [Independent teardown](evidence/m26/sixth-teardown.json)

The eighth deployment matched the worker's authenticated probes to separate coordinator connections before detachment and after reattachment. Two detached worker ClientHellos received EOF before any inbound TLS record, and the live coordinator listener recorded neither connection. The independent loopback accept and outbound alert identify a separate mismatch between the raw health probe and the TLS server. An offline rehearsal reproduced it and verified the correction. The eighth deployment ended before lease expiry, stale-completion checks and capacity. [Paired trace and stage readback](evidence/m26/eighth-benchmarks.json) · [Offline regression evidence](evidence/m26/eighth-health-probe-offline.json) · [Independent teardown](evidence/m26/eighth-teardown.json)

The ninth deployment passed all seven live fault controls. The authenticated path became unavailable during detachment while the instrumented listener stayed live. The coordinator settled the expired attempt's charge and rejected its stale completion after reattachment. The whole-VM control established a distinct replacement boot and accounted for the lost attempt plus both accepted outcomes. The first scaling trial on that replacement hit its 310-second receipt deadline. This deployment left the 1,024-job capacity stage unstarted. [Network proof](evidence/m26/ninth-network-proof.json) · [Recovery and ledger audit](evidence/m26/ninth-basic-and-faults.json) · [Scaling blocker](evidence/m26/ninth-scaling-blocker.json)

The matched replacement cohorts show that the ninth run spent substantially more time in operations coupled to the coordinator despite identical payload sizes and one TLS handshake per cohort. The archived worker performed a redundant check before each of the 29 transfers in a two-job cold loopback workload. Removing those checks reduced median attempt time by **19.1%** in the Linux WSL2 arm and **15.8%** in the Windows arm with 65 ms of artificial forwarding delay in each direction. Both arms retained two audited outcomes and two durable charges over one connection. These measurements cover the offline test profiles. The cause of the earlier live Prime path delay remains unverified. [Retained live comparison](evidence/m26/replacement-latency-forensics.json) · [Controlled loopback results](evidence/m26/replacement-latency-offline.json)

## Offline capacity rehearsal

The rehearsal runs the 1,024-job synthetic capacity workload on one Linux host. Separate worker and coordinator processes communicate over mutual TLS through a loopback TCP relay. The relay forwards ciphertext and adds 65 ms of delay in each direction. It accepts the eight dispatch connections concurrently. The worker starts with an empty artifact cache. The guest uses 60-second leases and per-attempt deadlines, up to three attempts per job and the existing 3,600-second worker limit. The test creates its own localhost credentials and requires a Linux network namespace with only loopback and no external routes. [Offline runner](../../scripts/run_offline_capacity_rehearsal.py)

Build the pinned inputs from the tested source revision with the cached CPython 3.12.11 toolchain and locked packages. Run these Bash commands from the repository that contains the rehearsal script. The Linux host needs `unshare`, `ip` and the OpenSSL command-line tool. The working directories under `/tmp` retain the evidence for readback.

```sh
set -euo pipefail
umask 077
export UV_PYTHON_DOWNLOADS=never
repo=$(pwd -P)
revision=0026e9cb7635829198bdfcfb6818fbcc0a845f19
archive=$(mktemp -d /tmp/continuum-capacity-source.XXXXXXXX)
bundle=$(mktemp -d /tmp/continuum-capacity-release.XXXXXXXX)
run_parent=$(mktemp -d /tmp/continuum-capacity.XXXXXXXX)
git -C "$repo" archive "$revision" | tar -x -C "$archive"
cd "$archive"
uv sync --locked --offline --python 3.12.11 \
    --extra browser --extra inspect --extra verifiers
mkdir "$bundle/release"
uv build --offline --no-sources --wheel --out-dir "$bundle/release"
(
    cd tests/fixtures/m19_consumer
    uv build --offline --wheel --no-build-isolation \
        --python "$archive/.venv/bin/python" --out-dir "$bundle/release"
)
cp scripts/run_remote_campaign.py uv.lock "$bundle/release/"
printf 'source commit %s\nsource tree %s\n' "$revision" \
    "$(git -C "$repo" rev-parse "$revision^{tree}")" > "$bundle/versions.txt"
unshare -Urn bash -c 'ip link set lo up && exec "$@"' bash \
    "$archive/.venv/bin/python" "$repo/scripts/run_offline_capacity_rehearsal.py" \
    "$bundle/release" "$run_parent/run" "$run_parent/evidence"
```

The guest creates a local reference for each branch and independently reopens the accepted outcomes to check score, restored state, frozen state, lineage and action charges. The rehearsal compares the worker receipts with those audited results and records route counts, transferred bytes, relay delay and local resource samples. The local namespace and shared host define the scope of the measurement.

The rehearsal passed all **1,024 jobs** with one attempt and one charged action per result, eight TLS connections and zero duplicates or unresolved usage. It recorded **7,680 uploads**, each following staging or a prior upload in the same dispatch thread. An independent SQLite and artifact readback corroborated all 1,024 receipts. This verifies the transfer change under the tested synthetic latency and concurrency. [Verified run](evidence/m26/offline-capacity-run.json) · [Independent audit](evidence/m26/offline-capacity-independent-audit.json) · [Transport evidence](evidence/m26/offline-capacity-transport.json)

## Live two-VM capacity verification

The focused run used the original coordinator and worker throughout. It passed Basic and a fresh authenticated network recovery control, then audited 128 cold jobs with eight dispatch threads on the same worker. The measured 42.469 s controller worker phase set the capacity forecast. The stock all-stage entry point retains the full fault matrix and matched scaling sweep. The fifth campaign recorded 18 scaling trials in nine matched cold/warm pairs. The ninth recorded all seven fault controls. [Operator procedure](../integrations/prime-sandboxes.md#recheck-capacity-on-an-authorized-two-vm-lane) · [Ordered measurements](evidence/m26/live-capacity-benchmarks.json)

The 1,024-job cold cohort verified 512 report-repair and 512 scheduling outcomes. The independent audit reconciled one attempt and one charged action per accepted outcome, zero duplicate accepted results, and zero reserved or unresolved usage. The worker used eight TLS connections and measured **411.987 s**, or **2.486 jobs/s**. The controller measured **415.125 s** in its worker phase and **101.594 s** for audit. Coordinator lease-to-commit p95 was **4.891 s**. Provider readback confirmed both original VMs terminal and the private LAN absent. These measurements apply to the trusted synthetic two-VM profile. [Live benchmark metrics](evidence/m26/live-capacity-benchmarks.json) · [Independent audit](evidence/m26/live-capacity-independent-audit.json) · [Teardown](evidence/m26/live-capacity-teardown.json)
