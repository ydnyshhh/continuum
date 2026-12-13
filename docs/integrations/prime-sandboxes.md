# Run Continuum conformance on Prime Sandboxes

Prime supplies virtual machines and a private TCP network. Continuum owns the
campaign ledger, checkpoint verification, worker admission and result audit.
The same private transport can run on independently managed Linux machines.

## Read-only preflight

Use an SDK environment separate from Continuum's locked development environment.
The provisioning driver uses the installed Prime CLI login and the preflighted
personal wallet. Its local manifest contains private sandbox and network IDs.
Keep it and all TLS material out of Git.

~~~sh
uv venv --python 3.12.11 .verification/prime-sdk
uv pip install --python .verification/prime-sdk/bin/python \
  'prime-sandboxes==0.5.25'
prime --plain --version
prime --plain wallet --limit 1 --output json
prime --plain sandbox list --output json
~~~

On Windows, replace the SDK interpreter path with
~~~text
.verification/prime-sdk/Scripts/python.exe
~~~

The wallet response can include account and billing details. Keep only
redacted balance-coverage and billing evidence outside the private operator
records. Confirm the sandbox-enabled account and sufficient quota before
provisioning. The current published default quota is 4,096 active sandboxes,
4,096 vCPUs, 4,096 GiB memory and 32,768 GiB storage. The wallet and list
commands can confirm access and current usage. They expose no account-specific
quota override or separate promotional credit eligibility. [Sandbox quotas
and pricing](https://docs.primeintellect.ai/sandboxes/overview#limits) ·
[Wallet API](https://docs.primeintellect.ai/api-reference/billing/wallet-balance-%2B-most-recent-billing-rows)

The two-VM plan requests 4 vCPUs, 8 GiB memory and 32 GiB disk per VM for at most
240 minutes. The documented tariff gives a base estimate of **$1.4912**, or
**$2.2368** with one full-duration replacement. These estimates cover VM resource
time. Provider billing remains authoritative. Obtain explicit approval for the
total experiment before running any mutation. The driver admits at most three
VM creations and checks a maximum $5 approval, with support bounded to the
published tariff window. It uses a digest-pinned official Docker Hub Python
image and provisions no paid inference, persistent volumes, private image
builds or Prime snapshots. The provider may prepare a VM image cache on the
first launch. Review the sandbox and billing records during teardown.
[Sandbox tariffs](https://docs.primeintellect.ai/sandboxes/overview#pricing) ·
[Image preparation](https://docs.primeintellect.ai/sandboxes/images#vm-images)

## Deploy, run and tear down

Build the Continuum and detached consumer wheels from the same exact Git archive
using CPython 3.12.11 and the build dependencies in `uv.lock`. The repository's
offline packaging verifier checks clean installs and repeated build hashes.
Keep a Linux x86-64 wheelhouse for the five locked base runtime dependencies.
The experiment driver chooses the CPython 3.12 manylinux wheel or universal
wheel for each dependency and checks its exact size and digest against the lock.
The supplied guest script must come from the same Git archive.

Pass the official Docker Hub Python image by digest and use fresh ignored paths
for the private manifest and result directory. The recorded profile uses
`python:3.12.11-slim-bookworm@sha256:c00fc7b44d844b6da22861ec24af43968a5200eac4ec607b4725d585165d6b49`.

~~~sh
PRIME_PY=.verification/prime-sdk/bin/python
"$PRIME_PY" scripts/run_prime_sandboxes.py run \
  --state .verification/prime-campaign/private-run.json \
  --image "$PINNED_PYTHON_IMAGE" --approved-usd "$APPROVED_USD" \
  -- "$PRIME_PY" scripts/verify_prime_campaign.py \
  --output .verification/prime-campaign/results --revision "$GIT_SHA" \
  --wheel "$CONTINUUM_WHEEL" --fixture-wheel "$DETACHED_CONSUMER_WHEEL" \
  --wheelhouse "$LINUX_WHEELHOUSE" --lock "$ARCHIVED_LOCK" \
  --guest "$ARCHIVED_GUEST_SCRIPT" --stages all
~~~

The driver first runs the 16-job parity and receipt replay gate. It uses the
measured runtime and remaining VM lifetime to plan complete matched scaling
rounds and reserve the fault window. A full round uses 128 jobs at each of 1,
4 and 8 worker threads with cold and warm artifact caches. The warm member
reuses the precise copied input inventory. The 8-thread case uses the same
4-vCPU worker allocation with cooperative threads sharing CPU time. Capacity
verification requires three completed matched rounds, the fault audit, and
sufficient remaining lifetime. Both copies share the original enqueue
timestamps. Warm queue intervals include the preceding cold trial and the time
before warm activation. Use worker throughput, lease-to-commit and transfer
metrics for matched cache comparisons. Keep the per-trial worker, audit and
coordinator timing files if a run ends before all stages.

Add `--faults-first` to `--stages all` to run authenticated network recovery
immediately after Basic. A failed network control stops the run before other
fault injections. On success, the remaining fault controls run before scaling.
The capacity gate still requires three complete matched scaling rounds and
every fault control. The default continues to choose stage order from the
measured runtime and remaining lifetime.

Bootstrap uploads use private staging and publish only after length and SHA-256
verification. A transient management-channel timeout can be reconciled against an
exact staged object. Otherwise the driver can retry that immutable upload in a new
staging directory within the launcher's reserve. This retry has offline fault
conformance. The fifth deployment independently verified successful publishing,
all nine staged asset digests and the installed releases on both original VMs.
On the same coordinator, a synthetic live control injected `UploadTimeoutError`
after a real 2,048-byte partial upload. A fresh private stage uploaded all
4,096 bytes and verified exact publication. [Live installation readback](../architecture/evidence/m26/fifth-install-readback.json) ·
[Offline management controls](../architecture/evidence/m26/fifth-offline-management.json) ·
[Live upload control](../architecture/evidence/m26/fifth-live-upload-control.json)

Each SDK creation is independent and carries a per-run idempotency key.
The script verifies the provider VM flag, resource allocations, image reference
and distinct Linux boot IDs. Distinct boot IDs support the separately booted VM
claim. Physical host placement requires confirmation from Prime.

The script creates one private network with a single rule allowing the worker
tag to initiate TCP connections to the coordinator tag on port **8443**.
It waits for the rule and memberships to sync before launching the driver.
VM egress uses the private sandbox overlay names and address range. The driver
stages the exact wheel, fixtures and credentials over the Prime management API,
then launches Continuum with its authenticated private transport. Public
forwarding and shared volumes are outside this deployment profile. [Private
network and synchronization](https://docs.primeintellect.ai/sandboxes/networks)
· [Egress policy](https://docs.primeintellect.ai/sandboxes/network-isolation)

The driver receives the absolute path in the environment variable shown below.
The manifest records the image and port, network ID and guest records with
role, ID, boot identity, allocation and cleanup status. For an approved
worker-loss trial, invoke the replacement command below while the experiment
is alive. It confirms loss of the first worker, starts one new VM and checks
the synchronized network again. The coordinator and ledger keep their identities.

~~~sh
"$PRIME_PY" scripts/run_prime_sandboxes.py replace-worker \
  --state "$CONTINUUM_PRIME_STATE"
~~~

The launcher attempts cleanup on driver exit, errors and interruption.
After abrupt launcher loss, use the same private manifest to reconcile and
tear down. Keep the manifest until every recorded VM is absent or terminal
and the private network is absent. The provider may retain terminal metadata.
An ambiguous create whose resource cannot yet be identified stays unresolved
until its exact resource or provider disposition can be confirmed.

The revised network recovery control detaches the worker from the existing LAN
and probes the previously resolved private TCP address using the worker's
enrolled mTLS credentials and the expected coordinator hostname. An empty HTTP
404 from the authenticated coordinator confirms end-to-end reachability through a
request that leaves the ledger untouched. The opt-in listener trace links each
successful authenticated probe to the worker's ClientHello digest and HTTP
nonce. The driver takes ordered trace snapshots around the raw TCP diagnostic
and both detached probes. It requires the same listener to remain quiet across
that interval and to accept an independent management-channel loopback probe.
The loopback probe half-closes its write side and accepts either a response byte
or EOF. A TLS listener can emit an alert for the incomplete handshake. The
receiver trace confirms acceptance independently of the raw response.
Each worker observation must show unavailability before any server TLS record.
A connected TLS closure qualifies only with a recorded outgoing ClientHello,
no inbound record, and the independent quiet-listener evidence. Certificate,
protocol and post-handshake errors fail the control. The controller checks
authenticated reachability after synchronized reattachment before releasing
the stale worker attempt. The trace localizes reachability relative to the
observed listener and does not identify internal provider components.
[Offline probe verification](../architecture/evidence/m26/mtls-probe-offline-verification.json) ·
[Prime network membership](https://docs.primeintellect.ai/sandboxes/networks#managing-networks)

In the fourth deployment, the SDK's `get_background_job_status` command timed out during
the last warm scaling trial with a configured timeout of 15 seconds. The retained worker and
coordinator records verify 17 scaling trials. The final worker outcome remains
unverified. The live LAN isolation and replacement controls and the capacity
stage did not start. Teardown was independently verified. [Benchmarks](../architecture/evidence/m26/fourth-benchmarks.json) ·
[Polling failure](../architecture/evidence/m26/fourth-scaling-blocker.json) ·
[Teardown](../architecture/evidence/m26/fourth-teardown.json)

The updated waiter retries `CommandTimeoutError` and `APITimeoutError` only
while observing the existing background job. An observation can read both job
status and terminal output. The controller caps the timeout supplied to the SDK
using the remaining time and accepts a completed result only when observed by
the deadline. An SDK call already in progress can exceed its requested timeout
through internal retries. The launcher controls the outer subprocess deadline.
The controller preserves terminal responses and propagates other errors.
The controller submits each background job once. The fifth deployment exercised
the updated waiter through Basic, all 18 scaling trials and six successful fault
controls. An SDK command-stream re-attachment was recorded. Its message carries
no operation type or indication that the controller caught a typed timeout.
[Offline polling verification](../architecture/evidence/m26/fifth-offline-management.json) ·
[Fifth benchmarks](../architecture/evidence/m26/fifth-benchmarks.json)

The fifth deployment confirmed that the replacement worker recovered the
interrupted campaign on a third boot. The LAN control retained successful TCP
probes before detachment and after restoration. No isolated transcript was
retained, so the individual failed probe and stale-result rejection after
reconnection remain unverified. The fault gate stopped the 1,024-job capacity
trial from starting. API readback confirmed all three VMs terminal and the LAN
absent. [Fault audits](../architecture/evidence/m26/fifth-basic-and-faults.json) ·
[Network blocker](../architecture/evidence/m26/fifth-network-blocker.json) ·
[Teardown](../architecture/evidence/m26/fifth-teardown.json)

The sixth deployment exercised `--faults-first` through Basic and the first
network fault. Raw TCP probes connected before, during and after detachment,
and the coordinator loopback listener responded during the control. The worker
received an authenticated 404 before detachment and after reattachment. The
isolated authenticated request returned `tls_transport_error`, leaving the
reason for failure and isolation outcome unverified. The controller stopped
before the other six fault controls, scaling or capacity. Independent API
readback confirmed both VMs terminal and their LAN absent.
[Network blocker](../architecture/evidence/m26/sixth-network-blocker.json) ·
[Benchmarks and stage dispositions](../architecture/evidence/m26/sixth-benchmarks.json) ·
[Teardown](../architecture/evidence/m26/sixth-teardown.json)

The ninth campaign passed live network recovery with the corrected loopback
probe. The original attempt expired during isolation, and the coordinator refused
its stale result after authenticated reattachment. The same deployment passed all
six remaining fault controls, including recovery on a distinct replacement VM.
The first cold scaling cohort on the replacement reached its worker deadline
before producing the required 128 receipts. Capacity did not start.
[Live network proof](../architecture/evidence/m26/ninth-network-proof.json) ·
[Recovery audit](../architecture/evidence/m26/ninth-basic-and-faults.json) ·
[Scaling blocker](../architecture/evidence/m26/ninth-scaling-blocker.json)

After a successful fault-first matrix that replaced the worker, the controller
now runs a separate bounded, cold 16-job calibration on that worker. Scaling
and capacity forecasts use that calibration. A terminal unsuccessful worker can
leave `*-worker-partial.stdout` and `*-worker-partial.jsonl` in the private output
for diagnosis, with a typed status in the trial record. These files carry no
completed audit. The follow-up is verified offline.

~~~sh
"$PRIME_PY" scripts/run_prime_sandboxes.py teardown \
  --state .verification/prime-campaign/private-run.json
~~~

Check the run's resources and wallet charges independently through the Prime API
after cleanup. Verify storage and image inventory against the preflight and
report pending billing rows without assuming the estimate was the charge.
Keep confirmed cleanup and cost evidence alongside the exact wheel digest,
Git revision, SDK version and remote results. [Sandbox deletion and
retained state](https://docs.primeintellect.ai/sandboxes/lifecycle#delete)
