# M10 isolated container fixture

The report fixture restores its declared CSV bytes inside a fresh local Linux container for each typed request. It forks the historical checkpoint into original, alternative and control arms through the serial validation executor. The report evaluator runs on the host over frozen terminal state. The run publishes canonical objects, validation receipts, an event ledger, a report and the runtime isolation evidence after staged verification. [ADR 0025](adr/0025-isolated-container-report-fixture.md)

## Requirements and commands

Run the execution commands on Linux/amd64 with an accessible local Docker Engine Unix socket and cgroup v2. The engine must have the exact image index and its `linux/amd64` manifest cached. The controller uses `--pull=never` and rejects an unavailable or incompatible runtime.

```sh
docker image inspect --platform linux/amd64 --format '{{.Id}}' \
  docker.io/library/python@sha256:2f17fc044b579bab302c2e8054d3a686e2cb9a83de48e70534b94cd8ebbe06a9
uv run --offline --no-sync python -m continuum.container_fixture probe
uv run --offline --no-sync python -m continuum.container_fixture run --output /tmp/continuum-container-run
uv run --offline --no-sync python -m continuum.container_fixture audit --run /tmp/continuum-container-run
```

The platform inspection must print `sha256:44ff437bba879d4941b710a369a8f19266aea34b29002807f0c487fabc9eec9b`. Prepare the cache separately if needed. Choose a fresh run directory. The `audit` command can run on a machine with Continuum and the complete artifact tree, independently of Docker. For a run that needs a recoverable scope, pass `--namespace` with a freshly generated 32-character lowercase hexadecimal value. If the controller dies during Docker startup, pass that same value to `reclaim --namespace` after expiry to remove stranded containers in the run scope. Active commands use automatic Docker and guest teardown.

## Isolation evidence

| Boundary | Verified setting |
| --- | --- |
| Network | Docker `none` and only the loopback interface in the guest |
| Guest process identity | UID/GID 65534, no effective capabilities, no new privileges, seccomp filtering |
| Filesystem | Read-only root, no host mounts, private 64 KiB scratch tmpfs with `nodev`, `nosuid`, `noexec` |
| Resources | 50 ms CPU per 100 ms period, 64 MiB RAM, zero additional swap, 16 PIDs, 1 KiB file size |
| Deadlines | Three-second guest request limit and fifteen-second controller Docker-command deadline by default |
| State | At most 1 KiB per declared input or output CSV and bounded serialized requests and replies |

The controller checks Docker's image and isolation metadata before starting the guest. The guest checks effective Linux isolation and limits before processing a request. Profile, guest evidence and checkpoint backend identity are recorded in the artifact tree. Audit rechecks the comparison receipts, recorded transition anchor, terminal evaluation, ledger bytes and report bytes.

## Conformance and scope

```sh
CONTINUUM_DOCKER_CONFORMANCE=1 uv run --offline --no-sync pytest -q tests/test_container_backend.py
```

Ubuntu 24.04 WSL2, Docker Engine and CLI 29.8.2, cgroup v2 and Python 3.12.11 passed all six tests. The suite covers a full fixture run and offline audit, actual guest and controller deadlines, killed-controller cleanup, expired-scope recovery, sibling isolation, tampered profile evidence and rejection of undeclared paths. The golden run and its subsequent Windows audit reported experiment `exp_c2bd97ab17614628a999700e5c0e1485`, eight valid outcomes, original mean 0, alternative mean 1, control means 0 and 0, and tested regret 1. Windows ran the three portable tests and skipped the three Linux Docker tests. A clean offline wheel installation ran the isolation probe and audited the saved experiment from outside the checkout.

The supported restore boundary is the two declared CSV files and their bytes. The backend uses the packaged report runner and the fixed typed action vocabulary. It requires a trusted local Docker Engine with access granted to its controller. An abrupt controller kill can leave an empty temporary Docker client configuration directory, an unpublished host artifact staging directory, or an unstarted container awaiting scoped reclaim. A Docker Engine outage requires bringing back that engine before scoped reclaim. The saved artifact tree supports independent logical and evaluator audit.

Docker documents the container runtime flags and Linux resource controls. The fixture checks the effective settings separately inside the guest. [Docker runtime flags](https://docs.docker.com/reference/cli/docker/container/run/), [Docker resource constraints](https://docs.docker.com/engine/containers/resource_constraints/)
