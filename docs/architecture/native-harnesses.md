# Installed native harness integrations

The optional integrations ship in the Continuum wheel. They use the provisioned vendor CLI binaries and Python's standard library. The executable provenance and the original native reports are retained in the [historical fixture documentation](m7-native-harnesses.md).

| Profile | Pinned executable | Verified boundary |
| --- | --- | --- |
| `codex-app-server` | Codex App Server 0.145.0 Linux AMD64 | T0 normalized observations, T1 public session forks after completed plaintext turns, T2 paired restoration of the declared workspace into independent working directories |
| `claude-code` | Claude Code CLI 2.1.235 Linux AMD64 from `claude-agent-sdk` 0.2.140 | T0 normalized observations and T1 public `--resume --fork-session` with a separate working directory |
| Claude workspace experiment | The same Claude CLI binary | Two forks from a completed source turn each run a canned tool-call and follow-up response. The fork that sees the restored file observes the source bytes. The fork that sees deliberately changed bytes observes the negative control. |

Execution was verified on Ubuntu 24.04.4 LTS AMD64 with WSL2 kernel `6.18.58.1-microsoft-standard-WSL2`, CPython 3.12.11 and uv 0.11.4. Windows runs the evidence reader, compatibility checks and protocol-level tests. Windows native execution, other binary versions and other OS/architecture combinations have no native execution evidence.

The Codex client is limited to completed foreground plaintext cuts. It rejects unowned state, active turns during history capture, tool and approval requests, and unexpected workspace or lineage metadata. The pinned App Server documents experimental dynamic tool registration, active interruption and compaction. They require their own execution profiles, controls and verification. An interrupted status in normalized observations describes an outcome only. [Pinned App Server protocol](https://github.com/openai/codex/blob/rust-v0.145.0/codex-rs/app-server/README.md)

The normal Claude profile disables all tools. The explicit workspace experiment allows only the documented `Read` tool. It checks the exact marker line and terminal empty line returned for one fixed path in each fork. An independent workspace scan compares the whole declared file before and after each run. The experiment uses vendor session forking and Continuum-managed workspace restoration. The vendor file rewind API is a separate boundary with its own tool and session constraints. Tool replacement, session-internal state restoration, live interruption, compaction equivalence and general Claude workspace replay are outside the verified contract. [Claude Code CLI](https://code.claude.com/docs/en/cli-reference), [Claude sessions](https://code.claude.com/docs/en/agent-sdk/sessions), [Claude file checkpointing](https://code.claude.com/docs/en/agent-sdk/file-checkpointing)

## Capability negotiation

```python
from continuum.native_harnesses import native_profile

profile = native_profile("codex-app-server", "0.145.0")
profile.require("observation", "session_fork", "paired_workspace")
```

An unsupported version or requested feature raises `CapabilityError`. Local callers can check the executable's size and digest with `check_native_binary(profile, path)`. This does not execute the binary. The CLI capability command reports static host blockers and whether it checked supplied binary bytes. The actual fixture checks the CLI-reported version after entering the isolated environment.

## Reproduce from an installed wheel

Provision the exact vendor binaries using the paths, sizes and digests from the historical fixture documentation and `capabilities`. Use a Linux AMD64 account with working unprivileged user namespaces, util-linux, iproute2 and the glibc loader for Claude. Build and install from a fresh source tree using the locked offline cache.

```bash
uv sync --locked --offline --no-dev --no-install-project --python 3.12.11
uv build --wheel --offline --out-dir dist
uv pip install --offline --no-deps --python .venv/bin/python dist/*.whl
uv pip check --offline --python .venv/bin/python
```

From a separate directory, point `python` to that environment. Each operation publishes to a fresh output directory. The two audit commands also accept original fixture bundles and run without either executable.

```bash
python -m continuum.native_harnesses capabilities codex-app-server --version 0.145.0 --binary "$codex"
python -m continuum.native_harnesses capabilities claude-code --version 2.1.235 --binary "$claude"
python -m continuum.native_harnesses run codex-app-server --binary "$codex" --output codex-run
python -m continuum.native_harnesses run claude-code --binary "$claude" --output claude-run
python -m continuum.native_harnesses probe-claude-workspace --binary "$claude" --output claude-workspace
python -m continuum.native_harnesses audit codex-app-server --input codex-run
python -m continuum.native_harnesses audit claude-code --input claude-run
```

The published base fixture reports preserve the original schema. The audit reopens canonical observations, verifies the declared lineage, usage and scope of the pinned evidence and reads the Codex workspace manifest and file by digest. The experiment report records distinct source and fork identities, the source and observed workspace identities, file digests, and the bounded request count. Generated identities vary by run. Compare the verified relationships and file digests across reruns. All three runners use a private PID namespace and loopback-only canned model endpoints. No vendor credentials or hosted models are used.

## Recorded evidence

The focused installed-wheel suite passed 86 tests on each host. The wheels built from the same baseline and native overlay were byte-identical after applying Git-equivalent source permissions. The two base runs retained 20 Codex observations and two Claude observations. The Claude workspace experiment used five canned requests and recorded distinct file digests for the restored and changed branches. [Commands, profiles and SHA-256 values](evidence/native-harnesses/local-verification.json)

- [Codex report](evidence/native-harnesses/codex/report.json)
- [Claude report](evidence/native-harnesses/claude/report.json)
- [Claude workspace experiment](evidence/native-harnesses/claude-workspace/report.json)
