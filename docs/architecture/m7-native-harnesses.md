# M7 native coding harnesses

Continuum verifies public native session boundaries with the actual vendor executables and canned model responses. Both runners accept pinned Linux AMD64 binaries and create a private filesystem and loopback-only network. Each check uses a disposable synthetic profile and makes zero paid calls.

The wheel now includes the runners, capability negotiation and a portable audit command. [Installed native harness integrations](native-harnesses.md)

| Harness | Verified native tier | Boundary | Additional limits |
| --- | --- | --- | --- |
| Codex App Server 0.145.0 | T0 observations, T1 session forks, T2 paired workspace restoration | Completed foreground turns with visible plain-text messages | Linux AMD64 on Ubuntu 24.04.4 WSL2. The source and both forks are bound to fresh fixture working directories. |
| Claude Code CLI 2.1.235, distributed in `claude-agent-sdk` 0.2.140 | T0 observations and T1 session fork | Completed foreground single-turn `stream-json` sessions using `--resume --fork-session` | Linux AMD64 on the same WSL2 environment. The CLI was exercised directly. Python Agent SDK calls and Claude workspace restoration remain unverified. |

Neither runner advertises arbitrary action replacement, tool-call resubmission, native compaction equivalence, live interrupt/resume, hidden state restoration, portable sessions, or distributed resumption. The fixture turn prompts differ by design and are recorded as continuation inputs. Real provider inference, credentials, tool execution, and billing are outside this evidence. Windows Codex schema generation was checked at 0.145.0 and 0.177.1, and Windows ran the offline parser and protocol tests. Windows execution of native turns and forks remains unverified.

## Provenance and mechanics

`continuum.native.CodexAppServer` is a bounded serial stdio client over a caller-provided transport. It owns identities issued on that connection, requires allowed working directories and validates the returned provider, sandbox, approval setting and fork lineage. A fork requires completed visible history. Its digest projection commits to ordered turn identities, message types and message contents. The client refuses server tool and approval requests. Its normalized `NativeObservation` records exclude raw log frames and store text digests and observed counters. Missing usage remains missing. The compatibility runner establishes the operating-system isolation required for this fixture. [Codex 0.145.0 App Server](https://github.com/openai/codex/blob/rust-v0.145.0/codex-rs/app-server/README.md), [pinned Codex configuration](https://github.com/openai/codex/blob/rust-v0.145.0/codex-rs/core/config.schema.json)

The Codex fixture completes a native parent turn and stores the declared `orders.csv` file tree as an `EnvironmentSnapshot`. It verifies and materializes that snapshot into two independent working directories before issuing native forks. Both continuations inherit the same source prefix. The mock verifies the declared user history in the actual HTTP requests. After both native turns, the fixture verifies the source history, verifies all three file trees, mutates the original arm's copy with an inert host marker, and checks that the parent and alternative still match the snapshot. The original canned answer scores 0 and the alternative canned answer scores 1 against the fixed `total_units,12` oracle. Those scores characterize the fixture plumbing. [Responses streaming events](https://developers.openai.com/api/reference/resources/responses/streaming-events)

`continuum.native.observe_claude_turn` validates the documented initialization, assistant text and terminal result events together. It requires the same canonical session UUID in all three, a matching working directory, the pinned version, default permissions and empty tool and MCP lists. It records the text digest and observed usage counters. The CLI can estimate a monetary amount even for the canned model, so the projection omits cost. The Claude runner verifies a distinct new session UUID, different working directory and a subsequent mock request carrying the parent user prompt, parent assistant answer and new user prompt. It uses a fresh synthetic profile inside the jail and exercises the public CLI flags without reading or editing session files. [Claude Code CLI reference](https://code.claude.com/docs/en/cli-reference), [sessions and forking](https://code.claude.com/docs/en/agent-sdk/sessions), [file checkpoint limits](https://code.claude.com/docs/en/agent-sdk/file-checkpointing)

## Reproduce the real checks

Use unprivileged Linux AMD64 with working user, mount, PID and network namespaces, util-linux (`unshare`), iproute2, a glibc loader for Claude, and locked CPython 3.12.11. The proven environment was Ubuntu 24.04.4 LTS, WSL2 kernel `6.18.58.1-microsoft-standard-WSL2` and uv 0.11.4. Provision the pinned binaries before running the offline check. The fixture runners expect trusted vendor executables and license terms apply to obtaining them.

- Codex executable SHA-256 `a2a05dafaa1acb002a45eaec0a462de5b13694fcfcd7bc43305f14781ce7be14`. The tested copy came from `npm pack @openai/codex@0.145.0-linux-x64`. Its package integrity was checked against `sha512-u8w8LLv3DvsfrDCoswLIemZ0SoNEXyi511WsfFsSiYUazk9qMsB/NtU8N9vhAfN7mZAxLFoMex4v66JjHuZWwA==` before extracting `package/vendor/x86_64-unknown-linux-musl/bin/codex`. [Pinned npm package](https://www.npmjs.com/package/@openai/codex/v/0.145.0-linux-x64)
- Claude executable SHA-256 `bfcf0ae2dbf94b2b6a106074aabf3938b9a10889c3b678e4cb5a00c03274d5d5`. The tested copy came from `claude_agent_sdk/_bundled/claude` after `uv pip install --python <disposable-env>/bin/python claude-agent-sdk==0.2.140` in a separate virtual environment. The package does not add a Continuum runtime dependency. [Pinned SDK package](https://pypi.org/project/claude-agent-sdk/0.2.140/)

```bash
work=$(mktemp -d /tmp/continuum-m7-gate.XXXXXX)
export UV_PROJECT_ENVIRONMENT="$work/venv"
uv sync --locked --offline --no-dev --python 3.12.11
"$work/venv/bin/python" scripts/run_m7_fixture.py \
  --codex-bin .verification/m7-binaries/codex-0.145.0 \
  --output .verification/m7-codex-final
"$work/venv/bin/python" scripts/run_m7_claude_fixture.py \
  --claude-bin .verification/m7-binaries/claude-sdk-0.2.140 \
  --output .verification/m7-claude-final
```

The runners verify binary bytes and version strings inside the private run. They use an empty profile at the same absolute path inside the disposable root and do not consult a host profile. They require the private PID namespace and loopback alone before binding the canned server. Only the local fixture endpoint supplies model responses. Use a fresh output directory on each run. The runners stage and publish the report and redacted observations only on success. The Codex output also contains the verified workspace snapshot in its artifact store. Repeated runs assign new opaque native identities, so compare verified lineage, declared bytes and scores across runs.

- [Codex report](evidence/m7/codex-report.json) and [20 normalized observations](evidence/m7/codex-observations.jsonl). Both child threads held the same source history and used the declared workspace snapshot. Observed usage was 4 input and 3 output tokens per canned turn. The source remained unchanged, and scores were 0 and 1. This checked run took 6.36 seconds. [Workspace manifest](evidence/m7/codex-workspace-manifest.json), [declared file bytes](evidence/m7/codex-orders.csv)
- [Claude report](evidence/m7/claude-report.json) and [two normalized observations](evidence/m7/claude-observations.jsonl). The source and fork reported distinct session identities and observed 4 input and 3 output tokens per canned turn. This checked run took 7.63 seconds.
- The Windows CPython 3.12.11 gate ran `python -m pytest -q tests/test_native.py tests/test_cas.py tests/test_checkpoints.py --basetemp .verification/m7-neighbor-tests` and passed 62 tests in 16.11 seconds. The 34 native tests cover unsupported versions, malformed or oversized frames, unowned sessions, changed fork history, in-flight state, rejected tool or approval requests, interrupted status and missing usage, malformed Claude observations, redaction, and retained evidence integrity. Ruff, strict Pyright and a built wheel integrity check passed.

Cancellation, stale requests, missing usage and permission failures outside the exercised native path are only characterized by the documented contracts and relevant protocol tests. Native compaction, tool-related interruptions and cross-harness context conversion have no compatibility claim.
