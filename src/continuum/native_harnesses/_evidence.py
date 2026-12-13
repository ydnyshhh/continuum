"""Portable validation of the normalized native fixture reports and declared bytes."""

from pathlib import Path
from typing import Literal

from ..artifacts import ArtifactStore, digest_leaf
from ..cas import WorkspaceManifest
from ..core.canonical import decode, digest, json_bytes
from ..core.errors import ArtifactIntegrityError
from ..core.models import Digest, Record, Reward, VersionedRecord
from ..native import (
    CLAUDE_VERSION,
    CODEX_VERSION,
    ClaudeObservation,
    ClaudeTokenCounts,
    NativeObservation,
    NativeThread,
    NativeTokenCounts,
    NativeTurn,
)
from ._profiles import NativeHarness, native_profile

CODEX_PROMPTS = (
    "CONTINUUM_FIXTURE_SOURCE",
    "CONTINUUM_FIXTURE_ORIGINAL",
    "CONTINUUM_FIXTURE_ALTERNATIVE",
)
CLAUDE_PROMPTS = ("CONTINUUM_CLAUDE_SOURCE", "CONTINUUM_CLAUDE_ALTERNATIVE")
CODEX_ORDERS = b"quantity\n1\n2\n9\n"
ANSWERS = ("total_units,3", "total_units,12")
CODEX_CWDS = ("/work/parent", "/work/original", "/work/alternative")
CLAUDE_CWDS = ("/work/source", "/work/alternative")
_CODEX_USAGE = NativeTokenCounts(
    input_tokens=4,
    cached_input_tokens=0,
    output_tokens=3,
    reasoning_output_tokens=0,
    total_tokens=7,
)
_CLAUDE_USAGE = ClaudeTokenCounts(
    input_tokens=4, output_tokens=3, cache_read_input_tokens=0, cache_creation_input_tokens=0
)


class FixtureBranch(Record):
    thread: NativeThread
    inherited_history: tuple[Digest, ...]
    continued_turn: NativeTurn
    reward: Reward


class CodexFixtureEvidence(VersionedRecord):
    cli_version: Literal["0.145.0"] = CODEX_VERSION
    binary_digest: Digest
    source: NativeThread
    completed_source_turn: NativeTurn
    workspace_digest: Digest
    original: FixtureBranch
    alternative: FixtureBranch
    mock_requests: tuple[tuple[str, ...], ...]
    workspace_byte_isolation: Literal[True] = True
    paid_calls: Literal[0] = 0


class ClaudeFixtureEvidence(VersionedRecord):
    cli_version: Literal["2.1.235"] = CLAUDE_VERSION
    sdk_package_version: Literal["0.2.140"] = "0.2.140"
    binary_digest: Digest
    source: ClaudeObservation
    alternative: ClaudeObservation
    mock_user_history: tuple[tuple[str, ...], ...]
    paid_calls: Literal[0] = 0


class NativeAudit(VersionedRecord):
    """Digests and counts obtained after validating an actual retained bundle."""

    harness: NativeHarness
    cli_version: str
    binary_digest: Digest
    report_digest: Digest
    observations_digest: Digest
    observation_count: int
    workspace_digest: Digest | None


def _decode_events[T: VersionedRecord](
    schema: type[T], payload: bytes, *, limit: int
) -> tuple[T, ...]:
    frames = payload.split(b"\n")
    if frames[-1] or not 1 < len(frames) <= limit + 1:
        raise ArtifactIntegrityError("invalid normalized native observation framing")
    return tuple(decode(schema, frame) for frame in frames[:-1])


def _codex_turn(
    thread: NativeThread,
    turn: NativeTurn,
    events: tuple[NativeObservation, ...],
    prompt: str,
    answer: str,
    scope_turns: int,
) -> tuple[str, str]:
    user_digest = digest(json_bytes([prompt]))
    answer_digest = digest(answer.encode())
    if (
        thread.thread_id != turn.thread_id
        or turn.status != "completed"
        or turn.assistant_digests != (answer_digest,)
        or turn.observed_usage != _CODEX_USAGE
        or tuple(event.kind for event in events)
        != ("turn_started", "item_completed", "item_completed", "token_usage", "turn_completed")
    ):
        raise ArtifactIntegrityError("Codex evidence does not bind its completed turn")
    start, user, assistant, usage, end = events
    if (
        start.status != "inProgress"
        or end.status != "completed"
        or user.item_kind != "userMessage"
        or user.message_digest != user_digest
        or assistant.item_kind != "agentMessage"
        or assistant.message_digest != answer_digest
        or user.item_id == assistant.item_id
        or usage.last_usage != turn.observed_usage
        or usage.total_usage
        != NativeTokenCounts(
            input_tokens=4 * scope_turns,
            cached_input_tokens=0,
            output_tokens=3 * scope_turns,
            reasoning_output_tokens=0,
            total_tokens=7 * scope_turns,
        )
    ):
        raise ArtifactIntegrityError("Codex evidence has a changed visible turn or usage")
    return user_digest, answer_digest


def _codex_workspace(store: ArtifactStore, identity: str) -> None:
    leaf = digest_leaf(identity)
    data = store.read_named("cas", "manifests", "sha256", leaf[:2], leaf, limit=4096)
    if digest(data) != identity:
        raise ArtifactIntegrityError("Codex workspace manifest digest changed")
    workspace = decode(WorkspaceManifest, data)
    if len(workspace.entries) != 1:
        raise ArtifactIntegrityError("Codex workspace must contain one declared file")
    (entry,) = workspace.entries
    if (
        entry.path != "orders.csv"
        or entry.blob is None
        or entry.blob.size != len(CODEX_ORDERS)
        or entry.blob.digest != digest(CODEX_ORDERS)
    ):
        raise ArtifactIntegrityError("Codex workspace manifest lost its declared file")
    leaf = digest_leaf(entry.blob.digest)
    data = store.read_named("objects", "sha256", leaf[:2], leaf, limit=len(CODEX_ORDERS))
    if data != CODEX_ORDERS:
        raise ArtifactIntegrityError("Codex workspace file bytes changed")


def _audit_codex(
    report: CodexFixtureEvidence, events: tuple[NativeObservation, ...], store: ArtifactStore
) -> None:
    source, original, alternative = report.source, report.original, report.alternative
    threads = (source, original.thread, alternative.thread)
    turns = (report.completed_source_turn, original.continued_turn, alternative.continued_turn)
    live_turns = {(turn.thread_id, turn.turn_id) for turn in turns}
    inherited_turns = {(child.thread_id, turns[0].turn_id) for child in threads[1:]}
    source_prompt, original_prompt, alternative_prompt = CODEX_PROMPTS
    if (
        tuple(thread.cwd for thread in threads) != CODEX_CWDS
        or len({thread.thread_id for thread in threads}) != 3
        or len({turn.turn_id for turn in turns}) != 3
        or source.parent_id is not None
        or source.ephemeral
        or any(child.parent_id != source.thread_id or not child.ephemeral for child in threads[1:])
        or report.mock_requests
        != ((source_prompt,), (source_prompt, original_prompt), (source_prompt, alternative_prompt))
        or (original.reward, alternative.reward) != (0, 1)
        or any(event.sequence != index for index, event in enumerate(events))
    ):
        raise ArtifactIntegrityError("Codex evidence does not bind its source and branches")
    starts = tuple(event for event in events if event.kind == "thread_started")
    if tuple((event.thread_id, event.parent_id) for event in starts) != tuple(
        (thread.thread_id, thread.parent_id) for thread in threads
    ) or any(
        (event.thread_id, event.turn_id) not in live_turns
        and not (
            event.kind == "token_usage"
            and (event.thread_id, event.turn_id) in inherited_turns
            and event.last_usage == event.total_usage == _CODEX_USAGE
        )
        for event in events
        if event.kind != "thread_started"
    ):
        raise ArtifactIntegrityError("Codex evidence contains foreign native observations")
    visible: list[tuple[str, str]] = []
    source_completed: int | None = None
    for thread, turn, start, prompt, answer, scope_turns in zip(
        threads, turns, starts, CODEX_PROMPTS, (ANSWERS[0], *ANSWERS), (1, 2, 2), strict=True
    ):
        actual = tuple(
            event
            for event in events
            if event.thread_id == thread.thread_id and event.turn_id == turn.turn_id
        )
        visible.append(_codex_turn(thread, turn, actual, prompt, answer, scope_turns))
        if start.sequence >= actual[0].sequence:
            raise ArtifactIntegrityError("Codex reported a live turn before its thread started")
        if source_completed is None:
            source_completed = actual[-1].sequence
        elif start.sequence <= source_completed:
            raise ArtifactIntegrityError("Codex reported a fork before its source turn completed")
    user_digest, answer_digest = visible[0]
    source_items = [("userMessage", user_digest), ("agentMessage", answer_digest)]
    source_history = digest(json_bytes((turns[0].turn_id, source_items)))
    if original.inherited_history != (source_history,) or alternative.inherited_history != (
        source_history,
    ):
        raise ArtifactIntegrityError("Codex branches do not bind the observed source history")
    _codex_workspace(store, report.workspace_digest)


def _audit_claude(report: ClaudeFixtureEvidence, events: tuple[ClaudeObservation, ...]) -> None:
    if (
        events != (report.source, report.alternative)
        or report.source.session_id == report.alternative.session_id
        or tuple(event.cwd for event in events) != CLAUDE_CWDS
        or tuple(event.assistant_digest for event in events)
        != tuple(digest(answer.encode()) for answer in ANSWERS)
        or any(event.observed_usage != _CLAUDE_USAGE for event in events)
        or report.mock_user_history != ((CLAUDE_PROMPTS[0],), CLAUDE_PROMPTS)
    ):
        raise ArtifactIntegrityError("Claude evidence does not bind its source and fork")


def audit_native_bundle(harness: NativeHarness, root: Path) -> NativeAudit:
    """Revalidate canonical lineage, usage and declared workspace bytes without executing code."""
    profile = native_profile(harness)
    store = ArtifactStore(root)
    report_payload = store.read_named("report.json", limit=16 * 1024)
    observations = store.read_named("observations.jsonl", limit=128 * 1024)
    workspace: str | None = None
    if harness == "codex-app-server":
        report = decode(CodexFixtureEvidence, report_payload)
        codex_events = _decode_events(NativeObservation, observations, limit=32)
        _audit_codex(report, codex_events, store)
        workspace = report.workspace_digest
        count = len(codex_events)
        binary = report.binary_digest
    else:
        claude = decode(ClaudeFixtureEvidence, report_payload)
        claude_events = _decode_events(ClaudeObservation, observations, limit=2)
        _audit_claude(claude, claude_events)
        count = len(claude_events)
        binary = claude.binary_digest
    if binary != profile.binary_digest:
        raise ArtifactIntegrityError("native report has an unknown executable fingerprint")
    return NativeAudit(
        harness=harness,
        cli_version=profile.cli_version,
        binary_digest=binary,
        report_digest=digest(report_payload),
        observations_digest=digest(observations),
        observation_count=count,
        workspace_digest=workspace,
    )
