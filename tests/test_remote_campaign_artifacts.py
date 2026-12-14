"""Detached execution closure and guarded immutable transfer conformance."""

import os
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from io import BytesIO
from pathlib import Path

import pytest

from continuum.execution import (
    ArtifactIntegrityError,
    BranchSpec,
    Deadline,
    Experiment,
    FrozenState,
    Intervention,
    JobCancelled,
    LocalStore,
)
from continuum.execution.records import CheckpointManifest
from continuum.remote_campaign.artifacts import (
    ArtifactCache,
    SourceBundle,
    materialize_attempt,
    materialize_source,
    pack_attempt,
    pack_source,
)
from continuum.v2 import BlobRef, Scored, bytes_identity

_ATTEMPT = "att_" + "32" * 16
_CONSUMER = Path(__file__).parent / "fixtures" / "m19_consumer" / "src"


class Control:
    def __init__(self, timeout: float):
        self.deadline = Deadline.after(timeout)
        self.admissions = 0

    def check(self):
        self.deadline.check()

    def phase(self, _phase):
        self.check()

    def admit_action(self):
        self.admissions += 1


def _domain(profile, path):
    from m19_consumer import runtime_domains as fixture

    if profile == "report":
        domain = fixture.report_domain(path)
        return domain, fixture.report_policy(domain), fixture.REPORT_EVALUATOR
    domain = fixture.schedule_domain()
    return domain, fixture.schedule_policy(domain), fixture.SCHEDULE_EVALUATOR


def _source(path, profile):
    path.mkdir()
    store = LocalStore(path / "records")
    experiment = Experiment(store, *_domain(profile, path / "workspace"))
    with experiment.record(3) as recording:
        if profile == "schedule":
            recording.step(recording.propose())
        cut = recording.capture(recording.propose())
    plan_reference = store.put(
        BranchSpec(
            experiment_id=experiment.experiment_id,
            parent_cut=cut,
            intervention=Intervention(kind="original"),
            policy=experiment.policy_spec.identity,
            evaluator=experiment.evaluator_descriptor.identity,
        )
    )
    source_reference, source = pack_source(store, plan_reference)
    return experiment, source_reference, source


def _copy(cache, store, references):
    for ref in references:
        assert cache.materialize(store, ref)


def _exchange(cache, sender, receiver, refs):
    for ref in refs:
        cache.seed(sender, ref)
    _copy(cache, receiver, refs)


@pytest.fixture
def consumer(monkeypatch):
    monkeypatch.syspath_prepend(str(_CONSUMER))


@pytest.mark.parametrize("profile", ["report", "schedule"])
def test_exact_detached_attempt_matches_local_runtime_and_replays_frozen_evidence(
    tmp_path, consumer, monkeypatch, profile
):
    # Hold execution time steady while comparing the detached and local results.
    monkeypatch.setattr("continuum.execution.protocols.monotonic", lambda: 0.0)
    local, source_ref, packed = _source(tmp_path / "local", profile)
    coordinator_cache = ArtifactCache(tmp_path / "coordinator-cache")
    worker_store = LocalStore(tmp_path / "worker")
    _exchange(coordinator_cache, local.store, worker_store, (source_ref, *packed.objects))
    source = worker_store.get(SourceBundle, source_ref)
    materialize_source(worker_store, source)
    worker = Experiment(
        worker_store,
        *_domain(profile, tmp_path / "worker-workspace"),
        experiment_id=local.experiment_id,
    )
    branch_timeout = 5.0
    control = Control(branch_timeout)
    with worker.fork_plan(source.plan, attempt_id=_ATTEMPT, control=control) as branch:
        actual = branch.rollout()
    outcome_ref = branch.outcome_ref
    assert outcome_ref is not None
    result_ref, result = pack_attempt(worker_store, source_ref, _ATTEMPT, outcome_ref)

    with local.fork(source.cut, Intervention(kind="original"), timeout=branch_timeout) as baseline:
        expected = baseline.rollout(timeout=branch_timeout)
    assert control.admissions > 0
    assert isinstance(actual.evaluation.result, Scored)
    assert actual.evaluation.result == expected.evaluation.result
    assert actual.evaluation.evaluator == expected.evaluation.evaluator
    assert actual.evaluation.terminal is not None
    assert expected.evaluation.terminal is not None
    assert (
        worker_store.get(FrozenState, actual.evaluation.terminal.artifact).components
        == local.store.get(FrozenState, expected.evaluation.terminal.artifact).components
    )
    assert actual.parent_cut == expected.parent_cut == source.cut
    assert actual.restore_receipt == expected.restore_receipt
    assert actual.lineage.attempt_id == _ATTEMPT
    assert actual.lineage.branch_id == source.plan.digest

    verifier = LocalStore(tmp_path / "verifier")
    _copy(coordinator_cache, verifier, (source_ref, *source.objects))
    worker_cache = ArtifactCache(tmp_path / "worker-cache")
    _exchange(worker_cache, worker_store, verifier, (result_ref, *result.objects))
    with pytest.raises(ArtifactIntegrityError, match="differs from the lease"):
        materialize_attempt(verifier, source_ref, result, attempt_id="att_" + "00" * 16)
    broken = result.model_copy(update={"events": (result.events[0], *result.events[2:])})
    with pytest.raises(ArtifactIntegrityError, match="causal digest diverged"):
        materialize_attempt(verifier, source_ref, broken, attempt_id=_ATTEMPT)
    assert verifier.events(local.experiment_id) == ()
    assert materialize_attempt(verifier, source_ref, result, attempt_id=_ATTEMPT) == actual
    assert verifier.events(local.experiment_id) == (*source.events, *result.events)


def test_source_rejects_incomplete_extra_and_changed_journal_even_with_bytes_present(
    tmp_path, consumer
):
    local, source_ref, source = _source(tmp_path / "root", "schedule")
    checked = LocalStore(tmp_path / "checked")
    cache = ArtifactCache(tmp_path / "cache")
    _exchange(cache, local.store, checked, (source_ref, *source.objects))
    checkpoint = local.store.get(CheckpointManifest, source.cut)
    missing = checkpoint.components[0].artifact
    incomplete = source.model_copy(
        update={"objects": tuple(ref for ref in source.objects if ref != missing)}
    )
    extra = checked.put_blob(b"staged but unrelated")
    oversized_scope = source.model_copy(
        update={"objects": tuple(sorted((*source.objects, extra), key=lambda ref: ref.digest))}
    )
    rewritten = source.events[-1].model_copy(update={"previous": "sha256:" + "0" * 64})
    bad_chain = source.model_copy(update={"events": (*source.events[:-1], rewritten)})

    for invalid, reason in (
        (incomplete, "out of its declared transfer scope"),
        (oversized_scope, "exact dependency closure"),
        (bad_chain, "causal digest diverged"),
    ):
        with pytest.raises(ArtifactIntegrityError, match=reason):
            materialize_source(checked, invalid)
        assert checked.events(local.experiment_id) == ()
    materialize_source(checked, source)
    with pytest.raises(ArtifactIntegrityError, match="already has this experiment"):
        materialize_source(checked, source)


def test_interrupted_wrong_or_cancelled_transfer_never_becomes_visible(tmp_path):
    data = b"immutable requirements"
    ref = BlobRef(digest=bytes_identity(data), size=len(data))
    cache = ArtifactCache(tmp_path / "cache")
    worker_store = LocalStore(tmp_path / "worker")

    class Interrupted:
        def __init__(self):
            self.first = True

        def read(self, size):
            if self.first:
                self.first = False
                return b"immutable"
            raise OSError("simulated interruption")

    with pytest.raises(OSError, match="interruption"):
        cache.receive(ref, Interrupted())
    for bad in (data[:-1], b"X" + data[1:], data + b"!"):
        with pytest.raises(ArtifactIntegrityError):
            cache.receive(ref, BytesIO(bad))
        assert not cache.materialize(worker_store, ref)

    class CancelOnEOF(BytesIO):
        cancelled = False

        def read(self, size):
            block = super().read(size)
            if not block:
                self.cancelled = True
            return block

    stream = CancelOnEOF(data)
    with pytest.raises(JobCancelled):
        cache.receive(ref, stream, cancelled=lambda: stream.cancelled)
    assert not cache.materialize(worker_store, ref)

    cache.receive(ref, BytesIO(data))
    assert cache.materialize(worker_store, ref)
    assert worker_store.get_blob(ref) == data
    with cache.open(ref) as retained:
        assert retained.read(ref.size) == data


def test_stream_consumer_does_not_hold_catalog_writer_and_bad_retained_bytes_refuse(tmp_path):
    data = b"read and preserve"
    ref = BlobRef(digest=bytes_identity(data), size=len(data))
    cache_root = tmp_path / "cache"
    cache = ArtifactCache(cache_root)
    cache.receive(ref, BytesIO(data))
    other = b"publish while another consumer sends"
    other_ref = BlobRef(digest=bytes_identity(other), size=len(other))
    with ThreadPoolExecutor(max_workers=1) as pool, cache.open(ref) as source:
        complete = pool.submit(cache.receive, other_ref, BytesIO(other))
        complete.result(timeout=5)
        assert source.read(ref.size) == data
    leaf = ref.digest.removeprefix("sha256:")
    (cache_root / "streaming" / "objects" / "sha256" / leaf[:2] / leaf).write_bytes(b"?" + data[1:])
    with pytest.raises(ArtifactIntegrityError, match="SHA-256"):
        cache.materialize(LocalStore(tmp_path / "destination"), ref)


def _crash_during_download(path):
    result = b"prefix and suffix"
    ref = BlobRef(digest=bytes_identity(result), size=len(result))

    class ProcessExitAfterPartialRead:
        started = False

        def read(self, _size):
            if self.started:
                os._exit(71)
            self.started = True
            return b"prefix"

    ArtifactCache(path).receive(ref, ProcessExitAfterPartialRead())


def test_process_death_leaves_no_visible_transfer_and_exact_retry_succeeds(tmp_path):
    directory = tmp_path / "cache"
    interrupted = subprocess.run(
        [sys.executable, __file__, str(directory)], check=False, timeout=30
    )
    assert interrupted.returncode == 71
    assert list(directory.iterdir()) == []
    result = b"prefix and suffix"
    ref = BlobRef(digest=bytes_identity(result), size=len(result))
    cache = ArtifactCache(directory)
    worker_store = LocalStore(tmp_path / "worker")
    assert not cache.materialize(worker_store, ref)
    cache.receive(ref, BytesIO(result))
    assert cache.materialize(worker_store, ref)
    assert worker_store.get_blob(ref) == result


if __name__ == "__main__":
    _crash_during_download(Path(sys.argv[1]))
