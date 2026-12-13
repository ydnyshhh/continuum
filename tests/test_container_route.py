import os
import subprocess
import sys
from collections import Counter
from dataclasses import dataclass
from pathlib import Path

import pytest
from pydantic import ValidationError

from continuum.backends.container import AMD64_MANIFEST, IMAGE, PinnedContainerImage
from continuum.backends.container_route import (
    PROFILE,
    RouteSandbox,
    _FrozenEvaluator,
    _Workspace,
    register_route_profile,
)
from continuum.core.errors import ArtifactIntegrityError, RestoreMismatchError
from continuum.execution import (
    CheckpointManifest,
    Deadline,
    ExecutionConfig,
    Experiment,
    FrozenState,
    Intervention,
    LocalStore,
    Outcome,
    ParticipantFactory,
    ProfileRegistry,
    ResolvedConfig,
    RestoreReceipt,
    audit_experiment,
    run_experiment,
)
from continuum.v2 import Invalid, InvalidReason, Scored, decode_record, encode_record

_LINUX = pytest.mark.skipif(
    sys.platform != "linux" or os.environ.get("CONTINUUM_DOCKER_CONFORMANCE") != "1",
    reason="requires the opt-in local Linux Docker profile with the pinned cached image",
)


def test_image_descriptor_requires_an_immutable_fully_qualified_pin():
    pin = PinnedContainerImage(reference=IMAGE, platform_digest=AMD64_MANIFEST)
    assert pin.platform == "linux/amd64"
    for invalid in (
        "python:3.12",
        "registry.test/tools:latest",
        IMAGE.replace("sha256:", "sha1:"),
        IMAGE.removeprefix("docker.io/"),
    ):
        with pytest.raises(ValidationError, match="digest-pinned"):
            PinnedContainerImage(reference=invalid, platform_digest=AMD64_MANIFEST)
    alternative = PinnedContainerImage(
        reference="registry.test/team/guest@sha256:" + "1" * 64,
        platform_digest="sha256:" + "2" * 64,
    )
    assert alternative != pin


def test_frozen_evaluator_reads_only_verified_declared_files():
    # Independent fixture bytes for both score values, with no sandbox or mutable state.
    inventory = "eyJyaWRnZSI6MTksInZhbGxleSI6N30="
    cases = (
        ("eyJkaXN0YW5jZSI6MTksInJvdXRlIjoicmlkZ2UifQ==", 0.0),
        ("eyJkaXN0YW5jZSI6Nywicm91dGUiOiJ2YWxsZXkifQ==", 1.0),
    )
    evaluator = _FrozenEvaluator()
    for receipt, value in cases:
        state = _Workspace(files={"routes.json": inventory, "selection.json": receipt})
        assert evaluator.score({"route-workspace": encode_record(state)}) == Scored(scalar=value)
    with pytest.raises(RestoreMismatchError):
        evaluator.score({"unexpected": b"{}"})
    with pytest.raises(ArtifactIntegrityError):
        evaluator.score({"route-workspace": b"{}"})
    with pytest.raises(ValidationError, match="receipt does not match"):
        _Workspace(files={"routes.json": inventory, "selection.json": "e30="})


def _pilot_repeats():
    count = int(os.environ.get("CONTINUUM_ROUTE_PILOT_REPEATS", "1"))
    if not 1 <= count <= 30:
        raise ValueError("route pilot repeat count must be between 1 and 30")
    return count


def _assert_torn_down(sandbox: RouteSandbox):
    owned = subprocess.run(
        (
            "docker",
            "--host",
            "unix:///var/run/docker.sock",
            "container",
            "ls",
            "--all",
            "--filter",
            f"label=io.continuum.m10.owner={sandbox.namespace}",
            "--format",
            "{{.ID}}",
        ),
        check=True,
        capture_output=True,
        timeout=20,
    )
    assert owned.stdout == b""


@_LINUX
def test_native_route_branch_recreates_pinned_state_and_scores_from_frozen_files(tmp_path: Path):
    repeats = _pilot_repeats()
    output = tmp_path / "routes"
    with RouteSandbox() as sandbox:
        registry = ProfileRegistry()
        register_route_profile(registry, sandbox)
        report = run_experiment(
            output,
            registry,
            ResolvedConfig(
                config=ExecutionConfig(
                    profile=PROFILE,
                    actions=1,
                    repeats=repeats,
                    arms=("original", "shortest"),
                    timeout_ms=30_000,
                )
            ),
        )
        _assert_torn_down(sandbox)
    assert report == audit_experiment(output)
    assert report.historical.scalar == 0.0
    assert report.n_valid == repeats * 2
    assert report.n_invalid == 0
    assert Counter((outcome.arm, outcome.scalar) for outcome in report.outcomes) == {
        ("original", 0.0): repeats,
        ("shortest", 1.0): repeats,
    }
    store = LocalStore(output)
    manifest = store.get(CheckpointManifest, report.checkpoints[0])
    assert [item.component_id for item in manifest.components] == ["route-workspace"]
    frozen_digests = {}
    for row in report.outcomes:
        outcome = store.get(Outcome, row.reference)
        assert outcome.restore_receipt is not None and outcome.evaluation.terminal is not None
        receipt = store.get(RestoreReceipt, outcome.restore_receipt)
        assert receipt.components == manifest.components
        assert receipt.probes == manifest.probes
        assert receipt.cut == report.checkpoints[0]
        frozen = store.get(FrozenState, outcome.evaluation.terminal.artifact)
        assert [item.component_id for item in frozen.components] == ["route-workspace"]
        frozen_digests.setdefault(row.arm, set()).add(frozen.components[0].artifact.digest)
    assert {len(group) for group in frozen_digests.values()} == {1}
    assert frozen_digests["original"].isdisjoint(frozen_digests["shortest"])


@dataclass(frozen=True, slots=True)
class _DriftedRestore:
    original: ParticipantFactory

    @property
    def slot(self):
        return self.original.slot

    def prepare(self, data: bytes | None, deadline: Deadline, /):
        if data is not None:
            # Recreate real files with an already selected ridge route at a pre-action cut.
            state = decode_record(_Workspace, data)
            changed = {
                **state.files,
                "selection.json": "eyJkaXN0YW5jZSI6MTksInJvdXRlIjoicmlkZ2UifQ==",
            }
            data = encode_record(_Workspace.model_validate({"files": changed}))
        return self.original.prepare(data, deadline)


@_LINUX
def test_native_route_declared_file_drift_rejects_before_action_or_score(tmp_path: Path):
    count = _pilot_repeats() * 2
    store = LocalStore(tmp_path / "route-drift")
    with RouteSandbox() as sandbox:
        registry = ProfileRegistry()
        register_route_profile(registry, sandbox)
        binding = registry.create(PROFILE, tmp_path)
        # The fault adapter leaves the registered slot identity and source bytes intact.
        domain = binding.domain
        (native_factory,) = domain.participants
        domain.participants = (_DriftedRestore(native_factory),)
        experiment = Experiment(store, domain, binding.policy, binding.evaluator)
        with experiment.record(1, timeout=30) as initial:
            cut = initial.capture(initial.propose(timeout=30), timeout=30)
            initial.rollout(timeout=30)
        for replicate in range(count):
            with pytest.raises(RestoreMismatchError, match="restored components or.*probes"):
                experiment.fork(cut, Intervention(kind="original"), replicate=replicate, timeout=30)
        _assert_torn_down(sandbox)

    events = experiment.audit()
    branches = [event for event in events if event.kind == "branch_created"]
    assert len(branches) == count
    for start in branches:
        attempt = [event for event in events if event.lineage == start.lineage]
        assert [event.kind for event in attempt] == [
            "branch_created",
            "failed",
            "outcome",
            "closed",
        ]
        reference = attempt[-2].subject
        assert reference is not None
        result = store.get(Outcome, reference)
        assert isinstance(result.evaluation.result, Invalid)
        assert result.evaluation.result.reason is InvalidReason.INCOMPATIBLE_STATE
        assert result.restore_receipt is None and result.evaluation.terminal is None
