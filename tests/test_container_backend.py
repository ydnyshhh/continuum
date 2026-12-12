import os
import selectors
import subprocess
import sys
import time
from contextlib import closing
from pathlib import Path
from uuid import uuid4

import pytest

from continuum.backends import container
from continuum.backends.container import (
    AMD64_MANIFEST,
    IMAGE,
    ContainerLimits,
    ContainerProfile,
    DockerReportBackend,
)
from continuum.checkpoints import CheckpointStore, EnvironmentSnapshot
from continuum.container_fixture import (
    ContainerFixtureRun,
    audit_container_fixture,
    run_container_fixture,
)
from continuum.core.canonical import decode, digest, encode
from continuum.core.errors import ArtifactIntegrityError, CapabilityError, ExecutionError
from continuum.core.models import Action, Identity, TreeEntry, WorkspaceFragment
from continuum.validation import read_validated_execution

_REAL_LINUX = pytest.mark.skipif(
    sys.platform != "linux" or os.environ.get("CONTINUUM_DOCKER_CONFORMANCE") != "1",
    reason="requires explicit Linux Docker conformance with the cached pinned fixture image",
)


def test_profile_binds_exact_platform_and_full_source_and_limit_identity() -> None:
    profile = ContainerProfile(
        image=IMAGE,
        amd64_manifest=AMD64_MANIFEST,
        docker_client="29",
        docker_engine="29",
        source_digest=digest(b"approved guest"),
        limits=ContainerLimits(),
    )
    assert decode(ContainerProfile, encode(profile)) == profile
    assert len(profile.backend_identity.name) == len("container-") + 52
    changed = profile.model_copy(update={"docker_engine": "30"})
    assert changed.backend_identity != profile.backend_identity
    other = profile.model_copy(update={"amd64_manifest": digest(b"other image")})
    with pytest.raises(ArtifactIntegrityError):
        decode(ContainerProfile, encode(other))


def test_extra_workspace_files_are_declined_before_any_runtime_operation() -> None:
    fragment = WorkspaceFragment(
        backend=Identity(name="test", version=1),
        entries=(
            TreeEntry(path="grader.py", kind="file", content_b64=""),
            TreeEntry(path="orders.csv", kind="file", content_b64="eA=="),
        ),
    )
    with pytest.raises(CapabilityError, match="only its two declared files"):
        container._fixture_files(fragment)


def test_host_driver_caps_output_and_terminates_expired_processes() -> None:
    with pytest.raises(ExecutionError, match="exceeded its output limit"):
        container._command(
            (sys.executable, "-c", "import sys; sys.stdout.buffer.write(b'x' * 20000)"),
            operation="test output",
            data=b"",
            timeout=5,
            output_limit=32,
        )
    start = time.monotonic()
    with pytest.raises(ExecutionError, match="exceeded its deadline"):
        container._command(
            (sys.executable, "-c", "import time; time.sleep(15)"),
            operation="test deadline",
            data=b"",
            timeout=1,
            output_limit=32,
        )
    assert time.monotonic() - start < 10


def _owned_names(backend: DockerReportBackend, *, running: bool = False) -> list[str]:
    scope = ["--filter", f"label=io.continuum.m10.owner={backend.namespace}"]
    if running:
        scope.extend(("--filter", "status=running"))
    return (
        backend._call(
            "test fixture listing", "container", "ls", "--all", *scope, "--format", "{{.Names}}"
        )
        .decode("ascii")
        .splitlines()
    )


@_REAL_LINUX
def test_pinned_fixture_scores_original_and_alternative_and_audits_frozen_proofs(
    tmp_path: Path,
) -> None:
    output = tmp_path / "m10"
    report = run_container_fixture(output)
    assert report.historical_original_score == 0
    assert report.original_continuation_mean == 0
    assert report.tested_regret == 1
    assert report.n_valid == 8
    assert report.n_invalid == 0
    assert audit_container_fixture(output) == report
    store = CheckpointStore(output)
    manifest = decode(ContainerFixtureRun, store.read_named("container-run.json"))
    validation = read_validated_execution(store, manifest.validation_id)
    assert [result.outcome.reward for result in validation.outcomes] == [0, 0, 1, 1, 0, 0, 0, 0]
    published = store.path_for_checkpoint(report.checkpoint_id).read_bytes()
    checkpoint = store.read_checkpoint(report.checkpoint_id)
    snapshot = store.get(EnvironmentSnapshot, checkpoint.environment).fragment
    with DockerReportBackend(namespace=manifest.execution_namespace) as backend:
        assert backend.isolation_evidence.verified
        assert backend.isolation_evidence.interfaces == ("lo",)
        assert backend.isolation_evidence.workspace_bytes == 65_536
        with (
            closing(backend.restore(snapshot)) as alternative,
            closing(backend.restore(snapshot)) as sibling,
        ):
            alternative.apply(Action(kind="write_report", method="sum"))
            assert alternative.snapshot() != snapshot
            assert sibling.snapshot() == snapshot
        assert not _owned_names(backend)
    assert store.path_for_checkpoint(report.checkpoint_id).read_bytes() == published


@_REAL_LINUX
def test_guest_deadline_and_interrupt_remove_the_active_container() -> None:
    limits = ContainerLimits(fixture_deadline_seconds=6, command_deadline_seconds=12)
    with DockerReportBackend(limits=limits) as backend:
        child_script = (
            "import sys;"
            "from continuum.backends.container import DockerReportBackend, ContainerLimits;"
            "b=DockerReportBackend(namespace=sys.argv[1],"
            "limits=ContainerLimits(fixture_deadline_seconds=6,command_deadline_seconds=12));"
            "print('initialized',flush=True);"
            "b._invoke('timeout_fixture',{});"
        )
        with subprocess.Popen(
            (sys.executable, "-c", child_script, backend.namespace),
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
        ) as child:
            try:
                assert child.stdout is not None
                with selectors.DefaultSelector() as selector:
                    selector.register(child.stdout, selectors.EVENT_READ)
                    assert selector.select(timeout=15)
                    assert child.stdout.readline() == b"initialized\n"
                deadline = time.monotonic() + 12
                active = _owned_names(backend, running=True)
                while not active and time.monotonic() < deadline:
                    time.sleep(0.05)
                    active = _owned_names(backend, running=True)
                assert active
                child.kill()
                child.wait(timeout=5)
            finally:
                if child.poll() is None:
                    child.kill()
                    child.wait(timeout=5)
        deadline = time.monotonic() + 12
        while _owned_names(backend) and time.monotonic() < deadline:
            time.sleep(0.1)
        assert not _owned_names(backend)

    with DockerReportBackend(limits=ContainerLimits(fixture_deadline_seconds=1)) as backend:
        with pytest.raises(ExecutionError, match="guest action failed with status 124"):
            backend._invoke("timeout_fixture", {})
        assert not _owned_names(backend)


@_REAL_LINUX
def test_reclaim_expired_created_container_without_touching_other_namespaces(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    child_script = (
        "import os,sys;"
        "from continuum.backends.container import DockerReportBackend;"
        "DockerReportBackend._verify_created=lambda *args: os._exit(79);"
        "DockerReportBackend(namespace=sys.argv[1]);"
    )
    namespaces = tuple(uuid4().hex for _ in range(2))
    with (
        DockerReportBackend(namespace=namespaces[0]) as first,
        DockerReportBackend(namespace=namespaces[1]) as second,
    ):
        try:
            for namespace in namespaces:
                child = subprocess.run((sys.executable, "-c", child_script, namespace), timeout=25)
                assert child.returncode == 79
            before_first, before_second = _owned_names(first), _owned_names(second)
            assert len(before_first) == len(before_second) == 1
            assert first.reclaim_expired() == 0
            assert _owned_names(first) == before_first
            later = time.time() + 600
            monkeypatch.setattr(container, "time", lambda: later)
            assert first.reclaim_expired() == 1
            assert not _owned_names(first)
            assert _owned_names(second) == before_second
        finally:
            later = time.time() + 600
            monkeypatch.setattr(container, "time", lambda: later)
            first.reclaim_expired()
            second.reclaim_expired()
