"""Verify the public SDK, registry trust boundary, and low-level restore contract."""

import json
from dataclasses import replace
from importlib import import_module
from pathlib import Path

import pytest

from continuum.execution import (
    ArtifactIntegrityError,
    CapabilityError,
    ConfigError,
    Experiment,
    Intervention,
    LocalStore,
    PolicyView,
    ProfileBinding,
    ProfileRegistry,
    audit_experiment,
    plan_experiment,
    resolve_config,
    run_experiment,
)
from continuum.v2 import InvalidReason, PolicyCapability, bytes_identity, record_identity

_PACKAGE = Path(__file__).parent / "fixtures" / "m19_consumer" / "src"


@pytest.fixture
def consumer(monkeypatch):
    monkeypatch.syspath_prepend(str(_PACKAGE))
    return import_module("m19_consumer.managed")


def test_detached_domain_composes_all_managed_operations(consumer, tmp_path):
    consumer.verify_managed(tmp_path)


def test_planning_only_uses_registered_declaration_and_explicit_config(consumer, tmp_path):
    registry = ProfileRegistry()
    spec = consumer.specification()
    calls = []

    def unexpected(workspace):
        calls.append(workspace)
        raise AssertionError("static checks cannot construct the profile")

    registry.register(spec, unexpected)
    assert registry.profiles() == (spec,)
    with pytest.raises(ConfigError, match="already registered"):
        registry.register(spec, unexpected)
    with pytest.raises(ConfigError, match="unregistered"):
        plan_experiment(registry, resolve_config(default_profile="unregistered-secret-name"))
    file = tmp_path / "settings.toml"
    file.write_text(
        'schema_version = 2\nprofile = "external-scheduling"\nactions = 2\n'
        'arms = ["original", "place_late"]\n',
        encoding="utf-8",
    )
    resolved = resolve_config(file, actions=4, repeats=3)
    assert resolved.file_fields == ("actions", "arms", "profile", "schema_version")
    assert resolved.override_fields == ("actions", "repeats")
    plan = plan_experiment(registry, resolved)
    assert (plan.planned_branches, plan.max_action_admissions, plan.provider_calls) == (6, 28, 0)
    assert plan.resolved_digest == record_identity(resolved)
    with pytest.raises(ConfigError, match="managed action limit"):
        plan_experiment(registry, resolve_config(file, actions=1024, repeats=32))
    assert not calls
    assert tuple(tmp_path.iterdir()) == (file,)


@pytest.mark.parametrize(
    "data",
    [
        b'profile = "external-scheduling"\ncredential = "secret-value-4829"\n',
        b'profile = "external-scheduling"\nschema_version = true\n',
        b'profile = "external-scheduling"\narms = ["open"]\n',
        b'profile = "external-scheduling"\narms = ["original", "original"]\n',
        b'profile = "external-scheduling"\nrecord_kind = "execution-settings"\n',
        b"arms = " + b"[" * 4000 + b'"original"' + b"]" * 4000,
        b"x" * 16_385,
    ],
)
def test_configuration_rejects_invalid_and_oversized_without_input_in_error(tmp_path, data):
    config = tmp_path / "settings.toml"
    config.write_bytes(data)
    with pytest.raises(
        ConfigError,
        match="invalid bounded offline settings|invalid bounded offline experiment settings",
    ) as failure:
        resolve_config(config)
    assert "secret-value-4829" not in str(failure.value)


def test_capability_and_constructor_bindings_fail_before_publication(consumer, tmp_path):
    spec = consumer.specification()
    resolved = resolve_config(default_profile=spec.name, repeats=1)
    unsupported = spec.model_copy(
        update={
            "policy": spec.policy.model_copy(
                update={"capabilities": PolicyCapability(checkpoint="unsupported")}
            )
        }
    )
    prohibited = ProfileRegistry()
    prohibited.register(unsupported, consumer.bind_schedule)
    with pytest.raises(CapabilityError, match="does not declare checkpoint"):
        plan_experiment(prohibited, resolved)

    managed = ProfileRegistry()
    mismatched = spec.model_copy(update={"domain": spec.policy.identity})
    managed.register(mismatched, consumer.bind_schedule)
    with pytest.raises(CapabilityError, match="static declaration"):
        run_experiment(tmp_path / "managed", managed, resolved)
    assert not tuple(tmp_path.iterdir())


def test_artifact_validation_and_fresh_restore_never_dispatch_actions(consumer, tmp_path):
    storage = LocalStore(tmp_path)
    binding = consumer.bind_schedule(tmp_path / "workspaces")
    prepared = []
    proposals = []
    delegate_factory = binding.policy

    def create(context):
        prepared.append(context)
        delegate = delegate_factory.build(context)

        class Policy:
            capture_context = staticmethod(delegate.capture_context)
            observe = staticmethod(delegate.observe)
            close = staticmethod(delegate.close)

            def propose(self, view):
                proposals.append(view)
                return delegate.propose(view)

        return Policy()

    experiment = Experiment(
        storage, binding.domain, replace(binding.policy, build=create), binding.evaluator
    )
    with experiment.record(3) as session:
        root = session.lineage
        cut = session.capture(session.propose())
    before = experiment.audit()
    manifest = experiment.validate_checkpoint(cut)
    assert experiment.audit() == before
    assert prepared == [None]
    assert proposals[0].lineage == root
    assert proposals[0].deadline is not None
    assert 0 <= proposals[0].deadline.remaining() <= 5
    assert proposals[0] == PolicyView((), 3)
    assert "lineage" not in repr(proposals[0])
    with experiment.restore(cut) as opened:
        assert opened.lineage.trajectory_id != root.trajectory_id
        assert opened.remaining_actions == manifest.remaining_actions
        assert opened.restore_receipt is not None
    assert len(proposals) == 1
    assert prepared[1] is not None
    assert [event.kind for event in experiment.audit()[len(before) :]] == [
        "branch_created",
        "restore_succeeded",
        "closed",
    ]

    raw = manifest.components[0].artifact.digest.removeprefix("sha256:")
    (tmp_path / "execution" / "objects" / "sha256" / raw[:2] / raw).unlink()
    with pytest.raises(ArtifactIntegrityError, match="read local artifact"):
        experiment.validate_checkpoint(cut)
    assert len(prepared) == 2


def test_managed_restore_failure_keeps_exact_admitted_invalid_outcomes(consumer, tmp_path):
    spec = consumer.specification()

    def failing_restore(workspace):
        base = consumer.bind_schedule(workspace)
        factory = base.domain.participants[0]

        class RestoreFails:
            slot = factory.slot

            def prepare(self, data, deadline):
                if data is not None:
                    raise OSError("synthetic restore fault")
                return factory.prepare(data, deadline)

        domain = replace(base.domain, participants=(RestoreFails(),))
        return ProfileBinding(domain, base.policy, base.evaluator, base.alternatives)

    registry = ProfileRegistry()
    registry.register(spec, failing_restore)
    output = tmp_path / "invalid"
    report = run_experiment(output, registry, resolve_config(default_profile=spec.name, repeats=1))
    assert report.historical.scalar == 1
    assert (report.n_valid, report.n_invalid) == (0, 3)
    assert all(row.scalar is None for row in report.outcomes)
    assert {row.reason for row in report.outcomes} == {InvalidReason.EXECUTION_ERROR}
    assert audit_experiment(output) == report


def test_managed_audit_refuses_corrupt_committed_outcome(consumer, tmp_path):
    consumer.verify_managed(tmp_path)
    output = tmp_path / "run"
    report = audit_experiment(output)
    full = report.outcomes[0].reference.digest.removeprefix("sha256:")
    blob = output / "execution" / "objects" / "sha256" / full[:2] / full
    blob.write_bytes(b"".rjust(blob.stat().st_size, b"0"))
    with pytest.raises(ArtifactIntegrityError, match="blob digest or size mismatch"):
        audit_experiment(output)


def test_managed_manifest_cannot_rewrite_anchored_settings_and_recompute_its_hash(
    consumer, tmp_path
):
    consumer.verify_managed(tmp_path)
    output = tmp_path / "run"
    report = audit_experiment(output)
    events = LocalStore(output).events(report.experiment_id)
    before = [
        event for event in events if event.kind in ("checkpoint", "managed_plan", "action_admitted")
    ]
    assert tuple(event.kind for event in before[:3]) == (
        "checkpoint",
        "managed_plan",
        "action_admitted",
    )

    def canonical(value):
        return json.dumps(value, ensure_ascii=False, separators=(",", ":"), sort_keys=True).encode()

    path = output / "managed-run.json"
    document = json.loads(path.read_bytes())
    resolved = document["plan"]["resolved"]
    resolved["config"]["timeout_ms"] = 120_000
    resolved["file_fields"] = sorted((*resolved["file_fields"], "timeout_ms"))
    document["plan"]["resolved_digest"] = bytes_identity(canonical(resolved))
    path.write_bytes(canonical(document))
    with pytest.raises(ArtifactIntegrityError, match="authoritative plan event"):
        audit_experiment(output)


def test_managed_plan_marker_cannot_follow_branch_creation(consumer, tmp_path):
    storage = LocalStore(tmp_path)
    binding = consumer.bind_schedule(tmp_path / "workspaces")
    experiment = Experiment(storage, binding.domain, binding.policy, binding.evaluator)
    with experiment.record(3) as session:
        cut = session.capture(session.propose())
        with experiment.fork(cut, Intervention(kind="open")):
            pass
        storage.append("managed_plan", session.lineage, subject=storage.put_blob(b"late plan"))
    with pytest.raises(
        ArtifactIntegrityError, match="must bind the first checkpoint before execution"
    ):
        experiment.audit()
