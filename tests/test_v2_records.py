"""Contract tests for neutral envelopes, policy capability and scoring records."""

import ast
import subprocess
import sys
from pathlib import Path
from textwrap import dedent

import pytest
from pydantic import ValidationError

from continuum.v2 import (
    ActionEnvelope,
    BlobRef,
    CapabilityError,
    ComponentRef,
    ConsistencyError,
    Evaluation,
    EvaluatorDescriptor,
    ImplementationRef,
    Invalid,
    InvalidReason,
    MetricDescriptor,
    MetricValue,
    ObservationEnvelope,
    Payload,
    PolicyCapability,
    PolicySpec,
    ScalarDescriptor,
    SchemaRef,
    Scored,
    bytes_identity,
    decode_record,
    encode_record,
    require_observation_for,
    require_policy_checkpoint,
)

_SCHEMA = SchemaRef(namespace="test.example", name="counter", version=1)
_INVOCATION = "inv_" + "a" * 32
_BACKEND = bytes_identity(b"test fixture configuration")
_ID = ImplementationRef(implementation=_SCHEMA, configuration_digest=_BACKEND)
_COMPONENT = ComponentRef(
    component_id="counter",
    schema_ref=_SCHEMA,
    artifact=BlobRef(digest=bytes_identity(b"record"), size=6),
    backend_fingerprint=_BACKEND,
)
_EVALUATOR = EvaluatorDescriptor(
    identity=_ID,
    scalar=ScalarDescriptor(name="score", unit="fraction", direction="maximize", lower=0, upper=1),
    metrics=(
        MetricDescriptor(name="elapsed", unit="ms", direction="minimize", lower=0, required=True),
        MetricDescriptor(name="events", unit="count", direction="maximize", upper=10),
    ),
)
_CHECKPOINTED = PolicySpec(
    identity=_ID,
    capabilities=PolicyCapability(
        checkpoint="checkpointed",
        context_component_id=_COMPONENT.component_id,
        context_schema=_SCHEMA,
        context_backend_fingerprint=_BACKEND,
    ),
)


def _fresh_process(script: str) -> None:
    process = subprocess.run(
        [sys.executable, "-I", "-c", dedent(script)], capture_output=True, text=True, check=False
    )
    assert process.returncode == 0, process.stderr


def test_v2_import_does_not_load_legacy_runtime_or_optional_integrations():
    _fresh_process(
        """
        import sys

        from continuum.v2 import CodecRegistry

        assert CodecRegistry() is not None
        forbidden = (
            "continuum.core.models", "continuum.core.canonical", "continuum.fixture",
            "continuum.backends", "continuum.checkpoints", "continuum.comparison",
            "continuum.runtime", "continuum.v1", "inspect_ai", "playwright", "verifiers",
            "openai",
        )
        leaked = {name for name in sys.modules for prefix in forbidden
                  if name == prefix or name.startswith(prefix + ".")}
        assert not leaked, leaked
        """
    )


def test_v2_source_dependencies_stay_in_the_neutral_layer():
    source = Path(__file__).resolve().parents[1] / "src" / "continuum" / "v2"
    for path in source.glob("*.py"):
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        for node in ast.walk(tree):
            if isinstance(node, ast.ImportFrom) and node.level:
                assert node.level == 1 or (node.level == 2 and node.module == "core.errors"), path
                continue
            if isinstance(node, ast.ImportFrom):
                imports = (node.module or "",)
            elif isinstance(node, ast.Import):
                imports = tuple(alias.name for alias in node.names)
            else:
                continue
            for name in imports:
                root = name.split(".", 1)[0]
                assert root in sys.stdlib_module_names or root == "pydantic", (path, name)


def test_legacy_facade_and_reader_aliases_preserve_the_original_objects():
    _fresh_process(
        """
        from importlib import import_module, metadata

        import continuum

        modules = {
            "Action": ".core.models", "Arm": ".comparison",
            "CaptureRequest": ".core.models", "CheckpointStore": ".checkpoints",
            "Environment": ".core.protocols", "Evaluator": ".core.protocols",
            "Policy": ".core.protocols", "Session": ".runtime",
            "StateBackend": ".core.protocols", "capture": ".checkpoints",
            "create_plan": ".comparison", "execute_plan": ".comparison",
            "restore": ".checkpoints",
        }
        assert continuum.__all__ == list(modules)
        assert set(modules) <= set(dir(continuum))
        assert continuum.__version__ == metadata.version("continuum-counterfactual")
        assert not hasattr(continuum, "unknown_legacy_api")

        from continuum import Action

        star = {}
        exec("from continuum import *", star)
        from continuum import v1

        assert Action is continuum.Action is v1.Action
        for name, module in modules.items():
            original = getattr(import_module(module, "continuum"), name)
            assert star[name] is getattr(continuum, name) is getattr(v1, name) is original
        source = import_module("continuum.core.canonical")
        assert v1.encode is source.encode
        assert v1.decode is source.decode
        assert v1.identity is source.identity
        """
    )


@pytest.mark.parametrize("value", [True, 2.0, "2"])
def test_wire_and_domain_schema_versions_require_exact_integers(value):
    with pytest.raises(ValidationError, match="version must be an integer"):
        SchemaRef(namespace="test.example", name="count", version=value)
    with pytest.raises(ValidationError, match="schema_version must be an integer"):
        ComponentRef.model_validate({**_COMPONENT.model_dump(), "schema_version": value})


def test_envelope_kind_and_invocation_pairing_are_required():
    action_payload = Payload(kind="action", schema_ref=_SCHEMA, json_text='{"value":1}')
    observation_payload = Payload(kind="observation", schema_ref=_SCHEMA, json_text='{"value":2}')
    action = ActionEnvelope(
        invocation_id=_INVOCATION, origin="forced_alternative", payload=action_payload
    )
    observation = ObservationEnvelope(
        invocation_id=_INVOCATION, status="rejected", payload=observation_payload
    )
    require_observation_for(action, observation)
    assert decode_record(ActionEnvelope, encode_record(action)).origin == "forced_alternative"
    assert decode_record(ObservationEnvelope, encode_record(observation)).status == "rejected"
    other = observation.model_copy(update={"invocation_id": "inv_" + "b" * 32})
    with pytest.raises(ConsistencyError, match="invocation IDs differ"):
        require_observation_for(action, other)
    with pytest.raises(ValidationError, match="requires an observation payload"):
        ObservationEnvelope(invocation_id=_INVOCATION, status="error", payload=action_payload)
    with pytest.raises(ValidationError, match="requires an action payload"):
        ActionEnvelope(
            invocation_id=_INVOCATION, origin="policy_selected", payload=observation_payload
        )


def test_checkpoint_capability_absent_or_unsupported_fails_closed():
    with pytest.raises(CapabilityError, match="undeclared"):
        require_policy_checkpoint(None)
    policy = PolicySpec(identity=_ID, capabilities=PolicyCapability(checkpoint="unsupported"))
    with pytest.raises(CapabilityError, match="unsupported"):
        require_policy_checkpoint(policy)
    with pytest.raises(ValidationError, match="requires a context slot"):
        PolicyCapability(checkpoint="checkpointed", context_schema=_SCHEMA)


def test_explicit_statelessness_does_not_enable_sharing_by_default():
    policy = PolicySpec(identity=_ID, capabilities=PolicyCapability(checkpoint="stateless"))
    require_policy_checkpoint(policy)
    with pytest.raises(CapabilityError, match="does not allow sharing"):
        require_policy_checkpoint(policy, sharing=True)
    with pytest.raises(CapabilityError, match="does not accept checkpoint context"):
        require_policy_checkpoint(policy, context=_COMPONENT)
    reusable = PolicySpec(
        identity=_ID,
        capabilities=PolicyCapability(checkpoint="stateless", allow_instance_reuse=True),
    )
    require_policy_checkpoint(reusable, sharing=True)


@pytest.mark.parametrize(
    ("update", "error"),
    [
        ({"component_id": "different-slot"}, "component ID is incompatible"),
        (
            {"schema_ref": SchemaRef(namespace="test.example", name="counter", version=2)},
            "schema is incompatible",
        ),
        (
            {"backend_fingerprint": bytes_identity(b"other configuration")},
            "fingerprint is incompatible",
        ),
    ],
)
def test_checkpointed_policy_refuses_wrong_context_binding(update, error):
    require_policy_checkpoint(_CHECKPOINTED, context=_COMPONENT)
    rebound = _COMPONENT.model_copy(update=update)
    with pytest.raises(CapabilityError, match=error):
        require_policy_checkpoint(_CHECKPOINTED, context=rebound)


def test_checkpointed_policy_requires_a_context_and_fresh_instance():
    with pytest.raises(CapabilityError, match="requires a context component"):
        require_policy_checkpoint(_CHECKPOINTED)
    with pytest.raises(CapabilityError, match="does not allow sharing"):
        require_policy_checkpoint(_CHECKPOINTED, context=_COMPONENT, sharing=True)
    with pytest.raises(ValidationError, match="reuse requires explicit statelessness"):
        PolicyCapability(
            checkpoint="checkpointed",
            context_component_id="counter",
            context_schema=_SCHEMA,
            context_backend_fingerprint=_BACKEND,
            allow_instance_reuse=True,
        )


def test_valid_low_score_and_typed_invalidity_have_distinct_wires():
    failed = Scored(scalar=0.0, success=False, metrics=(MetricValue(name="elapsed", value=0.5),))
    measured = Evaluation(evaluator=_EVALUATOR, terminal=_COMPONENT, result=failed)
    assert decode_record(Evaluation, encode_record(measured)).result == failed
    assert measured.terminal == _COMPONENT

    invalid = Invalid(reason=InvalidReason.EVALUATOR_ERROR, detail="unavailable fixture scorer")
    unavailable = Evaluation(evaluator=_EVALUATOR, terminal=None, result=invalid)
    assert decode_record(Evaluation, encode_record(unavailable)).result == invalid
    assert invalid.model_dump(mode="json") == {
        "kind": "invalid",
        "reason": "evaluator_error",
        "detail": "unavailable fixture scorer",
    }
    with pytest.raises(ValidationError, match="Extra inputs are not permitted"):
        Invalid.model_validate({"reason": InvalidReason.EVALUATOR_ERROR, "scalar": 0.0})


@pytest.mark.parametrize(
    ("terminal", "result", "error"),
    [
        (None, Scored(scalar=0.5), "requires a terminal component"),
        (_COMPONENT, Scored(scalar=1.1), "outside the evaluator bounds"),
        (_COMPONENT, Scored(scalar=0.5), "required metric reading is missing"),
        (
            _COMPONENT,
            Scored(scalar=0.5, metrics=(MetricValue(name="wrong", value=0.5),)),
            "metric is not declared",
        ),
        (
            _COMPONENT,
            Scored(scalar=0.5, metrics=(MetricValue(name="elapsed", value=-0.5),)),
            "metric is outside the evaluator bounds",
        ),
        (
            _COMPONENT,
            Scored(
                scalar=0.5,
                metrics=(
                    MetricValue(name="elapsed", value=0.5),
                    MetricValue(name="elapsed", value=0.75),
                ),
            ),
            "duplicate metric reading",
        ),
    ],
)
def test_evaluation_requires_declared_finite_scores_and_terminal_lineage(terminal, result, error):
    with pytest.raises(ValidationError, match=error):
        Evaluation(evaluator=_EVALUATOR, terminal=terminal, result=result)


@pytest.mark.parametrize("value", [float("nan"), float("inf"), float("-inf"), True])
def test_score_readings_cannot_be_nonfinite_or_boolean(value):
    with pytest.raises(ValidationError):
        Scored(scalar=value)
    with pytest.raises(ValidationError):
        MetricValue(name="elapsed", value=value)
