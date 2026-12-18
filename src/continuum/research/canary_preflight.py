"""Explain why the frozen amended canary has no live dispatch authority."""

import argparse
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import Literal, Self, cast

from pydantic import SerializerFunctionWrapHandler, model_serializer, model_validator

from ..artifacts import check_directory
from ..core.canonical import encode, identity
from ..core.errors import ArtifactIntegrityError, ContinuumError
from ..core.models import Digest, Name, Record, Text, VersionedRecord
from .canary_build_binding import (
    REVIEWED_CANARY_PLAN as REVIEWED_CANARY_PLAN,
)
from .canary_build_binding import (
    CanaryBuildBinding,
    verify_canary_build,
)
from .live_plan import (
    CANARY_MODELS,
    Blocker,
    CanaryPlan,
    CanaryStageSummary,
    ModelId,
    Source,
    verify,
)


class LiveRequirement(Record):
    code: Name
    reason: Text
    required_evidence: Text


@dataclass(frozen=True, slots=True)
class CanaryBindingInputs:
    """Files needed to check a locally retained offline binding against an external pin."""

    manifest: Path
    expected_digest: str
    build_verification: Path
    wheel: Path
    lockfile: Path
    swg_directory: Path


class OfflineBuildEvidence(Record):
    sha256: Digest
    manifest: CanaryBuildBinding

    @model_validator(mode="after")
    def require_record_identity(self) -> Self:
        if self.sha256 != identity(self.manifest):
            raise ValueError("offline build evidence digest differs from its manifest")
        return self


class CanaryPreflight(VersionedRecord):
    kind: Literal["reviewed-canary-live-preflight"] = "reviewed-canary-live-preflight"
    decision: Literal["denied"] = "denied"
    effective_dispatch_authorized: Literal[False] = False
    effective_concurrency: Literal[0] = 0
    plan_sha256: Digest
    design_sha256: Digest
    catalog_sha256: Digest
    slots_sha256: Digest
    planning_source: Source
    models: tuple[ModelId, ModelId]
    stage: CanaryStageSummary
    plan_blockers: tuple[Blocker, ...]
    live_requirements: tuple[LiveRequirement, ...]
    offline_build_binding: OfflineBuildEvidence | None = None

    @model_serializer(mode="wrap")
    def _serialize_binding(self, serialize: SerializerFunctionWrapHandler) -> dict[str, object]:
        value = cast(dict[str, object], serialize(self))
        if value.get("offline_build_binding") is None:
            value.pop("offline_build_binding", None)
        return value

    @model_validator(mode="after")
    def require_matching_binding(self) -> Self:
        if self.offline_build_binding is not None:
            binding = self.offline_build_binding.manifest
            if (
                binding.plan_sha256,
                binding.design_sha256,
                binding.catalog_sha256,
                binding.slots_sha256,
                binding.planning_source,
            ) != (
                self.plan_sha256,
                self.design_sha256,
                self.catalog_sha256,
                self.slots_sha256,
                self.planning_source,
            ):
                raise ValueError("offline build evidence identifies different frozen plan inputs")
        return self


_LIVE_REQUIREMENTS = (
    LiveRequirement(
        code="reviewed-executable-binding",
        reason="The frozen plan pins the planner and its inputs.",
        required_evidence=(
            "Supply a separately reviewed executable manifest binding this plan, the controller "
            "build, the dependency lock, the task configuration, the selector and the roster."
        ),
    ),
    LiveRequirement(
        code="hosted-catalog-and-inference-write",
        reason="The retained catalog provides historical route, capability and tariff evidence.",
        required_evidence=(
            "Establish current authenticated Hosted route, capabilities and tariff for both "
            "exact models and Inference Write for the matching billing scope."
        ),
    ),
    LiveRequirement(
        code="provider-tool-continuation",
        reason="The offline controller models the provider protocol with injected transport.",
        required_evidence=(
            "Supply provider-confirmed accepted-tool continuation for both models, including "
            "DeepSeek's required reasoning field, within the exact request contract."
        ),
    ),
    LiveRequirement(
        code="verified-billing-envelope",
        reason="The frozen tariff estimate is conditional on prompt and billed output bounds.",
        required_evidence=(
            "Verify the exact serialized prompt and template bounds, all billed output including "
            "reasoning, and fees or equivalent enforceable charge guarantees."
        ),
    ),
    LiveRequirement(
        code="reconciled-prior-exposure",
        reason="The reviewed bundle contains a request roster and a proposed cap.",
        required_evidence=(
            "Reconcile previous charges and unresolved dispatches against the same cumulative "
            "scope and retain proof of sufficient remaining exposure before admission."
        ),
    ),
    LiveRequirement(
        code="authenticated-owner-approval",
        reason="The frozen plan approves zero spend and zero live concurrency.",
        required_evidence=(
            "Supply separate authenticated, unexpired authorization for the verified executable, "
            "exact plan and billing scope within the existing ceiling."
        ),
    ),
)

_BOUND_LIVE_REQUIREMENTS = (
    LiveRequirement(
        code="reviewed-executable-binding",
        reason="The retained offline build, lock and task configuration match the frozen plan.",
        required_evidence=(
            "Independently review the exact executable and its binding for live dispatch."
        ),
    ),
    *_LIVE_REQUIREMENTS[1:],
)


def preflight_live_canary(
    bundle: Path, *, binding: CanaryBindingInputs | None = None
) -> CanaryPreflight:
    """Verify the frozen canary and optional pinned offline build evidence before denial."""
    bundle = bundle.absolute()
    if bundle.anchor.startswith(("//", "\\\\")):
        raise ArtifactIntegrityError("canary preflight requires a local bundle path")
    check_directory(bundle, create=False)
    plan = verify(bundle, REVIEWED_CANARY_PLAN)
    if not isinstance(plan, CanaryPlan) or plan.stages[0].stage != "canary":
        raise ArtifactIntegrityError("expected the reviewed amended canary stage")
    evidence = None
    if binding is not None:
        manifest = verify_canary_build(
            binding.manifest,
            binding.expected_digest,
            plan_root=bundle,
            build_verification=binding.build_verification,
            wheel=binding.wheel,
            lockfile=binding.lockfile,
            swg_directory=binding.swg_directory,
        )
        evidence = OfflineBuildEvidence(sha256=binding.expected_digest, manifest=manifest)
    return CanaryPreflight(
        plan_sha256=REVIEWED_CANARY_PLAN,
        design_sha256=plan.design_sha256,
        catalog_sha256=plan.catalog_sha256,
        slots_sha256=plan.slots_sha256,
        planning_source=plan.source,
        models=CANARY_MODELS,
        stage=plan.stages[0],
        plan_blockers=plan.blockers,
        live_requirements=_BOUND_LIVE_REQUIREMENTS if evidence is not None else _LIVE_REQUIREMENTS,
        offline_build_binding=evidence,
    )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument(
        "--plan", type=Path, required=True, help="path to the reviewed canary bundle"
    )
    parser.add_argument("--binding", type=Path, help="path to the offline build binding")
    parser.add_argument("--binding-sha256", help="independently retained binding SHA-256 pin")
    parser.add_argument("--build-verification", type=Path, help="path to build verification JSON")
    parser.add_argument("--wheel", type=Path, help="path to the retained controller wheel")
    parser.add_argument("--lockfile", type=Path, help="path to the controller dependency lock")
    parser.add_argument("--swg-directory", type=Path, help="path to the registered SWG fixture")
    args, unknown = parser.parse_known_args(argv)
    if unknown:
        parser.error("unexpected preflight arguments")
    binding_options = (
        args.binding,
        args.binding_sha256,
        args.build_verification,
        args.wheel,
        args.lockfile,
        args.swg_directory,
    )
    binding = None
    if any(option is not None for option in binding_options):
        if any(option is None for option in binding_options):
            parser.error("supply all offline build binding inputs together")
        binding = CanaryBindingInputs(*binding_options)
    try:
        report = preflight_live_canary(args.plan, binding=binding)
    except (ContinuumError, OSError, ValueError, RecursionError):
        error = (
            "Unable to verify the exact reviewed canary bundle."
            if binding is None
            else "Unable to verify the reviewed canary bundle and offline build binding."
        )
        print(error, file=sys.stderr)
        return 2
    print(encode(report).decode("utf-8"))
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
