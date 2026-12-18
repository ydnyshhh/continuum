"""Explain why the frozen amended canary has no live dispatch authority."""

import argparse
import sys
from pathlib import Path
from typing import Literal

from ..artifacts import check_directory
from ..core.canonical import encode
from ..core.errors import ArtifactIntegrityError, ContinuumError
from ..core.models import Digest, Name, Record, Text, VersionedRecord
from .live_plan import (
    CANARY_MODELS,
    Blocker,
    CanaryPlan,
    CanaryStageSummary,
    ModelId,
    Source,
    verify,
)

REVIEWED_CANARY_PLAN = "sha256:23e93f0f5c442af33cc925b24b35cd0e6958a86382fc2ada325452924090a726"


class LiveRequirement(Record):
    code: Name
    reason: Text
    required_evidence: Text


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


def preflight_live_canary(bundle: Path) -> CanaryPreflight:
    """Verify the independently pinned canary bundle and return a local denial report."""
    bundle = bundle.absolute()
    if bundle.anchor.startswith(("//", "\\\\")):
        raise ArtifactIntegrityError("canary preflight requires a local bundle path")
    check_directory(bundle, create=False)
    plan = verify(bundle, REVIEWED_CANARY_PLAN)
    if not isinstance(plan, CanaryPlan) or plan.stages[0].stage != "canary":
        raise ArtifactIntegrityError("expected the reviewed amended canary stage")
    return CanaryPreflight(
        plan_sha256=REVIEWED_CANARY_PLAN,
        design_sha256=plan.design_sha256,
        catalog_sha256=plan.catalog_sha256,
        slots_sha256=plan.slots_sha256,
        planning_source=plan.source,
        models=CANARY_MODELS,
        stage=plan.stages[0],
        plan_blockers=plan.blockers,
        live_requirements=_LIVE_REQUIREMENTS,
    )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument(
        "--plan", type=Path, required=True, help="path to the reviewed canary bundle"
    )
    args, unknown = parser.parse_known_args(argv)
    if unknown:
        parser.error("expected only --plan and its local bundle path")
    try:
        report = preflight_live_canary(args.plan)
    except (ContinuumError, OSError, ValueError, RecursionError):
        print("Unable to verify the exact reviewed canary bundle.", file=sys.stderr)
        return 2
    print(encode(report).decode("utf-8"))
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
