"""Bind the exact reviewed offline canary roster to one durable local campaign."""

import time
from collections.abc import Callable, Mapping
from pathlib import Path

from ..artifacts import read_bounded_file
from ..core.canonical import decode
from ..core.errors import ArtifactIntegrityError, ConfigError
from ..execution import Deadline
from ..execution.records import CheckpointManifest
from ..research.canary_tasks import CanaryTask
from ..research.live_plan import INPUT_LIMIT, SLOT_LIMIT, CanaryPlan, verify
from ..v2 import ActionEnvelope, BlobRef
from . import _canary
from ._canary import CanaryBinding
from .records import CampaignJob, CampaignPolicy, Usage
from .runtime import PRIME_RUNTIME_IMPLEMENTATION, PRIME_SOURCE_IMPLEMENTATION, PrimeSourcePlan
from .store import Campaign


def create_canary_campaign(
    path: Path,
    *,
    policy: CampaignPolicy,
    plan_root: Path,
    expected_digest: str,
    source_plans: Mapping[str, PrimeSourcePlan],
    clock_ns: Callable[[], int] = time.monotonic_ns,
) -> Campaign:
    """Predeclare the source and deferred branch slots without enabling live transport.

    The trusted offline controller supplies each exact source job's task and policy.
    Source plan keys are the reviewed roster's four source sample identities.
    """
    review = verify(plan_root, expected_digest)
    if not isinstance(review, CanaryPlan) or policy.canary is not None:
        raise ConfigError("offline campaign requires the exact amended canary bundle")
    store = Campaign(path).store
    authority = _canary.CanaryAuthority(
        plan=store.put_blob(read_bounded_file(plan_root / "plan.json", limit=INPUT_LIMIT)),
        slots=store.put_blob(read_bounded_file(plan_root / "slots.jsonl", limit=SLOT_LIMIT)),
    )
    if authority.plan.digest != expected_digest:
        raise ArtifactIntegrityError("reviewed canary plan changed during campaign creation")
    slots = _canary.read_slots(store, authority)
    sources = {slot.source: slot.sample for slot in slots if slot.arm is None}
    if set(source_plans) != set(sources.values()):
        raise ConfigError("supply the four exact reviewed canary source samples")
    references = {
        source: store.put(PrimeSourcePlan.model_validate(source_plans[sample]))
        for source, sample in sources.items()
    }
    jobs = tuple(
        CampaignJob(
            slot=_canary.slot_name(slot.sample),
            plan=store.put(_canary.from_row(slot, references[slot.source])),
            implementation=(
                PRIME_SOURCE_IMPLEMENTATION if slot.arm is None else PRIME_RUNTIME_IMPLEMENTATION
            ),
            allowance=Usage(
                actions=6 if slot.arm is None else 4,
                model_requests=len(slot.request_admissions),
                input_tokens=len(slot.request_admissions) * review.protocol.input_admission_tokens,
                output_tokens=(
                    len(slot.request_admissions)
                    * review.protocol.output_admission_tokens_including_reasoning
                ),
            ),
        )
        for slot in slots
    )
    return Campaign.create(
        path, policy.model_copy(update={"canary": authority}), jobs, clock_ns=clock_ns
    )


def bind_task_canary_source(
    campaign: Campaign,
    source_sample: str,
    *,
    task: CanaryTask,
    cut: BlobRef | None,
) -> CanaryBinding:
    """Bind the registered task's deterministic public alternative for an accepted source cut."""
    authority = campaign.policy().canary
    if authority is None:
        raise ConfigError("task binding needs an offline canary campaign")
    slots = _canary.read_slots(campaign.store, authority)
    plan = decode(CanaryPlan, campaign.store.get_blob(authority.plan))
    root = next((root for root in plan.roots if root.name == task.root), None)
    row = next(
        (row for row in slots if row.sample == source_sample and row.arm is None),
        None,
    )
    if root is None or row is None or root.root_identity() != row.root:
        raise ConfigError("task binding differs from the reviewed source root")
    alternative = None
    if cut is not None:
        manifest = campaign.store.get(CheckpointManifest, cut)
        if (
            manifest.domain != task.domain.identity
            or manifest.evaluator.identity != task.evaluator.descriptor.identity
        ):
            raise ArtifactIntegrityError("cut differs from the registered task and evaluator")
        proposal = campaign.store.get(ActionEnvelope, manifest.proposal)
        alternative = task.first_alternative(proposal.payload, Deadline.after(5))
    return campaign.bind_canary_source(source_sample, cut=cut, alternative=alternative)
