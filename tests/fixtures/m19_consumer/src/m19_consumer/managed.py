"""Run an independent scheduling profile through the installed public SDK."""

from pathlib import Path
from tempfile import TemporaryDirectory
from typing import assert_type

from continuum.execution import (
    ExperimentReport,
    PlanPreview,
    ProfileBinding,
    ProfileRegistry,
    ProfileSpec,
    audit_experiment,
    plan_experiment,
    resolve_config,
    run_experiment,
)

from .runtime_domains import SCHEDULE_EVALUATOR, schedule_domain, schedule_policy
from .scheduling import ScheduleAction


def specification() -> ProfileSpec:
    domain = schedule_domain()
    return ProfileSpec(
        name="external-scheduling",
        domain=domain.identity,
        policy=schedule_policy(domain).spec,
        evaluator=SCHEDULE_EVALUATOR.descriptor,
        components=tuple(factory.slot for factory in domain.participants),
        alternatives=("place_late",),
    )


def bind_schedule(_workspace: Path) -> ProfileBinding:
    domain = schedule_domain()
    late = domain.registry.pack(domain.actions, ScheduleAction(job=0, start_slot=5))
    return ProfileBinding(domain, schedule_policy(domain), SCHEDULE_EVALUATOR, {"place_late": late})


def verify_managed(root: Path) -> None:
    registry = ProfileRegistry()
    registry.register(specification(), bind_schedule)
    path = root / "settings.toml"
    path.write_text(
        'schema_version = 2\nprofile = "external-scheduling"\nactions = 3\nrepeats = 1\n'
        'arms = ["original", "place_late", "open", "no_op"]\n',
        encoding="utf-8",
    )
    resolved = resolve_config(path)
    plan = plan_experiment(registry, resolved)
    assert_type(plan, PlanPreview)
    assert (plan.planned_branches, plan.max_action_admissions, plan.provider_calls) == (4, 15, 0)
    output = root / "run"
    report = run_experiment(output, registry, resolved)
    assert_type(report, ExperimentReport)
    assert report.plan == plan
    assert report.historical.scalar == 1
    assert report.historical.arm is None
    assert (report.n_valid, report.n_invalid) == (4, 0)
    assert {row.arm: row.scalar for row in report.outcomes} == {
        "original": 1,
        "place_late": 0.5,
        "open": 1,
        "no_op": 1,
    }
    assert audit_experiment(output) == report


if __name__ == "__main__":
    with TemporaryDirectory(prefix="continuum-sdk-consumer-") as temporary:
        verify_managed(Path(temporary))
    print("Independent wheel consumer planned, ran and audited its own SDK profile.")
