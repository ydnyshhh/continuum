"""Record two cuts and run an isolated nested branch with the installed SDK."""

import argparse
import json
from pathlib import Path

from m19_consumer.managed import bind_schedule

from continuum.execution import Experiment, Intervention, LocalStore
from continuum.v2 import Scored


def run(output: Path) -> dict[str, int | float]:
    if output.exists():
        raise ValueError("choose a new output directory")
    binding = bind_schedule(output / "workspaces")
    experiment = Experiment(LocalStore(output), binding.domain, binding.policy, binding.evaluator)

    with experiment.record(3) as source:
        proposal = source.propose()
        first_cut = source.capture(proposal)
        source.step(proposal)
        second_cut = source.capture(source.propose())

    alternative = Intervention(kind="alternative", payload=binding.alternatives["place_late"])
    with experiment.fork(first_cut, alternative) as branch:
        branch.step(branch.propose())
        nested_cut = branch.capture(branch.propose())

    first = experiment.validate_checkpoint(first_cut)
    second = experiment.validate_checkpoint(second_cut)
    nested = experiment.validate_checkpoint(nested_cut)
    if first_cut == second_cut or first.lineage != second.lineage or nested.parent_cut != first_cut:
        raise RuntimeError("unexpected cut lineage")

    with experiment.fork(nested_cut, Intervention(kind="original")) as child:
        outcome = child.rollout()
    score = outcome.evaluation.result
    if outcome.parent_cut != nested_cut or not isinstance(score, Scored):
        raise RuntimeError("nested branch did not publish a score and verified parent")

    return {"root_cuts": 2, "nested_score": score.scalar, "events": len(experiment.audit())}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    print(json.dumps(run(parser.parse_args().output), sort_keys=True))
