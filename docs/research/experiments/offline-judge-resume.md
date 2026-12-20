# Rehearse an interrupted judge study

This public fixture creates two synthetic source trajectories and a pinned pre-trace judge prefix. The retained prefix includes an uncertain admission and the exact wire the replay must rebuild. The rehearsal uses the normal execution store to validate sources and run discovery and reference forks. Judge replies and request-level billing proofs come from local fixtures.

## Run the rehearsal

Use a checkout with the locked development environment. The following commands use a fresh `runs/judge-resume` directory.

```sh
uv sync --offline --locked --python 3.12.11
pin=$(uv run --offline --no-sync python -B -m continuum.research.judge_resume_fixture prepare runs/judge-resume/retained)
uv run --offline --no-sync python -B -m continuum.research.judge_resume_fixture resume \
  runs/judge-resume/retained runs/judge-resume/billing-copy runs/judge-resume/billing-result \
  --expected-prefix "$pin" --scenario billing-only
```

The result includes the dispositions of all frozen judge slots. An earlier valid ballot comes from the archive. The financially closed held slot has a missing ballot, and both judges' passes 3, 6, and 7 for that source remain unavailable. The other eligible judge slots can consume injected replies. The trace seal precedes discovery, and the reference seal binds those results before reference branches execute.

Use separate scratch and output directories when trying the other scenarios.

- `held` refuses to continue before any successor judge runs.
- `recovered` supplies a valid synthetic ballot in the terminal proof. The scheduler admits later ballots according to the frozen dependencies.
- `invalid` supplies a completion with an out-of-context ballot. It remains unavailable to the dependent judges.

The command writes `result.json`, `trace-seal.json`, and `reference-seal.json` only as part of a successful published output directory. The report labels the rehearsal `synthetic-offline` and declares zero paid dispatch authority.

For the same retained prefix, repeated billing-only rehearsals reproduced the ballot dispositions, trace seal, branch identities, action horizons, and evaluator scores. Native outcome artifacts carry fresh journal identities, so their exact references and the bound reference seal vary across runs.

[Architecture decision](../../architecture/adr/0056-resume-offline-judge-studies.md)
