# Workspace benchmark clock diagnostic

Run these commands from the repository root in a shell with the offline Continuum Python 3.12 dependencies installed. The scripts use the archived benchmark and runtime from the recorded revision. The output is an eight-job diagnostic outside the measured cohort.

```sh
scratch=$(mktemp -d)
revision=19c8d8e1ec78df4cacf839653f205862874dcca6
diagnostic=docs/research/experiments/offline-successor/independent
mkdir "$scratch/source"
git archive "$revision" > "$scratch/source.tar"
printf '%s  %s\n' 168e2b3f5a90e6be5b388bb3816024d39fec137aea83ada7e59118f39174d662 "$scratch/source.tar" | sha256sum -c -
tar -xf "$scratch/source.tar" -C "$scratch/source"
export PYTHONPATH="$scratch/source/src:$scratch/source/scripts"
export PYTHONDONTWRITEBYTECODE=1
python "$diagnostic/reproduce-workspace-clock.py" "$scratch/trial"
python "$diagnostic/inspect-workspace-clock.py" "$scratch/trial/workers-1"
```

The invocation perturbs only the registry's injected clock by subtracting two seconds from its realtime reading at the first committing event. The archived benchmark raises its exact invalid-duration error, and the diagnostic exits successfully after catching that error. The separate readback audits the retained registry and reports any backward wall-clock steps or negative lease-to-commit intervals. Absolute event times and digests vary across runs.

Two registered eight-worker benchmark attempts failed the same gate after their outcome audits passed. Their staging directories were discarded, so the original clock steps could not be inspected. A separate invocation of the unchanged workspace benchmark preserved its ledger and observed two persistent guest realtime steps, with the monotonic clock still advancing. See the [measured evidence](../evidence/r6b-workspace-clock.json).
