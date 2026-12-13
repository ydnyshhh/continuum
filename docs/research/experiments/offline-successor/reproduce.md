# Reproduce the offline successor

Use CPython 3.12.11 and the locked dependencies. Ordinary verification uses local fixtures and a cached offline environment. Create fresh directories outside the source tree for each run. Exact scientific results reproduce from the declared fixture and seed. Timings and fresh operational identifiers depend on the recorded host and run.

## Attribution and allocation

```sh
uv run --offline --no-sync python -m continuum.research.r0b run --output runs/attribution
uv run --offline --no-sync python -m continuum.research.r0b audit --source runs/attribution
uv run --offline --no-sync python -m continuum.analysis r3b --preset registered --output runs/registered-costs
uv run --offline --no-sync python -m continuum.analysis audit-r3b --source runs/registered-costs
```

Use separate invocations of the independent raw readers for the retained outputs. Read the [study report](report.md) and [publication inventory](evidence/publication-manifest.json) for source identities and interpretation boundaries.

```sh
python -I docs/research/experiments/offline-successor/independent/verify-attribution.py runs/attribution --output runs/independent-attribution.json
python -I docs/research/experiments/offline-successor/independent/verify-registered-grid.py runs/registered-costs --result runs/independent-allocation.json
python docs/research/experiments/offline-successor/audit.py verify \
  --evidence docs/research/experiments/offline-successor/evidence \
  --r3b-source runs/registered-costs
```


## Workspace continuation and restoration

Use the feasibility preset and the full matched workspace cohort. These commands take fresh output directories for each run. The independent readers use the completed local output including journals, CAS objects and native files.

~~~sh
uv run --offline --no-sync python -m continuum.research.workspace_studies run --preset feasibility --output runs/workspace-continuation
uv run --offline --no-sync python -m continuum.research.workspace_studies audit --output runs/workspace-continuation
uv run --offline --no-sync python -m continuum.research.restoration_study run --output runs/workspace-restoration
uv run --offline --no-sync python -m continuum.research.restoration_study audit --output runs/workspace-restoration
uv run --offline --no-sync python -m continuum.browser_fixture.composite_pilot run --output runs/browser-composite --trials 30
uv run --offline --no-sync python -m continuum.browser_fixture.composite_pilot audit --output runs/browser-composite
uv run --offline --no-sync python -m continuum.vm_fixture run --qemu-root "$CONTINUUM_QEMU_ROOT" --trials 30 --output runs/qemu-fidelity
uv run --offline --no-sync python -m continuum.vm_fixture audit --run runs/qemu-fidelity
~~~

Follow the [pinned browser setup](../../../architecture/composite-sandbox-profiles.md) and [QEMU prerequisites](../../../architecture/m13-qemu-fixture.md) for the native cases. See the [independent readers](independent/README.md) and [verification receipts](evidence/workspace-fidelity-verification.json) for the separate readback and environment.

## Systems timing

[Matched systems protocol](../r6b/protocol.md) specifies the frozen workload, concurrency, repetition, and ordering. The [clock amendment](../r6b/workspace-clock-amendment.md) gives the workspace timing boundary. From the repository root with the locked Python environment active, prepare two copies of the same runtime archive on ext4. The Git objects below pin the original campaign driver and the workspace clock revision.

```sh
REVISION=19c8d8e1ec78df4cacf839653f205862874dcca6
CAMPAIGN_DRIVER=ceab692a7b1bf0b116164358b0a6a54d50a29388
WORKSPACE_DRIVER=e1d6a384b06a89adfa87e4aa56577b1be7988fde
SCRATCH=$(mktemp -d)
git archive "$REVISION" > "$SCRATCH/runtime.tar"
ARCHIVE_SHA256=$(sha256sum "$SCRATCH/runtime.tar" | cut -d ' ' -f 1)
for profile in campaign workspace; do
  mkdir "$SCRATCH/$profile" "$SCRATCH/$profile-trials"
  tar -xf "$SCRATCH/runtime.tar" -C "$SCRATCH/$profile"
done
git show "$CAMPAIGN_DRIVER:scripts/measure_research_baseline.py" > "$SCRATCH/campaign/scripts/measure_research_baseline.py"
git show "$WORKSPACE_DRIVER:scripts/measure_research_baseline.py" > "$SCRATCH/workspace/scripts/measure_research_baseline.py"

PYTHONPATH="$SCRATCH/campaign/src" python "$SCRATCH/campaign/scripts/measure_research_baseline.py" run --profile campaign \
  --jobs 10000 --workers 32 --repetition 1 --filesystem ext4 \
  --revision "$REVISION" --archive-sha256 "$ARCHIVE_SHA256" \
  --output "$SCRATCH/campaign-trials/capacity-campaign-w32-r1"
PYTHONPATH="$SCRATCH/campaign/src" python "$SCRATCH/campaign/scripts/measure_research_baseline.py" audit \
  --source "$SCRATCH/campaign-trials/capacity-campaign-w32-r1"
python -I docs/research/experiments/offline-successor/independent/verify-campaign-ledger.py \
  "$SCRATCH/campaign-trials/capacity-campaign-w32-r1" --trial --mock-payload
```

Repeat each profile in its frozen relative order. The output directory name is `matched-{profile}-w{workers}-r{repetition}`, such as `matched-campaign-w8-r2` or `matched-workspace-w4-r2`. Keep each original report, protocol, and attempt stream and apply the reducer to those directories.

```sh
python - <<'PY' > "$SCRATCH/order.txt"
from random import Random

rng = Random(91827)
for repetition in range(1, 6):
    settings = [("campaign", 512, 1), ("campaign", 512, 8),
                ("workspace", 128, 1), ("workspace", 128, 4), ("workspace", 128, 8)]
    rng.shuffle(settings)
    for profile, jobs, workers in settings:
        print(profile, jobs, workers, repetition)
PY
for tier in campaign workspace; do
  while read -r profile jobs workers repetition; do
    [ "$profile" = "$tier" ] || continue
    PYTHONPATH="$SCRATCH/$profile/src" python "$SCRATCH/$profile/scripts/measure_research_baseline.py" run \
      --profile "$profile" --jobs "$jobs" --workers "$workers" --repetition "$repetition" \
      --filesystem ext4 --revision "$REVISION" --archive-sha256 "$ARCHIVE_SHA256" \
      --output "$SCRATCH/$profile-trials/matched-$profile-w$workers-r$repetition" || exit
  done < "$SCRATCH/order.txt"
done
```

```sh
python docs/research/experiments/offline-successor/audit.py systems \
  --source "$SCRATCH/campaign-trials" --workspace-source "$SCRATCH/workspace-trials" \
  --output "$SCRATCH/systems-summary"
```

The [unscored registry protocol](../r6b/registry-boundary.md) uses the archived `scripts/measure_jobs.py --jobs 512 --workers 1 8` on native Windows. Use its `measure()` function to preserve the raw directories for audit.
