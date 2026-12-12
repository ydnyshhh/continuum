# Reproduce and inspect the offline baseline

Use the locked CPython 3.12.11 checkout. The base runtime suffices for R0, R1, and evidence-manifest verification. Install the pinned browser SDK extra for synthesis. Synthesis reads and verifies existing browser artifacts without launching Chromium.

~~~bash
uv sync --locked --python 3.12.11 --extra browser
spec=docs/research/experiments/m16
uv run --offline --no-sync python -m continuum.research r0 --spec "$spec" --output runs/m16-r0
uv run --offline --no-sync python -m continuum.research r1 --spec "$spec" --output runs/m16-r1
uv run --offline --no-sync python -m continuum.research audit-r0 --spec "$spec" --run runs/m16-r0
uv run --offline --no-sync python -m continuum.research audit-r1 --spec "$spec" --run runs/m16-r1
~~~

R0 reproduces the versioned model, exact values, raw IDs, effects, and prefix results. R1 allocates fresh attempt IDs, so a new run reproduces scores and usage rather than earlier attempt digests. Use the installed script from the source archive to validate published hashes.

~~~bash
uv run --offline --no-sync python "$spec/analysis.py" verify "$spec/evidence"
~~~

Recreate the external inputs on their verified hosts using the [local R2](../../m9-fidelity.md), [container](../../../architecture/m10-container-fixture.md), [browser](../../../architecture/m12-browser-fixture.md), [QEMU](../../../architecture/m13-qemu-fixture.md), and [R3](../../m14-allocation-and-viewer.md) commands. Copy closed, complete bundles into the named input paths before synthesis. The logical and workspace R2 pilot uses 30 positives and three repeats of each of six controls. Run the pinned Docker fixture into five independent output directories to match the final positive continuation count. One was the earlier M10 retention and four were supplemental. The native Windows browser source retains all 30 rows, and the repository browser sample alone leaves the remaining cuts unavailable to a full audit. The native VM sample stays local. Regenerate the full VM run on the pinned host before synthesis. [Supplemental Docker run provenance](../../../architecture/evidence/m10/r2-container-repeat-ubuntu.json)

~~~bash
uv run --offline --no-sync python scripts/measure_workspace.py \
  --output runs/m16-workspace --filesystem ext4 --workers 1 4 8 16 32 --repeats 32
uv run --offline --no-sync python -m continuum.research synthesize --spec "$spec" \
  --r0-run runs/m16-r0 --r1-run runs/m16-r1 \
  --r2-local runs/m16-r2-local \
  --r2-container runs/m16-container-0 --r2-container runs/m16-container-1 \
  --r2-container runs/m16-container-2 --r2-container runs/m16-container-3 \
  --r2-container runs/m16-container-4 --r2-browser runs/m16-r2-browser \
  --r2-vm runs/m16-r2-vm --r3-run runs/m16-r3 \
  --workspace-sweep runs/m16-workspace \
  --storage "$spec/evidence/source-reports/r6_storage.json" \
  --registry "$spec/evidence/source-reports/r6_registry.json" \
  --loopback "$spec/evidence/source-reports/r6_loopback.json" \
  --output runs/m16-synthesis
uv run --offline --no-sync python "$spec/analysis.py" retain \
  --synthesis runs/m16-synthesis --r0 runs/m16-r0 --r1 runs/m16-r1 \
  --r3 runs/m16-r3 --workspace runs/m16-workspace --output runs/m16-public-evidence
~~~

The study consists of the following evidence.

| Location | Content |
| --- | --- |
| [Canonical plan](evidence/plan.json) | Fixed study inputs and bound source plan identities |
| [Run inventory](evidence/run_manifest.json) | Digest of each synthesized result and source report |
| [Data inventory](evidence/data_manifest.json) | Digest of each original raw stream used during analysis, including streams kept in full local runs |
| [R0 sample](evidence/samples/r0-outcomes.jsonl) | First cut's 256 discovery outcomes, with [exact values](evidence/samples/r0-exact.jsonl) and [source plans](evidence/samples/r0-plans.jsonl) |
| [R1 sample](evidence/samples/r1-outcomes.jsonl) | 112 original raw outcomes from the first fixture cut across both cohorts, [usage](evidence/samples/r1-usage.jsonl), [root IDs and split](evidence/samples/r1-data.json), and the original empty [invalidity ledger](evidence/samples/r1-invalid-attempts.jsonl) |
| [R3 sample](evidence/samples/r3-pairs.jsonl) | First matching valid and invalid pair for each phase and cohort, with the [invalid-pair subset](evidence/samples/r3-invalid-pairs.jsonl) |
| [R6 sample](evidence/samples/r6-workers-1.jsonl) | All raw workspace job attempts at each of five worker settings, in the corresponding worker JSONL |
| [Publication manifest](evidence/publication_manifest.json) | Digest of all 38 published files |

The manifests identify the full measured streams. The public samples support inspection, and complete source runs are needed to redo every comparison. Files that carry incidentally measured latency, platform or fresh IDs can differ across runs. Cross-host reruns should compare outcome, budget, and declared-state invariants under the same fixture and toolchain. R2 and R6 timings are observations on the recorded hosts.
