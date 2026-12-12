# Fixed-budget allocation and read-only trajectory viewing

## Reproduce the R3 study

```powershell
uv run --offline --no-sync python -m continuum.analysis r3 --output .verification/r3-local
```

The default protocol uses 12 R0 roots, four decision cuts per root, 24 offline allocation seeds and four fresh simulation seeds. The rational R0 reference is committed before allocation and excluded from selector inputs. Both phases use the same roots. Offline policies replay a common synthetic observation tape. The fresh phase reuses the first four allocator seed streams, restores canonical cuts directly and executes the two-step simulator with new matched draws from a separate outcome namespace. Candidate generation is a synthetic protocol operation that costs one unit per committed state. All provider calls and monetary charges are zero. [Frozen protocol](../architecture/evidence/m14/r3-protocol.json), [recorded report](../architecture/evidence/m14/r3-report.json).

Each trial starts with 48 candidates and two attempted pairs per state. Policies may allocate up to 64 paired slots per state and share a pooled cap of 960 discovery units. Each pair costs two to eight units. Slot attrition is simulated independently of reward, varies with cost and treatment and still consumes its full charge. The uniform baseline chooses randomly across every affordable state with remaining capacity. Boundary and mutation use preregistered synthetic telemetry. The boundary policy emphasizes captured mock first-mutation and pre-submit positions. Uncertainty applies binary entropy to a generated fixture probability and refuses missing probabilities. The feature carries no calibration evidence for model uncertainty. Pilot spread focuses on the fixed pilot contrast. Variance per cost prioritizes the estimated reduction of paired contrast variance using a fixed variance prior. The recorded decision probability applies to the immediate choice among states tied for the highest priority.

Every root selects its maximum discovery effect using the fixed state-digest tie break when an estimate exists. This selection receives 16 fixed, newly drawn pairs whose namespace is disjoint from discovery. Matching choices across policies share the same external draws, with separate selection and confirmation receipts. The confirmation pool reserves up to 128 units per root to cover the most expensive possible choice. Confirmation uses the M8 paired win/loss interval and records a positive result only when every holdout pair is valid and the lower endpoint is above zero. Confirmation counts describe registered selections and are not independent across policies. No discovery interval treats adaptive samples as fixed.

The primary metric is effect RMSE across covered state and trial slots. Coverage is evaluated separately. The study registered a target RMSE at or below 0.25 and coverage at or above 95%. Root resampling carries all four sibling states and all seeds together, with 1,000 95% percentile draws. Policy differences use the same resampled roots. Rank agreement compares within-root pairs with distinct reference values, gives ties half credit and records the denominator. Per-root top-one recall equals the defined high-impact recall in this fixture because exactly one of its four states has effect at least 0.4. Q RMSE, per-family effort and separate confirmation and attrition totals are in the canonical report.

| Policy | Offline effect RMSE | Offline coverage | Offline top-one recall | Fresh effect RMSE | Fresh coverage | Fresh top-one recall |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Uniform | 0.14109 | 99.91% | 88.54% | 0.13760 | 100% | 93.75% |
| Mutation | 0.15229 | 99.57% | 87.85% | 0.15122 | 100% | 91.67% |
| Boundary | 0.13337 | 99.91% | 90.28% | 0.13602 | 100% | 91.67% |
| Uncertainty | 0.13386 | 99.91% | 90.28% | 0.14259 | 100% | 91.67% |
| Pilot spread | 0.14985 | 99.05% | 73.61% | 0.14499 | 100% | 83.33% |
| Variance per cost | 0.12858 | 100% | 90.97% | 0.13586 | 100% | 89.58% |

Every trial spent 960 discovery units. Across policies and phases the study charged 67,446 discovery arm slots with 2,592 invalid and 64,512 fixed confirmation arm slots with 2,470 invalid. Mean separate confirmation spend ranged from 824.00 to 906.67 units per trial. These totals count the same slot separately when evaluated under multiple policies. Variance per cost had the lowest offline error. Its paired root difference from uniform was −0.01251 with interval [−0.02226, −0.00367]. The fresh difference was −0.00174 with interval [−0.02342, 0.01778] and lower top-one recall than uniform. A single common discovery budget gives no cost-to-target curve. Observed differences are limited to these synthetic roots, common draws and cost construction. The earlier development run with least-sampled allocation labeled uniform was corrected before the final protocol and is excluded from the evidence.

`pairs.jsonl` contains each charged slot, including invalidity, canonical outcome identities and allocation probability. The output also contains canonical cuts, candidate metadata, the exact reference, fixed designs, selections, confirmation results, per-root metrics and trial costs. The report hashes all nine source members and the protocol. The retained report SHA-256 is `d2cbc170a41cbda0930765b12d498ac2d1ab0731b95e37ce7effbcd207cda7ff`. The 131,958-arm bundle remains under `.verification/m14-r3-final` in the development workspace. A fresh installed wheel independently regenerated the entire study report byte for byte in 26.363 seconds on native Windows AMD64, CPython 3.12.11. The canonical source manifest digests match through that report comparison.

## View an audited trajectory

```powershell
uv run --offline --no-sync continuum demo --offline --output runs/m14-demo
uv run --offline --no-sync python -m continuum.viewer build --serial runs/m14-demo --output runs/m14-viewer
uv run --offline --no-sync python -m continuum.viewer serve --archive runs/m14-viewer
uv run --offline --no-sync python -m continuum.analysis run --run runs/m14-demo --csv --output runs/m14-analysis
```

Open the loopback URL printed by `serve`. Additional `--serial` and `--scheduled` inputs create more comparison groups. A single input can bind `--root-id` to known root ancestry and `--validated-execution` to a separately committed M9 validation receipt for its comparison. `--include-authorized-details` explicitly copies the visible prefix, branch observations and escaped text differences of `orders.csv` and `report.csv` from frozen workspaces. The summary-only archive still shows action-origin labels, declared validation evidence and artifact digests. The separate canonical analysis output supplies JSON, JSONL and opt-in CSV for interchange.

The comparison page links the recorded checkpoint to historical, original-repeat, alternative and control nodes. It shows actual binary outcome counts, invalidity, action units, provenance and individual restore evidence. The deterministic fixture displays descriptive comparisons and an unavailable value where data is missing. Separate M9 probe checks are labeled by cohort. Filter by exact root or comparison digest and attempt status. Artifact IDs are selectable with the keyboard. The application renders escaped HTML and CSS on the server. Browser navigation and forms provide ordinary loading and focus behavior. It makes no external requests and writes no source files while serving.

The browser reads a bounded catalog of up to 256 comparison groups. The list and group pages show up to 16 records each. Serving a full group reads one bounded summary and one attempt page, together with one optional detail record. The offline build audits one fixed run at a time. The viewer follows only references within the detached archive. It assumes a trusted local filesystem owner and limits requests to IPv4 loopback. The supported source forms are Continuum's audited fixed logical/workspace fixture and compatible scheduled or M11 loopback fixture records. Viewer outputs are analysis snapshots. Workspace previews are scoped to the two fixture filenames and have per-file and per-view size bounds.

## Verification

Native Windows 11 AMD64 and CPython 3.12.11 passed `python -m pytest -q tests/test_allocation.py tests/test_viewer.py tests/test_analysis.py` with 28 tests in 16.53 seconds. The tests cover exact uniform choice probabilities, cost and invalidity reconciliation, reference/holdout independence, reproducible raw evidence, HTTP boundary checks and source/preview tampering. A real fixed 128-attempt report served an arbitrary page as 16 rows with two artifact reads. The maximum-size 256-group metadata catalog test showed page 16 with one catalog read. Real serial workspace, scheduled logical and separate M9 validation evidence were audited and rendered. The invalidity fixture exposed unusable rewards as missing, with the same attempt provenance in its CSV export.

The installed Chromium headless shell 141.0.7390.37 on Windows exercised actual loopback keyboard focus, filtering, group navigation, two-page traversal, visible authorized diff, copyable digest and CSP-enabled styling without external requests or console errors. A fresh pinned no-dev wheel install passed `uv pip check` and its installed `continuum demo --offline` and `python -I -m continuum.viewer build` reproduced all eight valid fixture outcomes and tested regret 1. Ruff lint and format and strict Pyright passed for M14 sources.
