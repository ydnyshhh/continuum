# Independent verification

These checkers use Python 3.12 and the standard library. Run them with `-I`. Give each checker the finished output directory created by the corresponding experiment. The workspace, browser and capacity checks read immutable SQLite databases and require closed outputs.

```sh
python -I verify-attribution.py runs/attribution-registered
python -I verify-registered-grid.py runs/allocation-registered
python -I verify-runtime-studies.py workspace runs/workspace-continuations
python -I verify-runtime-studies.py restoration runs/workspace-fidelity
python -I verify-runtime-studies.py browser runs/browser-composite
python -I verify-runtime-studies.py vm runs/qemu-fidelity
python -I verify-campaign-ledger.py runs/mock-capacity --trial --mock-payload
python -I verify-workspace-systems.py runs/matched-workspace-w1-r1
```

The attribution checker enumerates exact probabilities and regenerates discovery and holdout samples. The allocation checker regenerates the registered observation streams and reconciles the estimators, costs, and inventory. The runtime checker resolves archived content and compares it with the workspace recipes, checkpoint receipts and native VM trial controls. The campaign checker rebuilds the accepted roster, verified result bytes, accounting, and phase timings from the completed ledger.

The workspace systems checker re-joins each attempt receipt to the immutable job ledger and scores frozen CSV output against the source order totals. The [matched verification record](../evidence/independent-systems-verification.json) binds both measurement drivers and the complete 25-trial cohort. Run the workspace checker on each finalized workspace trial and the campaign checker on each finalized campaign trial before using the [matched timing reducer](../reproduce.md#systems-timing).
