# Exploratory sampling reproduction

This offline check reruns the review attachment’s sampling and decision scripts on the existing finite-state fixture. The registered results retain their original inputs and outputs. The replay here compares seed panels on 36 fixed synthetic roots, with 27 roots eligible for the best-cut comparison. It measures variation over draws on those roots.

## Run from the reviewed checkout

Put the `replay-review` directory from `CONTINUUM_REVIEW_EVIDENCE.zip` beside a checkout of `0adb3fc8c0a548aeb85a13a295cdf7c94620d7db`. Check its `SHA256SUMS` inventory, then run the following from the checkout. Use an already populated uv cache and fresh results directories.

```sh
git rev-parse HEAD
uv sync --offline --locked --python 3.12.11 --extra browser --extra inspect --extra verifiers
uv run --offline --no-sync python ../replay-review/continuum_sampling_check.py --out ../sampling-locked --panels 128 --workers 4
uv run --offline --no-sync python ../replay-review/decision_check.py --out ../decision-locked --workers 2
uv run --offline --no-sync python ../replay-review/two_cut_reference.py
uv run --offline --no-sync python ../replay-review/check_quickstart.py
uv run --offline --no-sync python ../replay-review/check_existing_evidence.py
```

## Locked-environment results

Windows CPython 3.12.11, Pydantic 2.11.7 and uv 0.7.15 reproduced the sampling summary exactly after removing its runtime version field. All 1,536 sampling panel rows matched the supplied CSV byte for byte. The SHA-256 is `d954292de41d06ec6edabcefbbfe7c2b4f441426b897ffb370327defca75efb4`. The sampling command took 20.33 seconds while the auxiliary checks also ran.

| Draws per action | Shared best cut | Independent best cut | Shared contrast MAE | Independent contrast MAE | Shared global top-32 recall | Independent global top-32 recall |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 2 | 45.03% | 31.51% | 0.03970 | 0.30255 | 39.46% | 29.11% |
| 8 | 73.99% | 41.51% | 0.02189 | 0.16608 | 73.41% | 38.81% |
| 64 | 95.78% | 72.18% | 0.00801 | 0.06008 | 91.43% | 66.76% |

The decision calculation took 29.23 seconds. Its JSON summary matched exactly. Three numeric fields in its 2,304 panel rows differed by at most `6.94e-18`. The local CSV SHA-256 is `5a64570b535de0b6d913461741f57cb107187731687ccc2b753fb9d3fad2a24c`. The exact two-cut calculation, quickstart audit, and existing-evidence check matched the supplied JSON values after normalizing Windows path separators for the input hashes. The existing finite-state cases contain 46 helpful contrasts, 261 ties and zero harmful contrasts. The sampling comparison measures synthetic best-cut identification and estimation error.
