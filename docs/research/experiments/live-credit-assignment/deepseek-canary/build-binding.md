# Verified offline controller build binding

The retained [canonical binding](evidence/offline-controller-build-binding.json) ties the frozen amended plan and roster to the reviewed controller build, its dependency lock, and both registered task configurations. The frozen plan continues to carry its original planning build identity. Use `sha256:586da8d46125bc8abfd8df808198d96cdb94d236bc02ee8e4bcc8441390efafc` as the independently reviewed binding pin.

## Exact artifact identities

| Artifact | Identity |
| --- | --- |
| Controller revision | `2ffc86800f0f78b47a4294220c44557508fdf902` |
| Git tree | `c78f45dd157998c79a003d3e2850423505d2224c` |
| Git source archive SHA-256 | `d2f87f17a5e3b2ece190c202b29b4bf487437688871c96843a5ad07d2dc1e188` |
| Wheel SHA-256 | `7bba4eda3899855241cf57d990ff6fd74cfea347ab9e3314e0d281a850530311` |
| External and embedded `uv.lock` SHA-256 | `e89f3b6293b7f9fbde7f72a23dd20a35ce436dec521c624ba44b1983fff349df` |
| Retained build verification SHA-256 | `de37b1354d40fd52e947c79d9ca1ce5d715918c074664c3d8738169cbc72b450` |
| Frozen plan SHA-256 | `23e93f0f5c442af33cc925b24b35cd0e6958a86382fc2ada325452924090a726` |
| Frozen roster SHA-256 | `4d1439040b26bf78e71ef0431f6dbbfcc6a024265456104793f7380b279dc7eb` |

The controller's [Ubuntu and Windows CI build](https://github.com/ydnyshhh/continuum/actions/runs/50364374790) reproduced the same wheel and source distribution from the PR merge tree. An independent offline rebuild of the squash-merged controller `6f1bec2e3b72b2505a4860ab20d77821dcedd5cd` also reproduced both. Each archive identifies its own source revision. Verification uses the exact selected [retained build report](evidence/offline-controller-build-verification.json) from `2ffc868`, including its platform-specific notice inventory digest.

## Reproduce preflight

Use the locked CPython 3.12.11 and Pydantic 2.11.7 environment in this checkout. Obtain the wheel from the verified controller build or rebuild it in a clean checkout of `2ffc868` or `6f1bec2` with `uv run --offline --no-sync python -B scripts/verify_install.py --retain-to <fresh-output>`. Use the retained report linked above with either identical wheel.

```sh
CANARY=docs/research/experiments/live-credit-assignment/deepseek-canary
EVIDENCE="$CANARY/evidence"
uv run --offline --no-sync python -I -m continuum.research.canary_preflight \
  --plan "$CANARY/frozen-plan" \
  --binding "$EVIDENCE/offline-controller-build-binding.json" \
  --binding-sha256 sha256:586da8d46125bc8abfd8df808198d96cdb94d236bc02ee8e4bcc8441390efafc \
  --build-verification "$EVIDENCE/offline-controller-build-verification.json" \
  --wheel "$VERIFIED_CONTROLLER_WHEEL" \
  --lockfile uv.lock \
  --swg-directory tests/fixtures/swg_visible/tabular
```

`VERIFIED_CONTROLLER_WHEEL` is the path to the reviewed wheel. Exit 1 returns canonical denial JSON containing the checked offline binding. Exit 2 rejects missing, mismatched or tampered evidence without emitting a report. With only `--plan`, preflight retains its original canonical denial report. To regenerate the binding, pass the same five artifact paths to `continuum.research.canary_build_binding.bind_canary_build` and serialize the result with `continuum.core.canonical.encode`.

Preflight still grants zero dispatch authority, zero spend and zero concurrency under the proposed $5 ceiling. Live executable review, provider evidence, reconciled prior exposure and authenticated authorization remain prerequisites. Both frozen bundles and the pilot remain on hold. [Architecture decision](../../../../architecture/adr/0054-bind-the-verified-offline-canary-build.md)
