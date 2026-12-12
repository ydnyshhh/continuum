# Public SWG inputs and frozen Inspect scoring

The typed runtime exercises two Synthetic Workspace Gym families with public data generated from the pinned upstream source. Fixtures use seed 1 and difficulty 1. The retained manifests bind the source revision, audited generator file digest, visible asset paths, lengths, and exact bytes. [Pinned SWG source](https://github.com/ydnyshhh/synthetic-workspace-gym/tree/f9b783b2733b70539820b9fabd3fb933ae26614b) · [Upstream license](https://github.com/ydnyshhh/synthetic-workspace-gym/blob/f9b783b2733b70539820b9fabd3fb933ae26614b/LICENSE)

| Family and scenario | Verified local tools and scoring |
| --- | --- |
| `tabular` · `supplier_restock_summary` | Read inventory, alias, and pending-restock inputs. Submit a typed sorted warehouse summary. The evaluator joins pending units to active inventory and scores exact summary equality. [Pinned tabular scenario](https://github.com/ydnyshhh/synthetic-workspace-gym/blob/f9b783b2733b70539820b9fabd3fb933ae26614b/src/synthetic_workspace_gym/generators/tabular_scenarios.py#L361) |
| `retrieval_workspace` · `service_config_reconciliation` | Read the synthetic current config and its public runtime contract. Submit a typed replacement config. The evaluator reconstructs the required values from that document and checks exact equality. The URLs in the fixture are data. [Pinned retrieval scenario](https://github.com/ydnyshhh/synthetic-workspace-gym/blob/f9b783b2733b70539820b9fabd3fb933ae26614b/src/synthetic_workspace_gym/generators/retrieval_workspace_scenarios.py#L724) |

`load_visible_task` takes a caller-pinned manifest digest. The adapter reads only the allowlisted visible paths and rejects mismatched input content. Each domain freezes the visible input and the submitted JSON as separate state components. The evaluator uses public evidence and records a typed invalid result for missing or mismatched input components. The v1 SWG branch-pack reader and report runner retain their existing contracts.

Each tested family uses five scripted provider replies through the structured continuation API. The runtime records the initial paired read, takes a cut, and restores the same ordered prefix for the original and alternate branches. A controller action is labelled as an intervention, with its own observation. The retained action yields a valid score of 0, and the replacement yields a valid score of 1. These scores describe the controlled paths and their deterministic reference values.

`inspect_frozen_exact` invokes the public scorer from Inspect AI 0.3.167 on a completed task state. The scored text is the digest of the verified frozen submission. The target is the digest of the reference computed from the approved visible inputs. The scorer instantiates zero models and makes zero model calls. It requires a valid binary outcome in the audited experiment and rejects divergence, absent components, and nonbinary outcomes. Tests compare both scores on both families and include a mismatched-target control. [Inspect standard scorers](https://inspect.aisi.org.uk/scorers.html)

## Reproduce the fixture and checks

Save the two pinned `*_scenarios.py` files linked above as `tabular_scenarios.py` and `retrieval_workspace_scenarios.py` under a local `swg-source` directory. Run the generator with a fresh output directory. It checks the exact source digests before evaluating the audited public generation fragments. The retained output consists of five public fixture files and two manifests. The derivation omits upstream grading and filesystem materialization code, and uses the public input strings as UTF-8 bytes.

```sh
python scripts/derive_swg_visible_inputs.py --source swg-source --output visible-fixtures
uv run --offline --no-sync pytest -q -rs tests/test_swg_visible.py
```

The Inspect checks require the pinned `inspect` extra. The structured provider and public input checks also run with the base package. Keep the generated CSV line endings when copying fixture bytes.
