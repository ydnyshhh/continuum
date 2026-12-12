# Historical v1 artifact corpus

The files under [data](data) are unmodified synthetic artifacts from
commit 510972e5979554cb5fd16a939d620c37ddcbc926. They were captured offline
with CPython 3.12.11 and SQLite 3.47.1 on Windows 11. The corpus includes
both complete run directories and two exports linked to the retained
logical run and validation receipt.

| Sample | Files | Bytes | Contents |
| --- | ---: | ---: | --- |
| workspace-run | 23 | 72,420 | Pre-action checkpoint, comparison plan, event and outcome ledgers, report, and file CAS with three raw blobs and a v1 SQLite catalog. |
| logical-run | 28 | 67,428 | Pre-action checkpoint, comparison plan, event and outcome ledgers, report, and checkpoint-anchored validation evidence. |
| raw-export | 2 | 15,326 | v1 export manifest and JSONL shard with eight held-out audit records. |
| open-state-export | 6 | 8,031 | v1 export manifest, probe binding, and one held-out evaluation task. |

[inventory.sha256](inventory.sha256) covers all 59 files and 163,205
bytes. Paths are relative to the data directory. The inventory itself
has SHA-256
e174413edbbb9cc74b53c6f5361330dcdfbabe395fe0592fb532dc8a55eeba62.
Git line-ending conversion is disabled for the captured bytes.

Run `.venv/Scripts/python.exe -m pytest -q tests/test_v1_compatibility.py`
from the checkout on Windows to check the inventory, audit and restore
the historical checkpoints, and read the exports through the v1 APIs.
The test copies the CAS-bearing run into a temporary directory before
opening its SQLite catalog. Negative controls are made on temporary
copies and exercise a torn ledger with a matching parent digest, an
unsupported checkpoint version at its correct digest, a missing CAS
blob, a same-size CAS blob substitution, and a torn export shard.

## Capture recipe

Run the following from a checkout of the pinned commit with the locked
environment installed. Use a fresh directory under `.verification` for
each capture. The checked-in corpus represents one historical capture
and stays immutable. Set the reference path to the corpus's `data`
directory. The reproduction supplies the original run and attempt UUIDs
and probe timestamps. Ordinary runs generate fresh values. SQLite's
catalog stores physical creation times, so a fresh capture may produce a different
`registry.sqlite3` hash even when the canonical artifacts match.

~~~powershell
$env:CONTINUUM_V1_CAPTURE_DIR = '.verification/v1-corpus-capture-510972e'
$env:CONTINUUM_V1_CAPTURE_REFERENCE = 'tests/fixtures/v1_corpus/data'
@'
import json
from datetime import datetime
from os import environ
from pathlib import Path
from unittest.mock import patch
from uuid import UUID

from continuum.backends.logical import LogicalBackend
from continuum.checkpoints import CheckpointStore
from continuum.comparison import ComparisonPlan
from continuum.config import RunConfig
from continuum.core.canonical import decode, identity
from continuum.events import Ledger
from continuum.exports import export_report_raw, export_validated_open_state
from continuum.fixture import ReportEvaluator, ScriptedPolicy
from continuum.run import run_demo
from continuum.validation import execute_validated_plan
from continuum.validation.history import fixture_probe_plan, load_fixture_history

root = Path(environ["CONTINUUM_V1_CAPTURE_DIR"]).absolute()
reference = Path(environ["CONTINUUM_V1_CAPTURE_REFERENCE"]).absolute()
root.mkdir(parents=True)
logical = root / "logical-run"

def archived_record(directory, reference):
    leaf = reference["digest"].removeprefix("sha256:")
    return json.loads((directory / "artifacts" / "sha256" / leaf[:2] / leaf).read_bytes())


attempts = []
probe_times = []
for sample in ("workspace-run", "logical-run"):
    for row in (reference / sample / "outcomes.jsonl").read_bytes().splitlines():
        attempts.append(UUID(json.loads(row)["attempt_id"].removeprefix("att_")))
(receipt,) = (reference / "logical-run" / "validations").glob("*/manifest.json")
for result in json.loads(receipt.read_bytes())["outcomes"]:
    attempts.append(UUID(result["outcome"]["attempt_id"].removeprefix("att_")))
    probe = archived_record(reference / "logical-run", result["evidence"])
    probe_times.append(datetime.fromisoformat(probe["checked_at_utc"]))
open_root = reference / "open-state-export"
open_manifest = json.loads((open_root / "manifest.json").read_bytes())
binding = archived_record(open_root, open_manifest["open_state"])
open_probe = archived_record(open_root, binding["probe_evidence"])
probe_times.append(datetime.fromisoformat(open_probe["checked_at_utc"]))

with (
    patch("continuum.run.uuid4", side_effect=(
        UUID("9b8b5bfb14324521b1951be461c25c39"),
        UUID("c839a44169244b4784e29c8a6eec26e9"),
    )),
    patch("continuum.comparison.uuid4", side_effect=attempts) as attempt_ids,
    patch("continuum.validation.probes.datetime") as clock,
):
    clock.now.side_effect = probe_times
    run_demo(root / "workspace-run", RunConfig(backend="workspace"))
    run_demo(logical, RunConfig(backend="logical", max_actions=2))
    store = CheckpointStore(logical)
    history = load_fixture_history(logical)
    comparison = decode(ComparisonPlan, store.read_named("plans", "comparison.json"))
    execution = execute_validated_plan(
        store,
        comparison,
        fixture_probe_plan(store, history),
        LogicalBackend(),
        ScriptedPolicy(),
        ReportEvaluator(),
        Ledger(comparison.experiment_id),
    )
    execution_id = identity(execution)
    export_report_raw(logical, execution_id, root / "raw-export")
    export_validated_open_state(logical, execution_id, root / "open-state-export")
    assert attempt_ids.call_count == len(attempts)
    assert clock.now.call_count == len(probe_times)
'@ | .venv/Scripts/python.exe -
~~~
