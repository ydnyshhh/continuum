"""Independently read offline workspace, Chromium and native virtual machine receipts."""

import argparse
import json
import re
import sqlite3
from collections import Counter, defaultdict
from contextlib import closing
from hashlib import sha256, shake_256
from itertools import product
from pathlib import Path
from random import Random
from statistics import mean, median, quantiles

FAMILIES = ("boundary-repair", "data-processing", "configuration-repair")
ARMS = ("recorded-original", "open-policy", "prespecified-inspection", "known-good")
PHASES = ("discovery", "confirmation", "reference")
METHODS = ("full-copy", "logical-reconstruction", "streaming-cas")


def canonical(value):
    return json.dumps(
        value, ensure_ascii=False, separators=(",", ":"), sort_keys=True, allow_nan=False
    ).encode()


def digest(raw):
    return "sha256:" + sha256(raw).hexdigest()


def parse(raw):
    value = json.loads(raw)
    assert canonical(value) == raw, "record is not canonical"
    return value


def read_cas(cas, ref, *, split=True):
    assert re.fullmatch("sha256:[0-9a-f]{64}", ref["digest"]), ref["digest"]
    key = ref["digest"][7:]
    content = ((cas / key[:2] if split else cas) / key).read_bytes()
    assert len(content) == ref["size"] and digest(content) == ref["digest"], key
    return content


def journal(execution, experiment):
    db = execution / "journal.sqlite3"
    before = db.stat()
    sidecars = [db.with_name(db.name + suffix) for suffix in ("-wal", "-shm", "-journal")]
    assert not any(p.exists() for p in sidecars), "journal must be complete and closed"
    with closing(sqlite3.connect(db.resolve().as_uri() + "?mode=ro&immutable=1", uri=True)) as sql:
        assert sql.execute("PRAGMA quick_check").fetchall() == [("ok",)]
        records = sql.execute(
            "SELECT experiment_id,sequence,digest,kind,subject_digest,attempt_id,body "
            "FROM events ORDER BY sequence"
        )
        previous = None
        events = []
        for index, (exp, seq, key, kind, subject, attempt, data) in enumerate(records, 1):
            event = parse(data)
            assert (
                seq == index == event["sequence"]
                and key == digest(data)
                and event["previous"] == previous
            )
            assert kind == event["kind"] and exp == experiment == event["lineage"]["experiment_id"]
            assert attempt == event["lineage"]["attempt_id"] and subject == (
                event["subject"] or {}
            ).get("digest")
            previous = key
            events.append(event)
    after = db.stat()
    assert (before.st_size, before.st_mtime_ns) == (after.st_size, after.st_mtime_ns)
    assert not any(p.exists() for p in sidecars)
    return events


def expected_values(source):
    """Compute corrected and quick-fix results separately from stored scores."""
    family, values = source["family"], source["values"]
    match family:
        case "boundary-repair":
            low, high, *entries = values
            correct = sum(low <= value < high for value in entries)
            return correct, correct + entries.count(high)
        case "data-processing":
            pairs = list(zip(values[::2], values[1::2], strict=True))
            latest = {k: v for k, v in pairs}
            return sum(latest.values()), sum(v for _, v in pairs)
        case "configuration-repair":
            return values[-1], next(value for value in reversed(values) if value)
        case other:
            raise AssertionError(other)


def task_recipe(family, ordinal):
    n = ordinal + 3
    values = {
        "boundary-repair": [n, n + 3, n - 1, n, n + 1, n + 3, n + 4],
        "data-processing": [0, n, 1, n + 1, 0, n + 2, 2, n + 3],
        "configuration-repair": [n, 0, n + 4 if ordinal % 2 else 0],
    }[family]
    root_id = digest(canonical(("offline-workspace-continuations-v1", family, ordinal, values)))
    return dict(schema_version=1, family=family, ordinal=ordinal, values=values, root=root_id)


def check_frozen(cas, outcome, source, predicted):
    result = outcome["evaluation"]["result"]
    assert result["kind"] == "scored", result
    frozen = parse(read_cas(cas, outcome["evaluation"]["terminal"]["artifact"]))
    [component] = frozen["components"]
    state = parse(read_cas(cas, component["artifact"]))
    assert component["component_id"] == "research-workspace" and state["task"] == source
    assert state["work"]["result"] == predicted
    assert result["scalar"] == (predicted == expected_values(source)[0]) == result["success"]
    return result["scalar"]


def verify_workspace(base):
    report_raw = (base / "report.json").read_bytes()
    report = parse(report_raw)
    raw = (base / "samples.jsonl").read_bytes()
    assert raw.endswith(b"\n") and digest(raw) == report["samples_sha256"]
    samples = [parse(line)["sample"] for line in raw.splitlines()]
    assert report["protocol"]["preset"] in ("smoke", "feasibility")
    smoke = report["protocol"]["preset"] == "smoke"
    ranges = range(90, 91) if smoke else range(60, 64)
    roots = list(product(FAMILIES, ranges))
    assert (
        len(report["roots"]) == len(roots)
        and len(samples) == report["outcomes"] == report["scored"]
    )
    assert report["invalid"] == report["provider_calls"] == report["provider_units"] == 0
    phase_counts = Counter(sample["phase"] for sample in samples)
    assert report["phase_counts"] == phase_counts
    assert report["action_admissions"] == sum(sample["actions"] for sample in samples)
    by_root = defaultdict(list)
    for sample in samples:
        by_root[sample["root"]].append(sample)
    pairs = defaultdict(dict)
    count_events = 0
    for index, (run, (family, ordinal)) in enumerate(zip(report["roots"], roots, strict=True)):
        source = run["source"]
        assert source == task_recipe(family, ordinal)
        root_id = source["root"]
        assert run["directory"] == f"root-{index:02d}"
        execution = base / run["directory"] / "execution"
        cas = execution / "objects" / "sha256"
        correct, quick = expected_values(source)
        events = journal(execution, run["experiment"])
        assert len(events) == run["events"]
        count_events += len(events)
        grouped = defaultdict(dict)
        actions = Counter()
        for event in events:
            kind, attempt = event["kind"], event["lineage"]["attempt_id"]
            if kind in ("branch_created", "outcome"):
                assert kind not in grouped[attempt]
                grouped[attempt][kind] = event["subject"]
            if kind == "action_admitted":
                actions[attempt] += 1
        history = parse(read_cas(cas, run["historical_outcome"]))
        assert grouped.pop(history["lineage"]["attempt_id"]) == {
            "outcome": run["historical_outcome"]
        }
        check_frozen(cas, history, source, quick)
        assert [event["subject"] for event in events if event["kind"] == "checkpoint"] == run[
            "cuts"
        ]
        published = iter(by_root.pop(root_id))
        for cut_idx, cut_ref in enumerate(run["cuts"]):
            assert parse(read_cas(cas, cut_ref))["remaining_actions"] == 2 - cut_idx
            observed = defaultdict(list)
            selected = None
            sizes = (
                (1, 1, 1)
                if smoke
                else (4, 8 if ordinal in (60, 62) else 0, 24 if ordinal == 60 else 0)
            )
            for phase_idx, (phase, repeats) in enumerate(zip(PHASES, sizes, strict=True)):
                if not repeats:
                    continue
                arms = ARMS if phase_idx == 0 else (ARMS[0], selected)
                for repeat, arm in product(range(repeats), arms):
                    sample = next(published)
                    assert (sample["cut"], sample["phase"], sample["repeat"], sample["arm"]) == (
                        cut_idx,
                        phase,
                        repeat,
                        arm,
                    )
                    draw = (
                        sha256(
                            canonical(("workspace-draw-v1", root_id, cut_idx, phase, repeat))
                        ).digest()[0]
                        % 4
                    )
                    assert sample["draw"] == draw
                    branch = parse(read_cas(cas, sample["branch"]))
                    assert (
                        branch["experiment_id"] == run["experiment"]
                        and branch["parent_cut"] == cut_ref
                    )
                    assert branch["replicate"] == phase_idx * 100 + repeat
                    expected_kind = {
                        "recorded-original": "original",
                        "open-policy": "open",
                        "prespecified-inspection": "alternative",
                        "known-good": "alternative",
                    }[arm]
                    assert branch["intervention"]["kind"] == expected_kind
                    if expected_kind == "alternative":
                        verb = "inspect" if arm == "prespecified-inspection" else "repair"
                        assert (
                            parse(branch["intervention"]["payload"]["json_text"].encode())["kind"]
                            == verb
                        )
                    if arm == "prespecified-inspection":
                        expected = correct if cut_idx == 0 else None
                    elif arm == "known-good":
                        expected = correct
                    elif arm == "recorded-original" and cut_idx == 1:
                        expected = quick
                    else:
                        expected = correct if draw == 0 else quick
                    outcome = parse(read_cas(cas, sample["outcome"]))
                    attempt = outcome["lineage"]["attempt_id"]
                    assert outcome["lineage"]["branch_id"] == sample["branch"]["digest"]
                    assert grouped.pop(attempt) == {
                        "branch_created": sample["branch"],
                        "outcome": sample["outcome"],
                    }
                    assert (
                        sample["actions"] == actions[attempt] == 2 - cut_idx
                        and sample["invalid"] is None
                    )
                    score = check_frozen(cas, outcome, source, expected)
                    assert score == sample["score"]
                    if phase_idx == 0:
                        observed[arm].append(score)
                    else:
                        pairs[phase, root_id, cut_idx, repeat][arm] = score
                if phase_idx == 0:
                    selected = max((mean(observed[arm]), arm) for arm in ARMS[1:3])[1]
        assert next(published, None) is None and not grouped
    assert not by_root
    for summary in report["contrasts"]:
        differences = defaultdict(list)
        for (phase, root, _cut, _repeat), pair in pairs.items():
            if phase == summary["phase"]:
                [other] = [arm for arm in pair if arm != ARMS[0]]
                differences[root].append(pair[other] - pair[ARMS[0]])
        by_mean = [mean(group) for group in differences.values()]
        n_pairs = sum(len(group) for group in differences.values())
        assert n_pairs == summary["n_pairs"] == summary["n_valid_pairs"]
        assert (
            len(by_mean) == summary["n_roots"] and mean(by_mean) == summary["root_macro_difference"]
        )
        if len(by_mean) >= 3:
            random = Random(83742)
            draws = [mean(random.choices(by_mean, k=len(by_mean))) for _ in range(2000)]
            bounds = quantiles(draws, n=40, method="inclusive")
            assert [bounds[0], bounds[-1]] == summary["descriptive_cluster_interval"]
    return {
        "report_sha256": digest(report_raw),
        "samples_sha256": digest(raw),
        "roots": len(roots),
        "attempts": len(samples),
        "events": count_events,
        "phase_counts": phase_counts,
        "action_admissions": report["action_admissions"],
        "paid_provider_calls": 0,
    }


def verify_browser(base):
    raw = (base / "browser-composite.json").read_bytes()
    report = parse(raw)
    count_trials, count_events = 0, 0
    for profile in report["profiles"]:
        label = profile["profile"]
        assert label in ("inventory", "review")
        execution = base / label / "execution"
        cas = execution / "objects" / "sha256"
        events = journal(execution, profile["experiment_id"])
        count_events += len(events)
        by_attempt = Counter(
            e["lineage"]["attempt_id"] for e in events if e["kind"] == "action_admitted"
        )
        assert len(profile["trials"]) == 30
        for trial in profile["trials"]:
            cut = parse(read_cas(cas, trial["cut"]))
            assert trial["restored"] == trial["sibling"]
            restored = parse(read_cas(cas, trial["restored"]))
            assert restored["cut"] == trial["cut"] and restored["probes"] == cut["probes"]
            assert [c["component_id"] for c in cut["components"]] == [
                "service",
                "database",
                "queue",
                "browser",
            ]
            assert restored["components"] == cut["components"]
            payloads = {c["component_id"]: read_cas(cas, c["artifact"]) for c in cut["components"]}
            assert len(payloads) == 4 and all(payloads.values())
            assert trial["cut_bytes"] == trial["cut"]["size"] + sum(map(len, payloads.values()))
            assert (
                trial["omitted_components_rejected"] == 1
                and trial["first_restore_divergence"] == "database"
            )
            assert read_cas(cas, trial["omitted"]) == payloads["queue"]
            valid = parse(read_cas(cas, trial["outcome"]))
            invalid = parse(read_cas(cas, trial["invalid_outcome"]))
            assert valid["parent_cut"] == invalid["parent_cut"] == trial["cut"]
            assert (
                valid["restore_receipt"] == trial["restored"] and invalid["restore_receipt"] is None
            )
            assert valid["evaluation"]["result"]["kind"] == "scored"
            assert valid["evaluation"]["result"]["scalar"] == 1.0
            assert invalid["evaluation"]["result"]["reason"] == "incompatible_state"
            assert by_attempt[valid["lineage"]["attempt_id"]] == 1
            assert by_attempt[invalid["lineage"]["attempt_id"]] == 0
            assert min(trial["cut_ns"], trial["restore_ns"]) > 0
            count_trials += 1
    assert {p["profile"] for p in report["profiles"]} == {
        "inventory",
        "review",
    } and count_trials == 60
    return {
        "report_sha256": digest(raw),
        "native_trials": count_trials,
        "audited_events": count_events,
        "omission_rejections": count_trials,
        "original_sibling_restore_matches": count_trials,
        "chromium": report["chromium"],
        "playwright": report["playwright"],
    }


def verify_vm(base):
    raw = (base / "report.json").read_bytes()
    report = parse(raw)
    assert report["kind"] == "continuum.r2-qemu-vm" and len(report["trials"]) == 30
    cas = base / "artifacts" / "sha256"
    bytes_by_digest = {}
    for index, trial in enumerate(report["trials"], 1):
        ref = trial["cut"]
        cut = parse(read_cas(cas, ref))
        assert (
            cut["initial"]
            == trial["warm_initial"]
            == trial["unchanged_after_probe"]
            == trial["sibling_after_original"]
            == {"completed": 7, "pending": 3}
        )
        assert (
            trial["original_next"]
            == trial["validation_next"]
            == trial["original_after_alternative"]
            == {"completed": 10, "pending": 0}
        )
        assert trial["alternative_next"] == {"completed": 8, "pending": 0}
        assert trial["cold_initial"] == trial["cold_next"] == {"completed": 0, "pending": 0}
        assert trial["first_cold_divergence"] == "initial_serial_state" and trial["index"] == index
        assert cut["format"] == "single-disk-internal-vmstate-v1"
        assert trial["file_bytes"] == cut["snapshot"]["size"]
        assert cut["snapshot"]["size"] - cut["base"]["size"] == trial["changed_file_bytes"]
        bytes_by_digest[ref["digest"]] = len(read_cas(cas, ref))
        for image in (cut["base"], cut["snapshot"]):
            bytes_by_digest[image["digest"]] = len(read_cas(base / "vm-images", image, split=False))
    assert sum(bytes_by_digest.values()) == report["artifact_bytes"]
    return {
        "report_sha256": digest(raw),
        "native_trials": 30,
        "cold_state_divergences": 30,
        "sibling_isolation_matches": 30,
        "verified_cas_objects": len(bytes_by_digest),
        "verified_cas_bytes": sum(bytes_by_digest.values()),
    }


def verify_restoration(base):
    """Reassemble and check all three retained workspace representations."""
    report_raw = (base / "report.json").read_bytes()
    report = parse(report_raw)
    raw = (base / "workspace-trials.jsonl").read_bytes()
    assert raw.endswith(b"\n") and digest(raw) == report["samples_sha256"]
    records = [parse(line) for line in raw.splitlines()]
    repeats = report["trials_per_pair"]
    assert repeats in (1, 30)
    cas_root = base / "cas-store" / "streaming"
    manifests = cas_root / "cas" / "manifests" / "sha256"
    blobs = cas_root / "objects" / "sha256"
    registry = cas_root / "cas" / "registry.sqlite3"
    sidecars = [
        registry.with_name(registry.name + suffix) for suffix in ("-wal", "-shm", "-journal")
    ]
    assert not any(path.exists() for path in sidecars)
    with closing(
        sqlite3.connect(registry.resolve().as_uri() + "?mode=ro&immutable=1", uri=True)
    ) as db:
        assert db.execute("PRAGMA quick_check").fetchall() == [("ok",)]
        bindings = {
            name: {"digest": key, "size": size}
            for name, key, size in db.execute(
                "SELECT roots.name,objects.digest,objects.size FROM roots JOIN objects "
                "ON roots.kind=objects.kind AND roots.digest=objects.digest "
                "WHERE objects.kind='manifest'"
            )
        }
    seen = {manifests: set(), blobs: set()}
    summaries = defaultdict(list)
    for row, (profile, ordinal, method) in zip(
        records,
        product(FAMILIES[:2], range(repeats), METHODS),
        strict=True,
    ):
        assert (row["profile"], row["ordinal"], row["method"]) == (profile, ordinal, method)
        source = task_recipe(profile, ordinal)
        work = dict(schema_version=1, inspected=False, writes=0, result=None)
        files = {"state/task.json": canonical(source), "state/work.json": canonical(work)}
        for i in range(8):
            frame = f"frame-{i:02d}.dat"
            seed = canonical(("synthetic-frames-v1", profile, frame))
            files[f"fixtures/{frame}"] = shake_256(seed).digest(8192)
        assert row["cut"] == digest(canonical(sorted((k, digest(v)) for k, v in files.items())))
        assert row["logical_bytes"] == sum(map(len, files.values()))
        assert row["treatment"] == expected_values(source)[0] and row["sibling_unchanged"] is True
        assert row["first_missing_divergence"] == "workspace-inventory"
        assert row["first_version_divergence"] == "work-schema-version"
        assert row["treatment_ns"] > 0
        assert all(
            row[column][unit] > 0
            for column, unit in product(("capture", "restore"), ("elapsed_ns", "python_peak_bytes"))
        )
        name = f"{profile}-{ordinal:02d}"
        retained = base / method / name
        if method == "full-copy":
            actual = {
                p.relative_to(retained).as_posix(): p.read_bytes()
                for p in retained.glob("*/*")
                if p.is_file()
            }
            assert actual == files
            size = sum(map(len, actual.values()))
        elif method == "logical-reconstruction":
            recipe = retained.read_bytes()
            assert parse(recipe) == {
                "recipe": "synthetic-frames-v1",
                "schema_version": 1,
                "state": {"schema_version": 1, "task": source, "work": work},
            }
            size = len(recipe)
        else:
            manifest_ref = bindings.pop("retained_" + name)
            manifest = parse(read_cas(manifests, manifest_ref))
            assert manifest["format"] == "streaming-workspace-v1"
            assert {
                entry["path"] for entry in manifest["entries"] if entry["kind"] == "directory"
            } == {"fixtures", "state"}
            actual = {
                entry["path"]: read_cas(blobs, entry["blob"])
                for entry in manifest["entries"]
                if entry["kind"] == "file"
            }
            assert actual == files
            size = 0
            references = [(manifests, manifest_ref)] + [
                (blobs, item["blob"]) for item in manifest["entries"] if item["blob"] is not None
            ]
            for directory, ref in references:
                key = ref["digest"][7:]
                if key not in seen[directory]:
                    size += ref["size"]
                    seen[directory].add(key)
        assert size == row["retained_bytes"]
        summaries[profile, method].append(row)
    assert not bindings
    for directory, keys in seen.items():
        assert keys == {p.name for p in directory.glob("*/*") if p.is_file()}
    for summary, ((profile, method), group) in zip(
        report["summaries"], summaries.items(), strict=True
    ):
        expected = {"profile": profile, "method": method, "trials": repeats}
        for category in ("capture", "restore"):
            values = sorted(row[category]["elapsed_ns"] for row in group)
            expected[category + "_median_ns"] = median(values)
            expected[category + "_p95_ns"] = values[(95 * repeats + 99) // 100 - 1]
            expected[category + "_python_peak_bytes"] = max(
                row[category]["python_peak_bytes"] for row in group
            )
        for category in ("logical_bytes", "retained_bytes"):
            expected[category + "_total"] = sum(row[category] for row in group)
        assert summary == expected, (summary, expected)
    return {
        "report_sha256": digest(report_raw),
        "samples_sha256": digest(raw),
        "reconciled_trials": len(records),
        "verified_manifests": len(seen[manifests]),
        "verified_file_blobs": len(seen[blobs]),
    }


def main():
    if not __debug__:
        raise SystemExit("run without Python optimization to enable verification checks")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("study", choices=("workspace", "restoration", "browser", "vm"))
    parser.add_argument("source", type=Path)
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    verifier = {
        "workspace": verify_workspace,
        "restoration": verify_restoration,
        "browser": verify_browser,
        "vm": verify_vm,
    }[args.study]
    result = json.dumps(verifier(args.source), indent=2, sort_keys=True) + "\n"
    if args.output:
        with args.output.open("x", encoding="utf-8", newline="\n") as handle:
            handle.write(result)
    print(result, end="")


if __name__ == "__main__":
    main()
