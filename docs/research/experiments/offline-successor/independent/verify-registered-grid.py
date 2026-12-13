"""Independently reconcile every receipt and estimate in the registered allocation study."""

import argparse
import json
from collections import Counter, defaultdict
from hashlib import sha256
from itertools import combinations, product
from math import fsum, isclose, log, sqrt
from pathlib import Path
from random import Random
from statistics import mean, median

METHODS = ("uniform", "mutation", "boundary", "variance-cost", "confidence")


def canon(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode()


def digest(data):
    return "sha256:" + sha256(data).hexdigest()


def close(value, expected):
    assert value is None if expected is None else isclose(value, expected, abs_tol=1e-12), (
        value,
        expected,
    )


def fixture(roots):
    variants = {}
    for number in roots:
        root = digest(canon(("adaptive-pilot-held-out-root-v1", number)))
        candidate = digest(canon((root, "registered-alternative")))
        original = 2 + (number % 4)
        shift = (0, 3, -1, 1, 2, 0)[number % 6]
        variants[candidate] = {
            "root_id": root,
            "candidate_id": candidate,
            "family": ["delayed", "sparse", "interacting"][number % 3],
            "pair_units": 4 + 2 * (number % 3),
            "features": [
                {"name": "boundary", "value": float(not (number * 7) % 5)},
                {"name": "mutation", "value": float((number * 5 + 9) % 7)},
            ],
            "original_tenths": original,
            "alternative_tenths": original + shift,
            "effect": shift / 10,
        }
    return variants


def reading(candidate, phase, seed, repeat):
    stream_id = sha256(
        canon(
            (
                "adaptive-cost-samples-v1",
                phase,
                seed,
                candidate["candidate_id"],
                repeat,
            )
        )
    ).hexdigest()
    rng = Random(int(stream_id, 16))
    shared = rng.randrange(10)
    barrier = rng.randrange(20)
    return {
        "original": {
            "status": "invalid" if barrier == 0 else "scored",
            "value": None if barrier == 0 else float(shared < candidate["original_tenths"]),
        },
        "alternative": {
            "status": "missing" if barrier == 1 else "scored",
            "value": None if barrier == 1 else float(shared < candidate["alternative_tenths"]),
        },
    }


def priority(method, candidate, history):
    if method == "uniform":
        return 0.0
    features = {item["name"]: item["value"] for item in candidate["features"]}
    seen = len(history) + 1
    if method in features:
        return (1 + features[method]) / seen
    usable = [value for value in history if value is not None]
    current_mean = mean(usable) if usable else 0.0
    if method == "confidence":
        return (current_mean + sqrt(2 * log(2 + seen) / seen)) / sqrt(candidate["pair_units"])
    assert method == "variance-cost"
    variance = (fsum((item - current_mean) ** 2 for item in usable) + 0.5) / (len(usable) + 2)
    return variance / (seen * (seen + 1) * candidate["pair_units"])


def cost_receipts(data, refs, *, budget, seed, method, phase, selected=None):
    confirmation = phase == "confirmation"
    ids = [selected] if confirmation else sorted(refs)
    min_pairs = 8 if confirmation else 2
    maximum_pairs = 8 if confirmation else 64
    scan = 0 if confirmation else len(ids)
    remaining = budget - scan
    mandatory = [key for key in ids for _ in range(min_pairs)]
    histories = {key: [] for key in ids}
    statuses = Counter()
    rng = Random(seed)
    rows = [json.loads(line) for line in data.splitlines()]
    assert not data or data.endswith(b"\n")
    for ordinal, row in enumerate(rows):
        assert row["schema_version"] == 2
        choice = row["selection"]
        assert choice["schema_version"] == 2 and choice["ordinal"] == ordinal
        assert choice["remaining_before"] == remaining
        if ordinal < len(mandatory):
            assert choice["stage"] == "mandatory-pilot"
            candidate_id = mandatory[ordinal]
            assert choice["eligible"] == choice["best"] == 1 and choice["preferred"]
            p = 1.0
        else:
            assert choice["stage"] == "adaptive"
            eligible = [
                key
                for key in ids
                if len(histories[key]) < maximum_pairs and refs[key]["pair_units"] <= remaining
            ]
            scores = [priority(method, refs[key], histories[key]) for key in eligible]
            best = [
                key for key, value in zip(eligible, scores, strict=True) if value == max(scores)
            ]
            candidate_id = rng.choice(eligible if rng.random() < 0.1 else best)
            assert choice["eligible"] == len(eligible) and choice["best"] == len(best)
            assert choice["preferred"] == (candidate_id in best)
            p = 0.1 / len(eligible) + (0.9 / len(best) if candidate_id in best else 0)
        assert choice["candidate_id"] == candidate_id
        close(choice["conditional_probability"], p)
        repeat = len(histories[candidate_id])
        assert choice["repeat"] == repeat
        assert choice["charge"] == refs[candidate_id]["pair_units"] <= remaining
        remaining -= choice["charge"]
        sample = reading(refs[candidate_id], phase, seed, repeat)
        assert row["reading"] == sample
        statuses.update([sample[key]["status"] for key in ("original", "alternative")])
        before, after = sample["original"]["value"], sample["alternative"]["value"]
        histories[candidate_id].append(
            after - before if before is not None and after is not None else None
        )
    assert len(rows) >= len(mandatory)
    assert not any(
        len(histories[key]) < maximum_pairs and refs[key]["pair_units"] <= remaining for key in ids
    )
    valid = {
        key: [value for value in pairs if value is not None] for key, pairs in histories.items()
    }
    return scan, budget - scan - remaining, valid, statuses, len(rows)


def cell_check(directory, row, refs):
    discovery = (directory / "discovery.jsonl").read_bytes()
    confirmation = (directory / "confirmation.jsonl").read_bytes()
    assert row["discovery_digest"] == digest(discovery)
    assert row["confirmation_digest"] == digest(confirmation)
    charged = cost_receipts(
        discovery,
        refs,
        budget=row["discovery_budget"],
        seed=row["seed"],
        method=row["method"],
        phase="discovery",
    )
    scan, units, outcomes, statuses, discovery_pairs = charged
    assert row["scan_units"] == scan and row["discovery_pair_units"] == units
    assert row["paid_provider_calls"] == 0 and row["discovery_complete_pairs"] == sum(
        len(values) for values in outcomes.values()
    )
    assert row["discovery_missing_arms"] == statuses["missing"]
    assert row["discovery_invalid_arms"] == statuses["invalid"]
    estimates = {key: mean(values) for key, values in outcomes.items() if values}
    assert row["covered_roots"] == len(estimates)
    assert row["covered_families"] == len({refs[key]["family"] for key in estimates})
    close(
        row["covered_rmse"],
        sqrt(mean([(estimate - refs[key]["effect"]) ** 2 for key, estimate in estimates.items()])),
    )
    comparisons = []
    for left, right in combinations(sorted(estimates), 2):
        if refs[left]["effect"] == refs[right]["effect"]:
            continue
        comparisons.append(
            0.5
            if estimates[left] == estimates[right]
            else float(
                (estimates[left] > estimates[right])
                == (refs[left]["effect"] > refs[right]["effect"])
            )
        )
    close(row["ranking_agreement"], mean(comparisons) if comparisons else None)
    rare = [key for key, value in refs.items() if value["effect"] >= 0.3]
    close(
        row["rare_state_recall"],
        mean([float(estimates.get(key, -1.0) >= 0.2) for key in rare]) if rare else None,
    )
    selected = sorted(estimates, key=lambda key: (-estimates[key], key))[0]
    assert row["selected"] == selected
    _, holdout_cost, holdout_outcomes, _, holdout_pairs = cost_receipts(
        confirmation,
        refs,
        budget=64,
        seed=row["seed"],
        method="uniform",
        phase="confirmation",
        selected=selected,
    )
    assert holdout_pairs == 8 and row["confirmation_units"] == holdout_cost
    scores = holdout_outcomes[selected]
    assert row["confirmation_complete_pairs"] == len(scores)
    radius = sqrt(2 * log(40) / 8)
    rho = (8 - len(scores)) / 8
    logical_lower = max(-1.0, fsum(scores) / 8 - radius - rho)
    logical_upper = min(1.0, fsum(scores) / 8 + radius + rho)
    endpoints = row["confirmation_interval"]
    close(endpoints[0], logical_lower)
    close(endpoints[1], logical_upper)
    assert row["confirmation_contains_exact_effect"] == (
        logical_lower <= refs[selected]["effect"] <= logical_upper
    )
    return discovery_pairs, holdout_pairs


def audit_registered(output):
    report_bytes = (output / "report.json").read_bytes()
    report = json.loads(report_bytes)
    protocol = report["protocol"]
    budgets = [240, 480, 960, 1920]
    seeds = list(range(4100, 4120))
    roots = list(range(48, 60))
    assert protocol["preset"] == "registered"
    assert protocol["budgets"] == budgets and protocol["seeds"] == seeds
    assert protocol["held_out_roots"] == roots
    assert tuple(protocol["methods"]) == METHODS
    assert protocol["fixture"] == "held-out-paired-bernoulli-v1"
    assert protocol["confirmation_pairs"] == 8 and protocol["confirmation_reserve_units"] == 64
    assert protocol["target_rmse"] == 0.15 and protocol["target_coverage"] == 0.90
    assert not set(roots) & set(range(60, 64)) and not set(seeds) & {701, 702}

    refs = fixture(roots)
    ref_bytes = (output / "references.json").read_bytes()
    assert report["reference_digest"] == digest(ref_bytes)
    reference_rows = json.loads(ref_bytes)
    assert len(reference_rows) == len(refs)
    assert {item["candidate"]["candidate_id"] for item in reference_rows} == set(refs)
    for original in reference_rows:
        candidate = original["candidate"]
        expected = refs[candidate["candidate_id"]]
        assert candidate == {
            k: v
            for k, v in expected.items()
            if k not in {"original_tenths", "alternative_tenths", "effect"}
        }
        assert original["original_tenths"] == expected["original_tenths"]
        assert original["alternative_tenths"] == expected["alternative_tenths"]

    table = (output / "cells.jsonl").read_bytes()
    assert report["cells_digest"] == digest(table)
    rows = [json.loads(line) for line in table.splitlines()]
    assert len(rows) == report["cells"] == 400
    attempts = [0, 0]
    groups = defaultdict(list)
    identities = tuple(product(budgets, seeds, METHODS))
    expected_paths = {"report.json", "cells.jsonl", "references.json"}
    for i, (row, key) in enumerate(zip(rows, identities, strict=True)):
        assert key == (row["discovery_budget"], row["seed"], row["method"])
        folder = output / "cells" / str(i)
        counts = cell_check(folder, row, refs)
        attempts[0] += counts[0]
        attempts[1] += counts[1]
        groups[(row["method"], row["discovery_budget"])].append(row)
        expected_paths.update(f"cells/{i}/{phase}.jsonl" for phase in ("discovery", "confirmation"))

    manifest = {
        path.relative_to(output).as_posix(): digest(path.read_bytes())
        for path in sorted(output.rglob("*"))
        if path.is_file()
    }
    assert set(manifest) == expected_paths
    assert report["paid_provider_calls"] == 0
    assert report["inference_scope"] == "selected-fixture-states"
    assert report["discovery_units"] == sum(
        row["scan_units"] + row["discovery_pair_units"] for row in rows
    )
    assert report["confirmation_units"] == sum(row["confirmation_units"] for row in rows)
    assert report["selected_cells"] == len(rows)
    assert report["confirmation_intervals_covering_exact_effect"] == sum(
        row["confirmation_contains_exact_effect"] for row in rows
    )
    curve = report["cost_curve"]
    assert len(curve) == len(groups) == 20
    assert {(p["method"], p["discovery_budget"]) for p in curve} == set(groups)
    for point in curve:
        cells = groups[(point["method"], point["discovery_budget"])]
        assert point["allocation_seeds"] == len(cells) == 20
        assert point["confirmation_intervals"] == len(cells)
        close(
            point["mean_total_units"],
            mean(
                [
                    cell["scan_units"] + cell["discovery_pair_units"] + cell["confirmation_units"]
                    for cell in cells
                ]
            ),
        )
        close(point["mean_covered_rmse"], mean([cell["covered_rmse"] for cell in cells]))
        close(
            point["empirical_confirmation_coverage"],
            mean([cell["confirmation_contains_exact_effect"] for cell in cells]),
        )
        assert point["met_cost_target"] == (
            point["mean_covered_rmse"] <= 0.15 and point["empirical_confirmation_coverage"] >= 0.90
        )
    assert len(report["cost_to_target"]) == len(METHODS)
    targets = {}
    for target, method in zip(report["cost_to_target"], METHODS, strict=True):
        assert method == target["method"]
        qualifying = sorted(
            (item for item in curve if item["method"] == method and item["met_cost_target"]),
            key=lambda item: item["discovery_budget"],
        )
        expected = qualifying[0] if qualifying else {}
        assert target["discovery_budget"] == expected.get("discovery_budget")
        close(target["mean_total_units"], expected.get("mean_total_units"))
        targets[method] = target["mean_total_units"]
    uniform = targets["uniform"]
    return {
        "report_sha256": digest(report_bytes),
        "cell_table_sha256": report["cells_digest"],
        "root_count": len(roots),
        "raw_cells_reconciled": len(rows),
        "exact_receipt_inventory_files": len(manifest),
        "exact_receipt_inventory_sha256": digest(canon(manifest)),
        "discovery_pair_receipts": attempts[0],
        "confirmation_pair_receipts": attempts[1],
        "discovery_units": report["discovery_units"],
        "confirmation_units": report["confirmation_units"],
        "confirmed_intervals_with_exact_effect": report[
            "confirmation_intervals_covering_exact_effect"
        ],
        "median_confirmation_interval_width": median(
            row["confirmation_interval"][1] - row["confirmation_interval"][0] for row in rows
        ),
        "paid_provider_calls": 0,
        "registered_budgets": budgets,
        "registered_seeds": seeds,
        "registered_roots": roots,
        "phase_streams_independently_replayed": True,
        "paired_target_cost_reduction_vs_uniform": {
            method: (None if value is None or uniform is None else 1 - value / uniform)
            for method, value in targets.items()
        },
    }


def main():
    if not __debug__:
        raise SystemExit("run without Python optimization to enable verification checks")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path)
    parser.add_argument("--result", type=Path)
    args = parser.parse_args()
    result = json.dumps(audit_registered(args.source), sort_keys=True, indent=2) + "\n"
    if args.result is not None:
        with args.result.open("x", encoding="utf-8", newline="\n") as target:
            target.write(result)
    print(result, end="")


if __name__ == "__main__":
    main()
