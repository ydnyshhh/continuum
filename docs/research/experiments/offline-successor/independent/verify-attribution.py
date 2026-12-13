"""Read the registered attribution evidence independently using the standard library."""

import argparse
import json
import math
from collections import Counter, defaultdict
from fractions import Fraction
from functools import cache
from hashlib import sha256
from itertools import product
from pathlib import Path
from random import Random
from statistics import correlation, fmean

FAMILIES = ("delayed", "interaction", "recovery", "null")
ARMS = ("original", "change", "equivalent", "boost")
PREFIXES = (2, 4, 8, 16, 32, 64)


def encoded(value):
    return json.dumps(
        value, separators=(",", ":"), sort_keys=True, ensure_ascii=False, allow_nan=False
    ).encode()


def identity(payload):
    return "sha256:" + sha256(payload).hexdigest()


def load(raw):
    value = json.loads(raw)
    assert encoded(value) == raw, "noncanonical record"
    return value


def rows(path):
    data = path.read_bytes()
    assert data.endswith(b"\n")
    return [load(row) for row in data.splitlines()]


def fields(actual, expected):
    assert set(expected) <= set(actual)
    for key, value in expected.items():
        other = actual[key]
        if isinstance(value, float):
            assert math.isclose(other, value, rel_tol=1e-12, abs_tol=1e-14), (key, other, value)
        elif isinstance(value, dict):
            fields(other, value)
        else:
            assert other == value, (key, other, value)


def root_recipes(preset):
    sizes = (3, 9) if preset == "registered" else (1, 2)
    for split, count in zip(("dev", "test"), sizes, strict=True):
        for family, number in product(FAMILIES, range(count)):
            recipe = encoded(("r0b-root-v1", preset, 703119, split, family, number))
            stream = sha256(recipe).digest()
            horizon = 3 + stream[0] % 4
            yield dict(
                root_id=identity(recipe),
                split=split,
                family=family,
                ordinal=number,
                horizon=horizon,
                consequential=stream[1] % (horizon - 1),
                reward_floor=2 + stream[2] % 3,
                original_signal=3 + stream[3] % 3,
                original_support=4 + stream[4] % 4,
                candidates=[list(ARMS[: 2 + item % 3]) for item in stream[5 : 5 + horizon]],
                mutations=[item % 8 for item in stream[11 : 11 + horizon]],
            )


def effective_draws(root, cut, arm, signal, support):
    signal_stage = root["consequential"]
    delta = {"original": 0, "change": 5, "equivalent": 0, "boost": 8}[arm]
    if cut["ordinal"] <= signal_stage:
        signal = signal < root["original_signal"] + (delta if cut["ordinal"] == signal_stage else 0)
    else:
        signal = cut["state"]["signal"]
    if cut["ordinal"] <= signal_stage + 1:
        support = support < root["original_support"] + (
            delta if cut["ordinal"] == signal_stage + 1 else 0
        )
    else:
        support = cut["state"]["support"]
    return signal, support


def terminal(root, signal, support, draw):
    floor = root["reward_floor"]
    match root["family"]:
        case "null":
            return int((15 - draw if signal ^ support else draw) < floor)
        case "delayed":
            productive = signal
        case "interaction":
            productive = signal and support
        case "recovery":
            productive = signal or support
        case family:
            raise AssertionError(family)
    return int(draw < floor + 9 * productive)


def exact_probability(root, cut, arm):
    points = Counter(effective_draws(root, cut, arm, a, b) for a, b in product(range(16), repeat=2))
    successes = sum(
        weight * terminal(root, *state, draw)
        for state, weight in points.items()
        for draw in range(16)
    )
    return Fraction(successes, 16**3)


def check_history(root, cut):
    tape = sha256(encoded(("r0b-historical-v1", 701371, root["root_id"]))).digest()
    stage = root["consequential"]
    signal = tape[stage] % 16 < root["original_signal"]
    support = tape[stage + 1] % 16 < root["original_support"]
    ordinal = cut["ordinal"]
    fields(
        cut,
        {
            "state": {
                "signal": signal if stage < ordinal else False,
                "support": support if stage + 1 < ordinal else False,
            },
            "historical_reward": terminal(root, signal, support, tape[root["horizon"]] % 16),
            "candidates": root["candidates"][ordinal],
            "mutation": root["mutations"][ordinal],
        },
    )


def stream(root, cut, arm, phase, prefix):
    result = []
    seed = {"discovery": 390653, "confirmation": 930553}[phase]
    stage = root["consequential"]
    for replicate in range(64):
        tape = sha256(
            encoded(
                ("r0b-tape-v1", phase, seed, root["root_id"], cut["ordinal"], prefix, replicate)
            )
        ).digest()
        state = effective_draws(root, cut, arm, tape[stage] % 16, tape[stage + 1] % 16)
        result.append(str(terminal(root, *state, tape[root["horizon"]] % 16)))
    return "".join(result)


@cache
def cp_tail(count, n, cutoff):
    if count == 0:
        return 0.0
    left, right = 0.0, 1.0
    for _ in range(53):
        value = (left + right) / 2
        mass = sum(math.comb(n, k) * value**k * (1 - value) ** (n - k) for k in range(count, n + 1))
        if mass > cutoff:
            right = value
        else:
            left = value
    return (left + right) / 2


def difference(original, alternative, n, multiplicity):
    diffs = Counter(int(b) - int(a) for a, b in zip(original[:n], alternative[:n], strict=True))
    wins, losses = diffs[1], diffs[-1]
    cutoff = 0.05 / (4 * multiplicity)
    low = cp_tail(wins, n, cutoff) + cp_tail(n - losses, n, cutoff) - 1
    high = 1 - cp_tail(n - wins, n, cutoff) - cp_tail(losses, n, cutoff)
    return (wins - losses) / n, low, high


def ranks(values):
    ordered = sorted(values)
    positions = defaultdict(list)
    for index, value in enumerate(ordered):
        positions[value].append(index)
    return [fmean(positions[value]) for value in values]


def top_weights(values, count):
    threshold = sorted(values, reverse=True)[count - 1]
    weights = {value: float(value > threshold) for value in values}
    weights[threshold] = (count - sum(value > threshold for value in values)) / values.count(
        threshold
    )
    return [weights[value] for value in values]


def bootstrap(values, seed):
    gen = Random(seed)
    estimates = sorted(fmean(gen.choices(values, k=len(values))) for _ in range(1000))
    return [estimates[24], estimates[974]]


def compare_interval(actual, expected):
    for a, b in zip(actual, expected, strict=True):
        assert math.isclose(a, b, abs_tol=1e-14), (actual, expected)


def check_prefix(summary, prefix, roots, cuts, exact, discovery, confirmation):
    means = {key: bits.count("1", 0, prefix) / prefix for key, bits in discovery.items()}
    pooled_by_root = defaultdict(list)
    effects = []
    stochastic_nulls = []
    rankings = {
        name: [] for name in ("terminal", "random", "mutation", "position", "replay", "truth")
    }
    candidates = defaultdict(list)
    cost = 0
    for cut_id, cut in cuts.items():
        root_id, cut_at = cut["root_id"], cut["ordinal"]
        arms = cut["candidates"]
        base = (cut_id, "original")
        rankings["terminal"].append(cut["historical_reward"])
        rankings["random"].append(
            float(
                int.from_bytes(sha256(encoded(("r0b-rank-v1", 518047, cut_id))).digest()[:8], "big")
            )
        )
        rankings["mutation"].append(cut["mutation"])
        rankings["position"].append(-cut_at)
        rankings["replay"].append(max(means[cut_id, arm] for arm in arms) - means[base])
        rankings["truth"].append(float(max(exact[cut_id, arm] for arm in arms) - exact[base]))
        for arm in arms:
            key = (cut_id, arm)
            truth = float(exact[key])
            historical_error = abs(cut["historical_reward"] - truth)
            replay_error = abs(means[key] - truth)
            pooled_by_root[root_id].append((historical_error, replay_error))
            cost += prefix * (roots[root_id]["horizon"] - cut_at)
            if arm != "original":
                contrast = (
                    float(exact[key] - exact[base]),
                    *difference(discovery[base], discovery[key], prefix, len(arms) - 1),
                )
                effects.append(contrast)
                root = roots[root_id]
                if (
                    root["family"] == "null"
                    and arm in ("change", "boost")
                    and cut_at in range(root["consequential"], root["consequential"] + 2)
                ):
                    stochastic_nulls.append(contrast)
            if arm in ("change", "boost"):
                candidates[root_id].append((means[base] - means[key], cut_id, arm))
    root_historical = [fmean(h for h, _ in es) for es in pooled_by_root.values()]
    root_replay = [fmean(r for _, r in es) for es in pooled_by_root.values()]
    for index, (name, root_errors) in enumerate(
        (("terminal_q", root_historical), ("replay_q", root_replay))
    ):
        squared = [fmean(row[index] ** 2 for row in group) for group in pooled_by_root.values()]
        fields(summary[name], {"mae": fmean(root_errors), "rmse": math.sqrt(fmean(squared))})
        compare_interval(
            summary[name]["root_bootstrap_mae_95"], bootstrap(root_errors, 292007 + prefix)
        )
    compare_interval(
        summary["paired_root_bootstrap_replay_minus_terminal_mae_95"],
        bootstrap(
            [b - a for a, b in zip(root_historical, root_replay, strict=True)], 292007 + prefix
        ),
    )
    nulls = [(estimate, low, high) for truth, estimate, low, high in effects if truth == 0]
    fields(
        summary,
        {
            "paired_repeats": prefix,
            "discovery_action_units": cost,
            "contrasts": len(effects),
            "effect_mae": fmean(abs(truth - estimate) for truth, estimate, _, _ in effects),
            "sign_correct": sum(
                (truth > 0, truth < 0) == (estimate > 0, estimate < 0)
                for truth, estimate, _, _ in effects
            ),
            "effect_intervals_covering_truth": sum(a <= t <= b for t, _, a, b in effects),
            "null_contrasts": len(nulls),
            "null_excluded_zero": sum(a > 0 or b < 0 for _, a, b in nulls),
            "stochastic_null_contrasts": len(stochastic_nulls),
            "stochastic_null_excluded_zero": sum(a > 0 or b < 0 for _, _, a, b in stochastic_nulls),
            "null_mean_estimate": fmean(e for e, _, _ in nulls),
            "null_mean_absolute_estimate": fmean(abs(e) for e, _, _ in nulls),
        },
    )
    count = len(cuts) // 5
    truth = rankings.pop("truth")
    weights = top_weights(truth, count)
    for (name, values), row in zip(rankings.items(), summary["ranking"], strict=True):
        rho = (
            correlation(ranks(values), ranks(truth))
            if len(set(values)) > 1 and len(set(truth)) > 1
            else None
        )
        recall = (
            math.fsum(a * b for a, b in zip(weights, top_weights(values, count), strict=True))
            / count
        )
        fields(row, {"method": name, "spearman": rho, "top_k": count, "top_k_recall": recall})
    confirm_effects = []
    confirm_cost = 0
    for root_id, choices in candidates.items():
        _, cut_id, arm = min(choices)
        cut = cuts[cut_id]
        root = roots[root_id]
        original = stream(root, cut, "original", "confirmation", prefix)
        alternative = stream(root, cut, arm, "confirmation", prefix)
        sample = confirmation[prefix, root_id]
        fields(
            sample,
            {
                "root_id": root_id,
                "cut_id": cut_id,
                "arm": arm,
                "discovery_prefix": prefix,
                "original": original,
                "alternative": alternative,
            },
        )
        confirm_effects.append(
            (
                float(exact[cut_id, arm] - exact[cut_id, "original"]),
                *difference(original, alternative, 64, 1),
            )
        )
        confirm_cost += 128 * (root["horizon"] - cut["ordinal"])
    fields(
        summary["confirmation"],
        {
            "selected": len(confirm_effects),
            "action_units": confirm_cost,
            "positive": sum(a > 0 for _, _, a, _ in confirm_effects),
            "covered": sum(a <= t <= b for t, _, a, b in confirm_effects),
            "exact_positive": sum(t > 0 for t, _, _, _ in confirm_effects),
            "false_positive": sum(t <= 0 and a > 0 for t, _, a, _ in confirm_effects),
            "selected_null": sum(t == 0 for t, _, _, _ in confirm_effects),
            "null_positive": sum(t == 0 and a > 0 for t, _, a, _ in confirm_effects),
        },
    )
    return confirm_cost


def verify(base):
    expected = {
        "protocol.json",
        "roots.jsonl",
        "cuts.jsonl",
        "exact.jsonl",
        "discovery.jsonl",
        "confirmation.jsonl",
    }
    assert {p.name for p in base.iterdir()} == expected | {"report.json", "manifest.json"}
    manifest_bytes = (base / "manifest.json").read_bytes()
    files = load(manifest_bytes)["files"]
    assert set(files) == expected and all(
        identity((base / k).read_bytes()) == v for k, v in files.items()
    )
    protocol = load((base / "protocol.json").read_bytes())
    assert protocol["preset"] in ("registered", "smoke")
    assert protocol["prefixes"] == list(PREFIXES)
    roots = {}
    for actual, planned in zip(
        rows(base / "roots.jsonl"), root_recipes(protocol["preset"]), strict=True
    ):
        fields(actual, planned)
        roots[actual["root_id"]] = actual
    test_roots = [r for r in roots.values() if r["split"] == "test"]
    cuts = {}
    planned_cuts = ((r, ordinal) for r in test_roots for ordinal in range(r["horizon"]))
    for cut, (root, ordinal) in zip(rows(base / "cuts.jsonl"), planned_cuts, strict=True):
        fields(cut, {"root_id": root["root_id"], "ordinal": ordinal})
        check_history(root, cut)
        cuts[identity(encoded(cut))] = cut
    exact, sampled = {}, {}
    cases = ((cut_id, cut, arm) for cut_id, cut in cuts.items() for arm in cut["candidates"])
    for reference, sample, (cut_id, cut, arm) in zip(
        rows(base / "exact.jsonl"), rows(base / "discovery.jsonl"), cases, strict=True
    ):
        root = roots[cut["root_id"]]
        key = (cut_id, arm)
        expected = exact_probability(root, cut, arm)
        common = {"cut_id": cut_id, "root_id": cut["root_id"], "arm": arm}
        fields(
            reference,
            {**common, "numerator": expected.numerator, "denominator": expected.denominator},
        )
        fields(sample, {**common, "outcomes": stream(root, cut, arm, "discovery", 0)})
        exact[key], sampled[key] = expected, sample["outcomes"]
    confirm = {}
    for row, (prefix, root) in zip(
        rows(base / "confirmation.jsonl"), product(PREFIXES, test_roots), strict=True
    ):
        fields(row, {"discovery_prefix": prefix, "root_id": root["root_id"]})
        confirm[prefix, root["root_id"]] = row
    report_bytes = (base / "report.json").read_bytes()
    report = load(report_bytes)
    cost = sum(
        check_prefix(summary, prefix, roots, cuts, exact, sampled, confirm)
        for summary, prefix in zip(report["prefixes"], PREFIXES, strict=True)
    )
    fields(
        report,
        {
            "protocol": protocol,
            "manifest": identity(manifest_bytes),
            "dev_roots": len(roots) - len(test_roots),
            "test_roots": len(test_roots),
            "test_cuts": len(cuts),
            "test_families": dict(Counter(r["family"] for r in test_roots)),
            "exact_values": len(exact),
            "discovery_rollouts": 64 * len(sampled),
            "confirmation_rollouts": 128 * len(confirm),
            "historical_action_units": sum(root["horizon"] for root in test_roots),
            "confirmation_action_units": cost,
            "paid_provider_calls": 0,
            "invalid_attempts": 0,
        },
    )
    return {
        "report_sha256": identity(report_bytes),
        "manifest_sha256": identity(manifest_bytes),
        "roots": len(roots),
        "test_roots": len(test_roots),
        "cuts": len(cuts),
        "exact_arms": len(exact),
        "replayed_discovery_rollouts": 64 * len(sampled),
        "replayed_confirmation_rollouts": 128 * len(confirm),
        "reconciled_rankings": len(PREFIXES) * 5,
        "verified_prefixes": list(PREFIXES),
        "mae_k64": report["prefixes"][-1]["replay_q"]["mae"],
        "terminal_mae": report["prefixes"][-1]["terminal_q"]["mae"],
        "paid_provider_calls": 0,
    }


def main():
    if not __debug__:
        raise SystemExit("run without Python optimization to enable verification checks")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    report = json.dumps(verify(args.directory), indent=2, sort_keys=True) + "\n"
    if args.output is not None:
        with args.output.open("x", encoding="utf-8") as stream:
            stream.write(report)
    print(report, end="")


if __name__ == "__main__":
    main()
