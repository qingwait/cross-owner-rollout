"""Preregistered paired analysis with base-cluster percentile intervals."""
import csv
import gzip
import json
import math
import random
import statistics
from collections import defaultdict
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
BOOTSTRAP_SEED = 20261126
RESAMPLES = 10_000


def read_records(block):
    records = []
    for path in sorted((ROOT / "raw" / block).glob("*.json.gz")):
        with gzip.open(path, "rt", encoding="utf-8") as handle:
            record = json.load(handle)
        row = record["summary"]
        if row["status"] == "FEASIBLE":
            records.append(row)
    return records


def write_csv(path, rows):
    path.parent.mkdir(parents=True, exist_ok=True)
    fields = sorted({key for row in rows for key in row})
    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=fields)
        writer.writeheader()
        writer.writerows(rows)


def quantile(values, probability):
    values = sorted(values)
    if not values:
        return None
    position = (len(values) - 1) * probability
    low = math.floor(position)
    high = math.ceil(position)
    if low == high:
        return values[low]
    return values[low] + (values[high] - values[low]) * (position - low)


def owner_map(row):
    return {str(k): float(v) for k, v in row["owner_tardiness"].items()}


def pair_rows(records, block):
    grouped = defaultdict(dict)
    for row in records:
        key = (row["scenario_id"], row["continuation"])
        grouped[key][row["arm"]] = row
    paired = []
    for (scenario_id, continuation), arms in sorted(grouped.items()):
        if set(arms) != {"owner_only", "cross_owner", "owner_veto"}:
            continue
        owner = arms["owner_only"]
        cross = arms["cross_owner"]
        veto = arms["owner_veto"]
        base_owner = owner_map(owner)
        cross_owner = owner_map(cross)
        veto_owner = owner_map(veto)
        owner_ids = sorted(set(base_owner) | set(cross_owner) | set(veto_owner))
        cross_deltas = [cross_owner.get(k, 0) - base_owner.get(k, 0) for k in owner_ids]
        veto_deltas = [veto_owner.get(k, 0) - base_owner.get(k, 0) for k in owner_ids]
        paired.append({
            "block": block,
            "scenario_id": scenario_id,
            "base_instance_id": owner["base_instance_id"],
            "base_seed": owner["base_seed"],
            "size": int(owner["size"]),
            "due_pressure": owner["due_pressure"],
            "disturbance_type": owner["disturbance_type"],
            "event_seed": int(owner["event_seed"]),
            "continuation": continuation,
            "owner_count": len(owner_ids),
            "owner_only_total_tardiness": float(owner["total_tardiness"]),
            "cross_owner_total_tardiness": float(cross["total_tardiness"]),
            "veto_total_tardiness": float(veto["total_tardiness"]),
            "cross_minus_owner": float(cross["total_tardiness"] - owner["total_tardiness"]),
            "veto_minus_owner": float(veto["total_tardiness"] - owner["total_tardiness"]),
            "veto_minus_cross": float(veto["total_tardiness"] - cross["total_tardiness"]),
            "cross_any_owner_harmed": int(any(delta > 0 for delta in cross_deltas)),
            "veto_any_owner_harmed": int(any(delta > 0 for delta in veto_deltas)),
            "risk_difference_veto_minus_cross": int(any(delta > 0 for delta in veto_deltas)) - int(any(delta > 0 for delta in cross_deltas)),
            "cross_owner_positive_loss_sum": sum(max(0, delta) for delta in cross_deltas),
            "veto_owner_positive_loss_sum": sum(max(0, delta) for delta in veto_deltas),
            "cross_max_owner_loss": max([0] + cross_deltas),
            "veto_max_owner_loss": max([0] + veto_deltas),
            "cross_allocation_differs_from_owner": int(cross["allocation_fingerprint"] != owner["allocation_fingerprint"]),
            "veto_allocation_differs_from_owner": int(veto["allocation_fingerprint"] != owner["allocation_fingerprint"]),
            "veto_allocation_differs_from_cross": int(veto["allocation_fingerprint"] != cross["allocation_fingerprint"]),
            "veto_rejections": int(veto.get("veto_rejections", 0)),
            "veto_opportunities": int(veto.get("veto_opportunities", 0)),
            "veto_empty": int(veto.get("veto_empty", 0)),
            "veto_second_choice": int(veto.get("veto_second_choice", 0)),
            "veto_commits": int(veto.get("rollout_changes", 0)),
            "owner_only_runtime": float(owner["runtime_seconds"]),
            "cross_owner_runtime": float(cross["runtime_seconds"]),
            "veto_runtime": float(veto["runtime_seconds"]),
            "owner_tardiness_owner_only_json": json.dumps(base_owner, sort_keys=True),
            "owner_tardiness_cross_json": json.dumps(cross_owner, sort_keys=True),
            "owner_tardiness_veto_json": json.dumps(veto_owner, sort_keys=True),
        })
    return paired


METRICS = {
    "cross_any_owner_harmed_rate": lambda rows: statistics.fmean(r["cross_any_owner_harmed"] for r in rows),
    "veto_any_owner_harmed_rate": lambda rows: statistics.fmean(r["veto_any_owner_harmed"] for r in rows),
    "risk_difference_veto_minus_cross": lambda rows: statistics.fmean(r["risk_difference_veto_minus_cross"] for r in rows),
    "cross_minus_owner_mean_tardiness": lambda rows: statistics.fmean(r["cross_minus_owner"] for r in rows),
    "veto_minus_owner_mean_tardiness": lambda rows: statistics.fmean(r["veto_minus_owner"] for r in rows),
    "veto_minus_cross_mean_tardiness": lambda rows: statistics.fmean(r["veto_minus_cross"] for r in rows),
    "cross_owner_positive_loss_mean": lambda rows: statistics.fmean(r["cross_owner_positive_loss_sum"] for r in rows),
    "veto_owner_positive_loss_mean": lambda rows: statistics.fmean(r["veto_owner_positive_loss_sum"] for r in rows),
    "cross_max_owner_loss_mean": lambda rows: statistics.fmean(r["cross_max_owner_loss"] for r in rows),
    "veto_max_owner_loss_mean": lambda rows: statistics.fmean(r["veto_max_owner_loss"] for r in rows),
    "veto_rejection_per_opportunity": lambda rows: (
        sum(r["veto_rejections"] for r in rows) / sum(r["veto_opportunities"] for r in rows)
        if sum(r["veto_opportunities"] for r in rows) else 0
    ),
    "veto_second_choice_per_opportunity": lambda rows: (
        sum(r["veto_second_choice"] for r in rows) / sum(r["veto_opportunities"] for r in rows)
        if sum(r["veto_opportunities"] for r in rows) else 0
    ),
    "veto_vs_cross_allocation_difference_rate": lambda rows: statistics.fmean(r["veto_allocation_differs_from_cross"] for r in rows),
}


def estimate(rows, block, continuation, stratum, rng_seed):
    bases = sorted({row["base_instance_id"] for row in rows})
    by_base = {base: [row for row in rows if row["base_instance_id"] == base] for base in bases}
    rng = random.Random(rng_seed)
    indices = [[rng.randrange(len(bases)) for _ in bases] for _ in range(RESAMPLES)]
    output = []
    for metric, function in METRICS.items():
        point = function(rows)
        samples = []
        for draw in indices:
            sampled = [
                row for index in draw for row in by_base[bases[index]]
            ]
            samples.append(function(sampled))
        output.append({
            "block": block,
            "continuation": continuation,
            "stratum": stratum,
            "metric": metric,
            "estimate": point,
            "ci_low": quantile(samples, 0.025),
            "ci_high": quantile(samples, 0.975),
            "interval_family": "paired base-cluster percentile bootstrap",
            "interval_endpoints": "[0.025,0.975]",
            "bootstrap_resamples": RESAMPLES,
            "bootstrap_seed": rng_seed,
            "paired_scenario_denominator": len(rows),
            "independent_base_clusters": len(bases),
            "missing_triples": 0,
        })
    return output


def descriptive(rows, block, continuation, stratum):
    return {
        "block": block,
        "continuation": continuation,
        "stratum": stratum,
        "paired_scenarios": len(rows),
        "base_clusters": len({r["base_instance_id"] for r in rows}),
        "cross_better_tie_worse_vs_owner": "/".join(str(sum(
            (r["cross_minus_owner"] < 0 if sign == "better" else
             r["cross_minus_owner"] == 0 if sign == "tie" else
             r["cross_minus_owner"] > 0) for r in rows
        )) for sign in ("better", "tie", "worse")),
        "veto_better_tie_worse_vs_owner": "/".join(str(sum(
            (r["veto_minus_owner"] < 0 if sign == "better" else
             r["veto_minus_owner"] == 0 if sign == "tie" else
             r["veto_minus_owner"] > 0) for r in rows
        )) for sign in ("better", "tie", "worse")),
        "veto_better_tie_worse_vs_cross": "/".join(str(sum(
            (r["veto_minus_cross"] < 0 if sign == "better" else
             r["veto_minus_cross"] == 0 if sign == "tie" else
             r["veto_minus_cross"] > 0) for r in rows
        )) for sign in ("better", "tie", "worse")),
        "veto_rejections": sum(r["veto_rejections"] for r in rows),
        "veto_opportunities": sum(r["veto_opportunities"] for r in rows),
        "veto_empty": sum(r["veto_empty"] for r in rows),
        "veto_second_choice": sum(r["veto_second_choice"] for r in rows),
        "veto_commits": sum(r["veto_commits"] for r in rows),
        "cross_total_tardiness_sum": sum(r["cross_owner_total_tardiness"] for r in rows),
        "veto_total_tardiness_sum": sum(r["veto_total_tardiness"] for r in rows),
        "owner_total_tardiness_sum": sum(r["owner_only_total_tardiness"] for r in rows),
    }


def main():
    all_paired = []
    estimates = []
    descriptions = []
    for block_index, block in enumerate(("small", "large")):
        records = read_records(block)
        expected = 1944 if block == "small" else 432
        if len(records) != expected:
            raise RuntimeError(f"{block}: expected {expected} feasible runs, found {len(records)}")
        paired = pair_rows(records, block)
        expected_pairs = 648 if block == "small" else 144
        if len(paired) != expected_pairs:
            raise RuntimeError(f"{block}: expected {expected_pairs} triples, found {len(paired)}")
        all_paired.extend(paired)
        for continuation_index, continuation in enumerate(("cnp", "edd")):
            subset = [r for r in paired if r["continuation"] == continuation]
            estimates.extend(estimate(
                subset, block, continuation, "all",
                BOOTSTRAP_SEED + block_index * 100 + continuation_index,
            ))
            descriptions.append(descriptive(subset, block, continuation, "all"))
            for size in sorted({r["size"] for r in subset}):
                cell = [r for r in subset if r["size"] == size]
                estimates.extend(estimate(
                    cell, block, continuation, f"size={size}",
                    BOOTSTRAP_SEED + block_index * 100 + continuation_index * 10 + size,
                ))
                descriptions.append(descriptive(
                    cell, block, continuation, f"size={size}"
                ))
    write_csv(ROOT / "results/PAIRED_SCENARIO_RESULTS.csv", all_paired)
    write_csv(ROOT / "results/PRIMARY_ESTIMATES.csv", estimates)
    write_csv(ROOT / "results/DESCRIPTIVE_COUNTS.csv", descriptions)
    print(json.dumps({
        "paired_rows": len(all_paired),
        "estimate_rows": len(estimates),
        "description_rows": len(descriptions),
    }, indent=2))


if __name__ == "__main__":
    main()
