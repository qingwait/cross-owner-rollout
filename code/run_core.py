"""Replay the paired generated-shop comparison and check the archived scores."""
import argparse
import csv
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
import edd_rollout_scheduler as edd
import rollout_scheduler as cnp
from independent_checker import validate


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--limit", type=int, help="Number of paired scenarios to replay")
    limit = parser.parse_args().limit
    if limit is not None and limit < 1:
        parser.error("--limit must be positive")
    engines = {
        "rollout_owner_only": cnp, "rollout_global": cnp,
        "edd_rollout_owner_only": edd, "edd_rollout_global": edd,
    }
    totals = dict.fromkeys(engines, 0)
    with (ROOT / "reference/core.csv").open(encoding="utf-8", newline="") as stream:
        rows = list(csv.DictReader(stream))[:limit]
    for row in rows:
        sid = row["scenario_id"]
        scenario = json.loads((ROOT / "inputs/core" / (sid + ".json")).read_text(encoding="utf-8"))
        for method, engine in engines.items():
            result = engine.simulate(scenario, method, width=8, timeout=180)
            check = validate(scenario, result)
            score = check["total_tardiness"]
            if check["errors"] or score != float(row[method]):
                raise RuntimeError(f"Failed replay for {sid}, {method}: {score}, {check['errors']}")
            totals[method] += score
    print(f"Verified {len(rows)} paired scenarios")
    for prefix in ("", "edd_"):
        baseline = totals[prefix + "rollout_owner_only"]
        gain = baseline - totals[prefix + "rollout_global"]
        label = "EDD" if prefix else "CNP"
        print(f"{label}: {gain / baseline:.2%}" if baseline else f"{label}: zero baseline")


if __name__ == "__main__":
    main()
