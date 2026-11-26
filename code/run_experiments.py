"""Resumable paired three-arm runner with complete compressed records."""
import argparse
import csv
import gzip
import hashlib
import json
import os
import sys
import time
import traceback
from concurrent.futures import ProcessPoolExecutor, as_completed
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
import rollout_scheduler as cnp
import edd_rollout_scheduler as edd
import veto_scheduler as veto
from independent_checker import validate

ARMS = ("owner_only", "cross_owner", "owner_veto")
CONTINUATIONS = ("cnp", "edd")


def sha(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def load(path):
    return json.loads(Path(path).read_text(encoding="utf-8"))


def owner_tardiness(scenario, completion):
    totals = {}
    for job in scenario["jobs"]:
        owner = str(job["agent"])
        totals.setdefault(owner, 0)
        totals[owner] += max(0, completion[str(job["job"])] - job["due"])
    return totals


def allocation_fingerprint(result):
    chosen = {}
    for segment in result["segments"]:
        chosen.setdefault(segment["operation_id"], segment["machine_id"])
        if chosen[segment["operation_id"]] != segment["machine_id"]:
            raise RuntimeError("operation migrated between machines")
    return hashlib.sha256(json.dumps(
        sorted(chosen.items()), separators=(",", ":")
    ).encode()).hexdigest()


def execute(task):
    row, continuation, arm = task
    scenario_path = ROOT / row["path"]
    scenario = load(scenario_path)
    key = f"{row['study_block']}__{row['scenario_id']}__{continuation}__{arm}"
    out = ROOT / "raw" / row["study_block"] / f"{key}.json.gz"
    out.parent.mkdir(parents=True, exist_ok=True)
    if out.exists():
        with gzip.open(out, "rt", encoding="utf-8") as handle:
            saved = json.load(handle)
        if saved["summary"]["status"] == "FEASIBLE":
            return saved["summary"]
    summary = {
        **{k: row[k] for k in (
            "scenario_id", "base_instance_id", "base_seed", "study_block",
            "size", "due_pressure", "disturbance_type", "event_seed",
        )},
        "continuation": continuation, "arm": arm, "run_key": key,
        "status": "EXCEPTION", "input_sha256": row["sha256"],
        "started_at": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
    }
    start = time.perf_counter()
    record = {"summary": summary}
    try:
        if continuation == "cnp" and arm in ("owner_only", "cross_owner"):
            method = "rollout_owner_only" if arm == "owner_only" else "rollout_global"
            result = cnp.simulate(scenario, method, width=8, timeout=180)
        elif continuation == "edd" and arm in ("owner_only", "cross_owner"):
            method = "edd_rollout_owner_only" if arm == "owner_only" else "edd_rollout_global"
            result = edd.simulate(scenario, method, width=8, timeout=180)
        else:
            policy = "contract_net" if continuation == "cnp" else "dynamic_edd"
            result = veto.simulate(scenario, policy, width=8, timeout=180)
        check = validate(scenario, result)
        completion = {str(k): v for k, v in check["job_completion"].items()}
        summary.update({
            "status": check["feasibility_status"],
            "errors": check["errors"],
            "total_tardiness": check["total_tardiness"],
            "makespan": check["makespan"],
            "owner_tardiness": owner_tardiness(scenario, completion),
            "job_completion": completion,
            "allocation_fingerprint": allocation_fingerprint(result),
            "runtime_seconds": result["runtime"],
            "message_count": result["message_count"],
            "payload_bytes": result["payload_bytes"],
            "decoder_calls": result["decoder_calls"],
            "rollout_evaluations": result.get("rollout_evaluations", 0),
            "rollout_decoder_calls": result.get("rollout_decoder_calls", 0),
            "rollout_changes": result.get("rollout_changes", 0),
            "veto_opportunities": result.get("veto_opportunities", 0),
            "veto_rejections": result.get("veto_rejections", 0),
            "veto_empty": result.get("veto_empty", 0),
            "veto_second_choice": result.get("veto_second_choice", 0),
        })
        record.update(result=result, independent_check=check)
    except Exception:
        summary.update({
            "status": "TIMEOUT" if isinstance(sys.exc_info()[1], TimeoutError) else "EXCEPTION",
            "runtime_seconds": time.perf_counter() - start,
            "failure_detail": traceback.format_exc(),
        })
    summary["finished_at"] = time.strftime("%Y-%m-%dT%H:%M:%S%z")
    with gzip.open(out, "wt", encoding="utf-8", compresslevel=6) as handle:
        json.dump(record, handle, sort_keys=True, separators=(",", ":"))
    summary["record_path"] = out.relative_to(ROOT).as_posix()
    summary["record_sha256"] = sha(out)
    return summary


def write_summary(rows, path):
    path.parent.mkdir(parents=True, exist_ok=True)
    fields = sorted({key for row in rows for key in row if not isinstance(row[key], (dict, list))})
    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=fields)
        writer.writeheader()
        writer.writerows({key: row.get(key) for key in fields} for row in rows)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--block", choices=("small", "large"), required=True)
    parser.add_argument("--workers", type=int, default=4)
    parser.add_argument("--limit", type=int)
    args = parser.parse_args()
    manifest = [
        row for row in load(ROOT / "inputs/SCENARIO_MANIFEST.json")
        if row["study_block"] == args.block
    ]
    if args.limit:
        manifest = manifest[:args.limit]
    tasks = [
        (row, continuation, arm)
        for row in manifest
        for continuation in CONTINUATIONS
        for arm in ARMS
    ]
    summaries = []
    started = time.perf_counter()
    with ProcessPoolExecutor(max_workers=args.workers) as pool:
        futures = [pool.submit(execute, task) for task in tasks]
        for index, future in enumerate(as_completed(futures), 1):
            summaries.append(future.result())
            if index % 25 == 0 or index == len(tasks):
                write_summary(
                    sorted(summaries, key=lambda x: x["run_key"]),
                    ROOT / "results" / f"{args.block}_RUN_SUMMARY_PARTIAL.csv",
                )
                print(json.dumps({
                    "block": args.block, "completed": index, "total": len(tasks),
                    "elapsed_seconds": round(time.perf_counter() - started, 2),
                    "failures": sum(r["status"] != "FEASIBLE" for r in summaries),
                }), flush=True)
    write_summary(
        sorted(summaries, key=lambda x: x["run_key"]),
        ROOT / "results" / f"{args.block}_RUN_SUMMARY.csv",
    )


if __name__ == "__main__":
    main()
