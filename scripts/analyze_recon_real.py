"""Recompute ReCon study outputs from completed real-cluster evidence."""

from __future__ import annotations

import argparse
from contextlib import closing
from datetime import datetime, timezone
import csv
import json
from pathlib import Path

from backend.app.services.v5_artifact_storage import stream_archived_artifact
from backend.app.services.v6_management_research import (
    MAX_RESEARCH_FILE_BYTES, RESEARCH_CONFIG, RESEARCH_RUNTIME_SUMMARY, RESEARCH_STREAMS, write_research_summary,
)


def load(path: Path) -> dict:
    return json.loads(path.read_text(encoding="utf-8-sig"))


def evidence(root: Path, relative: str, maximum: int = MAX_RESEARCH_FILE_BYTES) -> bytes:
    active = root / relative
    if active.is_file():
        with active.open("rb") as source:
            raw = source.read(maximum + 1)
    else:
        data = bytearray()
        with closing(stream_archived_artifact(root, relative)) as chunks:
            for chunk in chunks:
                data.extend(chunk)
                if len(data) > maximum:
                    break
        raw = bytes(data)
    if len(raw) > maximum:
        raise ValueError(f"evidence exceeds read limit: {relative}")
    return raw


def report_child(root: Path, case: str, child: dict, destination: Path) -> dict:
    run_id = child["result"]["run_id"]
    if not run_id.startswith("v5_") or not run_id.replace("_", "").isalnum():
        raise ValueError(f"invalid persisted run identity {run_id!r}")
    run = root / "runtime" / "v5_real_cluster_runs" / run_id
    recorded = load(run / "real_cluster_summary.json")
    plan = child["v6"]["effective_management"]
    for name in sorted({RESEARCH_CONFIG, RESEARCH_RUNTIME_SUMMARY, *RESEARCH_STREAMS.values()}):
        try:
            raw = evidence(run, name)
        except (KeyError, FileNotFoundError):
            if name == RESEARCH_STREAMS["policy_decisions"] and plan.get("method") is None:
                continue
            raise
        copied = destination / name
        copied.parent.mkdir(parents=True, exist_ok=True)
        copied.write_bytes(raw)
    runtime = load(destination / RESEARCH_RUNTIME_SUMMARY)
    result = write_research_summary(destination, plan, runtime=runtime)
    processes = json.loads(evidence(run, "management/processes.json"))
    manager_pids = sorted({item["pid"] for item in processes})
    if len(manager_pids) != plan["candidate_count"]:
        raise ValueError("missing or duplicate actual management process IDs")
    if not runtime["certificate_integrity_passed"] or not recorded["management"]["correctness_passed"]:
        raise ValueError(f"certificate history or business application failed in {run_id}")
    shutdown = load(run / "shutdown_status.json")
    if not shutdown["success"] or recorded["orphan_process_count"]:
        raise ValueError(f"real cluster did not release processes in {run_id}")
    identity = json.loads(evidence(run, "v6_run_identity.json"))
    if not identity["source_unchanged_during_run"]:
        raise ValueError(f"runtime source changed during {run_id}")
    start = datetime.strptime(run_id[:18], "v5_%Y%m%d_%H%M%S").replace(tzinfo=timezone.utc)
    return {
        "case": case,
        "method_id": result["method_id"],
        "seed": child["seed"],
        "child_run_id": child["child_run_id"],
        "run_id": run_id,
        "attempt": child.get("attempt"),
        "conditions_digest": child["v6"]["management_comparison"]["conditions_digest"],
        "business_terminal": child["metrics"]["terminal_unique_tx_count"],
        "business_final_state": child["global_final_state_digest"],
        "formal_eligibility": child.get("formal_eligibility"),
        "certificate_integrity": runtime["certificate_integrity_passed"],
        "offered": runtime["offered"],
        "certified": runtime["certified"],
        "applied": runtime["applied"],
        "failed": runtime["failed"],
        "timed_out": runtime["timed_out"],
        "unfinished": runtime["unfinished"],
        "rotations": runtime["rotations"],
        "above_fault_budget": result["risk"]["above_fault_budget_count"],
        "risk_sample_count": result["risk"]["sample_count"],
        "certified_tps": result["service"]["certified_tps"],
        "latency_p99_ms": result["service"]["latency_p99_ms"],
        "candidate_pids": manager_pids,
        "business_process_count": recorded["distinct_process_count"],
        "source_sha256": identity["source"]["runtime_source_sha256"],
        "source_identity": identity,
        "start_time_from_run_id_ms": int(start.timestamp() * 1000),
        "business_shutdown_finished_ms": shutdown["finished_at"],
    }


def main() -> None:
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("archive", type=Path)
    cli.add_argument("output", type=Path)
    cli.add_argument("groups", metavar="CASE=TERMINAL_JSON", nargs="+")
    args = cli.parse_args()
    args.output.mkdir(parents=True, exist_ok=False)
    records = []
    for entry in args.groups:
        case, terminal = entry.split("=", 1)
        group = load(Path(terminal))
        rows = [report_child(args.archive, case, child, args.output / child["result"]["run_id"])
                for child in group["children"]]
        if not len(rows) == 3 == len({row["method_id"] for row in rows}):
            raise ValueError(f"expected three comparative arms for {case}")
        if len({row["conditions_digest"] for row in rows}) != 1 or len({row["business_final_state"] for row in rows}) != 1:
            raise ValueError(f"conditions or final business state diverged within {case}")
        records.extend(rows)
    records.sort(key=lambda row: row["start_time_from_run_id_ms"])
    for previous, row in zip(records, records[1:]):
        gap = row["start_time_from_run_id_ms"] - previous["business_shutdown_finished_ms"]
        # Run IDs have one-second resolution. These are conservative
        # rounded-down bounds relative to recorded business shutdown.
        row["shutdown_to_next_id_lower_bound_ms"] = gap
    with (args.output / "compare.json").open("x", encoding="utf-8") as stream:
        json.dump({"schema": "mbe_recon_real_comparison_v1", "children": records}, stream, indent=2)
        stream.write("\n")
    columns = [key for key in records[0] if key not in {"candidate_pids", "source_identity"}]
    if "shutdown_to_next_id_lower_bound_ms" not in columns:
        columns.append("shutdown_to_next_id_lower_bound_ms")
    with (args.output / "compare.csv").open("x", encoding="utf-8", newline="") as stream:
        writer = csv.DictWriter(stream, columns, extrasaction="ignore")
        writer.writeheader()
        writer.writerows(records)


if __name__ == "__main__":
    main()
