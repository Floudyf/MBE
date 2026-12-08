"""Run a serial real-cluster V6 management matrix with preserved evidence."""

from __future__ import annotations

import argparse
import csv
import json
import subprocess
import tempfile
from pathlib import Path

from v5_1_real_cluster_acceptance import ROOT, build_spec

from backend.app.models.v6_scenario import V6ManagementPlan
from backend.app.services.v5_experiment_compiler import compile_plan
from backend.app.services.v5_real_cluster_runner import _run_supervisor_process
from backend.app.services.v6_cluster_coordination import cluster_slot
from backend.app.services.v6_management_metrics import summarize_management


REPLACEMENTS = {"legacy": None, "fixed": 0, "partial": 2, "full": 4, "dynamic": 2}


def read_json(path: Path) -> dict:
    return json.loads(path.read_text(encoding="utf-8"))


def run_case(name: str, root: Path) -> dict:
    output = root / name
    output.mkdir()
    spec = build_spec(8, 2, 240, duration_ms=120_000, block_size=24, block_interval_ms=150)
    spec.workload_source.replay_mode = "fixed_rate"
    spec.workload_source.target_submission_tps = 100
    replace = REPLACEMENTS[name]
    events = []
    if replace is not None:
        events = [
            {"id": f"rotate-{point}", "type": "management_rotation", "trigger": {"kind": "management_operations", "value": point}}
            for point in (2, 5)
        ] if replace else []
        if name == "dynamic":
            events = [
                {"id": f"rotate-{kind}", "type": "management_rotation", "trigger": {"kind": kind, "value": value, **extra}}
                for kind, value, extra in (
                    ("management_operations", 1, {}),
                    ("elapsed_ms", 450, {}),
                    ("business_height", 2, {"domain": "s0"}),
                    ("management_epoch", 3, {}),
                )
            ]
            spec.fault_policy = {"mode": "disabled", "v6_delay_events": [{
                "id": "business-delay", "type": "business_network_delay",
                "trigger": {"kind": "elapsed_ms", "value": 250}, "delay_ms": 5, "duration_ms": 900,
            }]}
        spec.v6_management = V6ManagementPlan(
            candidate_count=8, committee_size=4, replace_count=replace, operations=8, events=events,
            member_selection_policy="canonical_order_v1" if name == "dynamic" else None,
        )
    with cluster_slot() as lease:
        compiled = compile_plan(spec, output)
        plan_path = output / "compiled_run_plan.json"
        plan_path.write_text(
            compiled.model_dump_json(indent=2, exclude={"v6_management"} if replace is None else None),
            encoding="utf-8",
        )
        command = ["go", "run", "./cmd/mbe-supervisor", "--mode", "v5-real-cluster", "--plan", str(plan_path), "--data-dir", str(output)]
        lease.mark_supervisor(output)
        returncode, stdout, stderr, _, _ = _run_supervisor_process(command, output, 180, None)
        if returncode:
            raise subprocess.CalledProcessError(returncode, command, stdout, stderr)
        lease.supervisor_finished()
    summary = read_json(output / "real_cluster_summary.json")
    for key in ("one_node_one_os_process", "independent_tcp_ports", "state_root_consistent", "no_fallback"):
        if summary.get(key) is not True:
            raise ValueError(f"{name} did not satisfy {key}")
    finality = summary["finality_evidence"]
    if finality["terminal_unique_tx_count"] != 240 or finality["incomplete_unique_tx_count"] != 0:
        raise ValueError(f"{name} lost terminal transactions")
    result = {"management": summary.get("management"), "business_finality": finality, "output": name}
    if replace is None:
        if (output / "management").exists():
            raise ValueError("legacy plan launched management processes")
        return result
    evidence = read_json(output / "management/evidence.json")
    consumer = read_json(output / "management/consumer.json")
    business_consumer = read_json(output / "management/business_consumer.json")
    processes = read_json(output / "management/processes.json")
    rotations = [receipt for receipt in evidence["receipts"] if receipt["kind"] != "publish_config"]
    if not consumer["complete"] or consumer["verified_receipts"] != 8 + len(events):
        raise ValueError(f"{name} is missing verified management operations")
    if (business_consumer["head"] != consumer["snapshot"]["head"]
        or business_consumer["config_generation"] != 8
        or business_consumer["access_policy"] != "invite_only"):
        raise ValueError(f"{name} business consumer did not apply the certified configuration")
    if len({row["pid"] for row in processes}) != 8 or len({row["listen_addr"] for row in processes}) != 8:
        raise ValueError(f"{name} needs eight distinct management processes and TCP listeners")
    if len(rotations) != len(events):
        raise ValueError(f"{name} rotation count does not match the plan")
    batches = read_json(output / "management/scene_probes.json")
    business_manifest = read_json(output / "process_manifest.json")["processes"]
    business_pids = {item["node_id"]: item["pid"] for item in business_manifest}
    if len(batches) != 8 + len(events) or len(business_pids) != 8:
        raise ValueError(f"{name} is missing real business scene observations")
    for batch in batches:
        if {entry["node_id"]: entry["configuration"]["pid"] for entry in batch["nodes"]} != business_pids:
            raise ValueError(f"{name} scene observation did not originate from all business processes")
        for entry in batch["nodes"]:
            if entry.get("failure"):
                raise ValueError(f"{name} failed a managed scene request")
            if batch["sequence"] == 1 and entry.get("invalid_certificate_http") != 422:
                raise ValueError(f"{name} accepted an invalid certificate")
    for node_id in business_pids:
        persisted = read_json(output / "nodes" / node_id / "management_scene.json")
        if persisted["consumption"]["head"] != business_consumer["head"] or len(persisted["admissions"]) != 8:
            raise ValueError(f"{name} did not persist the final scene head and every authorized admission at {node_id}")
    reasons = summary["management"]["scene_probes"]["decision_reasons"]
    expected = {
        "admitted": 64, "invalid_identity": 8, "invitation_required": 32,
        "replayed_entry": 64, "stale_configuration": 8 * (len(batches) - 1),
    }
    if reasons != expected:
        raise ValueError(f"{name} reported unexpected managed scene decisions: {reasons}")
    metric = summarize_management(output / "management", spec.v6_management.operations)
    availability = metric["availability"]
    if availability["status"] != "sampled" or availability["sample_count"] < 2:
        raise ValueError(f"{name} is missing independent availability samples")
    samples = [
        json.loads(line)["result"]
        for line in (output / "management/availability.jsonl").read_text(encoding="utf-8").splitlines()
    ]
    available_epochs = sorted({sample["head"]["epoch"] for sample in samples if sample["accepts"] >= sample["quorum"]})
    if 0 not in available_epochs or len(events) not in available_epochs:
        raise ValueError(f"{name} did not observe signed admission before and at the final epoch")
    result["management_metrics"] = metric
    result["admission_observed_epochs"] = available_epochs
    for receipt in rotations:
        if len(set(receipt["members"]) - set(receipt["before_members"])) != replace:
            raise ValueError(f"{name} did not actually replace {replace} members")
    if rotations:
        start = finality["logical_window_start_ms"] * 1_000_000
        end = finality["logical_window_end_ms"] * 1_000_000
        if any(receipt["started_at_unix_nano"] >= end or receipt["completed_at_unix_nano"] <= start for receipt in rotations):
            raise ValueError(f"{name} does not prove handoffs overlapped the business completion window")
    if name == "dynamic":
        network = summary["network_environment"]
        if not network["correctness_passed"] or len(network["observed_records"]) != 16:
            raise ValueError("dynamic delay did not activate and restore at every business node")
        observed_delays = 0
        for path in (output / "nodes").glob("*/network_log.csv"):
            with path.open(encoding="utf-8", newline="") as stream:
                observed_delays += sum(row["direction"].startswith("fault_delay_") and row["error"] == "network_delay" for row in csv.DictReader(stream))
        if not observed_delays:
            raise ValueError("no network message observed the delay policy")
        result["observed_delayed_messages"] = observed_delays
    result["rotations"] = rotations
    return result


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cases", nargs="+", choices=REPLACEMENTS, default=list(REPLACEMENTS))
    args = parser.parse_args()
    cache = ROOT / ".cache"
    cache.mkdir(exist_ok=True)
    output = Path(tempfile.mkdtemp(prefix="v6_management_acceptance_", dir=cache))
    report_path = output / "acceptance.json"
    report = {}
    print(output, flush=True)
    for case in dict.fromkeys(args.cases):
        try:
            report[case] = {"status": "PASS", **run_case(case, output)}
        except (OSError, KeyError, ValueError, subprocess.SubprocessError) as exc:
            report[case] = {"status": "FAIL", "detail": str(exc)}
        report_path.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
        print(f"{case}: {report[case]['status']}", flush=True)
    if any(item["status"] != "PASS" for item in report.values()):
        raise SystemExit(1)


if __name__ == "__main__":
    main()
