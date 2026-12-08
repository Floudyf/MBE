"""Validate the V6 compiler and runtime on older method-specific paths."""

from __future__ import annotations

import argparse
import json
import time
from pathlib import Path

from v5_1_real_cluster_acceptance import ROOT, build_spec

from backend.app.models.v5_experiment_spec import V5ExperimentSpec
from backend.app.models.v5_formal_experiment import V5FormalRunRequest
from backend.app.models.v6_experiment import V6Experiment
from backend.app.services.v5_formal_plan_validator import ALL_BUILTIN_METHODS, validate_request
from backend.app.services.v5_formal_scheduler import _spec_for
from backend.app.services.v6_experiment_kernel import compile_experiment
from backend.app.services import v5_metric_extractor, v5_real_cluster_runner as runner


METHOD_CASES = {
    "stateful_calvin": (8, 2, "calvin-global"),
    "stateless_optme": (8, 2, "optme-global"),
    "stateless_porygon": (8, 2, "porygon-global"),
    "hash_batch_si": (4, 1, "s0"),
}
FROZEN_ORDERS = {"frozen_v5": False, "frozen_v6": True}


def formal_request(spec: V5ExperimentSpec, method: str, *, workers: int) -> V5FormalRunRequest:
    return V5FormalRunRequest.model_validate({
        "execution_backend": "real_cluster",
        "plan": {
            "name": f"{method} compatibility acceptance",
            "base_spec": spec.model_dump(), "suites": ["comparison_experiment"],
            "methods": [ALL_BUILTIN_METHODS[method]], "seeds": [spec.seed],
            "repeats": 1, "worker_count": workers, "source_label": "script",
        },
    })


def compile_case(name: str, frozen_spec: Path | None, alpha_request: Path | None) -> list[tuple[V5ExperimentSpec, dict, bool]]:
    if name in FROZEN_ORDERS:
        if frozen_spec is None:
            raise ValueError("--frozen-spec is required for the Frozen10K cases")
        spec = V5ExperimentSpec.model_validate_json(frozen_spec.read_text(encoding="utf-8-sig"))
        request = formal_request(spec, "mtf_full10", workers=8)
        v6 = FROZEN_ORDERS[name]
        if not v6:
            checked = validate_request(request)
            return [(_spec_for(checked.plan, checked.rows[0]), {}, False)]
        payload = V6Experiment(schema_version="mbe_experiment_v6", research_object="transaction_processing", experiment=request)
    elif name == "derived_alpha":
        if alpha_request is None:
            raise ValueError("--alpha-request is required for derived alpha replay")
        payload = V6Experiment.model_validate_json(alpha_request.read_text(encoding="utf-8-sig"))
    else:
        nodes, shards, _ = METHOD_CASES[name]
        spec = build_spec(nodes, shards, 96, duration_ms=60_000, block_size=24, block_interval_ms=150)
        request = formal_request(spec, name, workers=4)
        scan = {"axes": [{"parameter": "execution.worker_count", "values": [16, 32]}]} if name == "hash_batch_si" else None
        payload = V6Experiment(schema_version="mbe_experiment_v6", research_object="transaction_processing", experiment=request, scan=scan)
    checked = compile_experiment(payload)
    if blockers := checked.preview()["blockers"]:
        raise ValueError(f"{name} preflight blocked: {'; '.join(blockers)}")
    return [
        (_spec_for(checked.plan, row), row["v6"], True)
        for row in checked.rows if name != "derived_alpha" or row["method_config_id"] == "hash_serial"
    ]


def run_case(name: str, spec: V5ExperimentSpec, meta: dict, v6: bool) -> dict:
    context = {"on_run_started": lambda run_id: print(f"{name}: {run_id}", flush=True)} if v6 else {}
    result = runner.run(spec, runtime_context=context, timeout_seconds=420)
    output = runner.run_dir(result["run_id"])
    summary = result["summary"]
    plan = json.loads((output / "compiled_run_plan.json").read_text(encoding="utf-8"))
    layout = {entry["consensus_domain_id"] for entry in plan["node_configs"]}
    if result["status"] != "completed" or any(summary.get(key) is not True for key in (
        "state_root_consistent", "independent_tcp_ports", "one_node_one_os_process", "no_fallback",
    )):
        return {"status": "FAIL", "run_id": result["run_id"], "ordering_domains": sorted(layout),
                "reason": summary.get("completion_reason") or result["status"]}
    finality = summary["finality_evidence"]
    if finality["terminal_unique_tx_count"] != spec.tx_count or finality["incomplete_unique_tx_count"]:
        raise ValueError(f"{name} did not complete the fixed input in {output.name}")
    if name in METHOD_CASES and layout != {METHOD_CASES[name][2]}:
        raise ValueError(f"{name} did not use its verified ordering domain: {layout}")
    if meta and {entry["consensus_domain"] for entry in meta["topology"]["business_nodes"]} != layout:
        raise ValueError(f"{name} preflight order domains differ from the actual compiled plan")
    metrics = v5_metric_extractor.extract(output, method_id=spec.method_config_id) if name == "hash_batch_si" else {}
    configured = meta.get("scan_values", {}).get("execution.worker_count")
    observed = metrics.get("configured_worker_count")
    if configured is not None and observed != configured:
        raise ValueError(f"{name} requested {configured} Workers, runtime evidence reports {observed}")
    workload = plan["workload_plan"]
    alpha = {}
    if name == "derived_alpha":
        replay = json.loads((output / "workload_replay_summary.json").read_text(encoding="utf-8"))
        if (replay.get("no_fallback") is not True or replay.get("read_count") != spec.tx_count
                or replay.get("submitted_count") != spec.tx_count or replay.get("signature_pass_count") != spec.tx_count
                or replay.get("materialized_sha256") != workload.get("materialized_sha256")
                or replay.get("source_sha256") != workload.get("source_sha256")):
            raise ValueError("derived alpha workload was not consumed exactly by the Go replay")
        alpha = {"target_alpha": workload["target_alpha"], "go_replay_reads": replay["read_count"]}
    return {
        "status": "PASS", "run_id": result["run_id"], "plan_digest": plan["plan_digest"], "ordering_domains": sorted(layout),
        "terminal": finality["terminal_unique_tx_count"], "formal_eligibility": summary.get("formal_eligibility"),
        "configured_workers": configured, "reported_workers": observed,
        "end_to_end_tps": finality["end_to_end_tps"], "logical_finality_tps": finality["logical_finality_tps"],
        "final_state_digest": summary.get("global_final_state_digest"),
        "business_state_digest": summary.get("global_business_state_digest"),
        "source_sha256": workload.get("source_sha256"),
        "materialized_sha256": workload.get("materialized_sha256"),
        **alpha,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cases", nargs="+", choices=tuple(METHOD_CASES) + tuple(FROZEN_ORDERS) + ("derived_alpha",), default=list(METHOD_CASES))
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--frozen-spec", type=Path)
    parser.add_argument("--alpha-request", type=Path)
    parser.add_argument("--preflight-only", action="store_true")
    args = parser.parse_args()
    args.output.mkdir(parents=True, exist_ok=False)
    results = []
    for name in args.cases:
        cases = compile_case(name, args.frozen_spec, args.alpha_request)
        if not cases:
            raise ValueError(f"{name} has no eligible verified rows")
        for spec, meta, v6 in cases:
            if args.preflight_only:
                evidence = {"status": "preflight", "method": spec.method_config_id, "v6": meta}
            else:
                if results:
                    time.sleep(60)
                try:
                    evidence = run_case(name, spec, meta, v6)
                except (ValueError, KeyError, OSError) as exc:
                    evidence = {"status": "FAIL", "reason": str(exc)}
            results.append({"case": name, **evidence})
            (args.output / "acceptance.json").write_text(json.dumps(results, indent=2) + "\n", encoding="utf-8")
            print(f"{name}: {evidence['status']}", flush=True)
    paired = {item["case"]: item for item in results if item["case"] in FROZEN_ORDERS and item["status"] == "PASS"}
    if not args.preflight_only and len(paired) == 2:
        identity_keys = ("plan_digest", "source_sha256", "materialized_sha256", "final_state_digest", "business_state_digest")
        if any(not paired["frozen_v5"][key] or paired["frozen_v5"][key] != paired["frozen_v6"][key] for key in identity_keys):
            raise ValueError("Frozen10K V5/V6 cases differ in input, plan or final state identity")
        print("Frozen10K V5/V6 input, plan and final state match.", flush=True)
    if any(item["status"] == "FAIL" for item in results):
        raise SystemExit(1)


if __name__ == "__main__":
    main()
