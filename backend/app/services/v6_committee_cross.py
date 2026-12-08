"""Project nominal cross-topology conditions onto the native plans and summarize their observations."""

from statistics import mean, stdev

from backend.app.models.v6_committee_simulation import (
    CROSS_COMPARISON, CROSS_ENGINE, METHODS, MIXED_SCHEMA, CommitteeSimulation, CrossSimulation, MixedSimulation,
)
from backend.app.services import v6_committee_plans as single
from backend.app.services import v6_committee_zhang as mixed


RESULT_SCHEMA = "mbe_committee_cross_topology_analysis_v1"
COMMON_METRIC = "common_budget_exceed_rate"
SINGLE_TITLES = {
    "normal_success_rate": "单委员会模型正常成功率", "failure_rate": "单委员会模型未达成比例",
    "simulated_forgery_rate": "单委员会模型模拟伪造比例", "last_window_success_rate": "末 100 轮模型正常成功率",
    "above_fault_budget_rate": "单委员会超出人数预算比例", "final_risky_population_rate": "末轮风险候选比例",
    "committee_changes": "单委员会变更次数", "total_replacements": "单委员会累计替换人数", "distinct_members": "曾任委员数",
}
METRICS = {
    COMMON_METRIC: {
        "title": "超出人数容错预算的委员会观测比例", "unit": "fraction",
        "denominator": "单委员会：轮次；多委员会：已完成角色选择的非空分片×纪元（RapidChain 无角色选择步骤）",
        "threshold": "b > floor((m−1)/3)", "models": [*METHODS, *mixed.METRICS["pbft_unsafe_shard_epoch_rate"]["models"]],
    },
    **{
        key: {
            "title": SINGLE_TITLES[key], "unit": "fraction" if denominator else "count",
            "denominator": {"rounds": "冻结轮次", "last_window_size": "末窗口轮次", "nodes": "候选节点数"}.get(denominator),
            "threshold": "b > floor((m−1)/3)" if key == "above_fault_budget_rate" else None,
            "models": list(METHODS),
        }
        for key, (_, denominator) in single.METRICS.items()
    },
    **mixed.METRICS,
}


def compile_cross(request: CrossSimulation) -> dict:
    shared = request.model_dump(mode="json", exclude={"schema_version", "parameters", "methods"})
    p = request.parameters
    public = {"nodes": p.nodes, "alpha0": p.alpha0}
    native_single = CommitteeSimulation.model_validate({
        **shared, "methods": [method for method in request.methods if method in METHODS],
        "parameters": {
            **public, **p.single.model_dump(), "committee_size": p.nodes // p.shards,
            "rounds": p.steps, "risk": "fixed", "initial_reputation": "zero",
        },
    })
    native_multi = MixedSimulation.model_validate({
        **shared, "schema_version": MIXED_SCHEMA, "methods": [method for method in request.methods if method not in METHODS],
        "parameters": {**public, **p.multi.model_dump(), "shards": p.shards, "epochs": p.steps, "initial_layout_mode": "shared"},
    })
    single_plan, multi_plan = single.compile_plan(native_single), mixed.compile_mixed(native_multi)
    rows = [
        {**row, "topology": "single", "engine_id": None, "engine_schema": single_plan["engine_schema"],
         "executor_version": single_plan["executor_version"]}
        for row in single_plan["rows"]
    ] + [{**row, "topology": "multi"} for row in multi_plan["rows"]]
    if len({row["row_id"] for row in rows}) != len(rows):
        raise ValueError("跨拓扑计划包含重复冻结行")
    plan = {
        "execution_kind": "committee_simulation", "configuration": request.model_dump(mode="json"),
        "engine_id": CROSS_ENGINE, "engine_schema": "mbe_committee_cross_topology_plan_v1",
        "comparison_mode": CROSS_COMPARISON, "effective_workers": 1, "rows": rows,
        "topologies": {
            scope: {key: native[key] for key in ("configuration", "preview_digest", "estimated_work", "total_replicates")}
            | {"row_count": len(native["rows"])}
            for scope, native in (("single", single_plan), ("multi", multi_plan))
        },
        "total_replicates": single_plan["total_replicates"] + multi_plan["total_replicates"],
    }
    return {**plan, "preview_digest": single.digest(plan)}


def stats(values):
    return {"n": len(values), "mean": mean(values) if values else None, "sample_stddev": stdev(values) if len(values) > 1 else None}


def observation(topology, row_status, planned, seed, sample):
    if sample is None:
        status = {"failed": "missing", "cancelled": "cancelled", "not_started": "not_started"}.get(row_status, "missing")
        return {"seed": seed, "status": status}
    status = sample.get("status", "completed")
    if topology == "single":
        numerator, denominator = sample["rounds_exceeding_f"], planned
        observed = completed = planned
    else:
        numerator, denominator = (sample["pbft"][key] for key in ("unsafe_shard_epochs", "defined_shard_epochs"))
        observed, completed = sample.get("observed_epochs", planned), sample.get("completed_epochs", planned)
    return {
        "seed": seed, "status": status, "observed_steps": observed, "completed_steps": completed,
        "numerator": numerator, "denominator": denominator,
        "risk_rate": numerator / denominator if status == "completed" and denominator else None,
    }


def within_topology_pairs(rows):
    groups = {}
    for row in rows:
        groups.setdefault((row["topology"], row["scan_value"]), []).append(row)
    checks = []
    for (topology, point), group in groups.items():
        if len(group) < 2:
            continue
        keys = ("exogenous_input_digest",) if topology == "single" else ("exogenous_input_digest", "initial_layout_digest")
        planned = group[0]["seeds"]
        samples = [row["replicates"] for row in group]
        present = all(row["seeds"] == planned for row in group) and all(
            [item["seed"] for item in batch] == planned for batch in samples
        )
        external = present and all(
            all(item.get(key) for key in keys for item in seed_group)
            and len({tuple(item[key] for key in keys) for item in seed_group}) == 1
            for seed_group in zip(*samples, strict=True)
        )
        complete = present and all(item.get("status", "completed") == "completed" for batch in samples for item in batch)
        checks.append({"topology": topology, "scan_value": point, "complete": complete,
                       "external_match": external, "matched": complete and external})
    return checks


def build_result(plan, outputs, children):
    by_id = {row["row_id"]: row for row in outputs}
    states = {child["row_id"]: child for child in children}
    rows = []
    for row in plan["rows"]:
        child = states[row["row_id"]]
        result = by_id.get(row["row_id"], {})
        samples = result.get("replicates", [])
        by_seed = {sample["seed"]: sample for sample in samples}
        planned = row["parameters"]["rounds" if row["topology"] == "single" else "epochs"]
        observations = [observation(row["topology"], child["status"], planned, seed, by_seed.get(seed)) for seed in row["seeds"]]
        metrics = {**result.get("metrics", {}), COMMON_METRIC: stats([
            item["risk_rate"] for item in observations if item.get("risk_rate") is not None
        ])}
        counts = {status: sum(item["status"] == status for item in observations)
                  for status in ("completed", "failed", "missing", "cancelled", "not_started")}
        rows.append({
            **{key: row[key] for key in ("row_id", "model_id", "topology", "scan_value", "seeds")},
            "status": child["status"], "error": child.get("error"), "replicates": samples,
            "observations": observations, "metrics": metrics, "counts": {"planned": len(observations), **counts},
        })
    return {
        "schema_version": RESULT_SCHEMA, "execution_kind": "committee_simulation", "comparison_mode": CROSS_COMPARISON,
        "metric_schema": METRICS, "paired_inputs": [], "within_topology_pairs": within_topology_pairs(rows),
        "rows": rows, "counts": {key: sum(row["counts"][key] for row in rows) for key in rows[0]["counts"]},
    }


CSV_FIELDS = (
    "row_id", "topology", "model_id", "scan_value", "seed", "status", "row_status", "error",
    "numerator", "denominator", "risk_rate", "observed_steps", "completed_steps", "termination",
    "normal_success", "failure", "simulated_forgery", "rounds_exceeding_f", "total_replacements",
    "joined", "left", "cross_shard_moves", "net_moved_members", "empty_shard_epochs",
    "expelled", "honest_expelled", "role_unavailable_epochs", "active_nodes",
    "exogenous_input_digest", "initial_layout_digest",
) + tuple(f"{scope}_{field}" for scope in ("pbft", "native", "reputation", "collusion")
          for field in ("unsafe_shard_epochs", "defined_shard_epochs", "unsafe_epochs", "defined_epochs"))


def csv_rows(result):
    for row in result["rows"]:
        by_seed = {sample["seed"]: sample for sample in row["replicates"]}
        for item in row["observations"]:
            sample = by_seed.get(item["seed"], {})
            counts = {f"{scope}_{field}": count for scope in ("pbft", "native", "reputation", "collusion")
                      for field, count in sample.get(scope, {}).items()}
            yield {**sample, **counts, **item,
                   **{key: row[key] for key in ("row_id", "model_id", "topology", "scan_value", "error")},
                   "row_status": row["status"]}
