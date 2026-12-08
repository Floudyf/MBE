"""Freeze and verify the existing Go committee simulation contract."""

from __future__ import annotations

from hashlib import sha256
import json
from pathlib import Path
from statistics import mean, stdev

from backend.app.core.paths import ROOT
from backend.app.models.v6_committee_simulation import (
    CommitteeSimulation, MAX_CHILDREN, MAX_WORK, METHODS, Parameters,
)


ENGINE_SCHEMA = "mbe_recon_offline_v1"
RNG_ID = "rand_v2_chacha8_domain_separated_v1"


def digest(value) -> str:
    return sha256(json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()).hexdigest()


def engine_version() -> str:
    executor = ROOT / "executor"
    main = executor / "cmd/mbe-recon-model/main.go"
    files = [main, executor / "go.mod", executor / "go.sum"]
    files.extend(path for path in (executor / "v6/management/recon").glob("*.go") if not path.name.endswith("_test.go"))
    return digest({path.relative_to(executor).as_posix(): sha256(path.read_bytes()).hexdigest()
                   for path in files if path.is_file()})


def compile_plan(request: CommitteeSimulation) -> dict:
    axis = request.scan
    if axis:
        if axis.parameter.startswith("periodic_") and request.methods != ["offline_periodic_partial_v1"]:
            raise ValueError("周期参数扫描要求仅选择周期部分轮换")
        if axis.parameter == "distribution" and any(not item.startswith("recon_") for item in request.methods):
            raise ValueError("秩分布扫描只适用于 ReCon 模型")
    number = len(request.methods) * (len(axis.values) if axis else 1)
    if number > MAX_CHILDREN:
        raise ValueError(f"仿真子实验最多 {MAX_CHILDREN} 个")
    rows = []
    seen = set()
    work = 0
    for value in axis.values if axis else [None]:
        raw = request.parameters.model_dump()
        if axis:
            raw[axis.parameter] = value
        parameters = Parameters.model_validate(raw).model_dump(mode="json")
        cost = parameters["nodes"] * parameters["rounds"] * request.replicates
        if request.trace and cost > 1_000_000:
            raise ValueError("逐轮轨迹限制为一百万个候选与轮次组合")
        for method in request.methods:
            mode, _ = METHODS[method]
            effective = {**parameters, "mode": mode}
            if mode == "periodic_partial":
                spare = parameters["nodes"] - parameters["committee_size"]
                if parameters["periodic_replacements"] > min(parameters["committee_size"], spare):
                    raise ValueError("周期轮换替换数超过在任或备用成员数")
            else:
                effective.update(periodic_interval=10, periodic_replacements=2)
            if mode in {"fixed", "periodic_partial"}:
                effective["distribution"] = "exponential"
            if mode == "periodic_partial" and parameters["periodic_interval"] >= parameters["rounds"]:
                effective["periodic_interval"] = parameters["rounds"]
            identity = digest({
                "method_id": method, "parameters": effective, "seed": request.seed,
                "replicates": request.replicates, "trace": request.trace,
            })
            if identity in seen:
                raise ValueError("扫描包含重复的有效配置")
            seen.add(identity)
            work += cost
            rows.append({
                "row_id": identity,
                "output": f"children/{identity}/stdout.json",
                "model_id": method,
                "model_version": "1",
                "parameters": effective,
                "scan_value": value,
                "seeds": [str(int(request.seed) + index) for index in range(request.replicates)],
            })
    if work > MAX_WORK:
        raise ValueError(f"预估计算量 {work:,} 超过上限 {MAX_WORK:,}")
    if request.trace and work > 1_000_000:
        raise ValueError("同一运行组的全量轨迹最多一百万候选与轮次组合")
    plan = {
        "configuration": request.model_dump(mode="json"),
        "execution_kind": "committee_simulation",
        "engine_schema": ENGINE_SCHEMA,
        "executor_version": engine_version(),
        "rows": rows,
        "estimated_work": work,
        "total_replicates": number * request.replicates,
        "effective_workers": min(request.workers, request.replicates),
    }
    return {**plan, "preview_digest": digest(plan)}


def command(binary: Path, row: dict, plan: dict, destination: Path) -> list[str]:
    parameters = row["parameters"]
    args = {
        "mode": parameters["mode"], "distribution": parameters["distribution"],
        "initial-reputation": parameters["initial_reputation"], "nodes": parameters["nodes"],
        "committee": parameters["committee_size"], "rounds": parameters["rounds"],
        "alpha": parameters["alpha0"], "risk": parameters["risk"],
        "periodic-every": parameters["periodic_interval"],
        "periodic-replace": parameters["periodic_replacements"],
        "seed": row["seeds"][0], "replicates": len(row["seeds"]), "workers": plan["effective_workers"],
    }
    cmd = [str(binary), "-watch-parent"]
    for key, value in args.items():
        cmd.extend(("-" + key, str(value)))
    if plan["configuration"]["trace"]:
        cmd.extend(("-trace", str(destination / "rounds.jsonl")))
    return cmd


METRICS = {
    "normal_success_rate": ("normal_success", "rounds"),
    "failure_rate": ("failure", "rounds"),
    "simulated_forgery_rate": ("simulated_forgery", "rounds"),
    "last_window_success_rate": ("last_window_normal_success", "last_window_size"),
    "above_fault_budget_rate": ("rounds_exceeding_f", "rounds"),
    "final_risky_population_rate": ("final_risky_population", "nodes"),
    "committee_changes": ("committee_changes", None),
    "total_replacements": ("total_replacements", None),
    "distinct_members": ("distinct_members", None),
}


def validate_result(raw: dict, row: dict) -> dict:
    if raw.get("schema") != ENGINE_SCHEMA or raw.get("model") != row["model_id"] or raw.get("rng") != RNG_ID:
        raise ValueError("Go 模型身份或结果版本不匹配")
    samples = raw.get("replicates", [])
    if [str(item.get("seed")) for item in samples] != row["seeds"]:
        raise ValueError("Go 结果种子或重复次数不匹配")
    rounds = row["parameters"]["rounds"]
    nodes = row["parameters"]["nodes"]
    distribution = row["parameters"]["distribution"]
    mode = row["parameters"]["mode"]
    for item in samples:
        if item.get("parameters") != row["parameters"]:
            raise ValueError("Go 实际运行参数不等于冻结参数")
        if mode in ("paper", "author_code"):
            expected = {
                "mode": mode, "distribution": distribution, "initial_reputation": row["parameters"]["initial_reputation"],
                "feedback_window": 100, "divisor": 10 if distribution == "exponential" else 35,
                "schedule": "paper_experiment_v1" if mode == "paper" else "author_original_v1",
                "warmup_rounds": 0, "evaluation_every": 1,
            }
            if item.get("recon_parameters") != expected:
                raise ValueError("Go ReCon 机制参数不匹配")
        if item["normal_success"] + item["failure"] + item["simulated_forgery"] != rounds:
            raise ValueError("Go 结果轮次不守恒")
        if item["last_window_size"] != min(100, rounds):
            raise ValueError("Go 结果成功窗口不匹配")
        for name in ("final_ranking_digest", "exogenous_input_digest"):
            value = item.get(name, "")
            if len(value) != 64 or any(c not in "0123456789abcdef" for c in value):
                raise ValueError("Go 结果摘要缺失")
        limit = {"rounds": rounds, "nodes": nodes, "last_window_size": min(100, rounds), None: rounds * nodes}
        for field, within in METRICS.values():
            value = item.get(field)
            if type(value) is not int or not 0 <= value <= limit[within]:
                raise ValueError(f"Go 结果指标超出范围: {field}")
    metrics = {}
    for label, (field, denominator) in METRICS.items():
        values = [item[field] / (item[denominator] if denominator == "last_window_size" else row["parameters"][denominator])
                  if denominator else item[field] for item in samples]
        metrics[label] = {"n": len(values), "mean": mean(values), "sample_stddev": stdev(values) if len(values) > 1 else None}
    return metrics
