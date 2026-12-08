"""Freeze and verify the separately versioned offline shard mechanism."""

from hashlib import sha256
import re
from statistics import mean, stdev

from backend.app.core.paths import ROOT
from backend.app.models.v6_committee_simulation import (
    MAX_CHILDREN, MULTISHARD_TRACE, MULTISHARD_WORK, RAPIDCHAIN_MODEL, MultiParameters, MultiSimulation,
)
from backend.app.services.v6_committee_plans import digest


ENGINE_ID = "rapidchain"
ENGINE_SCHEMA = "mbe_rapidchain_offline_v1"
GO_PACKAGE = "./cmd/mbe-rapidchain-model"
INPUT_SCHEMA = "mbe_multishard_chacha8_layout_churn_risk_v1"
RESULT_SCHEMA = "mbe_committee_multishard_analysis_v1"
METRICS = {
    "native_unsafe_shard_epoch_rate": {"title": "RapidChain 原生危险分片比例", "unit": "fraction", "denominator": "重组后非空分片×纪元", "threshold": "b >= ceil(m/2)", "comparable": False},
    "native_any_unsafe_epoch_rate": {"title": "RapidChain 原生危险纪元比例", "unit": "fraction", "denominator": "至少一片非空的纪元", "threshold": "任一非空分片 b >= ceil(m/2)", "comparable": False},
    "pbft_unsafe_shard_epoch_rate": {"title": "共同人数口径危险分片比例", "unit": "fraction", "denominator": "重组后非空分片×纪元", "threshold": "b > floor((m−1)/3)", "comparable": True},
    "pbft_any_unsafe_epoch_rate": {"title": "共同人数口径危险纪元比例", "unit": "fraction", "denominator": "至少一片非空的纪元", "threshold": "任一非空分片 b > floor((m−1)/3)", "comparable": True},
    "max_risky_fraction": {"title": "最高分片风险人数占比", "unit": "fraction", "denominator": "该分片成员数", "threshold": None, "comparable": True},
    "cross_shard_moves": {"title": "跨片迁移事件数", "unit": "count", "denominator": None, "threshold": None, "comparable": True},
    "net_moved_members": {"title": "各纪元净迁移人数之和", "unit": "count", "denominator": None, "threshold": None, "comparable": True},
    "decision_ns_per_epoch": {"title": "每纪元本地决策耗时", "unit": "ns", "denominator": "完成的纪元数", "threshold": None, "comparable": True},
}


def version() -> str:
    executor = ROOT / "executor"
    dirs = [executor / GO_PACKAGE, executor / "v6/management/rapidchain", executor / "v6/management/committee_sim"]
    files = [executor / "go.mod", executor / "go.sum"]
    files += [path for folder in dirs for path in folder.glob("*.go") if not path.name.endswith("_test.go")]
    return digest({path.relative_to(executor).as_posix(): sha256(path.read_bytes()).hexdigest()
                   for path in files if path.is_file()})


def compile_multishard(request: MultiSimulation) -> dict:
    axis = request.scan
    seeds = [str(int(request.seed) + index) for index in range(request.replicates)]
    current = version()
    rows = []
    total_work = trace_work = 0
    seen = set()
    for value in axis.values if axis else [None]:
        parameters = request.parameters.model_dump()
        if axis:
            parameters[axis.parameter] = value
        p = MultiParameters.model_validate(parameters)
        if p.joins_per_epoch and p.nodes // p.shards < p.cuckoo_draw + p.leaves_per_epoch:
            raise ValueError("初始每片规模不足以覆盖首轮抽调和外生退出")
        total_work += max(p.nodes, p.nodes + (p.joins_per_epoch - p.leaves_per_epoch) * p.epochs) * p.epochs * len(seeds)
        trace_work += (p.nodes + p.joins_per_epoch * p.epochs) * p.epochs
        if p.shards * p.epochs * len(seeds) > 1_000_000:
            raise ValueError("分片纪元预算超限")
        frozen = {"parameters": p.model_dump(), "seeds": seeds, "trace": request.trace}
        identity = digest(frozen)
        if identity in seen:
            raise ValueError("扫描含重复的有效配置")
        seen.add(identity)
        rows.append({"row_id": identity, "model_id": RAPIDCHAIN_MODEL, "scan_value": value, "seeds": seeds,
                     "parameters": frozen["parameters"], "engine_id": ENGINE_ID, "engine_schema": ENGINE_SCHEMA,
                     "executor_version": current, "input_generator": INPUT_SCHEMA, "input_spec_digest": identity,
                     "input": frozen, "output": f"children/{identity}/stdout.json"})
    if len(rows) > MAX_CHILDREN or total_work > MULTISHARD_WORK or request.trace and trace_work > MULTISHARD_TRACE:
        raise ValueError("多委员会仿真超过工作量或轨迹预算")
    plan = {"configuration": request.model_dump(mode="json"), "execution_kind": "committee_simulation",
            "engine_id": ENGINE_ID, "engine_schema": ENGINE_SCHEMA, "executor_version": current,
            "rows": rows, "estimated_work": total_work, "effective_workers": 1, "total_replicates": len(rows) * len(seeds)}
    return {**plan, "preview_digest": digest(plan)}


def validate_multishard(result: dict, row: dict) -> dict:
    if result.get("schema_version") != ENGINE_SCHEMA or result.get("model") != row["model_id"] or result.get("consumed") != row["input"]:
        raise ValueError("离线引擎的实际消费参数与冻结计划不符")
    samples = result["replicates"]
    if [sample["seed"] for sample in samples] != row["seeds"]:
        raise ValueError("离线引擎的实际种子与冻结计划不符")
    p = row["parameters"]
    epochs, shards = p["epochs"], p["shards"]
    measured = {key: [] for key in METRICS}
    for item in samples:
        if any(not re.fullmatch(r"[0-9a-f]{64}", item.get(key, "")) for key in ("exogenous_input_digest", "initial_layout_digest")):
            raise ValueError("离线引擎没有有效输入和布局摘要")
        histogram = {int(size): count for size, count in item["size_histogram"].items()}
        if sum(histogram.values()) != shards * epochs or any(size < 0 or type(n) is not int or n < 1 for size, n in histogram.items()):
            raise ValueError("分片规模统计不守恒")
        ending_change = p["joins_per_epoch"] - p["leaves_per_epoch"]
        expected = p["nodes"] * epochs + ending_change * epochs * (epochs + 1) // 2
        if (sum(size * n for size, n in histogram.items()) != expected or item["joined"] != epochs * p["joins_per_epoch"]
                or item["left"] != epochs * p["leaves_per_epoch"] or item["empty_shard_epochs"] != histogram.get(0, 0)
                or item["cross_shard_moves"] != item["joined"] * shards * p["cuckoo_draw"]
                or not 0 <= item["net_moved_members"] <= item["cross_shard_moves"] or item["decision_ns"] < 0):
            raise ValueError("成员数量、迁移或决策耗时不符合冻结条件")
        defined_shards = shards * epochs - item["empty_shard_epochs"]
        for scope in ("native", "pbft"):
            counts = item[scope]
            a, b = counts["unsafe_shard_epochs"], counts["defined_shard_epochs"]
            c, d = counts["unsafe_epochs"], counts["defined_epochs"]
            if not 0 <= a <= b == defined_shards or not 0 <= c <= d <= epochs or not c <= a <= c * shards or not d <= b <= d * shards:
                raise ValueError("风险分子和分母组合无效")
            if b:
                measured[f"{scope}_unsafe_shard_epoch_rate"].append(a / b)
            if d:
                measured[f"{scope}_any_unsafe_epoch_rate"].append(c / d)
        fraction = item["max_risky_fraction"]
        if fraction is not None:
            if not defined_shards or not 0 <= fraction <= 1:
                raise ValueError("分片风险人数占比无效")
            measured["max_risky_fraction"].append(fraction)
        elif defined_shards:
            raise ValueError("缺少已定义分片的最高风险")
        for name in ("cross_shard_moves", "net_moved_members"):
            measured[name].append(item[name])
        measured["decision_ns_per_epoch"].append(item["decision_ns"] / epochs)
        if row["input"]["trace"] and (len(item.get("epochs", [])) != epochs or any(
            len(event["shards"]) != shards or event["epoch"] != index for index, event in enumerate(item["epochs"], 1)
        )):
            raise ValueError("缺失请求的逐纪元证据")
    return {name: {"n": len(values), "mean": mean(values) if values else None,
                   "sample_stddev": stdev(values) if len(values) > 1 else None} for name, values in measured.items()}


def paired_inputs(plan: dict, rows: list[dict]) -> list[dict]:
    found = {row["row_id"]: row for row in rows}
    planned = {}
    for row in plan["rows"]:
        planned.setdefault(row["scan_value"], []).append(row)
    results = []
    for point, group in planned.items():
        complete = all(row["row_id"] in found and [item["seed"] for item in found[row["row_id"]]["replicates"]] == row["seeds"] for row in group)
        if len(group) < 2:
            continue
        same = complete and all(len({(item["exogenous_input_digest"], item["initial_layout_digest"])
                                     for row in group for item in found[row["row_id"]]["replicates"] if item["seed"] == seed}) == 1
                                for seed in group[0]["seeds"]) and all(row["seeds"] == group[0]["seeds"] for row in group)
        results.append({"scan_value": point, "matched": same, "complete": complete})
    return results
