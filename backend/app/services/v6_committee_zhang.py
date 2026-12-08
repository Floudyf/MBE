"""Independent engine adapter and a versioned mixed committee plan."""
from hashlib import sha256
import re
from statistics import mean, stdev

from backend.app.core.paths import ROOT
from backend.app.models.v6_committee_simulation import (
    MAX_CHILDREN, MULTISHARD_SCHEMA, MULTISHARD_TRACE, MULTISHARD_WORK,
    RAPIDCHAIN_MODEL, ZHANG_MODEL, CrossSimulation, MixedParameters, MixedSimulation, MultiParameters, MultiSimulation,
)
from backend.app.services import v6_committee_multishard as multi
from backend.app.services.v6_committee_plans import compile_plan, digest


ENGINE_ID = "zhang2024"
ENGINE_SCHEMA = "mbe_zhang2024_offline_v1"
RESULT_SCHEMA = "mbe_committee_multishard_analysis_v2"
GO_PACKAGE = "./cmd/mbe-zhang2024-model"

METRICS = {key: {**spec, "models": [RAPIDCHAIN_MODEL] if key.startswith("native_") else [RAPIDCHAIN_MODEL, ZHANG_MODEL]}
           for key, spec in multi.METRICS.items()}
for scope, label, cutoff in (("reputation", "Zhang 原生信誉", "3R_bad > R_all"), ("collusion", "Zhang 51% 合谋", "R_bad / R_all >= 0.51")):
    for suffix, title, denominator in (("unsafe_shard_epoch_rate", "危险分片比例", "非空且信誉权重为正的分片×纪元"),
                                       ("any_unsafe_epoch_rate", "危险纪元比例", "至少一片权重有效的纪元")):
        METRICS[f"{scope}_{suffix}"] = {"title": label + title, "unit": "fraction", "denominator": denominator,
                                        "threshold": cutoff, "comparable": False, "models": [ZHANG_MODEL]}
METRICS.update({key: {"title": label, "unit": "count", "denominator": None, "threshold": None, "comparable": False, "models": [ZHANG_MODEL]}
                for key, label in {"expelled": "驱逐人数", "honest_expelled": "诚实节点驱逐人数", "role_unavailable_epochs": "角色不可用次数",
                                   "role_changes": "主备角色变化", "active_nodes": "终末活跃节点数", "mean_reputation": "平均节点信誉"}.items()})


def version():
    root = ROOT / "executor"
    files = [root / "go.mod", root / "go.sum"]
    for dirname in (GO_PACKAGE, "v6/management/zhang2024", "v6/management/committee_sim"):
        files.extend(path for path in (root / dirname).glob("*.go") if not path.name.endswith("_test.go"))
    return digest({path.relative_to(root).as_posix(): sha256(path.read_bytes()).hexdigest() for path in files if path.is_file()})


def compile_committee(request):
    if isinstance(request, CrossSimulation):
        from backend.app.services.v6_committee_cross import compile_cross

        return compile_cross(request)
    if isinstance(request, MixedSimulation):
        return compile_mixed(request)
    if isinstance(request, MultiSimulation):
        return multi.compile_multishard(request)
    return compile_plan(request)


def compile_mixed(request: MixedSimulation):
    scan = request.scan
    seeds = [str(int(request.seed) + i) for i in range(request.replicates)]
    zhang_version = version() if ZHANG_MODEL in request.methods else None
    total = trace_total = 0
    rows = []
    seen = set()
    for point in scan.values if scan else [None]:
        settings = request.parameters.model_dump()
        if scan:
            settings[scan.parameter] = point
        p = MixedParameters.model_validate(settings)
        common = {key: getattr(p, key) for key in ("nodes", "shards", "epochs", "alpha0", "joins_per_epoch", "leaves_per_epoch")}
        for model in request.methods:
            if model == RAPIDCHAIN_MODEL:
                legacy_parameters = MultiParameters(**common, cuckoo_draw=p.cuckoo_draw)
                legacy = MultiSimulation(schema_version=MULTISHARD_SCHEMA, parameters=legacy_parameters, seed=request.seed,
                                         replicates=request.replicates, trace=request.trace)
                row = multi.compile_multishard(legacy)["rows"][0]
                work = (p.nodes + p.joins_per_epoch * p.epochs) * p.epochs
            else:
                effective = p.model_dump(exclude={"cuckoo_draw"})
                frozen = {"parameters": effective, "seeds": seeds, "trace": request.trace}
                row = {"model_id": model, "seeds": seeds, "parameters": effective, "engine_id": ENGINE_ID,
                       "engine_schema": ENGINE_SCHEMA, "executor_version": zhang_version, "input": frozen,
                       "input_generator": multi.INPUT_SCHEMA, "input_spec_digest": digest(frozen)}
                work = (p.nodes + p.joins_per_epoch * p.epochs) * p.epochs * p.observations_per_epoch
            identity = digest({"model": model, "input": row["input"], "engine_schema": row["engine_schema"], "executor_version": row["executor_version"]})
            if identity in seen:
                raise ValueError("扫面含重复生效配置")
            seen.add(identity)
            rows.append({**row, "row_id": identity, "scan_value": point, "output": f"children/{identity}/stdout.json"})
            total += work * len(seeds)
            trace_total += work
            if p.shards * p.epochs * len(seeds) > 1_000_000:
                raise ValueError("分片纪元预算超限")
    if len(rows) > MAX_CHILDREN or total > MULTISHARD_WORK or request.trace and trace_total > MULTISHARD_TRACE:
        raise ValueError("多委员会仿真超过工作量或轨迹预算")
    plan = {"configuration": request.model_dump(mode="json"), "execution_kind": "committee_simulation", "engine_id": "mixed",
            "engine_schema": "mbe_committee_mixed_plan_v2", "rows": rows, "estimated_work": total, "effective_workers": 1,
            "total_replicates": len(rows) * len(seeds)}
    return {**plan, "preview_digest": digest(plan)}


def validate_zhang(result, row):
    if result.get("schema_version") != ENGINE_SCHEMA or result.get("model") != ZHANG_MODEL or result.get("consumed") != row["input"]:
        raise ValueError("Zhang 实际消费参数与冻结行不符")
    samples = result["replicates"]
    if [sample["seed"] for sample in samples] != row["seeds"]:
        raise ValueError("Zhang 实际种子与冻结行不符")
    p = row["parameters"]
    measured = {key: [] for key, spec in METRICS.items() if ZHANG_MODEL in spec["models"]}
    for sample in samples:
        _validate_sample(sample, row)
        complete = sample["status"] == "completed"
        for scope in ("reputation", "collusion", "pbft"):
            counts = sample[scope]
            if complete and counts["defined_shard_epochs"]:
                measured[f"{scope}_unsafe_shard_epoch_rate"].append(counts["unsafe_shard_epochs"] / counts["defined_shard_epochs"])
            if complete and counts["defined_epochs"]:
                measured[f"{scope}_any_unsafe_epoch_rate"].append(counts["unsafe_epochs"] / counts["defined_epochs"])
        if sample["role_unavailable_epochs"]:
            measured["role_unavailable_epochs"].append(sample["role_unavailable_epochs"])
        elif complete:
            measured["role_unavailable_epochs"].append(0)
        if not complete:
            continue
        for key in ("cross_shard_moves", "net_moved_members", "expelled", "honest_expelled", "role_changes", "active_nodes"):
            measured[key].append(sample[key])
        if sample["max_risky_fraction"] is not None:
            measured["max_risky_fraction"].append(sample["max_risky_fraction"])
        measured["decision_ns_per_epoch"].append(sample["decision_ns"] / p["epochs"])
        if sample["pbft"]["defined_shard_epochs"]:
            members = sum(int(n) * freq for n, freq in sample["size_histogram"].items())
            if members:
                measured["mean_reputation"].append(sample["reputation_sum"] / members)
    return {key: {"n": len(items), "mean": mean(items) if items else None, "sample_stddev": stdev(items) if len(items) > 1 else None}
            for key, items in measured.items()}


def _validate_sample(sample, row):
    p = row["parameters"]
    if any(not re.fullmatch(r"[0-9a-f]{64}", sample.get(key, "")) for key in ("exogenous_input_digest", "initial_layout_digest", "observation_model_digest")):
        raise ValueError("Zhang 输入摘要缺失")
    status, observed, completed = (sample[k] for k in ("status", "observed_epochs", "completed_epochs"))
    if status not in {"completed", "failed"} or not 0 <= completed <= observed <= p["epochs"]:
        raise ValueError("Zhang 纪元完成状态非法")
    if status == "completed" and completed != observed or status == "completed" and completed != p["epochs"]:
        raise ValueError("Zhang 完成样本缺少纪元")
    if status == "failed" and (not sample.get("termination") or not sample["role_unavailable_epochs"]):
        raise ValueError("Zhang 终止缺原因")
    histogram = sample["size_histogram"]
    if any(int(key) < 0 or type(value) is not int or value < 1 for key, value in histogram.items()) or sum(histogram.values()) != observed * p["shards"]:
        raise ValueError("Zhang 规模分布样本数不符")
    if (sample["joined"] != observed * p["joins_per_epoch"] or sample["left"] + sample["skipped_departure"] != observed * p["leaves_per_epoch"]
            or sample["active_nodes"] != p["nodes"] + sample["joined"] - sample["left"] - sample["expelled"]
            or not 0 <= sample["honest_expelled"] <= sample["expelled"] or not 0 <= sample["cross_shard_moves"] == sample["net_moved_members"] <= sample["selected_for_extraction"]):
        raise ValueError("Zhang 外部事件、驱逐或迁移不守恒")
    if not sample["max_risky_fraction"] is None and not 0 <= sample["max_risky_fraction"] <= 1:
        raise ValueError("Zhang 最大风险越界")
    for scope in ("reputation", "collusion", "pbft"):
        counts = sample[scope]
        a, b, c, d = (counts[k] for k in ("unsafe_shard_epochs", "defined_shard_epochs", "unsafe_epochs", "defined_epochs"))
        if not 0 <= c <= d <= completed or not c <= a <= min(b, c * p["shards"]) or not d <= b <= d * p["shards"]:
            raise ValueError("Zhang 风险分母不合法")
    if row["input"]["trace"]:
        _validate_trace(sample, p, observed)


def _placements(shards):
    result = {}
    for i, members in enumerate(shards):
        for node in members:
            if node["id"] in result or not 0 <= node["score"] <= 10:
                raise ValueError("Zhang 逐轮布局成员重复或信誉越界")
            result[node["id"]] = i
    return result


def _validate_trace(sample, p, observed):
    trace = sample.get("epochs", [])
    if len(trace) != observed:
        raise ValueError("Zhang 逐轮轨迹缺失")
    last = None
    for index, event in enumerate(trace, 1):
        before = _placements(event["before"]["shards"])
        after = _placements(event["after"]["shards"])
        if event["epoch"] != index or last is not None and last != before:
            raise ValueError("Zhang 纪元顺序或前后布局不连续")
        expelled = set()
        for item in event.get("expulsions") or []:
            if item["removed"]:
                if item["approvals"] * 2 <= item["electorate"] or item["score"] >= p["expulsion_threshold"]:
                    raise ValueError("Zhang 驱逐投票条件不成立")
                expelled.add(item["id"])
        joined, left = (set(event["external"].get(key) or []) for key in ("join", "leave"))
        if set(after) != (set(before) - expelled - left) | joined:
            raise ValueError("Zhang 逐轮成员集合不守恒")
        moves = {(key, before[key], after[key]) for key in before.keys() & after.keys() if before[key] != after[key]}
        logged = {(item["id"], item["from"], item["to"]) for item in event["allocation"]["moves"]}
        if logged != moves or not {item[0] for item in logged} <= set(event["allocation"]["extracted"]):
            raise ValueError("Zhang 逐轮迁移不符合成员位置")
        if event["role_valid"]:
            roles = event["after"]["roles"]
            old = {item["leader"] for item in event["before"]["roles"]}
            if len(roles) != p["shards"] or any(roleset["leader"] == roleset["alternate"] or
                any(after.get(id_) != i or id_ in old for id_ in roleset.values()) for i, roleset in enumerate(roles)):
                raise ValueError("Zhang 角色唯一性、上纪元排除或分片归属不符")
        last = after


def paired_results(plan, rows):
    by_id = {row["row_id"]: row for row in rows}
    results = []
    for point in dict.fromkeys(row["scan_value"] for row in plan["rows"]):
        expected = [row for row in plan["rows"] if row["scan_value"] == point]
        if len(expected) < 2:
            continue
        actual = [by_id.get(row["row_id"], {}).get("replicates", []) for row in expected]
        present = all([item["seed"] for item in samples] == row["seeds"] for row, samples in zip(expected, actual, strict=True))
        external = present and all(len({(item["exogenous_input_digest"], item["initial_layout_digest"]) for item in items}) == 1 for items in zip(*actual, strict=True))
        complete = present and all(item.get("status", "completed") == "completed" for samples in actual for item in samples)
        results.append({"scan_value": point, "external_match": external, "complete": complete, "matched": complete and external})
    return results
