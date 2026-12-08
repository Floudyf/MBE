from __future__ import annotations

import itertools
import json
from dataclasses import dataclass
from decimal import ROUND_HALF_UP, Decimal
from typing import get_args

from backend.app.models.v5_experiment_spec import V5ExperimentSpec, V5Topology
from backend.app.models.v5_formal_experiment import V5FormalExperimentPlan, V5FormalRunRequest, V5MetaTwineRuntimeOptions, V5Suite
from backend.app.models.v6_experiment import SCHEMA_VERSION, ScanValue, V6Experiment
from backend.app.models.v6_recon import RECON_METHOD_ID, ReConParameters
from backend.app.models.v6_scenario import (
    DELAY_PARAMETERS,
    ROTATION_TIMEOUT,
    TRIGGER_DEFINITIONS,
    V6ManagementPlan,
    V6ManagementResearch,
    V6ManagementSettings,
    V6NetworkDelayEvent,
    V6RotationEvent,
    check_delay_windows,
    check_event_ids,
    check_rotation_events,
)
from backend.app.services.v5_compatibility_engine import RESOURCE_POLICY, validate
from backend.app.services.v5_experiment_compiler import synthetic_cross_shard_ratio
from backend.app.services.v5_formal_plan_validator import ALL_BUILTIN_METHODS, MAX_CHILD_RUNS, validate_request
from backend.app.services.v5_formal_scheduler import _spec_for
from backend.app.services.v5_node_layout import business_layout
from backend.app.services.v5_plugin_catalog_service import list_catalog
from backend.app.services.v5_plugin_manifest_store import STORE
from backend.app.services.v5_workload_data_plane import BASE_WINDOW_POLICY_FIELD, SUPPORTED_ALPHAS, V6_ZIPF_MATCHED_WINDOW_POLICY
from backend.app.services.v6_digest import digest
from backend.app.services.v6_management_method_registry import (
    FIXED_METHOD_ID, MANAGEMENT_RESEARCH_METHOD_IDS, PERIODIC_METHOD_ID, committee_method_catalog, management_method_blocker, management_methods,
    recon_parameter_schema,
)


@dataclass(frozen=True)
class ScanParameter:
    title: str
    minimum: int | float | None = None
    maximum: int | float | None = None
    kind: str = "integer"
    values: tuple[ScanValue, ...] = ()
    base_window_policy: str | None = None

    def accepts(self, value: ScanValue) -> bool:
        if self.kind == "boolean":
            return type(value) is bool
        if self.kind == "integer" and type(value) is not int:
            return False
        if self.kind == "number" and type(value) not in (int, float):
            return False
        if self.values:
            return value in self.values
        return self.minimum <= value <= self.maximum

    def public(self, key: str) -> dict:
        limits = {} if self.minimum is None else {"minimum": self.minimum, "maximum": self.maximum}
        choices = {"values": list(self.values)} if self.values else {}
        policy = {"base_window_policy": self.base_window_policy} if self.base_window_policy else {}
        return {"id": key, "title": self.title, "kind": self.kind, **limits, **choices, **policy}


MANAGEMENT_POLICIES = {
    "sha256_seeded_v1": ("确定性种子排序", "按种子、纪元与节点身份排序，兼容现有轮换基线。"),
    "canonical_order_v1": ("节点编号排序", "按稳定节点 ID 选择合格成员及替换对象。"),
}


SCAN_PARAMETERS = {
    "execution.worker_count": ScanParameter("执行 Worker 数", 1, 32),
    "execution.metatwine_home_prefetch_fast": ScanParameter("MetaTwine Home 快路径预取", kind="boolean", values=(False, True)),
    "workload.tx_count": ScanParameter("交易数量", 1, 100_000),
    "workload.target_submission_tps": ScanParameter("目标提交速率", 1, 1_000_000),
    "workload.target_alpha": ScanParameter(
        "派生数据集偏斜度 α", kind="number", values=tuple(sorted(SUPPORTED_ALPHAS)),
        base_window_policy=V6_ZIPF_MATCHED_WINDOW_POLICY,
    ),
    "workload.cross_shard_ratio": ScanParameter("合成负载跨分片比例", 0, 1, kind="number"),
    "topology.shards": ScanParameter("业务分片数", 1, RESOURCE_POLICY["max_nodes"]),
    "management.replace_count": ScanParameter("管理委员替换数", 0, 16),
    "management.replace_fraction": ScanParameter("管理委员替换比例（四舍五入）", 0, 1, kind="number"),
    "management.candidate_count": ScanParameter("管理候选数", 4, 32),
    "management.committee_size": ScanParameter("管理委员会规模", kind="enum", values=(4, 7, 10, 13, 16)),
    "management.member_selection_policy": ScanParameter("管理成员选择策略", kind="enum", values=tuple(MANAGEMENT_POLICIES)),
    "management.rotation_every_operations": ScanParameter("轮换间隔（管理发布数）", 1, 99),
    "management.method_id": ScanParameter("管理决策方法", kind="enum", values=MANAGEMENT_RESEARCH_METHOD_IDS),
}
SCAN_PARAMETERS.update({
    f"management.method.{field['id']}": ScanParameter(
        field["title"], 0 if field["id"] == "warmup_rounds" else field.get("minimum"),
        field.get("maximum"), field["kind"], tuple(field.get("values", ())),
    )
    for field in recon_parameter_schema()
})

def capabilities() -> dict:
    suites = list(get_args(V5Suite))
    triggers = [{"kind": kind, "minimum": 1, **definition} for kind, definition in TRIGGER_DEFINITIONS.items()]
    return {
        "schema_version": SCHEMA_VERSION,
        "research_objects": [
            {"id": "transaction_processing", "title": "交易处理", "description": "现有 V5 方法、负载与正式实验。", "status": "runnable", "suite_types": suites},
            {"id": "management_committee", "title": "管理委员会", "description": "独立管理域、认证配置发布与成员轮换。", "status": "runnable", "suite_types": suites},
            {"id": "shard_reconfiguration", "title": "分片重组", "description": "动态调整业务分片与状态归属。", "status": "planned", "suite_types": []},
            {"id": "cross_domain", "title": "跨域交互", "description": "跨域协议与应用互操作。", "status": "planned", "suite_types": []},
        ],
        "event_types": [
            {"id": "management_rotation", "title": "管理委员会轮换", "description": "达到运行条件后发起轮换，经管理域认证后生效。", "trigger_types": list(TRIGGER_DEFINITIONS), "trigger_definitions": triggers, "parameters": [{"id": "timeout_ms", **ROTATION_TIMEOUT}]},
            {"id": "business_network_delay", "title": "业务网络延迟", "description": "在业务节点传输层按时间窗口施加和恢复延迟。", "trigger_types": ["elapsed_ms"], "trigger_definitions": [item for item in triggers if item["kind"] == "elapsed_ms"], "parameters": [{"id": key, **definition} for key, definition in DELAY_PARAMETERS.items()]},
        ],
        "scan_parameters": [item.public(key) for key, item in SCAN_PARAMETERS.items()],
        "methods": [method.model_dump(mode="json") for method in ALL_BUILTIN_METHODS.values()],
        "mechanisms": list_catalog(),
        "resource_limits": RESOURCE_POLICY,
        "management_settings_schema": V6ManagementSettings.model_json_schema(),
        "management_methods": management_methods(),
        "committee_method_catalog": committee_method_catalog(),
        "management_research_schema": V6ManagementResearch.model_json_schema(),
        "default_management_research": V6ManagementResearch().model_dump(mode="json"),
        "management_policies": [
            {"id": key, "title": title, "description": description}
            for key, (title, description) in MANAGEMENT_POLICIES.items()
        ],
    }


@dataclass(frozen=True)
class CompiledExperiment:
    plan: V5FormalExperimentPlan
    metadata: dict
    rows: list[dict]

    def preview(self) -> dict:
        return {
            "schema_version": SCHEMA_VERSION,
            "research_object": self.metadata["research_object"],
            "execution_backend": "real_cluster",
            "rows": [{key: value for key, value in row.items() if key != "_v6_effective_spec"} for row in self.rows],
            "blockers": list(dict.fromkeys(message for row in self.rows for message in row["blockers"])),
            "preview_digest": self.metadata["preview_digest"],
            "estimated_processes": max(row["estimated_processes"] for row in self.rows),
            "paper_candidate": False,
        }


def _scan_points(payload: V6Experiment) -> list[dict[str, ScanValue]]:
    scan = payload.scan
    if scan is None:
        return [{}]
    keys = [axis.parameter for axis in scan.axes]
    if len(keys) != len(set(keys)):
        raise ValueError("scan parameters must be unique")
    if {"management.replace_count", "management.replace_fraction"}.issubset(keys):
        raise ValueError("replace count and fraction control the same management setting")
    for axis in scan.axes:
        definition = SCAN_PARAMETERS.get(axis.parameter)
        if definition is None:
            raise ValueError(f"unregistered scan parameter: {axis.parameter}")
        if axis.parameter.startswith("management.") and payload.research_object != "management_committee":
            raise ValueError(f"{axis.parameter} requires a management committee scenario")
        if not all(definition.accepts(value) for value in axis.values):
            raise ValueError(f"scan value has invalid type or is out of range: {axis.parameter}")
        if len(set(axis.values)) < 2:
            raise ValueError(f"scan parameter must vary: {axis.parameter}")
    values = [axis.values for axis in scan.axes]
    if scan.mode == "joint":
        if len({len(items) for items in values}) != 1:
            raise ValueError("joint scan axes must have the same number of values")
        combinations = list(zip(*values, strict=True))
    else:
        count = 1
        for items in values:
            if len(set(items)) != len(items):
                raise ValueError("Cartesian scan parameter values must be unique")
            count *= len(items)
        if count > MAX_CHILD_RUNS:
            raise ValueError(f"scan exceeds the {MAX_CHILD_RUNS} Child Run limit")
        combinations = list(itertools.product(*values))
    if len(combinations) != len(set(combinations)):
        raise ValueError("joint scan points must be unique")
    if scan.order == "abba" and (len(combinations) != 2 or payload.experiment.plan.repeats % 2):
        raise ValueError("ABBA requires exactly two scan points and an even repeat count")
    return [dict(zip(keys, point, strict=True)) for point in combinations]


def _apply_point(payload: V6Experiment, point: dict[str, ScanValue], rotations: list[V6RotationEvent]) -> tuple[V5FormalRunRequest, V6ManagementPlan | None]:
    request = payload.experiment.model_copy(deep=True)
    plan = request.plan
    base = plan.base_spec
    workload = base.workload_source
    if workers := point.get("execution.worker_count"):
        if any("worker_count" in item for item in plan.topology_points):
            raise ValueError("Worker count is already set by a topology point")
        plan.worker_count = workers
    if "execution.metatwine_home_prefetch_fast" in point:
        options = plan.metatwine_runtime or V5MetaTwineRuntimeOptions()
        plan.metatwine_runtime = options.model_copy(update={
            "home_prefetch_fast": point["execution.metatwine_home_prefetch_fast"],
        })
    if tx_count := point.get("workload.tx_count"):
        if any("tx_count" in item for item in plan.workload_points) or workload.use_full_dataset:
            raise ValueError("transaction count is already determined by the workload settings")
        base.tx_count = tx_count
        workload.requested_tx_count = tx_count
    if rate := point.get("workload.target_submission_tps"):
        if workload.source_type != "dataset":
            raise ValueError("target submission rate requires canonical dataset replay")
        workload.replay_mode = "fixed_rate"
        workload.target_submission_tps = rate
    if "workload.target_alpha" in point:
        if workload.source_type != "dataset" or workload.variant_mode not in {"contract_zipf", "key_zipf"}:
            raise ValueError("target alpha requires a canonical Zipf-derived dataset")
        if any("target_alpha" in item for item in plan.workload_points):
            raise ValueError("target alpha is already set by a workload point")
        alpha = float(point["workload.target_alpha"])
        workload.target_alpha = alpha
        workload.variant_parameters["target_alpha"] = alpha
        if workload.selection_mode == "contiguous_window":
            workload.variant_parameters[BASE_WINDOW_POLICY_FIELD] = V6_ZIPF_MATCHED_WINDOW_POLICY
        workload.materialized_id = None
    if "workload.cross_shard_ratio" in point:
        if workload.source_type != "synthetic" or any("cross_shard_ratio" in item for item in plan.workload_points):
            raise ValueError("cross-shard ratio scan requires a synthetic workload without a conflicting workload point")
        selection = next((item for item in base.plugin_selections if item.category == "workload"), None)
        if selection is None or selection.plugin_id != "deterministic_signed_synthetic":
            raise ValueError("cross-shard ratio scan requires deterministic signed synthetic workload")
        selection.config["cross_shard_ratio"] = float(point["workload.cross_shard_ratio"])
    if shards := point.get("topology.shards"):
        if plan.topology_points:
            raise ValueError("business shard count is already set by topology points")
        base.topology = V5Topology(nodes=shards * base.topology.validators_per_shard, shards=shards, validators_per_shard=base.topology.validators_per_shard)
    if payload.research_object != "management_committee":
        return request, None
    return request, _management_plan_for_point(payload.scenario.management, point, rotations)


def _management_plan_for_point(
    base_settings: V6ManagementSettings, point: dict[str, ScanValue], rotations: list[V6RotationEvent],
) -> V6ManagementPlan:
    settings = base_settings.model_dump()
    for name in V6ManagementSettings.model_fields:
        axis = f"management.{name}"
        if axis in point:
            settings[name] = point[axis]
    if "management.replace_fraction" in point:
        settings["replace_count"] = _replacement_count(point["management.replace_fraction"], settings["committee_size"])
    selected_method = point.get("management.method_id")
    if selected_method is not None and base_settings.research is None:
        raise ValueError("management method comparisons require explicit common research arrivals")
    if selected_method == RECON_METHOD_ID:
        settings.setdefault("method", {"id": RECON_METHOD_ID, "parameters": ReConParameters().model_dump()})
        settings["replace_count"] = 0
        settings.pop("member_selection_policy", None)
    elif selected_method in {FIXED_METHOD_ID, PERIODIC_METHOD_ID}:
        settings.pop("method", None)
        if selected_method == FIXED_METHOD_ID:
            settings["replace_count"] = 0
            settings.pop("member_selection_policy", None)
        elif not settings["replace_count"] or not rotations:
            raise ValueError("the periodic reference requires a positive replacement count and explicit rotation events")
        elif any(event.trigger.kind != "management_operations" for event in rotations):
            raise ValueError("the periodic reference requires publication-count rotation events")
    if settings.get("method") is not None and selected_method is None and rotations:
        raise ValueError("dynamic management decisions cannot use fixed rotation events")
    parameters = {key.removeprefix("management.method."): value for key, value in point.items() if key.startswith("management.method.")}
    if parameters:
        if settings.get("method") is None:
            raise ValueError("management method parameter scans require a registered method at each scan point")
        settings["method"]["parameters"].update(parameters)
    active_events = rotations if settings["replace_count"] else []
    if "management.member_selection_policy" in point and not active_events:
        raise ValueError("management member selection policy scan requires a rotation at each scan point")
    if period := point.get("management.rotation_every_operations"):
        if not active_events or any(event.trigger.kind != "management_operations" for event in active_events):
            raise ValueError("rotation interval scan requires active publication-count rotation events")
        active_events = [
            event.model_copy(update={"trigger": event.trigger.model_copy(update={"value": period * index})})
            for index, event in enumerate(active_events, start=1)
        ]
    return V6ManagementPlan(**settings, events=active_events)


def _replacement_count(fraction: ScanValue, committee_size: int) -> int:
    return int((Decimal(str(fraction)) * committee_size).to_integral_value(rounding=ROUND_HALF_UP))


def _validate_inputs(payload: V6Experiment, points: list[dict[str, ScanValue]], rotations: list[V6RotationEvent]) -> None:
    scenario = payload.scenario
    if payload.research_object == "management_committee":
        if scenario is None or scenario.management is None:
            raise ValueError("management committee requires scenario management settings")
        check_rotation_events(rotations, scenario.management.operations)
        if rotations and not any(_management_plan_for_point(scenario.management, point, rotations).events for point in points):
            raise ValueError("management rotation events require at least one rotating scan point")
    elif scenario is not None and (scenario.management is not None or rotations):
        raise ValueError("management settings and rotations require the management committee research object")
    plan = payload.experiment.plan
    if "v6_delay_events" in plan.base_spec.fault_policy:
        raise ValueError("declare V6 network delay through scenario.events")
    if len(set(plan.seeds)) != len(plan.seeds) or len(set(plan.suites)) != len(plan.suites):
        raise ValueError("experiment seeds and suite types must be unique")
    dimensions = {"workload_sensitivity": plan.workload_points, "topology_scaling": plan.topology_points, "fault_recovery_experiment": plan.fault_points}
    size = len(points) * len(plan.methods) * len(plan.seeds) * plan.repeats * sum(len(dimensions[suite]) if suite in dimensions else 1 for suite in plan.suites)
    if size > MAX_CHILD_RUNS:
        raise ValueError(f"experiment exceeds the {MAX_CHILD_RUNS} Child Run limit")


def _freeze_spec(plan: V5FormalExperimentPlan, row: dict, management: V6ManagementPlan | None, delays: list[V6NetworkDelayEvent], point: dict[str, ScanValue]) -> tuple[V5ExperimentSpec, dict, list[dict]]:
    spec = _spec_for(plan, row)
    if delays:
        if spec.fault_policy.get("mode", "disabled") != "disabled":
            raise ValueError("dynamic network delay requires legacy faults to be disabled")
        spec.fault_policy = {**spec.fault_policy, "v6_delay_events": [event.model_dump(mode="json") for event in delays]}
    compatibility = validate(spec)
    if not compatibility.valid:
        raise ValueError("; ".join(compatibility.blockers))
    spec.v6_management = management
    executor = next(item for item in compatibility.resolved_plugins if item.category == "block_executor")
    workload = next(item for item in compatibility.resolved_plugins if item.category == "workload")
    if spec.workload_source.source_type == "synthetic":
        synthetic_cross_shard_ratio(workload.config, spec.topology.shards)
    if management:
        domains = {node.consensus_domain for node in business_layout(spec.topology, executor.plugin_id)}
        for event in management.events:
            if event.trigger.kind == "business_height" and event.trigger.domain not in domains:
                raise ValueError(f"rotation {event.id} targets unknown business ordering domain {event.trigger.domain}; available: {', '.join(sorted(domains))}")
    if workers := point.get("execution.worker_count"):
        if executor.config.get("worker_count") != workers:
            raise ValueError(f"Worker scan value is not applied by {executor.plugin_id}")
    if "execution.metatwine_home_prefetch_fast" in point:
        if executor.plugin_id != "metatrack_block_executor" or not executor.config.get("batch_entry_state_prefetch"):
            raise ValueError("Home fast prefetch scan requires a MetaTwine method with batch-entry prefetch")
        if bool(executor.config.get("mt_home_prefetch_fast_v1")) is not point["execution.metatwine_home_prefetch_fast"]:
            raise ValueError("MetaTwine Home fast prefetch scan was not applied")
    if "workload.cross_shard_ratio" in point:
        if workload.config.get("cross_shard_ratio") != point["workload.cross_shard_ratio"]:
            raise ValueError(f"cross-shard ratio scan value is not applied by {workload.plugin_id}")
    versions = {selection.plugin_id: STORE.get(selection.plugin_id).version for selection in compatibility.resolved_plugins}
    return spec, versions, [item.model_dump(mode="json") for item in compatibility.resolved_plugins]


def _management_comparison(row: dict, scenario: dict, plan: V6ManagementPlan, point: dict[str, ScanValue]) -> dict:
    fixed_conditions = {
        "business_fairness_key": row.get("fairness_key"),
        "candidate_count": plan.candidate_count,
        "committee_size": plan.committee_size,
        "operations": plan.operations,
        "planned_event_triggers": (
            scenario["events"] if "management.rotation_every_operations" not in point
            else [event.model_dump(mode="json") for event in plan.events]
        ),
        "safety_model": "permissioned_3f_plus_1_authenticated_handoff",
        "process_count": row["estimated_processes"],
    }
    if plan.research is None:
        return {**fixed_conditions, "conditions_digest": digest(fixed_conditions), "fixed_is_performance_reference": True}
    # A research comparison shares arrivals, explicit behavior and initial
    # membership. Its rotation cadence is part of the treatment.
    planned_triggers = [event.model_dump(mode="json") for event in plan.events]
    fixed_conditions.pop("planned_event_triggers")
    fixed_conditions.update(
        research_protocol=plan.research.model_dump(mode="json"),
        initial_committee=[f"m{index:02d}" for index in range(plan.committee_size)],
        business_network_events=[event for event in scenario["events"] if event["type"] == "business_network_delay"],
    )
    method_id = plan.method.id if plan.method else PERIODIC_METHOD_ID if plan.replace_count else FIXED_METHOD_ID
    return {
        **fixed_conditions, "conditions_digest": digest(fixed_conditions), "planned_event_triggers": planned_triggers,
        "fixed_is_performance_reference": method_id == FIXED_METHOD_ID,
        "management_method_id": method_id,
        "management_method_version": "1",
        "management_parameters": (
            plan.method.parameters.model_dump(mode="json") if plan.method else {
                "replace_count": plan.replace_count, "member_selection_policy": plan.member_selection_policy or "sha256_seeded_v1",
            }
        ),
    }


def _row_order(rows: list[dict], payload: V6Experiment) -> list[dict]:
    if payload.scan is None or payload.scan.order != "abba":
        return rows
    strata: dict[tuple, list[dict]] = {}
    for row in rows:
        strata.setdefault(tuple(row["v6"]["stratum"]), []).append(row)
    return [row for items in strata.values() for row in sorted(items, key=lambda item: (
        item["repeat_index"], item["v6"]["scan_index"] ^ (item["repeat_index"] % 2),
    ))]


def compile_experiment(payload: V6Experiment) -> CompiledExperiment:
    points = _scan_points(payload)
    events = payload.scenario.events if payload.scenario else []
    rotations = [event for event in events if isinstance(event, V6RotationEvent)]
    delays = [event for event in events if isinstance(event, V6NetworkDelayEvent)]
    check_event_ids(events)
    check_delay_windows(delays)
    _validate_inputs(payload, points, rotations)
    rows: list[dict] = []
    management_scan_configs: set[str] = set()
    retained_plan = None
    scenario = payload.scenario.model_dump(mode="json") if payload.scenario else None
    for index, point in enumerate(points):
        v5_request, management = _apply_point(payload, point, rotations)
        if management and management.research and any(key.startswith("management.") for key in point):
            signature = digest({"business": v5_request.model_dump(mode="json"), "management": management.model_dump(mode="json")})
            if signature in management_scan_configs:
                raise ValueError("management scan points must have distinct effective configurations")
            management_scan_configs.add(signature)
        checked = validate_request(v5_request, allow_blocked_rows=True)
        if retained_plan is None:
            # The legacy plan's default Worker field remains 1–8. A V6 scan
            # can exercise wider per-method limits through frozen Child specs.
            retained_plan = checked.plan if checked.plan.worker_count <= 8 else checked.plan.model_copy(
                update={"worker_count": payload.experiment.plan.worker_count},
            )
        for row in checked.rows:
            child_key = row["child_run_id"]
            row.update({"blockers": list(row.get("blockers", []))})
            meta = {
                "research_object": payload.research_object, "scan_index": index, "scan_values": point,
                "scenario": scenario, "effective_management": management.model_dump(mode="json") if management else None,
                "stratum": [row["suite_type"], row["method_config_id"], row["seed"], row.get("scan_value", "")],
            }
            row["v6"] = meta
            if management:
                row["estimated_processes"] += management.candidate_count
                meta["management_comparison"] = _management_comparison(row, scenario, management, point)
                if row["estimated_processes"] > RESOURCE_POLICY["max_total_processes"]:
                    row["blockers"].append("physical process count exceeds the shared V6 resource budget")
                if management.method and (blocker := management_method_blocker(management.method.id)):
                    row["blockers"].append(blocker)
            if point:
                row["comparison_group_id"] += f":v6:{index}"
                prior_variable, prior_value = row.get("scan_variable"), row.get("scan_value")
                row["scan_variable"] = "+".join([prior_variable, *point] if prior_variable else point)
                row["scan_value"] = json.dumps({"legacy": prior_value, "values": point}, separators=(",", ":")) if prior_variable else "/".join(map(str, point.values()))
            if row["runnable"] and not row["blockers"]:
                try:
                    spec, versions, resolved_plugins = _freeze_spec(checked.plan, row, management, delays, point)
                    executor = next(item["plugin_id"] for item in resolved_plugins if item["category"] == "block_executor")
                    meta["topology"] = {
                        "business_nodes": [node.preview() for node in business_layout(spec.topology, executor)],
                        "management_candidates": [
                            {"id": f"m{candidate:02d}", "role": "member" if candidate < management.committee_size else "candidate"}
                            for candidate in range(management.candidate_count)
                        ] if management else [],
                        "processes": {
                            "business": spec.topology.nodes,
                            "management": management.candidate_count if management else 0,
                            "auxiliary": 3 if management else 2,
                        },
                    }
                    row["_v6_effective_spec"] = spec.model_dump(mode="json")
                    meta["plugin_versions"] = versions
                    meta["resolved_plugins_digest"] = digest(resolved_plugins)
                    meta["effective_config_digest"] = digest({"spec": row["_v6_effective_spec"], "plugin_versions": versions, "resolved_plugins": resolved_plugins, "semantics": row.get("measurement_boundary")})
                except (TypeError, ValueError) as exc:
                    row["blockers"].append(str(exc))
            row["runnable"] = row["runnable"] and not row["blockers"]
            row["child_run_id"] = "v5child_" + digest({"legacy_child": child_key, "v6": meta})[:24]
            rows.append(row)
    if retained_plan is None or not rows:
        raise ValueError("experiment must contain at least one Child Run")
    if len({row["child_run_id"] for row in rows}) != len(rows):
        raise ValueError("experiment contains duplicate effective Child Runs")
    rows = _row_order(rows, payload)
    metadata = {
        "schema_version": SCHEMA_VERSION,
        "research_object": payload.research_object,
        "scenario": scenario,
        "scan": payload.scan.model_dump(mode="json") if payload.scan else None,
    }
    metadata["preview_digest"] = digest({"metadata": metadata, "rows": rows})
    return CompiledExperiment(plan=retained_plan, metadata=metadata, rows=rows)
