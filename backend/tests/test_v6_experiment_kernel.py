from __future__ import annotations

import json
from pathlib import Path

from fastapi.testclient import TestClient

from backend.app.api import v5_formal_experiments
from backend.app.main import app
from backend.app.models.v6_experiment import V6Experiment
from backend.app.services import v5_formal_run_store, v5_real_cluster_runner
from backend.app.services.v5_formal_plan_validator import ALL_BUILTIN_METHODS, validate_request
from backend.app.services.v5_formal_scheduler import _spec_for
from backend.app.services.v5_plugin_manifest_store import CATEGORIES, STORE
from backend.app.services.v6_experiment_kernel import compile_experiment


client = TestClient(app)
PREVIEW = "/api/v6/experiments/preview"
LAUNCH = "/api/v6/experiments/run-groups"


def payload(*, management: bool = False) -> dict:
    selections = [next(item for item in STORE.list() if item.category == category) for category in CATEGORIES]
    request = {
        "schema_version": "mbe_experiment_v6", "research_object": "management_committee" if management else "transaction_processing",
        "experiment": {
            "execution_backend": "real_cluster",
            "plan": {
                "name": "v6-kernel-test", "suites": ["comparison_experiment"],
                "methods": [ALL_BUILTIN_METHODS["hash_block_stm"].model_dump(mode="json")],
                "base_spec": {
                    "execution_backend": "real_cluster", "tx_count": 20,
                    "topology": {"nodes": 4, "shards": 1, "validators_per_shard": 4},
                    "plugin_selections": [
                        {"category": item.category, "plugin_id": item.plugin_id,
                         **({"config": {"cross_shard_ratio": 0}} if item.category == "workload" else {})}
                        for item in selections
                    ],
                },
            },
        },
    }
    if management:
        request["scenario"] = {
            "management": {"candidate_count": 8, "committee_size": 4, "replace_count": 1, "operations": 7},
            "events": [
                {"id": "rotate1", "type": "management_rotation", "trigger": {"kind": "management_operations", "value": 2}},
                {"id": "rotate2", "type": "management_rotation", "trigger": {"kind": "management_operations", "value": 4}},
            ],
        }
    return request


def test_legacy_preview_and_model_shape_are_compatible():
    request = payload()
    legacy = client.post("/api/v5/formal/preview", json=request["experiment"])
    assert legacy.status_code == 200, legacy.text
    assert legacy.json()["rows"][0]["runnable"]
    data = V6Experiment.model_validate(request)
    assert "v6_management" not in data.experiment.plan.base_spec.model_dump()
    result = client.post(PREVIEW, json=request).json()
    assert result["rows"][0]["runnable"], result
    assert result["rows"][0]["method"] == legacy.json()["rows"][0]["method"]
    assert "_v6_effective_spec" not in result["rows"][0]
    old_plan = validate_request(data.experiment)
    new_plan = compile_experiment(data)
    assert _spec_for(new_plan.plan, new_plan.rows[0]).model_dump() == _spec_for(old_plan.plan, old_plan.rows[0]).model_dump()
    discovered = client.get("/api/v6/capabilities").json()
    assert {item["method_id"] for item in discovered["methods"]} == set(ALL_BUILTIN_METHODS)


def test_scan_values_reach_effective_frozen_specs_and_abba_orders_attempts():
    request = payload(management=True)
    request["experiment"]["plan"]["repeats"] = 2
    request["scan"] = {"axes": [{"parameter": "management.replace_count", "values": [0, 4]}], "mode": "cartesian", "order": "abba"}
    result = compile_experiment(V6Experiment.model_validate(request))
    assert not result.preview()["blockers"], result.preview()
    assert len({row["child_run_id"] for row in result.rows}) == 4
    specs = [_spec_for(result.plan, row) for row in result.rows]
    assert [spec.v6_management.replace_count for spec in specs] == [0, 4, 4, 0]
    assert [len(spec.v6_management.events) for spec in specs] == [0, 2, 2, 0]
    assert result.preview()["estimated_processes"] == 12
    assert len({row["v6"]["management_comparison"]["conditions_digest"] for row in result.rows if not row["repeat_index"]}) == 1
    assert len({row["comparison_group_id"] for row in result.rows if not row["repeat_index"]}) == 2
    request["scan"] = {"axes": [{"parameter": "execution.worker_count", "values": [2, 4]}, {"parameter": "workload.tx_count", "values": [20, 40]}], "mode": "joint"}
    result = compile_experiment(V6Experiment.model_validate(request))
    assert not result.preview()["blockers"], result.preview()
    specs = [_spec_for(result.plan, row) for row in result.rows]
    assert [spec.tx_count for spec in specs] == [20, 20, 40, 40]
    assert [next(p.config["worker_count"] for p in spec.plugin_selections if p.category == "block_executor") for spec in specs] == [2, 2, 4, 4]


def test_start_requires_current_digest_and_uses_existing_group_store(monkeypatch, tmp_path):
    started = []
    monkeypatch.setattr(v5_formal_run_store, "ROOT_DIR", tmp_path)
    monkeypatch.setattr(v5_formal_experiments, "start", started.append)
    request = payload(management=True)
    preview = client.post(PREVIEW, json=request).json()
    assert not preview["blockers"], preview
    request["preview_digest"] = preview["preview_digest"]
    request["scenario"]["events"][1]["trigger"]["value"] = 5
    assert client.post(LAUNCH, json=request).status_code == 409
    request["scenario"]["events"][1]["trigger"]["value"] = 4
    response = client.post(LAUNCH, json=request)
    assert response.status_code == 200, response.text
    group_id = response.json()["run_group_id"]
    assert started == [group_id]
    group = v5_formal_run_store.read_group(group_id)
    assert group["v6"]["preview_digest"] == preview["preview_digest"]
    assert group["matrix"][0]["_v6_effective_spec"]["v6_management"]["operations"] == 7


def test_typed_scan_freezes_policies_and_rejects_ineffective_points():
    request = payload(management=True)
    axis = {"parameter": "management.member_selection_policy", "values": ["sha256_seeded_v1", "canonical_order_v1"]}
    request["scan"] = {"axes": [axis]}
    compiled = compile_experiment(V6Experiment.model_validate(request))
    assert compiled.preview()["blockers"] == []
    assert [
        _spec_for(compiled.plan, row).v6_management.member_selection_policy for row in compiled.rows
    ] == axis["values"]
    assert compiled.preview()["rows"][0]["v6"]["topology"]["processes"] == {
        "business": 4, "management": 8, "auxiliary": 3,
    }
    axis["values"] = ["sha256_seeded_v1", "unknown"]
    assert client.post(PREVIEW, json=request).status_code == 422
    axis.update(parameter="execution.worker_count", values=[1.5, 2])
    assert client.post(PREVIEW, json=request).status_code == 422
    axis.update(parameter="workload.target_alpha", values=[0.2, 1.4])
    assert client.post(PREVIEW, json=request).status_code == 422


def test_archive_reads_the_original_scan_request_without_rewriting_group(monkeypatch, tmp_path):
    monkeypatch.setattr(v5_formal_run_store, "ROOT_DIR", tmp_path)
    monkeypatch.setattr(v5_formal_experiments, "start", lambda _: None)
    request = payload(management=True)
    request["scan"] = {"axes": [{"parameter": "management.replace_count", "values": [0, 4]}]}
    preview = client.post(PREVIEW, json=request).json()
    launched = client.post(LAUNCH, json={**request, "preview_digest": preview["preview_digest"]})
    assert launched.status_code == 200, launched.text
    assert "reproduction_request" not in launched.json()["v6"]
    group_id = launched.json()["run_group_id"]
    group_file = tmp_path / group_id / "run_group.json"
    before = group_file.read_bytes()
    response = client.get(f"{LAUNCH}/{group_id}/configuration")
    assert response.status_code == 200, response.text
    original = response.json()
    assert original["scenario"]["management"]["replace_count"] == 1
    assert original["scan"]["axes"] == request["scan"]["axes"]
    assert client.post(PREVIEW, json=original).json()["preview_digest"] == preview["preview_digest"]
    assert group_file.read_bytes() == before


def test_worker_scan_uses_per_method_bounds_and_keeps_legacy_plan_valid():
    request = payload()
    request["scan"] = {"axes": [{"parameter": "execution.worker_count", "values": [16, 32]}]}
    plan = request["experiment"]["plan"]
    plan["methods"] = [ALL_BUILTIN_METHODS["hash_aria"].model_dump(mode="json")]
    result = compile_experiment(V6Experiment.model_validate(request))
    assert result.preview()["blockers"] == []
    assert result.plan.worker_count <= 8
    assert [
        next(item.config["worker_count"] for item in _spec_for(result.plan, row).plugin_selections if item.category == "block_executor")
        for row in result.rows
    ] == [16, 32]
    plan["methods"] = [ALL_BUILTIN_METHODS["hash_serial"].model_dump(mode="json")]
    rejected = compile_experiment(V6Experiment.model_validate(request))
    assert all(not row["runnable"] for row in rejected.rows)
    assert any("Worker scan value" in reason for reason in rejected.preview()["blockers"])


def test_rotation_interval_and_fraction_apply_to_effective_settings():
    request = payload(management=True)
    request["scan"] = {"mode": "joint", "axes": [
        {"parameter": "management.replace_fraction", "values": [0.125, 0.625]},
        {"parameter": "management.rotation_every_operations", "values": [1, 3]},
    ]}
    result = compile_experiment(V6Experiment.model_validate(request))
    assert result.preview()["blockers"] == []
    specs = [_spec_for(result.plan, row).v6_management for row in result.rows]
    assert [spec.replace_count for spec in specs] == [1, 3]
    assert [[event.trigger.value for event in spec.events] for spec in specs] == [[1, 2], [3, 6]]
    assert len({row["v6"]["management_comparison"]["conditions_digest"] for row in result.rows}) == 2


def test_boolean_scan_changes_only_the_real_metatwine_prefetch_switch():
    request = payload()
    experiment = request["experiment"]["plan"]
    experiment.update(methods=[ALL_BUILTIN_METHODS["mtf_full10"].model_dump(mode="json")], seeds=[11], worker_count=8)
    experiment["base_spec"].update(
        seed=11, tx_count=10_000, topology={"nodes": 8, "shards": 2, "validators_per_shard": 4},
        workload_source={
            "source_type": "dataset", "plugin_id": "canonical_trace_replay",
            "dataset_id": "dcl_sales_layered_v4", "variant_mode": "original_window",
            "source_sha256": "f690db630e061a15dfab3f2b8a654006bccb010517a8d67379817fdda522474e",
            "requested_tx_count": 10_000, "seed": 11,
        },
    )
    for selection in experiment["base_spec"]["plugin_selections"]:
        if selection["category"] == "workload":
            selection["plugin_id"] = "canonical_trace_replay"
            selection.pop("config", None)
    axis = {"parameter": "execution.metatwine_home_prefetch_fast", "values": [False, True]}
    request["scan"] = {"axes": [axis]}
    compiled = compile_experiment(V6Experiment.model_validate(request))
    assert not compiled.preview()["blockers"], compiled.preview()["blockers"]
    low, high = [_spec_for(compiled.plan, row).model_dump(mode="json") for row in compiled.rows]
    high_executor = next(item for item in high["plugin_selections"] if item["category"] == "block_executor")
    assert high_executor["config"].pop("mt_home_prefetch_fast_v1") is True
    assert high == low
    axis["values"] = [0, 1]
    assert client.post(PREVIEW, json=request).status_code == 422


def test_float_scan_updates_canonical_materializer_inputs():
    from backend.app.services.v6_experiment_kernel import _apply_point

    request = payload()
    request["experiment"]["plan"]["base_spec"]["workload_source"] = {
        "source_type": "dataset", "plugin_id": "canonical_trace_replay",
        "dataset_id": "dcl_sales_polygon_271868", "source_sha256": "a" * 64,
        "requested_tx_count": 20, "seed": 1, "variant_mode": "key_zipf",
        "skew_axis": "contract", "target_alpha": 0.8, "materialized_id": "old",
        "variant_parameters": {"target_alpha": 0.8},
    }
    typed = V6Experiment.model_validate(request)
    applied, _ = _apply_point(typed, {"workload.target_alpha": 1.4}, [])
    frozen = applied.plan.base_spec.workload_source
    assert frozen.target_alpha == frozen.variant_parameters["target_alpha"] == 1.4
    assert frozen.materialized_id is None
    assert typed.experiment.plan.base_spec.workload_source.target_alpha == 0.8


def test_invalid_event_and_scan_shapes_fail_before_queueing():
    request = payload(management=True)
    request["scenario"]["events"][0]["trigger"]["kind"] = "unexpected_trigger"
    assert client.post(PREVIEW, json=request).status_code == 422
    request["scenario"]["events"][0]["trigger"]["kind"] = "management_operations"
    request["scenario"]["events"][1]["id"] = request["scenario"]["events"][0]["id"]
    assert client.post(PREVIEW, json=request).status_code == 422
    request = payload()
    request["scan"] = {"axes": [{"parameter": "topology.nonexistent", "values": [1, 2]}]}
    assert client.post(PREVIEW, json=request).status_code == 422
    request["scan"]["axes"][0] = {"parameter": "execution.worker_count", "values": [True, 2]}
    assert client.post(PREVIEW, json=request).status_code == 422
    request = payload()
    request["experiment"]["plan"]["base_spec"]["topology"]["unrecognized_role"] = "worker"
    assert client.post(PREVIEW, json=request).status_code == 422


def test_preview_blocks_single_shard_synthetic_cross_shard_traffic():
    request = payload()
    selections = request["experiment"]["plan"]["base_spec"]["plugin_selections"]
    next(item for item in selections if item["category"] == "workload")["config"]["cross_shard_ratio"] = 0.25
    preview = client.post(PREVIEW, json=request).json()
    assert preview["blockers"] == ["cross_shard_ratio requires at least 2 shards"]
    assert client.post(LAUNCH, json={**request, "preview_digest": preview["preview_digest"]}).status_code == 422


def test_event_triggers_reach_the_runtime_spec_in_declared_order():
    request = payload(management=True)
    request["scenario"]["events"] = [
        {"id": "clock", "type": "management_rotation", "trigger": {"kind": "elapsed_ms", "value": 100}},
        {"id": "height", "type": "management_rotation", "trigger": {"kind": "business_height", "domain": "s0", "value": 1}},
        {"id": "epoch", "type": "management_rotation", "trigger": {"kind": "management_epoch", "value": 2}, "timeout_ms": 8000},
        {"id": "count", "type": "management_rotation", "trigger": {"kind": "management_operations", "value": 6}},
    ]
    compiled = compile_experiment(V6Experiment.model_validate(request))
    assert not compiled.preview()["blockers"], compiled.preview()
    spec = _spec_for(compiled.plan, compiled.rows[0])
    assert [event.id for event in spec.v6_management.events] == ["clock", "height", "epoch", "count"]
    assert [event.timeout_ms for event in spec.v6_management.events] == [10_000, 10_000, 8000, 10_000]
    assert spec.v6_management.events[1].trigger.domain == "s0"
    request["scenario"]["events"][1]["trigger"]["domain"] = "s1"
    assert "unknown business ordering domain s1" in client.post(PREVIEW, json=request).json()["blockers"][0]
    request["scenario"]["events"][0]["timeout_ms"] = 100
    assert "scheduled before its timeout" in client.post(PREVIEW, json=request).json()["detail"]
    request["scenario"]["events"].reverse()
    assert client.post(PREVIEW, json=request).status_code == 422


def test_business_height_trigger_supports_global_ordering_domains():
    request = payload(management=True)
    request["experiment"]["plan"]["methods"] = [ALL_BUILTIN_METHODS["stateful_optme"].model_dump()]
    request["scenario"]["events"] = [
        {"id": "height", "type": "management_rotation", "trigger": {"kind": "business_height", "domain": "optme-global", "value": 1}},
    ]
    compiled = compile_experiment(V6Experiment.model_validate(request))
    assert not compiled.preview()["blockers"]
    request["scenario"]["events"][0]["trigger"]["domain"] = "s0"
    assert "unknown business ordering domain s0" in client.post(PREVIEW, json=request).json()["blockers"][0]


def delay_event(event_id="network", value=100):
    return {"id": event_id, "type": "business_network_delay", "trigger": {"kind": "elapsed_ms", "value": value}, "delay_ms": 50, "duration_ms": 1000}


def test_dynamic_network_delay_survives_compilation_and_checks_overlap_and_legacy_faults():
    request = payload()
    request["scenario"] = {"events": [delay_event()]}
    compiled = compile_experiment(V6Experiment.model_validate(request))
    assert not compiled.preview()["blockers"], compiled.preview()
    effective = _spec_for(compiled.plan, compiled.rows[0])
    assert effective.fault_policy["v6_delay_events"] == [delay_event()]
    assert effective.v6_management is None
    request["scenario"]["events"].append(delay_event("overlap", 500))
    assert client.post(PREVIEW, json=request).status_code == 422
    request["scenario"]["events"][1]["trigger"]["value"] = 1100
    assert not client.post(PREVIEW, json=request).json()["blockers"]
    request["scenario"]["events"].reverse()
    assert client.post(PREVIEW, json=request).status_code == 422
    request["scenario"]["events"].reverse()
    request["experiment"]["plan"]["base_spec"]["fault_policy"] = {"mode": "delay_only", "delay_ms": 10}
    assert "dynamic network delay requires legacy faults to be disabled" in client.post(PREVIEW, json=request).json()["blockers"]


def test_event_poll_uses_attempt_identity_and_keeps_partial_record(monkeypatch, tmp_path):
    monkeypatch.setattr(v5_formal_run_store, "ROOT_DIR", tmp_path / "formal")
    monkeypatch.setattr(v5_real_cluster_runner, "RUNS_ROOT", tmp_path / "runs")
    group_id, child_id = "v5grp_test", "v5child_test"
    v5_formal_run_store.write_child(group_id, {"child_run_id": child_id, "attempt": 2, "v6": {"research_object": "management_committee"}})
    v5_formal_run_store.write_attempt(group_id, child_id, {"attempt_number": 1, "status": "failed", "run_id": "v5_first"})
    v5_formal_run_store.write_attempt(group_id, child_id, {"attempt_number": 2, "status": "running", "run_id": "v5_second"})
    route = f"{LAUNCH}/{group_id}/children/{child_id}/events"
    assert client.get(route, params={"attempt": 1}).json()["terminal"]
    log = Path(tmp_path, "runs", "v5_second", "management", "events.jsonl")
    log.parent.mkdir(parents=True)
    complete = json.dumps({"status": "triggered"}).encode() + b"\n"
    log.write_bytes(complete + b'{"status": "completed"}')
    page = client.get(route).json()
    assert page == {"attempt": 2, "available": True, "terminal": False, "events": [{"status": "triggered"}], "next_cursor": len(complete)}
    with log.open("ab") as handle:
        handle.write(b"\n")
    page = client.get(route, params={"cursor": page["next_cursor"]}).json()
    assert page["events"] == [{"status": "completed"}]
    assert client.get(route, params={"cursor": 1}).status_code == 409


def test_environment_event_query_resolves_only_configured_business_nodes(monkeypatch, tmp_path):
    monkeypatch.setattr(v5_formal_run_store, "ROOT_DIR", tmp_path / "formal")
    monkeypatch.setattr(v5_real_cluster_runner, "RUNS_ROOT", tmp_path / "runs")
    group_id, child_id = "v5grp_network", "v5child_network"
    v5_formal_run_store.write_child(group_id, {
        "child_run_id": child_id, "attempt": 1, "estimated_processes": 12,
        "v6": {"research_object": "management_committee", "effective_management": {"candidate_count": 8}, "scenario": {"events": [delay_event()]}},
    })
    v5_formal_run_store.write_attempt(group_id, child_id, {"attempt_number": 1, "status": "running", "run_id": "v5_network"})
    path = tmp_path / "runs" / "v5_network" / "nodes" / "n2" / "v6_network_events.jsonl"
    path.parent.mkdir(parents=True)
    record = {"event_id": "network", "status": "applied"}
    path.write_bytes(json.dumps(record).encode() + b"\n")
    route = f"{LAUNCH}/{group_id}/children/{child_id}/events"
    assert client.get(route, params={"node": "n2"}).json()["events"] == [record]
    assert client.get(route, params={"node": "n4"}).status_code == 404
