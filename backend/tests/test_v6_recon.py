from __future__ import annotations

import json

import pytest

from backend.app.models.v6_experiment import V6Experiment
from backend.app.models.v6_recon import RECON_METHOD_ID
from backend.app.models.v6_scenario import V6ManagementPlan, V6ManagementResearch
from backend.app.services import v5_formal_run_store, v5_real_cluster_runner
from backend.app.services.v5_experiment_compiler import compile_plan
from backend.app.services.v5_formal_scheduler import _spec_for
from backend.app.services.v6_experiment_kernel import compile_experiment
from backend.app.services.v6_management_method_registry import FIXED_METHOD_ID, PERIODIC_METHOD_ID
from backend.app.services.v6_management_research import write_research_summary
from backend.tests.test_v6_experiment_kernel import LAUNCH, PREVIEW, client, payload
from backend.tests.test_v6_workspace import WORKSPACE, create_project, workspace_client


def request_for_recon(*, compare: bool = False) -> dict:
    request = payload(management=True)
    scenario = request["scenario"]
    scenario["management"].update(
        method={"id": RECON_METHOD_ID, "parameters": {"evaluation_every": 2}},
        research={"arrival_interval_ms": 75},
    )
    if compare:
        request["scan"] = {"axes": [{
            "parameter": "management.method_id", "values": [FIXED_METHOD_ID, PERIODIC_METHOD_ID, RECON_METHOD_ID],
        }]}
    else:
        scenario["management"]["replace_count"] = 0
        scenario["events"] = []
    return request


def test_pending_method_is_identifiable_and_launch_requires_the_gate(monkeypatch):
    monkeypatch.delenv("MBE_V6_RECON_ACCEPTANCE", raising=False)
    monkeypatch.setattr("backend.app.services.v6_management_method_registry.ACCEPTED_METHODS", frozenset())
    registration, = client.get("/api/v6/capabilities").json()["management_methods"]
    assert registration["id"] == RECON_METHOD_ID
    assert registration["run_type"] == "real_cluster"
    assert registration["status"] == "pending_acceptance"
    assert len(registration["method_schema"]) == len(registration["default_parameters"])
    assert {model["run_type"] for model in registration["offline_models"]} == {"offline"}
    request = request_for_recon()
    result = client.post(PREVIEW, json=request)
    assert result.status_code == 200, result.text
    preview = result.json()
    assert preview["blockers"] and not preview["rows"][0]["runnable"]
    assert client.post(LAUNCH, json={**request, "preview_digest": preview["preview_digest"]}).status_code == 422
    monkeypatch.setenv("MBE_V6_RECON_ACCEPTANCE", "1")
    assert client.post(PREVIEW, json=request).json()["rows"][0]["runnable"]


def test_method_arms_share_conditions_and_freeze_exact_runtime_parameters(monkeypatch, tmp_path):
    monkeypatch.setenv("MBE_V6_RECON_ACCEPTANCE", "1")
    request = request_for_recon(compare=True)
    compiled = compile_experiment(V6Experiment.model_validate(request))
    assert not compiled.preview()["blockers"], compiled.preview()
    arms = [row["v6"]["management_comparison"] for row in compiled.rows]
    assert [arm["management_method_id"] for arm in arms] == [FIXED_METHOD_ID, PERIODIC_METHOD_ID, RECON_METHOD_ID]
    assert len({arm["conditions_digest"] for arm in arms}) == 1
    assert [arm["fixed_is_performance_reference"] for arm in arms] == [True, False, False]
    specs = [_spec_for(compiled.plan, row) for row in compiled.rows]
    previous, periodic, dynamic = [spec.v6_management.model_dump(mode="json") for spec in specs]
    assert previous["events"] == dynamic["events"] == []
    assert previous["replace_count"] == dynamic["replace_count"] == 0
    assert len(periodic["events"]) == 2 and periodic["replace_count"] == 1
    assert dynamic["method"]["parameters"]["evaluation_every"] == 2
    assert previous["research"] == periodic["research"] == dynamic["research"]
    plan = compile_plan(specs[-1], tmp_path).model_dump(mode="json")
    assert plan["v6_management"] == dynamic
    assert "management/policy_decisions.jsonl" in plan["expected_artifacts"]
    assert "management/research_summary.json" in plan["expected_artifacts"]
    assert "management/research_analysis.json" in plan["expected_artifacts"]


def test_typed_parameter_scans_and_incompatible_input_rejected(monkeypatch):
    monkeypatch.setenv("MBE_V6_RECON_ACCEPTANCE", "1")
    request = request_for_recon()
    scan = {"parameter": "management.method.divisor", "values": [10, 20]}
    request["scan"] = {"axes": [scan]}
    compiled = compile_experiment(V6Experiment.model_validate(request))
    assert [row["v6"]["effective_management"]["method"]["parameters"]["divisor"] for row in compiled.rows] == [10, 20]
    assert len({row["v6"]["effective_config_digest"] for row in compiled.rows}) == 2
    scan["values"] = [True, 20]
    assert client.post(PREVIEW, json=request).status_code == 422
    request.pop("scan")
    request["scenario"]["management"]["replace_count"] = 1
    assert client.post(PREVIEW, json=request).status_code == 422
    request = request_for_recon()
    request["scenario"]["management"]["method"]["parameters"].update(mode="author_code", distribution="triangular")
    assert client.post(PREVIEW, json=request).json()["rows"][0]["v6"]["effective_management"]["method"]["parameters"]["divisor"] == 35
    request["scenario"]["management"]["method"]["parameters"]["warmup_rounds"] = 10
    assert client.post(PREVIEW, json=request).status_code == 422


def test_fault_trajectory_bounded_and_deterministically_normalized():
    slow = {"node_id": "m02", "start_round": 1, "end_round": 4, "behavior": "slow", "delay_ms": 12}
    absent = {"node_id": "m01", "start_round": 1, "end_round": 5, "behavior": "withhold"}
    research = V6ManagementResearch(faults=[slow, absent])
    assert [item.node_id for item in research.faults] == ["m01", "m02"]
    with pytest.raises(ValueError, match="overlap"):
        V6ManagementResearch(faults=[absent, {**absent, "start_round": 4}])
    with pytest.raises(ValueError, match="positive delay"):
        V6ManagementResearch(faults=[{**slow, "delay_ms": 0}])
    with pytest.raises(ValueError, match="outside the experiment"):
        V6ManagementPlan(candidate_count=4, committee_size=4, replace_count=0, operations=3, research=research)
    with pytest.raises(ValueError, match="120000"):
        V6ManagementPlan(candidate_count=4, committee_size=4, replace_count=0, operations=100,
                         research=V6ManagementResearch(arrival_interval_ms=2000))
    legacy = V6ManagementPlan(candidate_count=4, committee_size=4, replace_count=0, operations=3).model_dump(mode="json")
    assert set(legacy) == {"candidate_count", "committee_size", "replace_count", "operations", "events"}


def test_template_projects_roundtrip_and_apply_only_the_method(workspace_client, monkeypatch):
    monkeypatch.setenv("MBE_V6_RECON_ACCEPTANCE", "1")
    first = request_for_recon()["scenario"]["management"]["method"]
    first["parameters"].update(mode="author_code", distribution="triangular", divisor=20, evaluation_every=3)
    project = create_project(workspace_client)
    templates = f"{WORKSPACE}/templates"
    response = workspace_client.post(templates, json={
        "kind": "management_method", "name": "Independent snapshot", "project_id": project["id"], "payload": {"method": first},
    })
    assert response.status_code == 201, response.text
    saved = response.json()
    route = f"{templates}/{saved['id']}"
    normalized = saved["payload"]["method"]
    assert workspace_client.get(route).json()["payload"]["method"] == normalized
    clone = workspace_client.post(f"{route}/clone", json={"name": "Same snapshot", "project_id": project["id"]})
    assert clone.json()["payload"]["method"] == normalized
    assert clone.json()["project_id"] == project["id"]
    context = request_for_recon()
    context["scenario"]["management"]["candidate_count"] = 10
    result = workspace_client.post(f"{route}/validate", json=context)
    assert result.status_code == 200, result.text
    assert not result.json()["blockers"]
    effective = result.json()["rows"][0]["v6"]["effective_management"]
    assert effective["method"] == normalized and effective["candidate_count"] == 10
    assert effective["research"]["arrival_interval_ms"] == 75


def emit(path, rows):
    path.write_text("".join(json.dumps(row) + "\n" for row in rows), encoding="utf-8")


def test_research_results_preserve_stalls_in_denominator_and_separate_risk_evidence(tmp_path):
    root = tmp_path / "management"
    root.mkdir()
    faults = [
        {"node_id": node_id, "behavior": behavior, "delay_ms": delay, "start_round": 1, "end_round": 3}
        for node_id, behavior, delay in [("m00", "withhold", 0), ("m01", "invalid_signature", 0), ("m02", "slow", 1)]
    ]
    plan = {"operations": 3, "replace_count": 0, "research": {"arrival_interval_ms": 100, "faults": faults}}
    config = {**plan, "observation_started_at_unix_nano": 1_000_000_000, "observation_ends_at_unix_nano": 11_200_000_000}
    (root / "research_config.json").write_text(json.dumps(config), encoding="utf-8")
    rows = []
    for round_, states in [(1, ["offered", "admitted", "started", "certified", "applied"]), (2, ["offered", "admitted", "started", "timed_out"])]:
        rows.extend({
            "request_id": f"request-{round_}", "offered_round": round_, "status": state,
            "timestamp_unix_nano": 1_000_000_000 * round_ + 10_000_000 * index,
        } for index, state in enumerate(states))
    emit(root / "management_requests.jsonl", rows)
    emit(root / "round_observations.jsonl", [{"outcome": "certified"}, {"outcome": "failed"}])
    emit(root / "membership_timeline.jsonl", [{"timestamp_unix_nano": 0, "epoch": 0, "members": ["m00", "m01", "m02", "m03"]}])
    emit(root / "rotation_phases.jsonl", [])
    emit(root / "fault_truth.jsonl", [{**fault, "malicious": fault["behavior"] != "slow"} for fault in faults])
    runtime = {
        "offered": 2, "admitted": 2, "started": 2, "certified": 1, "applied": 1, "failed": 0,
        "timed_out": 1, "unfinished": 0, "not_offered": 1, "certificate_integrity_passed": True,
    }
    result = write_research_summary(tmp_path, plan, runtime=runtime)
    assert result["method_id"] == FIXED_METHOD_ID
    assert result["status"] == "partial_evidence"
    assert result["request_counts"]["certified"] == result["request_counts"]["applied"] == 1
    assert result["request_counts"]["timed_out"] == result["request_counts"]["not_observed"] == 1
    assert result["service"]["latency_p99_ms"] == 30
    assert result["service"]["queue_p50_ms"] == 20
    assert result["service"]["configured_window_ms"] == 10_200
    assert result["service"]["certified_tps"] == pytest.approx(1 / 10.2)
    assert result["risk"]["above_fault_budget_count"] == 2
    assert result["risk"]["samples"][0]["malicious_member_count"] == 2
    assert result["risk"]["observed_uncertified_round_count"] == 1
    assert result["risk"]["certificate_history_correctness_passed"]
    for filename in result["artifacts"].values():
        assert (tmp_path / filename).is_file()
    with pytest.raises(ValueError, match="differs from the frozen plan"):
        write_research_summary(tmp_path, {**plan, "operations": 4}, runtime=runtime)


def test_fault_truth_events_terminal_only_and_attempt_scoped(monkeypatch, tmp_path):
    monkeypatch.setattr(v5_formal_run_store, "ROOT_DIR", tmp_path / "formal")
    monkeypatch.setattr(v5_real_cluster_runner, "RUNS_ROOT", tmp_path / "runs")
    group_id, child_id = "v5grp_research", "v5child_research"
    v5_formal_run_store.write_child(group_id, {
        "child_run_id": child_id, "attempt": 2,
        "v6": {"research_object": "management_committee", "effective_management": {"research": {}, "operations": 10}},
    })
    for attempt, status in [(1, "failed"), (2, "running")]:
        run_id = f"v5_attempt{attempt}"
        v5_formal_run_store.write_attempt(group_id, child_id, {"attempt_number": attempt, "status": status, "run_id": run_id})
        logs = tmp_path / "runs" / run_id / "management"
        logs.mkdir(parents=True)
        emit(logs / "fault_truth.jsonl", [{"attempt": attempt}])
        emit(logs / "policy_decisions.jsonl", [{"round": attempt}])
    route = f"{LAUNCH}/{group_id}/children/{child_id}"
    current = client.get(route + "/events", params={"stream": "fault_truth"}).json()
    assert current["events"] == [] and not current["available"]
    historic = client.get(route + "/events", params={"stream": "fault_truth", "attempt": 1}).json()
    assert historic["events"] == [{"attempt": 1}]
    assert client.get(route + "/events", params={"stream": "policy_decisions"}).json()["events"] == [{"round": 2}]
    assert client.get(route + "/snapshot").json()["research"]["latest_decision"] == {"round": 2}
    assert client.get(route + "/events", params={"stream": "../fault_truth"}).status_code == 422
