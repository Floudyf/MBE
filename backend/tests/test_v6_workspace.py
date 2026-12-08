from __future__ import annotations

import json

from fastapi.testclient import TestClient
import pytest

from backend.app.api import v6_experiments
from backend.app.main import app
from backend.app.services import (
    v3_saved_config_store, v5_artifact_storage, v5_formal_run_store, v5_real_cluster_runner, v6_workspace,
)
from backend.tests.test_v6_experiment_kernel import payload


PROJECTS = "/api/v6/projects"
WORKSPACE = "/api/v6/workspace"


@pytest.fixture
def workspace_client(monkeypatch, tmp_path):
    monkeypatch.setattr(v6_workspace, "ROOT", tmp_path / "workspace")
    monkeypatch.setattr(v5_formal_run_store, "ROOT_DIR", tmp_path / "runs")
    monkeypatch.setattr(v5_real_cluster_runner, "RUNS_ROOT", tmp_path / "runtime")
    monkeypatch.setattr(v3_saved_config_store, "SAVED_CONFIG_ROOT", tmp_path / "configs")
    return TestClient(app)


def create_project(client, name: str = "Committee research") -> dict:
    response = client.post(PROJECTS, json={"name": name})
    assert response.status_code == 201, response.text
    return response.json()


def test_workspace_reclassifies_runs_without_changing_historical_metadata(workspace_client):
    client = workspace_client
    legacy = v5_formal_run_store.create_group({"plan": {"name": "Historical run"}, "status": "running"})
    run_id = legacy["run_group_id"]
    path = v5_formal_run_store.group_dir(run_id) / "run_group.json"
    before = path.read_bytes()
    assert client.get(PROJECTS).json()["unclassified_group_count"] == 1
    project = create_project(client)
    url = f"{PROJECTS}/{project['id']}"
    association = {"revision": project["revision"], "kind": "run_group", "object_id": run_id, "associated": True}
    response = client.post(f"{url}/associations", json=association)
    assert response.status_code == 200, response.text
    linked = response.json()
    assert linked["run_group_ids"] == [run_id]
    assert client.post(f"{url}/associations", json=association).status_code == 409
    assert client.get(PROJECTS, params={"q": "COMMITTEE"}).json()["items"] == [linked]
    assert client.get(PROJECTS).json()["unclassified_group_count"] == 0
    overview = client.get(f"{WORKSPACE}/overview", params={"project_id": project["id"]}).json()
    assert overview["queue"] == {"queued": 0, "starting": 0, "running": 1, "cancelling": 0}
    assert overview["recent_groups"][0]["run_group_id"] == run_id
    assert overview["recent_groups"][0]["project_id"] == project["id"]
    scoped = client.get(f"{WORKSPACE}/run-groups", params={"project_id": project["id"], "search": "historical", "limit": 1})
    assert scoped.json()["items"] == overview["recent_groups"]
    assert scoped.json()["total"] == 1 and scoped.json()["next_cursor"] is None
    assert client.get(f"{WORKSPACE}/run-groups", params={"project_id": project["id"], "status": "completed"}).json()["total"] == 0
    archived = client.patch(url, json={"revision": linked["revision"], "archived": True}).json()
    assert client.get(PROJECTS).json()["items"] == []
    assert client.get(PROJECTS, params={"archived": True}).json()["items"] == [archived]
    assert client.post(f"{url}/associations", json={**association, "revision": archived["revision"]}).status_code == 409
    result = client.post(f"{url}/associations", json={**association, "revision": archived["revision"], "associated": False})
    assert result.status_code == 200, result.text
    assert result.json()["run_group_ids"] == []
    assert client.get(PROJECTS).json()["unclassified_group_count"] == 1
    assert path.read_bytes() == before


def test_templates_are_durable_and_share_compiler_validation(workspace_client):
    client = workspace_client
    templates = f"{WORKSPACE}/templates"
    project = create_project(client)
    experiment = payload()
    topology = experiment["experiment"]["plan"]["base_spec"]["topology"]
    request = {"kind": "topology", "name": "Local topology", "project_id": project["id"], "payload": topology}
    assert client.post(templates, json={**request, "payload": {**topology, "bogus": True}}).status_code == 422
    response = client.post(templates, json=request)
    assert response.status_code == 201, response.text
    template = response.json()
    url = f"{templates}/{template['id']}"
    assert client.post(f"{url}/validate").status_code == 422
    compiled = client.post(f"{url}/validate", json=experiment)
    assert compiled.status_code == 200, compiled.text
    direct = client.post("/api/v6/experiments/preview", json=experiment)
    assert compiled.json()["preview_digest"] == direct.json()["preview_digest"]
    clone = client.post(f"{url}/clone", json={"name": "Copied topology", "project_id": None})
    assert clone.status_code == 201, clone.text
    assert clone.json()["id"] != template["id"]
    assert clone.json()["project_id"] is None
    assert client.get(templates, params={"kind": "topology", "project_id": project["id"]}).json()["items"] == [template]
    saved = client.post(templates, json={"kind": "draft", "name": "Draft", "project_id": project["id"], "payload": experiment})
    assert saved.status_code == 201, saved.text
    draft = saved.json()
    assert draft["payload"]["project_id"] == project["id"]
    assert client.get(f"{templates}/{draft['id']}").json() == draft
    assert client.post(f"{templates}/{draft['id']}/validate").json()["preview_digest"] == direct.json()["preview_digest"]


def test_saved_management_method_reuses_strategy_only(workspace_client):
    client = workspace_client
    templates = f"{WORKSPACE}/templates"
    method = {
        "kind": "management_method", "name": "Order by candidate identifier",
        "payload": {"member_selection_policy": "canonical_order_v1"},
    }
    assert client.post(templates, json={**method, "payload": {
        **method["payload"], "committee_size": 4,
    }}).status_code == 422
    created = client.post(templates, json=method)
    assert created.status_code == 201, created.text
    url = f"{templates}/{created.json()['id']}/validate"
    assert client.post(url, json=payload()).status_code == 422
    response = client.post(url, json=payload(management=True))
    assert response.status_code == 200, response.text
    effective = response.json()["rows"][0]["v6"]["effective_management"]
    assert effective["member_selection_policy"] == "canonical_order_v1"
    assert [event["id"] for event in effective["events"]] == ["rotate1", "rotate2"]


def test_project_metadata_is_outside_run_digest(workspace_client, monkeypatch):
    client = workspace_client
    experiment = payload()
    project = create_project(client)
    project_id = project["id"]
    preview_url = "/api/v6/experiments/preview"
    baseline = client.post(preview_url, json=experiment).json()
    grouped_request = {**experiment, "project_id": project_id}
    grouped = client.post(preview_url, json=grouped_request).json()
    assert baseline["preview_digest"] == grouped["preview_digest"]
    assert grouped["project_id"] == project_id

    def start_group(backend, validated, *, v6):
        return v5_formal_run_store.create_group({"plan": validated.plan.model_dump(mode="json"), "v6": v6})

    monkeypatch.setattr(v6_experiments, "start_validated_group", start_group)
    launched = client.post("/api/v6/experiments/run-groups", json={**grouped_request, "preview_digest": baseline["preview_digest"]})
    assert launched.status_code == 200, launched.text
    group_id = launched.json()["run_group_id"]
    assert client.get(f"{PROJECTS}/{project_id}").json()["run_group_ids"] == [group_id]
    assert v5_formal_run_store.read_group(group_id)["v6"]["project_id"] == project_id
    assert client.patch(f"{PROJECTS}/{project_id}", json={"revision": project["revision"], "archived": True}).status_code == 200
    assert client.post(preview_url, json=grouped_request).status_code == 409
    assert client.post(preview_url, json={**experiment, "project_id": "v6project_" + "0" * 32}).status_code == 404


def test_environment_reports_measured_values_and_empty_legacy_scan_is_read_only(workspace_client):
    client = workspace_client
    report = client.get(f"{WORKSPACE}/environment").json()
    assert report["backend_pid"] > 0
    assert report["tools"]["python"]
    assert report["support"]["data_source"] == "backend_os_sample"
    assert report["disk"]["free_bytes"] <= report["disk"]["total_bytes"]
    scan = client.get(f"{WORKSPACE}/legacy-scan").json()
    assert scan["read_only"] and scan["candidate_count"] == 0
    assert not v3_saved_config_store.SAVED_CONFIG_ROOT.exists()


def test_runtime_snapshot_reads_only_attempt_artifacts(workspace_client):
    client = workspace_client
    group = v5_formal_run_store.create_group({})
    group_id = group["run_group_id"]
    child_id = "v5child_runtime"
    v5_formal_run_store.write_child(group_id, {
        "child_run_id": child_id, "attempt": 2, "v6": {"research_object": "management_committee"},
    })
    path = f"/api/v6/experiments/run-groups/{group_id}/children/{child_id}/snapshot"
    v5_formal_run_store.write_attempt(group_id, child_id, {"attempt_number": 1, "status": "blocked"})
    assert client.get(path, params={"attempt": 3}).status_code == 404
    blocked = client.get(path, params={"attempt": 1}).json()
    assert blocked["terminal"] and blocked["status"] == "blocked"
    assert blocked["nodes"] == blocked["throughput_windows"] == []
    assert blocked["resources"] == {"business": None, "management": None}

    run_id = "v5_snapshot"
    v5_formal_run_store.write_attempt(group_id, child_id, {"attempt_number": 2, "status": "running", "run_id": run_id})
    directory = v5_real_cluster_runner.run_dir(run_id)

    def write(name: str, text: str) -> None:
        target = directory / name
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(text, encoding="utf-8")

    write("supervisor_process.json", json.dumps({"pid": 12, "stdout_path": "private"}))
    write("process_manifest.json", json.dumps({"processes": [{"node_id": "n0", "pid": 13, "data_dir": "private"}]}))
    write("nodes/n0/node_runtime_status.json", json.dumps({"ready": True, "committed_height": 3, "last_commit_failure": "private"}))
    write("management/processes.json", json.dumps([{"node_id": "m0", "pid": 14, "log_path": "private"}]))
    write("management/events.jsonl", json.dumps({
        "type": "management_rotation", "status": "completed", "timestamp_ms": 123, "epoch": 1, "members": ["m0"],
    }) + "\n")
    response = client.get(path)
    assert response.status_code == 200, response.text
    observed = response.json()
    assert observed["status"] == "running" and not observed["terminal"]
    assert observed["supervisor"]["pid"] == 12
    assert observed["nodes"][0]["committed_height"] == 3 and observed["nodes"][0]["ready"] is True
    assert observed["nodes"][1]["kind"] == "management"
    assert observed["committee"]["epoch"] == 1
    assert observed["throughput_windows"] == []
    assert observed["drain_throughput"] is None and observed["nodes"][0]["network"] is None
    assert "private" not in response.text

    write("resource_usage_live.json", json.dumps({
        "sample_interval_ms": 500, "points": [
            {"timestamp_ms": 10, "cluster_cpu_time_ms": 3.25, "cluster_rss_bytes": 4096, "sampled_process_count": 1},
        ],
    }))
    write("drain_progress.csv", "timestamp,terminal\n1000,5\n2000,8\n3000,99")
    write("nodes/n0/v6_network_status.json", json.dumps({
        "source": "business_p2p_successful_application_envelopes",
        "observed_at_ms": 1234, "sent_messages": 0, "sent_bytes": 0,
        "received_messages": 2, "received_bytes": 248,
    }))
    live = client.get(path).json()
    assert live["nodes"][0]["network"]["received_bytes"] == 248
    assert live["nodes"][0]["network"]["sent_bytes"] == 0
    assert live["nodes"][1]["network"] is None
    assert live["drain_throughput"]["points"] == [
        {"start_ms": 1000, "end_ms": 2000, "terminal_delta": 3, "terminal_tps": 3},
    ]
    assert live["resources"]["business"]["source"] == "resource_usage_live.json"
    assert live["resources"]["business"]["points"][0]["cluster_cpu_time_ms"] == 3.25
    assert live["throughput_windows"] == [{
        "window_name": "live_drain_terminal_observation", "window_start_ms": 1000,
        "window_end_ms": 2000, "finalized_unique_logical_txs": 3, "duration_ms": 1000,
        "throughput_tps": 3,
    }]

    write("resource_usage_timeseries.csv",
          "timestamp_ms,cluster_cpu_time_ms,cluster_rss_bytes,sampled_process_count,expected_process_count,failed_process_count\n"
          "1,10.5,100,1,1,0\n2,0,0,0,1,1\n")
    write("throughput_windows.csv",
          "window_name,window_start_ms,window_end_ms,finalized_unique_logical_txs,duration_ms,throughput_tps\n"
          "end_to_end_completion,10,20,5,10,500\n")
    v5_formal_run_store.write_attempt(group_id, child_id, {"attempt_number": 2, "status": "completed", "run_id": run_id})
    completed = client.get(path).json()
    assert completed["terminal"]
    assert completed["resources"]["business"]["points"][0]["cluster_cpu_time_ms"] == 10.5
    assert completed["resources"]["business"]["points"][1]["cluster_rss_bytes"] is None
    assert completed["throughput_windows"][0]["throughput_tps"] == 500

    pytest.importorskip("zstandard")
    v5_artifact_storage.archive_run(directory, run_id=run_id, delete_raw=True, compression_level=1)
    assert not (directory / "process_manifest.json").exists()
    archived = client.get(path).json()
    assert archived["nodes"] == completed["nodes"]
    assert archived["committee"] == completed["committee"]
    assert archived["throughput_windows"] == completed["throughput_windows"]
    assert archived["drain_throughput"] == completed["drain_throughput"]
