from __future__ import annotations

from pathlib import Path
import sys
import time

import pytest
from fastapi.testclient import TestClient

from backend.app.main import app
from backend.app.models.v6_committee_simulation import CommitteeSimulation
from backend.app.services.v6_committee_plans import compile_plan
from backend.app.services import v6_committee_runs as runs
from backend.app.services.v6_committee_statistics import summarize_public_statistics


BASE = "/api/v6/committee-simulations"
client = TestClient(app)


def test_full_int64_seed_and_paper_budget():
    plan = compile_plan(CommitteeSimulation(seed="-9223372036854775808", replicates=100,
                                            parameters={"nodes": 5000, "committee_size": 100, "rounds": 10000}))
    assert plan["total_replicates"] == 100
    assert plan["rows"][0]["seeds"][0] == "-9223372036854775808"
    assert plan["estimated_work"] == 5_000_000_000
    assert "experiment" not in plan["configuration"]


@pytest.mark.parametrize("request_extra", [
    {"scan": {"parameter": "alpha0", "values": [0.2, 0.2]}},
    {"scan": {"parameter": "alpha0", "values": [0.0, -0.0]}},
    {"scan": {"parameter": "nodes", "values": [16, 6]}},
    {"scan": {"parameter": "periodic_interval", "values": [1, 2]}},
    {"trace": True, "replicates": 2},
])
def test_invalid_plans_return_explicit_validation_errors(request_extra):
    response = client.post(BASE + "/preview", json=request_extra)
    assert response.status_code == 422, response.text


def test_real_nonzero_process_exit_is_failed_and_retained(monkeypatch, tmp_path):
    monkeypatch.setenv("MBE_COMMITTEE_SIM_ROOT", str(tmp_path / "runs"))
    monkeypatch.setenv("MBE_COMMITTEE_SIM_LOCK", str(tmp_path / "host.lock"))
    monkeypatch.setattr(runs, "binary_for", lambda dest, plan: Path(sys.executable))
    monkeypatch.setattr(runs, "command", lambda *_: [sys.executable, "-c", "import sys; print('test error', file=sys.stderr); sys.exit(3)"])
    request = CommitteeSimulation()
    frozen = compile_plan(request)
    result = runs.launch(request, frozen["preview_digest"])
    for _ in range(200):
        view = runs.view(result["run_id"])
        if view["status"] not in runs.ACTIVE:
            break
        time.sleep(.02)
    assert view["status"] == view["children"][0]["status"] == "failed"
    child = view["children"][0]["row_id"]
    info = runs.read(runs.artifact(result["run_id"], "process.json", child))
    assert info["return_code"] == 3
    assert info["process_reaped"]
    assert "test error" in runs.artifact(result["run_id"], "stderr.log", child).read_text()
    with pytest.raises(FileNotFoundError):
        runs.artifact(result["run_id"], "result.json")


def test_risk_categories_and_terminal_counts_have_distinct_denominators():
    histories = {
        "a": {"offered_round": 1, "states": {"offered": 1, "unfinished": 2}, "detail": "queue_full"},
        "b": {"offered_round": 2, "states": {"offered": 2, "admitted": 2, "started": 3, "certified": 4, "timed_out": 5}},
    }
    members = ["m0", "m1", "m2", "m3"]
    timeline = [{"epoch": 0, "timestamp_unix_nano": 0, "members": members}]
    scheduled = [{"node_id": name, "malicious": behavior != "slow", "behavior": behavior,
                  "start_round": 1, "end_round": 2, "every": 1}
                 for name, behavior in zip(members[:2], ["withhold", "slow"], strict=True)]
    report = summarize_public_statistics(histories, 3, timeline, scheduled, [])
    assert report["requests"]["not_observed"] == 1
    assert report["requests"]["terminal_or_unsettled_exclusive"] == {"queue_full": 1, "certified_unapplied_timed_out": 1}
    assert report["requests"]["stages_nonexclusive"]["certified"] == 1
    assert report["risk"]["identity_corruption"] is None
    assert report["risk"]["phases"]["started"]["samples"][0]["planned_behaviors"] == {"slow": 1, "withhold": 1}
    assert report["risk"]["phases"]["started"]["above_fault_budget"] == 0
