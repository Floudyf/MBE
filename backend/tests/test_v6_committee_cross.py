import pytest
from pydantic import ValidationError

from backend.app.models.v6_committee_simulation import (
    CROSS_SCHEMA, INT64_MAX, METHODS, MIXED_SCHEMA, MULTISHARD_SCHEMA, RAPIDCHAIN_MODEL, ZHANG_MODEL, parse_configuration,
)
from backend.app.services import v6_committee_cross as cross, v6_committee_runs as runs
from backend.app.services.v6_committee_zhang import compile_committee
from backend.app.services.v6_workspace import normalize_template


def compile_with(**fields):
    return compile_committee(parse_configuration({"schema_version": CROSS_SCHEMA, **fields}))


def test_frozen_native_projections_and_int64():
    plan = compile_with(seed=str(INT64_MAX - 1), replicates=2, scan={"parameter": "alpha0", "values": [0, .2, .4]})
    assert len(plan["rows"]) == 18 and plan["total_replicates"] == 36
    assert plan["preview_digest"] == cross.single.digest({k: v for k, v in plan.items() if k != "preview_digest"})
    for topology, group in plan["topologies"].items():
        native = compile_committee(parse_configuration(group["configuration"]))
        assert native["preview_digest"] == group["preview_digest"] != plan["preview_digest"]
        assert group["estimated_work"] == native["estimated_work"]
        for row, original in zip([r for r in plan["rows"] if r["topology"] == topology], native["rows"], strict=True):
            assert {k: row[k] for k in original} == original
            assert row["seeds"] == [str(INT64_MAX - 1), str(INT64_MAX)]
            if topology == "single":
                assert row["engine_id"] is None and row["parameters"]["committee_size"] == 16 and row["parameters"]["rounds"] == 4
            else:
                assert row["parameters"]["epochs"] == 4 and row["input"]["seeds"] == row["seeds"]
            assert callable(runs.cross_validator(row))
    with pytest.raises(ValueError, match="执行器不匹配"):
        runs.cross_validator({**plan["rows"][0], "model_id": ZHANG_MODEL})
    assert len(compile_with()["rows"]) == 6
    assert len(compile_with(methods=[next(iter(METHODS)), RAPIDCHAIN_MODEL])["rows"]) == 2


@pytest.mark.parametrize("fields", [
    {"parameters": {"nodes": 65}},
    {"parameters": {"shards": 3}},
    {"parameters": {"alpha0": True}},
    {"parameters": {"multi": {"rho": float("nan")}}},
    {"parameters": {"single": {"risk": "progressive"}}},
    {"parameters": {"multi": {"initial_layout_mode": "native_seniority"}}},
    {"methods": [RAPIDCHAIN_MODEL, ZHANG_MODEL]},
    {"methods": [RAPIDCHAIN_MODEL, *METHODS, RAPIDCHAIN_MODEL]},
    {"seed": 11}, {"seed": "01"}, {"seed": str(INT64_MAX), "replicates": 2},
    {"trace": True, "replicates": 2}, {"workers": 2}, {"workers": True},
    {"scan": {"parameter": "alpha0", "values": [.2, .2]}},
    {"scan": {"parameter": "alpha0", "values": [True, .2]}},
    {"scan": {"parameter": "rho", "values": [.2, .4]}},
    {"scan": {"parameter": "alpha0", "values": [.1, .2, .3, .4, .5, .6]}},
])
def test_invalid_cross_configuration(fields):
    with pytest.raises(ValidationError):
        compile_with(**fields)


def test_native_budgets_and_stale_digest():
    with pytest.raises(ValueError, match="替换数"):
        compile_with(parameters={"single": {"periodic_replacements": 17}})
    with pytest.raises(ValueError, match="预算"):
        compile_with(parameters={"nodes": 4000, "steps": 2000, "multi": {"observations_per_epoch": 20, "joins_per_epoch": 0}})
    with pytest.raises(runs.RunConflict, match="预检已过期"):
        runs.launch(parse_configuration(compile_with(parameters={"alpha0": .3})["configuration"]), compile_with()["preview_digest"])


@pytest.mark.parametrize("schema", ["mbe_committee_simulation_v1", MULTISHARD_SCHEMA, MIXED_SCHEMA, CROSS_SCHEMA])
def test_round_trip_configuration(schema):
    plan = compile_committee(parse_configuration({"schema_version": schema, "seed": "9007199254740993"}))
    settings = normalize_template("committee_simulation", plan["configuration"])
    assert settings == plan["configuration"]
    assert compile_committee(parse_configuration(settings)) == plan


def test_metrics_and_long_export_keep_failed_and_missing_seeds():
    plan = compile_with(replicates=3)
    *single, rapid, zhang = plan["rows"]
    def sample(seed, a, b, status="completed"):
        return {"seed": seed, "status": status, "exogenous_input_digest": "abc", "initial_layout_digest": "xyz",
                "pbft": {"unsafe_shard_epochs": a, "defined_shard_epochs": b}, "observed_epochs": 4,
                "completed_epochs": 4 if status == "completed" else 1}
    output = [
        {"row_id": rapid["row_id"], "metrics": {}, "replicates": [sample("11", 1, 2), sample("12", 1, 10), sample("13", 0, 0)]},
        {"row_id": zhang["row_id"], "metrics": {}, "replicates": [sample("11", 1, 4, "failed"), sample("12", 0, 4), sample("13", 0, 0)]},
    ]
    children = [{"row_id": row["row_id"], "status": "completed" if row is rapid else "failed"} for row in plan["rows"]]
    children[0]["status"], children[1]["status"] = "cancelled", "not_started"
    result = cross.build_result(plan, output, children)
    rapid_result, zhang_result = result["rows"][-2:]
    assert rapid_result["metrics"][cross.COMMON_METRIC] == {"n": 2, "mean": pytest.approx(.3), "sample_stddev": pytest.approx(.282842712474619)}
    assert zhang_result["metrics"][cross.COMMON_METRIC] == {"n": 1, "mean": 0, "sample_stddev": None}
    assert result["rows"][0]["metrics"][cross.COMMON_METRIC] == {"n": 0, "mean": None, "sample_stddev": None}
    assert result["counts"] == {"planned": 18, "completed": 5, "failed": 1, "missing": 6, "cancelled": 3, "not_started": 3}
    assert result["paired_inputs"] == []
    first, second = result["within_topology_pairs"]
    assert not first["matched"] and not first["complete"] and not first["external_match"]
    assert not second["matched"] and not second["complete"] and second["external_match"]
    rows = list(cross.csv_rows(result))
    assert len(rows) == 18 and rows[0]["status"] == "cancelled"
    assert rows[-3]["status"] == "failed" and rows[-3]["denominator"] == 4 and rows[-3]["risk_rate"] is None
    assert rows[-2]["risk_rate"] == 0
    assert rows[-1]["risk_rate"] is None


def test_pairing_reports_different_input_digests_even_when_complete():
    plan = compile_with(methods=[*list(METHODS)[:2], RAPIDCHAIN_MODEL, ZHANG_MODEL])
    children = [{"row_id": row["row_id"], "status": "completed"} for row in plan["rows"]]
    outputs = []
    for index, row in enumerate(plan["rows"]):
        sample = {"seed": "11", "exogenous_input_digest": f"digest{index < 2}", "initial_layout_digest": str(index)}
        if row["topology"] == "single":
            sample["rounds_exceeding_f"] = 0
        else:
            sample["pbft"] = {"unsafe_shard_epochs": 0, "defined_shard_epochs": 16}
        outputs.append({"row_id": row["row_id"], "metrics": {}, "replicates": [sample]})
    checks = cross.build_result(plan, outputs, children)["within_topology_pairs"]
    assert checks == [
        {"topology": "single", "scan_value": None, "complete": True, "external_match": True, "matched": True},
        {"topology": "multi", "scan_value": None, "complete": True, "external_match": False, "matched": False},
    ]


@pytest.mark.parametrize("all_fail", [False, True])
def test_process_failures_continue_and_result_remains_available(tmp_path, monkeypatch, all_fail):
    plan = compile_with()
    states = {"children": [{"row_id": row["row_id"], "status": "queued"} for row in plan["rows"]]}
    attempted = []

    def fake_process(_dest, _plan, row):
        attempted.append(row["model_id"])
        if all_fail or len(attempted) == 1:
            raise RuntimeError("fixture exit")
        if row["topology"] == "single":
            return {}, [{"seed": "11", "rounds_exceeding_f": 1}]
        return {}, [{"seed": "11", "pbft": {"unsafe_shard_epochs": 0, "defined_shard_epochs": 4}}]

    monkeypatch.setattr(runs, "run_cross_row", fake_process)
    monkeypatch.setattr(runs, "save", lambda *_: None)
    outputs = []
    runs.execute_cross(tmp_path, plan, states, outputs)
    runs.write_cross_results(tmp_path, plan, outputs, states["children"])
    assert set(attempted) == {*METHODS, RAPIDCHAIN_MODEL, ZHANG_MODEL}
    assert states["status"] == "failed"
    assert runs.read(tmp_path / "result.json")["counts"]["missing"] == (6 if all_fail else 1)
