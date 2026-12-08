import copy

import pytest
from pydantic import ValidationError

from backend.app.models.v6_committee_simulation import (
    MULTISHARD_SCHEMA, CommitteeSimulation, Launch, MultiSimulation, capability, parse_configuration,
)
from backend.app.services import v6_committee_multishard as multi, v6_committee_runs as runs
from backend.app.services.v6_committee_plans import compile_plan
from backend.app.services.v6_management_method_registry import committee_method_catalog, management_methods
from backend.app.services.v6_workspace import normalize_template


def test_explicit_multishard_keeps_v1_contract_and_dynamic_registry():
    v1 = parse_configuration({})
    assert type(v1) is CommitteeSimulation
    assert compile_plan(v1) == compile_plan(CommitteeSimulation())
    request = MultiSimulation(schema_version=MULTISHARD_SCHEMA)
    raw = request.model_dump(mode="json")
    plan = multi.compile_multishard(request)
    assert isinstance(Launch.model_validate({"request": raw, "preview_digest": plan["preview_digest"]}).request, MultiSimulation)
    assert normalize_template("committee_simulation", raw) == raw
    assert plan["rows"][0]["input"] == {"parameters": raw["parameters"], "seeds": ["11"], "trace": False}
    assert [item["id"] for item in management_methods()] == ["recon_feedback_mbe_v1"]
    assert capability()["multishard"]["methods"][0]["id"] == plan["rows"][0]["model_id"]
    assert [item["status"] for item in committee_method_catalog() if item["category"] == "offline_paper"] == ["runnable", "runnable"]


@pytest.mark.parametrize("patch", [
    {"schema_version": None}, {"seed": 11}, {"seed": "9223372036854775807", "replicates": 2},
    {"parameters": {"shards": 2}}, {"methods": ["zhang2024_reorganization_incomplete"]},
    {"methods": ["rapidchain_bounded_cuckoo_v1", "offline_fixed_v1"]}, {"workers": 2},
    {"scan": {"parameter": "distribution", "values": [1, 2]}},
])
def test_strict_multishard_request(patch):
    with pytest.raises(ValidationError):
        parse_configuration({"schema_version": MULTISHARD_SCHEMA, "methods": ["rapidchain_bounded_cuckoo_v1"], **patch})


def test_preflight_budget_and_stale_engine(monkeypatch):
    invalid = MultiSimulation.model_validate({"schema_version": MULTISHARD_SCHEMA, "trace": True,
                                               "parameters": {"nodes": 64, "epochs": 1000}})
    with pytest.raises(ValueError, match="预算"):
        multi.compile_multishard(invalid)
    request = MultiSimulation(schema_version=MULTISHARD_SCHEMA)
    plan = multi.compile_multishard(request)
    monkeypatch.setattr(multi, "version", lambda: "0" * 64)
    with pytest.raises(runs.RunConflict, match="过期"):
        runs.launch(request, plan["preview_digest"])


def test_incomplete_expected_rows_are_not_paired():
    rows = [{"row_id": "a", "scan_value": 0.2, "seeds": ["11"]}, {"row_id": "b", "scan_value": 0.2, "seeds": ["11"]}]
    sample = {"seed": "11", "exogenous_input_digest": "env", "initial_layout_digest": "placement"}
    first = {"row_id": "a", "replicates": [sample]}
    second = {"row_id": "b", "replicates": [sample]}
    assert not multi.paired_inputs({"rows": rows}, [first])[0]["complete"]
    assert multi.paired_inputs({"rows": rows}, [first, second])[0]["matched"]
    second = copy.deepcopy(second)
    second["replicates"][0]["initial_layout_digest"] = "different"
    assert not multi.paired_inputs({"rows": rows}, [first, second])[0]["matched"]
