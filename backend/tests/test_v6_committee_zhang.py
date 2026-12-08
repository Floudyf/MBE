import pytest
from pydantic import ValidationError

from backend.app.models.v6_committee_simulation import (
    MIXED_SCHEMA, MULTISHARD_SCHEMA, RAPIDCHAIN_MODEL, ZHANG_MODEL, MultiSimulation, parse_configuration,
)
from backend.app.services import v6_committee_multishard as legacy, v6_committee_zhang as zhang
from backend.app.services.v6_workspace import normalize_template


def test_mixed_input_projection_and_legacy_plan():
    old = MultiSimulation(schema_version=MULTISHARD_SCHEMA)
    assert zhang.compile_committee(old) == legacy.compile_multishard(old)
    config = {"schema_version": MIXED_SCHEMA, "methods": [RAPIDCHAIN_MODEL, ZHANG_MODEL], "seed": "9007199254740999"}
    request = parse_configuration(config)
    plan = zhang.compile_committee(request)
    a, b = plan["rows"]
    assert a["row_id"] != b["row_id"] and a["executor_version"] != b["executor_version"]
    assert a["engine_id"] == "rapidchain" and a["parameters"]["observations_per_epoch"] == 0
    assert "rho" not in a["parameters"]
    assert b["engine_id"] == "zhang2024" and "cuckoo_draw" not in b["parameters"]
    assert a["seeds"] == b["seeds"] == ["9007199254740999"]
    assert normalize_template("committee_simulation", request.model_dump()) == request.model_dump()
    assert zhang.compile_committee(parse_configuration({**config, "parameters": {"rho": .7}}))["preview_digest"] != plan["preview_digest"]


@pytest.mark.parametrize("change", [
    {"methods": ["zhang2024_reorganization_incomplete"]}, {"seed": 11},
    {"scan": {"parameter": "rho", "values": [.6, .7]}}, {"parameters": {"initial_layout_mode": "native_seniority"}},
])
def test_mixed_rejects_incompatible_inputs(change):
    with pytest.raises(ValidationError):
        parse_configuration({"schema_version": MIXED_SCHEMA, "methods": [RAPIDCHAIN_MODEL, ZHANG_MODEL], **change})


def test_mixed_budget_and_duplicate_effective_scan():
    with pytest.raises(ValueError, match="预算"):
        zhang.compile_committee(parse_configuration({"schema_version": MIXED_SCHEMA, "parameters": {"nodes": 4000, "epochs": 2000,
                                                              "observations_per_epoch": 20, "joins_per_epoch": 0}}))
    with pytest.raises(ValueError, match="重复"):
        zhang.compile_committee(parse_configuration({"schema_version": MIXED_SCHEMA, "scan": {"parameter": "alpha0", "values": [.2, .2]}}))


def test_pairing_rejects_failed_seed_even_when_inputs_match():
    rows = [{"row_id": key, "scan_value": .2, "seeds": ["11"]} for key in ("a", "b")]
    info = {"seed": "11", "exogenous_input_digest": "d", "initial_layout_digest": "l"}
    one = {"row_id": "a", "replicates": [info]}
    two = {"row_id": "b", "replicates": [{**info, "status": "failed"}]}
    assert zhang.paired_results({"rows": rows}, [one, two]) == [{"scan_value": .2, "external_match": True, "complete": False, "matched": False}]
    with pytest.raises(ValueError, match="消费"):
        zhang.validate_zhang({"consumed": {}}, {"input": {"seeds": ["11"]}})
