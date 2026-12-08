from pathlib import Path

from backend.app.models.v5_experiment_spec import V5ExperimentSpec
from backend.app.services.v5_experiment_compiler import compile_plan
from backend.app.services.v5_formal_plan_validator import ALL_BUILTIN_METHODS
from backend.app.services.v5_plugin_manifest_store import CATEGORIES, STORE


def test_optme_v22_formal_cards_share_one_ordering_contract_and_only_state_substrate_differs() -> None:
    stateful = ALL_BUILTIN_METHODS["stateful_optme"].plugin_overrides
    stateless = ALL_BUILTIN_METHODS["stateless_optme"].plugin_overrides
    for key in ("transaction_admission", "txpool", "sharding", "block_producer", "consensus", "network", "execution", "scheduler", "state_access", "commit", "metrics", "observability"):
        assert stateful[key] == stateless[key]
    assert stateful["routing"] == "optme_global_routing"
    assert stateful["block_executor"] == "optme_block_executor"
    assert stateful["state_storage"] == "persistent_local_state_store"
    assert stateless["routing"] == "stateless_optme_routing"
    assert stateless["block_executor"] == "stateless_optme_block_executor"
    assert stateless["state_storage"] == "optme_partition_state_store"
    assert stateful["cross_shard"] == stateless["cross_shard"] == "optme_global_no_relay"


def test_optme_v22_client_does_not_sign_workload_order_as_stateless_state_versions() -> None:
    root = Path(__file__).resolve().parents[2]
    source = (root / "executor" / "v5" / "client.go").read_text(encoding="utf-8")
    assert "MBE_OPTME_V22_CLIENT_NO_SOURCE_VERSIONS" in source
    assert "plugins.Routing.ID() == calvinStatelessRoutingID || plugins.Routing.ID() == optmeStatelessRoutingID" in source


def test_optme_v22_runtime_exits_legacy_exact_version_transport_and_uses_block_projection() -> None:
    root = Path(__file__).resolve().parents[2]
    runtime = (root / "executor" / "v5" / "runtime.go").read_text(encoding="utf-8")
    projection = (root / "executor" / "v5" / "optme_v22_projection.go").read_text(encoding="utf-8")
    plugins = (root / "executor" / "v5" / "optme_plugins.go").read_text(encoding="utf-8")
    assert "case txalloStatelessRoutingID:" in runtime
    assert "case optmeStatelessRoutingID, txalloStatelessRoutingID:" not in runtime
    assert "prepareOptMEStatelessProjection" in runtime
    assert "optmePartitionOwnedStateDelta" in runtime
    assert "StatelessVersionAdmission() bool { return false }" in plugins
    assert "optme_v22_block_start:" in projection
    assert "committedHeight > requiredHeight" in projection
    assert "optme_projection_snapshot_unavailable" in projection


def test_optme_v22_manifests_do_not_claim_exact_version_transport_for_optme() -> None:
    routing = STORE.get("stateless_optme_routing")
    executor = STORE.get("stateless_optme_block_executor")
    assert "block_start_snapshot_projection" in routing.capabilities
    assert "no_transaction_version_admission" in routing.capabilities
    assert "exact_state_version_transport" not in routing.capabilities
    assert "partition_owned_materialization" in executor.capabilities
    assert "exact_state_version_transport" not in executor.capabilities
    assert "exact_state_version_transport" in STORE.get("stateless_txallo_routing").capabilities
    assert STORE.get("optme_global_routing").truth_boundary == "optme_single_global_ordering_domain_v22"
    assert STORE.get("optme_partition_state_store").truth_boundary == "optme_stateless_partition_owned_storage_v22"


def test_optme_v22_compiler_maps_paper_cards_to_optme_global_without_changing_pbft_plugin(tmp_path) -> None:
    defaults = {category: next(item.plugin_id for item in STORE.list() if item.category == category)
                for category in CATEGORIES}
    for method_id in ("stateful_optme", "stateless_optme"):
        method = ALL_BUILTIN_METHODS[method_id]
        spec = V5ExperimentSpec(
            execution_backend="real_cluster", tx_count=20,
            topology={"nodes": 8, "shards": 2, "validators_per_shard": 4},
            plugin_selections=[
                {"category": category, "plugin_id": plugin_id, "config": method.plugin_config_overrides.get(category, {})}
                for category, plugin_id in (defaults | method.plugin_overrides).items()
            ],
        )
        folder = tmp_path / method_id
        folder.mkdir()
        plan = compile_plan(spec, folder)
        assert {node.shard_id for node in plan.node_configs} == {"optme-global"}
        assert {node.consensus_domain_id for node in plan.node_configs} == {"optme-global"}
        assert {node.execution_shard_id for node in plan.node_configs} == {"s0", "s1"}
        assert [node.node_id for node in plan.node_configs if node.leader] == ["n0"]
        assert all(node.validators == [f"n{index}" for index in range(8)] for node in plan.node_configs)
        assert all(node.plugin_profile["consensus"]["plugin_id"] == "pbft_style_consensus" for node in plan.node_configs)
