from __future__ import annotations

import hashlib
import json
from pathlib import Path

from backend.app.models.v5_compiled_run_plan import V5CompiledNodeConfig, V5CompiledRunPlan
from backend.app.models.v5_experiment_spec import V5ExperimentSpec
from backend.app.services.v5_node_layout import business_layout
from backend.app.services.v5_compatibility_engine import V5CompatibilityError, validate, validate_materialized_workload
from backend.app.services.v5_plugin_manifest_store import STORE
from backend.app.services import v5_workload_data_plane as workload_plane
from backend.app.services.v5_workload_data_plane import WorkloadPreviewRequest
from backend.app.services.v5_txallo_history_ratio_v21 import compile_txallo_history
from backend.app.services.mv_txallo_input_v1 import compile_v4_txallo_inputs  # MBE_MV_COMPAT_V1
from backend.app.services.v5_txallo_dynamic_blocks_v222 import compile_txallo_dynamic_blocks
from backend.app.services.v6_management_research import (
    RESEARCH_CONFIG, RESEARCH_REQUESTS_CSV, RESEARCH_RISK_CSV, RESEARCH_RUNTIME_SUMMARY, RESEARCH_STREAMS, RESEARCH_SUMMARY,
)


EXPECTED_ARTIFACTS = [
    "compiled_run_plan.json",
    "process_manifest.json",
    "real_cluster_summary.json",
    "artifact_catalog.json",
    "finality_summary.json",
    "transaction_lifecycle.jsonl",
    "transaction_lifecycle.csv",
    "transaction_finality.csv",
    "client_receipt_log.csv",
    "drain_status.json",
    "throughput_windows.csv",
    "physical_remote_state_operations.csv",
    "client/client_submission_log.csv",
    "client/client_lifecycle.csv",
    "client/resolved_access_lists.jsonl.gz",
    "client/workload_replay_summary.json",
    "client/workload_identity_mapping_summary.json",
    "aggregate/block_production_summary.json",
    "aggregate/mechanism_metrics_summary.json",
    "aggregate/remote_state_metrics_summary.json",
    "aggregate/replica_deduplicated_remote_operations.csv",
    "aggregate/metatrack_aggregate_summary.json",
    "aggregate/block_stm_aggregate_summary.json",
]
NODE_EXPECTED_ARTIFACTS = [
    "block_execution_summary.json",
    "blocks.jsonl",
    "commit_markers.jsonl",
    "committed_chain.csv",
    "execution_log.csv",
    "execution_plan.jsonl",
    "node_summary.json",
    "plan_digest_consistency.csv",
    "receipts.jsonl",
    "runtime_events.csv",
    "state_delta_log.csv",
    "state_wal_manifest.json",
    "transaction_execution_trace.csv",
    "transaction_lifecycle.csv",
    "transaction_lifecycle.jsonl",
    "tx_index.jsonl",
]
DATASET_ARTIFACTS = [
    "workload_manifest_snapshot.json",
    "workload_source_spec.json",
    "workload_selection.json",
    "workload_skew_report.json",
    "workload_materialization_summary.json",
    "workload_identity_mapping_summary.json",
    "workload_replay_summary.json",
]
METATRACK_CLIENT_ARTIFACTS = [
    "metatrack_batch_plan.jsonl",
    "access_matrix_summary.csv",
    "state_frequency.csv",
    "coaccess_matrix_edges.csv",
    "placement_plan.csv",
    "transaction_placement.csv",
    "dependency_graph.csv",
    "predicted_remote_access.csv",
]

METATRACK_NODE_ARTIFACTS = [
    "track_classification.csv",
    "metatrack_scheduler_trace.csv",
    "aggregation_plan.csv",
    "logical_physical_update_mapping.csv",
]

BLOCK_STM_NODE_ARTIFACTS = [
    "block_stm_summary.json",
    "block_stm_task_trace.csv",
    "block_stm_validation_trace.csv",
    "block_stm_abort_trace.csv",
    "block_stm_dependency_trace.csv",
    "incarnation_summary.csv",
    "serial_equivalence.json",
]

TXALLO_CLIENT_ARTIFACTS = [
    "txallo_allocation_summary.json",
    "txallo_account_mapping.csv",
    "txallo_transaction_placement.csv",
]

OPTME_TXALLO_STATE_HOME_EVIDENCE_ARTIFACTS = [
    "placement_plan.csv",
]


def requested_cross_shard_count(tx_count: int, ratio: float) -> int:
    return int(tx_count * ratio + 0.5)


def compile_artifact_contract(expected_artifacts: list[str], nodes: list[V5CompiledNodeConfig]) -> list[dict[str, object]]:
    """Compile the formal v2 contract from the producer-facing file list.

    Node evidence is represented once as a scoped wildcard plus the topology's
    actual node ids.  This avoids a basename contract while retaining the
    exact list consumed by the runtime producer.
    """
    node_ids = [node.node_id for node in nodes]
    grouped_node_artifacts = sorted({path.split("/", 2)[2] for path in expected_artifacts if path.startswith("nodes/") and path.count("/") >= 2})
    entries: list[dict[str, object]] = []
    for path in expected_artifacts:
        if path.startswith("nodes/"):
            continue
        if path.startswith("client/"):
            scope = "client"
        elif path.startswith("aggregate/"):
            scope = "aggregate"
        else:
            scope = "child_root"
        entries.append({
            "path_pattern": path,
            "scope": scope,
            "per_node": False,
            "node_ids": [],
            "min_count": 1,
            "required_for_formal_eligibility": True,
        })
    entries.extend({
        "path_pattern": f"nodes/*/{artifact}",
        "scope": "node",
        "per_node": True,
        "node_ids": node_ids,
        "min_count": 1,
        "required_for_formal_eligibility": True,
    } for artifact in grouped_node_artifacts)
    return entries


def compile_plan(spec: V5ExperimentSpec, run_dir: Path, *, source_saved_config_id: str | None = None) -> V5CompiledRunPlan:
    compatibility = validate(spec)
    if not compatibility.valid:
        raise V5CompatibilityError(compatibility.blockers)
    normalized = spec.model_dump()
    management = normalized.get("v6_management")
    if management is None:
        normalized.pop("v6_management", None)
    raw = json.dumps(normalized, sort_keys=True, separators=(",", ":"))
    digest = hashlib.sha256(raw.encode("utf-8")).hexdigest()
    profile = {}
    for selection in compatibility.resolved_plugins:
        entry = {"plugin_id": selection.plugin_id, "config": dict(selection.config)}
        if selection.category == "block_executor":
            entry["migrated_default"] = bool(selection.config.get("migrated_default"))
        profile[selection.category] = entry
    # MBE_PORYGON_UNIFIED_SHARD_V10_20260921: topology.shards is the authoritative Porygon execution-shard count.
    block_executor_id = profile.get("block_executor", {}).get("plugin_id")
    porygon_selected = block_executor_id == "porygon_block_executor"
    if porygon_selected:
        for category in ("scheduler", "block_executor", "cross_shard"):
            if category in profile:
                profile[category]["config"] = dict(profile[category].get("config") or {})
                profile[category]["config"]["execution_shard_count"] = spec.topology.shards
    nodes = [
        V5CompiledNodeConfig(
            node_id=item.id, shard_id=item.consensus_domain,
            execution_shard_id=item.execution_domain, consensus_domain_id=item.consensus_domain,
            role=item.role, leader=item.leader, listen_addr="127.0.0.1:0",
            data_dir=str(run_dir / "nodes" / item.id), validators=item.validators, plugin_profile=profile,
        )
        for item in business_layout(spec.topology, block_executor_id)
    ]
    snapshot = [STORE.get(item.plugin_id).model_dump() | {"selected_config": profile[item.category]["config"]} for item in compatibility.resolved_plugins]
    workload = _compile_workload_plan(spec, profile, run_dir)
    materialized_blockers = validate_materialized_workload(spec, profile, workload)
    if materialized_blockers:
        (run_dir / "workload_compatibility_blockers.json").write_text(
            json.dumps({"status": "blocked_incompatible_workload", "blockers": materialized_blockers, "workload_plan": workload}, indent=2, sort_keys=True) + "\n",
            encoding="utf-8",
        )
        raise V5CompatibilityError(materialized_blockers, code="v5_materialized_workload_incompatible")
    node_expected_artifacts = [f"nodes/{node.node_id}/{artifact}" for node in nodes for artifact in NODE_EXPECTED_ARTIFACTS]
    expected_artifacts = EXPECTED_ARTIFACTS + node_expected_artifacts + (DATASET_ARTIFACTS if workload.get("source_type") == "dataset" else [])
    if profile.get("routing", {}).get("plugin_id") in {"metatrack_coaccess_routing", "metatrack_hash_routing", "stateless_hash_routing"}:
        expected_artifacts += [
            f"client/{artifact}"
            for artifact in METATRACK_CLIENT_ARTIFACTS
        ]
        expected_artifacts += [
            f"nodes/{node.node_id}/{artifact}"
            for node in nodes
            for artifact in METATRACK_NODE_ARTIFACTS
        ]

    if bool(profile.get("routing", {}).get("config", {}).get("stream_partition_invariant_v658")):
        expected_artifacts.append("client/metatrack_partition_invariant_summary.json")

    if profile.get("routing", {}).get("plugin_id") in {"txallo_routing", "stateless_txallo_routing"}:
        expected_artifacts += [
            f"client/{artifact}"
            for artifact in TXALLO_CLIENT_ARTIFACTS
        ]
        expected_artifacts += ["workload/txallo_history.jsonl.gz", "workload/txallo_history_summary.json"]
        txallo_dynamic = bool((profile.get("sharding", {}).get("config") or {}).get("dynamic_a_txallo_runtime"))
        if txallo_dynamic:
            expected_artifacts += [
                "workload/txallo_dynamic_blocks.jsonl.gz",
                "workload/txallo_dynamic_blocks_summary.json",
                "workload/txallo_mapping_snapshot.json",
                "workload/txallo_mapping_epochs.jsonl",
            ]
            # MBE_TXALLO_OBSERVABILITY_V13: only client-produced artifacts are
            # required at the runner completion gate. The aggregate observation
            # is generated later by the metric extractor, before cold archive.
            expected_artifacts += [
                "client/txallo_epoch_timing.jsonl",
                "client/txallo_client_binary_v1.json",
            ]
            expected_artifacts += [
                f"nodes/{node.node_id}/{artifact}"
                for node in nodes
                for artifact in ("txallo_epoch_lifecycle.jsonl", "txallo_mapping_ack.json")
            ]
            if profile.get("routing", {}).get("plugin_id") == "txallo_routing" and bool((profile.get("sharding", {}).get("config") or {}).get("stateful_paper_replicated_state")):
                expected_artifacts += ["network_message_summary.csv"]
                expected_artifacts += [f"nodes/{node.node_id}/txallo_replica_commit.jsonl" for node in nodes]
            if profile.get("routing", {}).get("plugin_id") == "txallo_routing" and bool((profile.get("sharding", {}).get("config") or {}).get("stateful_paper_replicated_state")):
                expected_artifacts += [f"nodes/{node.node_id}/txallo_replica_commit.jsonl" for node in nodes]

    if (
        profile.get("block_executor", {}).get("plugin_id") in {"optme_block_executor", "stateless_optme_block_executor"}
        or profile.get("sharding", {}).get("plugin_id") == "txallo_account_sharding"
    ):
        expected_artifacts += [
            f"client/{artifact}"
            for artifact in OPTME_TXALLO_STATE_HOME_EVIDENCE_ARTIFACTS
        ]

    if profile.get("block_executor", {}).get("plugin_id") == "block_stm_block_executor":
        expected_artifacts += [
            f"nodes/{node.node_id}/{artifact}"
            for node in nodes
            for artifact in BLOCK_STM_NODE_ARTIFACTS
        ]
    network_scenario = bool(spec.fault_policy.get("v6_delay_events"))
    if network_scenario:
        expected_artifacts += ["v6_scenario_clock.json"]
        expected_artifacts += [f"nodes/{node.node_id}/v6_network_events.jsonl" for node in nodes]
    resources = compatibility.resource_estimate
    if management is not None:
        candidate_count = management["candidate_count"]
        if len(nodes) + candidate_count > resources["max_total_processes"]:
            raise V5CompatibilityError(["management topology exceeds physical process budget"])
        resources = {
            **resources,
            "management_processes": candidate_count,
            "estimated_processes": len(nodes) + candidate_count + 1,
            "estimated_ports": 2 * len(nodes) + candidate_count,
        }
        expected_artifacts += [
            "management/evidence.json",
            "management/consumer.json",
            "management/business_consumer.json",
            "management/events.jsonl",
            "management/availability.jsonl",
            "management/processes.json",
            "management/genesis.json",
            "management/scene_probes.json",
            "nodes/*/management_scene.json",
        ]
        if management.get("research") is not None:
            expected_artifacts += [RESEARCH_CONFIG, RESEARCH_RUNTIME_SUMMARY, RESEARCH_SUMMARY, RESEARCH_REQUESTS_CSV, RESEARCH_RISK_CSV]
            expected_artifacts.extend(
                path for key, path in RESEARCH_STREAMS.items()
                if key != "policy_decisions" or management.get("method") is not None
            )
    artifact_contract = compile_artifact_contract(expected_artifacts, nodes)
    if management is not None or network_scenario:
        identity = {
            "schema": "mbe_v6_scenario_compiled_identity_v1",
            "experiment": normalized,
            "resolved_plugins": snapshot,
            "materialized_workload_sha256": workload.get("materialized_sha256"),
            "artifact_contract_version": 2,
            "management_quorum": "strict_supermajority_with_certified_handoff_v1",
        }
        digest = hashlib.sha256(json.dumps(identity, sort_keys=True, separators=(",", ":")).encode("utf-8")).hexdigest()
    return V5CompiledRunPlan(
        plan_id=f"v5plan_{digest[:16]}", plan_digest=digest,
        execution_backend=spec.execution_backend, duration_ms=spec.duration_ms,
        source_saved_config_id=source_saved_config_id,
        formal_plan_config_id=spec.formal_plan_config_id,
        method_config_id=spec.method_config_id,
        experiment_spec=normalized, plugin_snapshot=snapshot, node_configs=nodes,
        workload_plan=workload, fault_plan=spec.fault_policy,
        v6_management=management,
        expected_artifacts=expected_artifacts,
        artifact_contract_version=2,
        artifact_contract=artifact_contract,
        resource_estimate=resources,
    )


def synthetic_cross_shard_ratio(config: dict, shards: int) -> float:
    ratio = float(config.get("cross_shard_ratio", 0.0))
    if not 0 <= ratio <= 1:
        raise ValueError("cross_shard_ratio must be between 0 and 1")
    if ratio > 0 and shards < 2:
        raise ValueError("cross_shard_ratio requires at least 2 shards")
    return ratio


def _compile_workload_plan(spec: V5ExperimentSpec, profile: dict[str, dict], run_dir: Path) -> dict[str, object]:
    source = spec.workload_source
    if source is None:
        raise ValueError("normalized workload_source is required")
    if source.source_type == "synthetic":
        workload_config = profile["workload"]["config"]
        ratio = synthetic_cross_shard_ratio(workload_config, spec.topology.shards)
        return workload_config | {
            "compiled_workload_plan_version": "mbe_compiled_workload_plan_v1",
            "plugin_id": "deterministic_signed_synthetic",
            "source_type": "synthetic",
            "tx_count": source.requested_tx_count,
            "requested_tx_count": source.requested_tx_count,
            "actual_tx_count": source.requested_tx_count,
            "seed": source.seed,
            "requested_cross_shard_ratio": ratio,
            "requested_cross_shard_count": requested_cross_shard_count(source.requested_tx_count, ratio),
            "truth_label": "synthetic_generated",
            "replay_mode": source.replay_mode,
            "target_submission_tps": source.target_submission_tps,
            "no_fallback": True,
        }
    if profile["workload"]["plugin_id"] != "canonical_trace_replay":
        raise ValueError("dataset workload_source requires canonical_trace_replay workload plugin")
    request = WorkloadPreviewRequest(
        source_type="dataset",
        plugin_id="canonical_trace_replay",
        dataset_id=source.dataset_id,
        requested_tx_count=source.requested_tx_count,
        use_full_dataset=source.use_full_dataset,
        seed=source.seed,
        variant_mode=source.variant_mode,
        selection_mode=source.selection_mode,
        replay_mode=source.replay_mode,
        target_submission_tps=source.target_submission_tps,
        target_alpha=source.target_alpha,
        skew_axis=source.skew_axis,
        variant_parameters=source.variant_parameters,
        source_sha256=source.source_sha256,
    )
    materialized = workload_plane.materialize_request(request)
    topology_preview_cross_shard_count = None
    topology_preview_cross_shard_ratio = None
    topology_preview_status = "unavailable"
    try:
        # MBE_FW_RUNPREP_V1_TOPOLOGY: compute from exact materialized output;
        # never re-scan the original million-record source after materialization.
        path = workload_plane.materialized_absolute_path(materialized.materialized_relative_path)
        if workload_plane.sha256_file(path) != materialized.materialized_sha256:
            raise workload_plane.WorkloadDataError("topology input SHA256 mismatch")
        shards = max(1, spec.topology.shards)
        crossing = 0
        inspected = 0
        for item in workload_plane._iter_canonical(path):
            source_id = workload_plane._stable_shard(
                item.get("routing_source_key") or item.get("sender_id"), shards
            )
            target_id = workload_plane._stable_shard(
                item.get("routing_target_key") or item.get("receiver_id") or
                item.get("routing_source_key"), shards
            )
            crossing += int(source_id != target_id)
            inspected += 1
        if inspected != int(materialized.actual_tx_count):
            raise workload_plane.WorkloadDataError("topology input record count mismatch")
        topology_preview_cross_shard_count = crossing
        topology_preview_cross_shard_ratio = crossing / inspected if inspected else 0.0
        topology_preview_status = "topology_specific_materialized_exact"
    except Exception:
        # MBE_FW_RUNPREP_V1_FAIL_CLOSED: SHA/count corruption is an error,
        # not a reason to pretend a valid topology preview was unavailable.
        raise
    manifest = workload_plane.load_manifest(source.dataset_id or "")
    artifacts = workload_plane.workload_artifact_snapshots(source.model_dump(), materialized.summary | materialized.model_dump(), manifest)
    run_dir.mkdir(parents=True, exist_ok=True)
    for name, payload in artifacts.items():
        (run_dir / name).write_text(json.dumps(payload, sort_keys=True, indent=2) + "\n", encoding="utf-8")
    expected_cross = materialized.summary.get("expected_cross_shard_count", 0)
    actual = int(materialized.actual_tx_count)
    plan = {
        "compiled_workload_plan_version": "mbe_compiled_workload_plan_v1",
        "plugin_id": "canonical_trace_replay",
        "source_type": "dataset",
        "dataset_id": materialized.dataset_id,
        "variant_id": materialized.variant_id,
        "variant_mode": materialized.variant_mode,
        "materialized_id": materialized.materialized_id,
        "canonical_relative_path": materialized.canonical_relative_path,
        "materialized_relative_path": materialized.materialized_relative_path,
        "source_sha256": materialized.source_sha256,
        "canonical_sha256": materialized.canonical_sha256,
        "materialized_sha256": materialized.materialized_sha256,
        "requested_tx_count": materialized.requested_tx_count,
        "actual_tx_count": actual,
        "tx_count": actual,
        "seed": materialized.seed,
        "truth_label": materialized.truth_label,
        "selection_mode": materialized.selection_mode,
        "variant_parameters": materialized.variant_parameters,
        "audit_metadata": materialized.summary.get("audit_metadata") or {},
        "source_file_sha256": materialized.source_file_sha256,
        "replay_mode": source.replay_mode,
        "target_submission_tps": source.target_submission_tps,
        "skew_axis": materialized.summary.get("skew_axis") or source.skew_axis,
        "target_alpha": materialized.target_alpha,
        "realized_skew": {
            "gini": materialized.summary.get("gini"),
            "hhi": materialized.summary.get("hhi"),
            "top_1_ratio": materialized.summary.get("top_1_ratio"),
        },
        "base_window_sha256": materialized.summary.get("base_window_sha256"),
        "base_window_hash": materialized.summary.get("base_window_sha256"),
        "start_offset": materialized.summary.get("start_offset"),
        "end_offset": materialized.summary.get("end_offset"),
        "expected_cross_shard_count": expected_cross,
        "expected_cross_shard_ratio": (float(expected_cross) / actual) if actual else 0,
        "topology_preview_cross_shard_count": topology_preview_cross_shard_count,
        "topology_preview_cross_shard_ratio": topology_preview_cross_shard_ratio,
        "topology_preview_status": topology_preview_status,
        "identity_mapping_version": "mbe_dataset_identity_v1",
        "generator_version": workload_plane.GENERATOR_VERSION,
        "no_fallback": True,
    }
    # MBE_MV_COMPAT_V1: input-only bridge for verified V4 original Axie source blocks.
    mv_sidecars = compile_v4_txallo_inputs(
        run_dir=run_dir, manifest=manifest, workload_plan=plan, profile=profile,
        cache_root=workload_plane.WORKLOAD_CACHE_ROOT, project_root=workload_plane.ROOT,
    )
    if mv_sidecars is None:
        txallo_history = compile_txallo_history(run_dir=run_dir, manifest=manifest, workload_plan=plan, profile=profile)
        txallo_dynamic_blocks = compile_txallo_dynamic_blocks(run_dir=run_dir, manifest=manifest, workload_plan=plan, profile=profile)
    else:
        txallo_history, txallo_dynamic_blocks = mv_sidecars
    if txallo_history is not None or txallo_dynamic_blocks is not None:
        audit_metadata = dict(plan.get("audit_metadata") or {})
        if txallo_history is not None:
            audit_metadata["txallo_history"] = txallo_history
        if txallo_dynamic_blocks is not None:
            audit_metadata["txallo_dynamic_blocks"] = txallo_dynamic_blocks
        plan["audit_metadata"] = audit_metadata
    (run_dir / "compiled_workload_plan.json").write_text(json.dumps(plan, sort_keys=True, indent=2) + "\n", encoding="utf-8")
    return plan
