from __future__ import annotations

from dataclasses import dataclass
import json
from numbers import Real

from backend.app.models.v5_formal_experiment import V5FormalExperimentPlan, V5FormalMethod, V5FormalRunRequest
from backend.app.services.v3_saved_config_store import SavedConfigNotFound, get_saved_config
from backend.app.services.v5_compatibility_engine import validate
from backend.app.services.v5_formal_scheduler import _spec_for, expand
from backend.app.services.v5_plugin_manifest_store import STORE


CATALOG_DEFAULT_METHOD_ID = "v5_catalog_default"
METHOD_EXCLUDED_CATEGORIES = {"workload", "fault_injection"}
MAX_CHILD_RUNS = 1024


def _batch_si_method(
    method_id: str,
    display_name: str,
    *,
    role: str,
    partition_mode: str = "wrbp",
    ordering_mode: str = "ofas",
    priority_mode: str = "paper",
    execution_mode: str = "snapshot_parallel",
    worker_count: int = 4,
) -> V5FormalMethod:
    shared = {
        "partition_mode": partition_mode,
        "ordering_mode": ordering_mode,
        "priority_mode": priority_mode,
    }
    return V5FormalMethod(
        method_id=method_id,
        display_name=display_name,
        role=role,
        plugin_overrides={
            "routing": "hash_routing_baseline",
            "execution": "batch_si_execution",
            "scheduler": "batch_si_scheduler",
            "block_executor": "batch_si_block_executor",
            "commit": "normal_commit",
        },
        plugin_config_overrides={
            "scheduler": dict(shared),
            "block_executor": {
                **shared,
                "worker_count": worker_count,
                "execution_mode": execution_mode,
            },
        },
    )


BUILTIN_METHODS: dict[str, V5FormalMethod] = {
    "hash_serial": V5FormalMethod(
        method_id="hash_serial",
        display_name="Stateful Hash + Serial Reference",
        role="baseline",
        plugin_overrides={
            "routing": "hash_routing_baseline",
            "execution": "serial_execution_baseline",
            "scheduler": "fifo_serial_scheduler",
            "block_executor": "serial_block_executor",
            "commit": "normal_commit",
        },
        plugin_config_overrides={"block_executor": {"worker_count": 1}},
    ),
    "hash_block_stm": V5FormalMethod(
        method_id="hash_block_stm",
        display_name="Stateful Hash + Block-STM Reference",
        role="main",
        plugin_overrides={
            "routing": "hash_routing_baseline",
            "execution": "serial_execution_baseline",
            "scheduler": "fifo_serial_scheduler",
            "block_executor": "block_stm_block_executor",
            "commit": "normal_commit",
        },
        plugin_config_overrides={"block_executor": {"worker_count": 4, "execution_mode": "performance", "oracle_mode": "off", "maximum_incarnations": 0, "incarnation_limit_action": "fail", "scheduler_mode": "priority_heap_v1", "dependency_wait_mode": "suspend_same_incarnation_v1"}},
    ),
    "hash_aria": V5FormalMethod(
        method_id="hash_aria",
        display_name="Aria",
        role="baseline",
        plugin_overrides={
            "routing": "hash_routing_baseline",
            "block_producer": "aria_block_producer",
            "execution": "serial_execution_baseline",
            "scheduler": "fifo_serial_scheduler",
            "block_executor": "aria_block_executor",
            "commit": "normal_commit",
        },
        plugin_config_overrides={
            "block_producer": {
                "candidate_scan_multiplier": 1,
                "reordering": True,
                "read_only_optimization": True,
                "retry_nonce_gaps": True,
            },
            "block_executor": {
                "worker_count": 4,
                "reordering": True,
                "read_only_optimization": True,
                "retry_nonce_gaps": True,
            },
        },
    ),
    "hash_groundhog": V5FormalMethod(
        method_id="hash_groundhog",
        display_name="Groundhog",
        role="baseline",
        plugin_overrides={
            "routing": "hash_routing_baseline",
            "block_producer": "groundhog_block_producer",
            "execution": "serial_execution_baseline",
            "scheduler": "fifo_serial_scheduler",
            "block_executor": "groundhog_block_executor",
            "commit": "normal_commit",
        },
        # MBE_V37_FORMAL_METHOD_ISOLATION: current Groundhog ignores the historical scan multiplier.
        plugin_config_overrides={
            "block_producer": {
                "ordered_set_limit": 64,
            },
            "block_executor": {
                "worker_count": 4,
                "ordered_set_limit": 64,
            },
        },
    ),
    # MBE_META_TRACK_RAPID_FIX_V3
    "metatrack_serial": V5FormalMethod(
        method_id="metatrack_serial",
        display_name="MetaTrack（初始版）",
        role="main",
        plugin_overrides={
            "transaction_admission": "metatrack_strict_admission_v1",
            "routing": "metatrack_coaccess_routing",
            "execution": "dual_track_execution",
            "scheduler": "fast_first_scheduler",
            "block_executor": "metatrack_block_executor",
            "commit": "commutative_hot_update_aggregation",
        },
        plugin_config_overrides={
            "routing": {"control_policy": "declared_access_frontier_v2", "micro_batch_size": 100},
            "block_executor": {"worker_count": 4, "control_policy": "declared_access_frontier_v2"},
        },
    ),
    # MBE_METATRACK_READY_ROUND_SCHEDULER_V35
    "metatrack_ready_round_control": V5FormalMethod(
        method_id="metatrack_ready_round_control",
        display_name="MetaTrack（就绪轮次对照）",
        role="ablation",
        plugin_overrides={
            "transaction_admission": "metatrack_strict_admission_v1",
            "routing": "metatrack_coaccess_routing",
            "execution": "dual_track_execution",
            "scheduler": "ready_round_control_scheduler",
            "block_executor": "metatrack_block_executor",
            "commit": "commutative_hot_update_aggregation",
        },
        plugin_config_overrides={
            "routing": {"control_policy": "declared_access_frontier_v2", "micro_batch_size": 100},
            "block_executor": {"worker_count": 4, "control_policy": "declared_access_frontier_v2"},
        },
    ),
    # MBE_METATRACK_DEPENDENCY_INFLUENCE_SCHEDULER_V34
    "metatrack_influence": V5FormalMethod(
        method_id="metatrack_influence",
        display_name="MetaTrack（依赖关键交易优先）",
        role="ablation",
        plugin_overrides={
            "transaction_admission": "metatrack_strict_admission_v1",
            "routing": "metatrack_coaccess_routing",
            "execution": "dual_track_execution",
            "scheduler": "dependency_influence_scheduler",
            "block_executor": "metatrack_block_executor",
            "commit": "commutative_hot_update_aggregation",
        },
        plugin_config_overrides={
            "routing": {"control_policy": "declared_access_frontier_v2", "micro_batch_size": 100},
            "block_executor": {"worker_count": 4, "control_policy": "declared_access_frontier_v2"},
        },
    ),
    "metatrack_full_locality": V5FormalMethod(
        method_id="metatrack_full_locality",
        display_name="MetaTrack（当前版）",
        role="main",
        plugin_overrides={
            "transaction_admission": "metatrack_strict_admission_v1",
            "routing": "metatrack_coaccess_routing",
            "execution": "dual_track_execution",
            "scheduler": "fast_first_scheduler",
            "block_executor": "metatrack_block_executor",
            "commit": "commutative_hot_update_aggregation",
        },
        plugin_config_overrides={
            "routing": {"control_policy": "declared_access_frontier_v2", "micro_batch_size": 100},
            "block_executor": {"worker_count": 4, "control_policy": "declared_access_frontier_v2", "local_exact_version_handoff": True, "batch_entry_state_prefetch": True, "batch_remote_writeback": True, "safe_state_fold": True, "version_liveness": True, "final_version_batch_writeback": True},
        },
    ),
    "metatrack_latest": V5FormalMethod(
        method_id="metatrack_latest",
        display_name="最新的MetaTwine",
        role="main",
        plugin_overrides={
            "transaction_admission": "metatrack_strict_admission_v1",
            "routing": "metatrack_coaccess_routing",
            "block_producer": "metatrack_nl_window_v669",
            "execution": "dual_track_execution",
            "scheduler": "fast_first_scheduler",
            "block_executor": "metatrack_block_executor",
            "state_access": "metatrack_local_exact_access",
            "commit": "commutative_hot_update_aggregation",
        },
        plugin_config_overrides={
            "routing": {"control_policy": "declared_access_frontier_v2", "micro_batch_size": 100, "incremental_exact_continuity_routing_v65": True, "bounded_batch_routing_v1": True, "load_iso_shadow_v1": True, "mt_parallel_admission_v1": True},
            "block_executor": {"control_policy": "declared_access_frontier_v2", "batch_entry_state_prefetch": True, "batch_remote_writeback": True, "safe_state_fold": True, "version_liveness": True, "final_version_batch_writeback": True, "dependency_closed_consensus": True, "version_liveness_indexed": True, "single_final_seal": True},
        },
    ),
    # MBE_MT_DUAL_READY_V1: independent candidate; not an official ablation
    # MBE_MT_ONLINE_V1: same Full mechanisms; only online router flag differs.
    "metatrack_online": V5FormalMethod(
        method_id="metatrack_online",
        display_name="MetaTrack（在线协同分片）",
        role="main",
        plugin_overrides={
            "transaction_admission": "metatrack_strict_admission_v1",
            "routing": "metatrack_coaccess_routing",
            "block_producer": "metatrack_nl_window_v669",
            "execution": "dual_track_execution",
            "scheduler": "fast_first_scheduler",
            "block_executor": "metatrack_block_executor",
            "state_access": "metatrack_local_exact_access",
            "commit": "commutative_hot_update_aggregation",
        },
        plugin_config_overrides={
            "routing": {"control_policy": "declared_access_frontier_v2", "micro_batch_size": 100, "incremental_exact_continuity_routing_v65": True, "online_state_ready_routing_v1": True},
            "block_executor": {"control_policy": "declared_access_frontier_v2", "batch_entry_state_prefetch": True, "batch_remote_writeback": True, "safe_state_fold": True, "version_liveness": True, "final_version_batch_writeback": True, "dependency_closed_consensus": True, "version_liveness_indexed": True, "single_final_seal": True},
        },
    ),
    # MBE_MT_ONLINE_DUAL_V1: candidate-only variants. Original unchanged.
    "metatrack_online_feed": V5FormalMethod(
        method_id="metatrack_online_feed",
        display_name="Online：仅修复反馈冷启动",
        role="custom",
        plugin_overrides={
            "transaction_admission": "metatrack_strict_admission_v1",
            "routing": "metatrack_coaccess_routing",
            "block_producer": "metatrack_nl_window_v669",
            "execution": "dual_track_execution",
            "scheduler": "fast_first_scheduler",
            "block_executor": "metatrack_block_executor",
            "state_access": "metatrack_local_exact_access",
            "commit": "commutative_hot_update_aggregation",
        },
        plugin_config_overrides={
            "routing": {"control_policy": "declared_access_frontier_v2", "micro_batch_size": 100, "incremental_exact_continuity_routing_v65": True, "online_state_ready_routing_v1": True, "online_feedback_coldstart_v2": True, "online_capacity_guard_v2": False},
            "block_executor": {"control_policy": "declared_access_frontier_v2", "batch_entry_state_prefetch": True, "batch_remote_writeback": True, "safe_state_fold": True, "version_liveness": True, "final_version_batch_writeback": True, "dependency_closed_consensus": True, "version_liveness_indexed": True, "single_final_seal": True},
        },
    ),
    "metatrack_online_balance": V5FormalMethod(
        method_id="metatrack_online_balance",
        display_name="Online：仅分片负载保护",
        role="custom",
        plugin_overrides={
            "transaction_admission": "metatrack_strict_admission_v1",
            "routing": "metatrack_coaccess_routing",
            "block_producer": "metatrack_nl_window_v669",
            "execution": "dual_track_execution",
            "scheduler": "fast_first_scheduler",
            "block_executor": "metatrack_block_executor",
            "state_access": "metatrack_local_exact_access",
            "commit": "commutative_hot_update_aggregation",
        },
        plugin_config_overrides={
            "routing": {"control_policy": "declared_access_frontier_v2", "micro_batch_size": 100, "incremental_exact_continuity_routing_v65": True, "online_state_ready_routing_v1": True, "online_feedback_coldstart_v2": False, "online_capacity_guard_v2": True},
            "block_executor": {"control_policy": "declared_access_frontier_v2", "batch_entry_state_prefetch": True, "batch_remote_writeback": True, "safe_state_fold": True, "version_liveness": True, "final_version_batch_writeback": True, "dependency_closed_consensus": True, "version_liveness_indexed": True, "single_final_seal": True},
        },
    ),
    "metatrack_online_dual": V5FormalMethod(
        method_id="metatrack_online_dual",
        display_name="Online：反馈＋负载联合修复",
        role="custom",
        plugin_overrides={
            "transaction_admission": "metatrack_strict_admission_v1",
            "routing": "metatrack_coaccess_routing",
            "block_producer": "metatrack_nl_window_v669",
            "execution": "dual_track_execution",
            "scheduler": "fast_first_scheduler",
            "block_executor": "metatrack_block_executor",
            "state_access": "metatrack_local_exact_access",
            "commit": "commutative_hot_update_aggregation",
        },
        plugin_config_overrides={
            "routing": {"control_policy": "declared_access_frontier_v2", "micro_batch_size": 100, "incremental_exact_continuity_routing_v65": True, "online_state_ready_routing_v1": True, "online_feedback_coldstart_v2": True, "online_capacity_guard_v2": True},
            "block_executor": {"control_policy": "declared_access_frontier_v2", "batch_entry_state_prefetch": True, "batch_remote_writeback": True, "safe_state_fold": True, "version_liveness": True, "final_version_batch_writeback": True, "dependency_closed_consensus": True, "version_liveness_indexed": True, "single_final_seal": True},
        },
    ),
    "metatrack_dyntrack": V5FormalMethod(
        method_id="metatrack_dyntrack",
        display_name="动态阻塞隔离双轨（候选）",
        role="custom",
        plugin_overrides={
            "transaction_admission": "metatrack_strict_admission_v1",
            "routing": "metatrack_coaccess_routing",
            "block_producer": "metatrack_nl_window_v669",
            "execution": "dual_track_execution",
            "scheduler": "metatrack_unlock_scheduler",
            "block_executor": "metatrack_block_executor",
            "state_access": "metatrack_local_exact_access",
            "commit": "commutative_hot_update_aggregation",
        },
        plugin_config_overrides={
            "routing": {"control_policy": "declared_access_frontier_v2", "micro_batch_size": 100, "incremental_exact_continuity_routing_v65": True},
            "block_executor": {"control_policy": "declared_access_frontier_v2", "batch_entry_state_prefetch": True, "batch_remote_writeback": True, "safe_state_fold": True, "version_liveness": True, "final_version_batch_writeback": True, "dependency_closed_consensus": True, "version_liveness_indexed": True, "single_final_seal": True},
        },
    ),
    # MBE_METATRACK_SHARD4_V1_1: routing-only clones of current Full
    # MBE_MT_FLOW_ABL_V1: official mechanism-wide hash control
    "metatrack_ab_flow": V5FormalMethod(
        method_id="metatrack_ab_flow",
        display_name="去依赖感知执行分片（哈希对照）",
        role="ablation",
        plugin_overrides={
            "transaction_admission": "metatrack_strict_admission_v1",
            "routing": "metatrack_coaccess_routing",
            "block_producer": "metatrack_nl_window_v669",
            "execution": "dual_track_execution",
            "scheduler": "fast_first_scheduler",
            "block_executor": "metatrack_block_executor",
            "state_access": "metatrack_local_exact_access",
            "commit": "commutative_hot_update_aggregation",
        },
        plugin_config_overrides={
            "routing": {"control_policy": "declared_access_frontier_v2", "micro_batch_size": 100, "incremental_exact_continuity_routing_v65": False, "ablation_hash_routing_v662": True, "mt_parallel_admission_v1": True},
            "block_executor": {"control_policy": "declared_access_frontier_v2", "batch_entry_state_prefetch": True, "batch_remote_writeback": True, "safe_state_fold": True, "version_liveness": True, "final_version_batch_writeback": True, "dependency_closed_consensus": True, "version_liveness_indexed": True, "single_final_seal": True},
        },
    ),
    "metatrack_sh_hash": V5FormalMethod(
        method_id="metatrack_sh_hash",
        display_name="② 哈希执行分片",
        role="custom",
        plugin_overrides={
            "transaction_admission": "metatrack_strict_admission_v1",
            "routing": "metatrack_hash_routing",
            "block_producer": "metatrack_nl_window_v669",
            "execution": "dual_track_execution",
            "scheduler": "fast_first_scheduler",
            "block_executor": "metatrack_block_executor",
            "state_access": "metatrack_local_exact_access",
            "commit": "commutative_hot_update_aggregation",
        },
        plugin_config_overrides={
            "routing": {"control_policy": "declared_access_frontier_v2", "micro_batch_size": 100, "incremental_exact_continuity_routing_v65": False},
            "block_executor": {"control_policy": "declared_access_frontier_v2", "batch_entry_state_prefetch": True, "batch_remote_writeback": True, "safe_state_fold": True, "version_liveness": True, "final_version_batch_writeback": True, "dependency_closed_consensus": True, "version_liveness_indexed": True, "single_final_seal": True},
        },
    ),
    "metatrack_sh_coacc": V5FormalMethod(
        method_id="metatrack_sh_coacc",
        display_name="③ 原始共现矩阵",
        role="custom",
        plugin_overrides={
            "transaction_admission": "metatrack_strict_admission_v1",
            "routing": "metatrack_coaccess_routing",
            "block_producer": "metatrack_nl_window_v669",
            "execution": "dual_track_execution",
            "scheduler": "fast_first_scheduler",
            "block_executor": "metatrack_block_executor",
            "state_access": "metatrack_local_exact_access",
            "commit": "commutative_hot_update_aggregation",
        },
        plugin_config_overrides={
            "routing": {"control_policy": "declared_access_frontier_v2", "micro_batch_size": 100, "incremental_exact_continuity_routing_v65": False},
            "block_executor": {"control_policy": "declared_access_frontier_v2", "batch_entry_state_prefetch": True, "batch_remote_writeback": True, "safe_state_fold": True, "version_liveness": True, "final_version_batch_writeback": True, "dependency_closed_consensus": True, "version_liveness_indexed": True, "single_final_seal": True},
        },
    ),
    "metatrack_sh_noco": V5FormalMethod(
        method_id="metatrack_sh_noco",
        display_name="去共现矩阵分片",
        role="ablation",
        plugin_overrides={
            "transaction_admission": "metatrack_strict_admission_v1",
            "routing": "metatrack_coaccess_routing",
            "block_producer": "metatrack_nl_window_v669",
            "execution": "dual_track_execution",
            "scheduler": "fast_first_scheduler",
            "block_executor": "metatrack_block_executor",
            "state_access": "metatrack_local_exact_access",
            "commit": "commutative_hot_update_aggregation",
        },
        plugin_config_overrides={
            "routing": {"control_policy": "declared_access_frontier_v2", "micro_batch_size": 100, "incremental_exact_continuity_routing_v65": True, "ablation_ignore_coaccess_routing_v661": True},
            "block_executor": {"control_policy": "declared_access_frontier_v2", "batch_entry_state_prefetch": True, "batch_remote_writeback": True, "safe_state_fold": True, "version_liveness": True, "final_version_batch_writeback": True, "dependency_closed_consensus": True, "version_liveness_indexed": True, "single_final_seal": True},
        },
    ),
    # MBE_MT_NOEXACT_ABL_V1: fifth ablation; exact dependency safety metadata unchanged.
    "metatrack_ab_exact": V5FormalMethod(
        method_id="metatrack_ab_exact",
        display_name="去精确版本感知分片",
        role="ablation",
        plugin_overrides={
            "transaction_admission": "metatrack_strict_admission_v1",
            "routing": "metatrack_coaccess_routing",
            "block_producer": "metatrack_nl_window_v669",
            "execution": "dual_track_execution",
            "scheduler": "fast_first_scheduler",
            "block_executor": "metatrack_block_executor",
            "state_access": "metatrack_local_exact_access",
            "commit": "commutative_hot_update_aggregation",
        },
        plugin_config_overrides={
            "routing": {"control_policy": "declared_access_frontier_v2", "micro_batch_size": 100, "incremental_exact_continuity_routing_v65": True, "ablation_no_exact_version_routing_v1": True},
            "block_executor": {"control_policy": "declared_access_frontier_v2", "batch_entry_state_prefetch": True, "batch_remote_writeback": True, "safe_state_fold": True, "version_liveness": True, "final_version_batch_writeback": True, "dependency_closed_consensus": True, "version_liveness_indexed": True, "single_final_seal": True},
        },
    ),
    # MBE_METATRACK_EXEC4_V1: comparison-only variants cloned from CURRENT Full
    "metatrack_diag_ready8": V5FormalMethod(
        method_id="metatrack_diag_ready8",
        display_name="调度②：统一单轨并行",
        role="custom",
        plugin_overrides={
            "transaction_admission": "metatrack_strict_admission_v1",
            "routing": "metatrack_coaccess_routing",
            "block_producer": "metatrack_nl_window_v669",
            "execution": "dual_track_execution",
            "scheduler": "fast_first_scheduler",
            "block_executor": "metatrack_block_executor",
            "state_access": "metatrack_local_exact_access",
            "commit": "commutative_hot_update_aggregation",
        },
        plugin_config_overrides={
            "routing": {"control_policy": "declared_access_frontier_v2", "micro_batch_size": 100, "incremental_exact_continuity_routing_v65": True},
            "block_executor": {"control_policy": "declared_access_frontier_v2", "batch_entry_state_prefetch": True, "batch_remote_writeback": True, "safe_state_fold": True, "version_liveness": True, "final_version_batch_writeback": True, "dependency_closed_consensus": True, "version_liveness_indexed": True, "single_final_seal": True, "diagnostic_unified_ready_v1": True},
        },
    ),
    "metatrack_diag_dual1": V5FormalMethod(
        method_id="metatrack_diag_dual1",
        display_name="调度③：双轨单业务",
        role="custom",
        plugin_overrides={
            "transaction_admission": "metatrack_strict_admission_v1",
            "routing": "metatrack_coaccess_routing",
            "block_producer": "metatrack_nl_window_v669",
            "execution": "dual_track_execution",
            "scheduler": "fast_first_scheduler",
            "block_executor": "metatrack_block_executor",
            "state_access": "metatrack_local_exact_access",
            "commit": "commutative_hot_update_aggregation",
        },
        plugin_config_overrides={
            "routing": {"control_policy": "declared_access_frontier_v2", "micro_batch_size": 100, "incremental_exact_continuity_routing_v65": True},
            "block_executor": {"control_policy": "declared_access_frontier_v2", "batch_entry_state_prefetch": True, "batch_remote_writeback": True, "safe_state_fold": True, "version_liveness": True, "final_version_batch_writeback": True, "dependency_closed_consensus": True, "version_liveness_indexed": True, "single_final_seal": True, "diagnostic_single_business_execution_v1": True},
        },
    ),
    "metatrack_diag_fifo1": V5FormalMethod(
        method_id="metatrack_diag_fifo1",
        display_name="调度④：严格 FIFO",
        role="custom",
        plugin_overrides={
            "transaction_admission": "metatrack_strict_admission_v1",
            "routing": "metatrack_coaccess_routing",
            "block_producer": "metatrack_nl_window_v669",
            "execution": "metatrack_single_execution",
            "scheduler": "fast_first_scheduler",
            "block_executor": "metatrack_block_executor",
            "state_access": "metatrack_local_exact_access",
            "commit": "commutative_hot_update_aggregation",
        },
        plugin_config_overrides={
            "routing": {"control_policy": "declared_access_frontier_v2", "micro_batch_size": 100, "incremental_exact_continuity_routing_v65": True},
            "block_executor": {"control_policy": "declared_access_frontier_v2", "batch_entry_state_prefetch": True, "batch_remote_writeback": True, "safe_state_fold": True, "version_liveness": True, "final_version_batch_writeback": True, "dependency_closed_consensus": True, "version_liveness_indexed": True, "single_final_seal": True},
        },
    ),
    "metatrack_unified": V5FormalMethod(
        method_id="metatrack_unified",
        display_name="实验版",
        role="custom",
        plugin_overrides={
            "transaction_admission": "metatrack_strict_admission_v1",
            "routing": "metatrack_coaccess_routing",
            "block_producer": "metatrack_adaptive_window_producer",
            "execution": "dual_track_execution",
            "scheduler": "fast_first_scheduler",
            "block_executor": "metatrack_block_executor",
            "state_access": "metatrack_local_exact_access",
            "commit": "commutative_hot_update_aggregation",
        },
        plugin_config_overrides={
            "routing": {"control_policy": "declared_access_frontier_v2", "micro_batch_size": 100, "incremental_exact_continuity_routing_v65": True},
            "block_executor": {"control_policy": "declared_access_frontier_v2", "batch_entry_state_prefetch": True, "batch_remote_writeback": True, "safe_state_fold": True, "version_liveness": True, "final_version_batch_writeback": True, "dependency_closed_consensus": True, "version_liveness_indexed": True, "single_final_seal": True},
        },
    ),
# MBE_METATRACK_MECHPACK_V1_PROFILE
# MBE_METATRACK_MECHPACK_V2_PROFILE
    "metatrack_ab_route": V5FormalMethod(
        method_id="metatrack_ab_route",
        display_name="历史子消融-无局部性放置",
        role="ablation",
        plugin_overrides={
            "transaction_admission": "metatrack_strict_admission_v1",
            "routing": "metatrack_coaccess_routing",
            "block_producer": "metatrack_nl_window_v669",
            "execution": "dual_track_execution",
            "scheduler": "fast_first_scheduler",
            "block_executor": "metatrack_block_executor",
            "state_access": "metatrack_local_exact_access",
            "commit": "commutative_hot_update_aggregation",
        },
        plugin_config_overrides={
            "routing": {"control_policy": "declared_access_frontier_v2", "micro_batch_size": 100, "incremental_exact_continuity_routing_v65": True, "ablation_no_coaccess_sharding_v675": True},
            "block_executor": {"control_policy": "declared_access_frontier_v2", "batch_entry_state_prefetch": True, "batch_remote_writeback": True, "safe_state_fold": True, "version_liveness": True, "final_version_batch_writeback": True, "dependency_closed_consensus": True, "version_liveness_indexed": True, "single_final_seal": True},
        },
    ),
    "metatrack_ab_track": V5FormalMethod(
        method_id="metatrack_ab_track",
        display_name="去掉双轨",
        role="ablation",
        plugin_overrides={
            "transaction_admission": "metatrack_strict_admission_v1",
            "routing": "metatrack_coaccess_routing",
            "block_producer": "metatrack_nl_window_v669",
            "execution": "metatrack_single_execution",
            "scheduler": "fast_first_scheduler",
            "block_executor": "metatrack_block_executor",
            "state_access": "metatrack_local_exact_access",
            "commit": "commutative_hot_update_aggregation",
        },
        plugin_config_overrides={
            "routing": {"control_policy": "declared_access_frontier_v2", "micro_batch_size": 100, "incremental_exact_continuity_routing_v65": True},
            "block_executor": {"control_policy": "declared_access_frontier_v2", "batch_entry_state_prefetch": True, "batch_remote_writeback": True, "safe_state_fold": True, "version_liveness": True, "final_version_batch_writeback": True, "dependency_closed_consensus": True, "version_liveness_indexed": True, "single_final_seal": True},
        },
    ),
    "metatrack_ab_cons": V5FormalMethod(
        method_id="metatrack_ab_cons",
        display_name="去共识聚合",
        role="ablation",
        plugin_overrides={
            "transaction_admission": "metatrack_strict_admission_v1",
            "routing": "metatrack_coaccess_routing",
            "block_producer": "time_or_count_block_producer",
            "execution": "dual_track_execution",
            "scheduler": "fast_first_scheduler",
            "block_executor": "metatrack_block_executor",
            "state_access": "metatrack_local_exact_access",
            "commit": "commutative_hot_update_aggregation",
        },
        plugin_config_overrides={
            "routing": {"control_policy": "declared_access_frontier_v2", "micro_batch_size": 100, "incremental_exact_continuity_routing_v65": True, "bounded_batch_routing_v1": True, "load_iso_shadow_v1": True, "mt_parallel_admission_v1": True},
            "block_producer": {"dependency_closed_consensus": False},
            "block_executor": {"control_policy": "declared_access_frontier_v2", "batch_entry_state_prefetch": True, "batch_remote_writeback": True, "safe_state_fold": True, "version_liveness": True, "final_version_batch_writeback": True, "dependency_closed_consensus": True, "version_liveness_indexed": True, "single_final_seal": True},
        },
    ),
    # MBE_MT_TAPOS_V1: prefetch-only ablation with Full Home writeback and version durability.
    "metatrack_ab_state": V5FormalMethod(
        method_id="metatrack_ab_state",
        display_name="去本地 exact 状态供应与预取",
        role="ablation",
        plugin_overrides={
            "transaction_admission": "metatrack_strict_admission_v1",
            "routing": "metatrack_coaccess_routing",
            "block_producer": "metatrack_nl_window_v669",
            "execution": "dual_track_execution",
            "scheduler": "fast_first_scheduler",
            "block_executor": "metatrack_block_executor",
            "state_access": "metatrack_home_exact_access",
            "commit": "commutative_hot_update_aggregation",
        },
        plugin_config_overrides={
            "routing": {"control_policy": "declared_access_frontier_v2", "micro_batch_size": 100, "incremental_exact_continuity_routing_v65": True},
            "block_executor": {"control_policy": "declared_access_frontier_v2", "batch_entry_state_prefetch": False, "ablation_on_demand_state_fetch_v661": True, "batch_remote_writeback": True, "safe_state_fold": True, "version_liveness": True, "final_version_batch_writeback": True, "dependency_closed_consensus": True, "version_liveness_indexed": True, "single_final_seal": True},
        },
    ),
    # MBE_MT3_FORMAL_V1: formal no-fault ablation; runtime P1 flags remain byte-for-byte unchanged.
    "metatrack_ab_supply": V5FormalMethod(
        method_id="metatrack_ab_supply",
        display_name="去协同状态供应",
        role="ablation",
        plugin_overrides={
            "transaction_admission": "metatrack_strict_admission_v1",
            "routing": "metatrack_coaccess_routing",
            "block_producer": "metatrack_nl_window_v669",
            "execution": "dual_track_execution",
            "scheduler": "fast_first_scheduler",
            "block_executor": "metatrack_block_executor",
            "state_access": "metatrack_home_exact_access",
            "commit": "commutative_hot_update_aggregation",
        },
        plugin_config_overrides={
            "routing": {"control_policy": "declared_access_frontier_v2", "micro_batch_size": 100, "incremental_exact_continuity_routing_v65": True, "bounded_batch_routing_v1": True, "load_iso_shadow_v1": True, "mt_parallel_admission_v1": True},
            "block_executor": {"control_policy": "declared_access_frontier_v2", "batch_entry_state_prefetch": False, "ablation_on_demand_state_fetch_v661": True, "batch_remote_writeback": False, "safe_state_fold": True, "version_liveness": True, "final_version_batch_writeback": False, "dependency_closed_consensus": True, "version_liveness_indexed": True, "single_final_seal": True, "ablation_conservative_home_publish_v1": True},
        },
    ),
    "metatrack_ab_handoff": V5FormalMethod(
        method_id="metatrack_ab_handoff",
        display_name="历史子消融-无本地版本交接",
        role="compatibility",
        plugin_overrides={
            "transaction_admission": "metatrack_strict_admission_v1",
            "routing": "metatrack_coaccess_routing",
            "execution": "dual_track_execution",
            "scheduler": "fast_first_scheduler",
            "block_executor": "metatrack_block_executor",
            "commit": "commutative_hot_update_aggregation",
        },
        plugin_config_overrides={
            "routing": {"control_policy": "declared_access_frontier_v2", "micro_batch_size": 100, "incremental_exact_continuity_routing_v65": True},
            "block_producer": {"dependency_closed_consensus": True},
            "block_executor": {"worker_count": 4, "control_policy": "declared_access_frontier_v2", "local_exact_version_handoff": False, "batch_entry_state_prefetch": True, "batch_remote_writeback": True, "safe_state_fold": True, "ablation_force_home_exact_v660": True, "version_liveness": True, "final_version_batch_writeback": True, "dependency_closed_consensus": True, "version_liveness_indexed": True, "single_final_seal": True},
        },
    ),
    # MBE_METATRACK_DIAG_V27_PROFILE
    "metatrack_diag_parallel": V5FormalMethod(
        method_id="metatrack_diag_parallel",
        display_name="诊断：统一单轨并行",
        role="custom",
        plugin_overrides={
            "transaction_admission": "metatrack_strict_admission_v1",
            "routing": "metatrack_coaccess_routing",
            "block_producer": "metatrack_nl_window_v669",
            "execution": "metatrack_single_conservative_execution",
            "scheduler": "fast_first_scheduler",
            "block_executor": "metatrack_block_executor",
            "state_access": "metatrack_local_exact_access",
            "commit": "commutative_hot_update_aggregation",
        },
        plugin_config_overrides={
            "routing": {"control_policy": "declared_access_frontier_v2", "micro_batch_size": 100, "incremental_exact_continuity_routing_v65": True},
            "block_executor": {"control_policy": "declared_access_frontier_v2", "batch_entry_state_prefetch": True, "batch_remote_writeback": True, "safe_state_fold": True, "version_liveness": True, "final_version_batch_writeback": True, "dependency_closed_consensus": True, "version_liveness_indexed": True, "single_final_seal": True},
        },
    ),
    # MBE_METATRACK_DIAG_V28_PROFILE
    "metatrack_diag_serial": V5FormalMethod(
        method_id="metatrack_diag_serial",
        display_name="诊断：双轨单业务执行",
        role="custom",
        plugin_overrides={
            "transaction_admission": "metatrack_strict_admission_v1",
            "routing": "metatrack_coaccess_routing",
            "block_producer": "metatrack_nl_window_v669",
            "execution": "dual_track_execution",
            "scheduler": "fast_first_scheduler",
            "block_executor": "metatrack_block_executor",
            "state_access": "metatrack_local_exact_access",
            "commit": "commutative_hot_update_aggregation",
        },
        plugin_config_overrides={
            "routing": {"control_policy": "declared_access_frontier_v2", "micro_batch_size": 100, "incremental_exact_continuity_routing_v65": True},
            "block_executor": {"control_policy": "declared_access_frontier_v2", "batch_entry_state_prefetch": True, "batch_remote_writeback": True, "safe_state_fold": True, "version_liveness": True, "final_version_batch_writeback": True, "dependency_closed_consensus": True, "version_liveness_indexed": True, "single_final_seal": True, "diagnostic_single_business_execution_v28": True},
        },
    ),
}

LITERATURE_BUILTIN_METHODS: dict[str, V5FormalMethod] = {
    "hash_fabricpp_cg": V5FormalMethod(
        method_id="hash_fabricpp_cg", display_name="Fabric++ Traditional CG (SIGMOD 2019)", role="baseline",
        plugin_overrides={"routing":"hash_routing_baseline","execution":"fabricpp_cg_execution","scheduler":"fabricpp_cg_scheduler","block_executor":"fabricpp_cg_block_executor","commit":"normal_commit"},
        plugin_config_overrides={"block_executor":{"worker_count":1}},
    ),
    "hash_cg": V5FormalMethod(
        method_id="hash_cg", display_name="CG / Nezha", role="baseline",
        plugin_overrides={"routing":"hash_routing_baseline","execution":"cg_execution","scheduler":"cg_scheduler","block_executor":"cg_block_executor","commit":"normal_commit"},
        plugin_config_overrides={"block_executor":{"worker_count":4}},
    ),
    "hash_acg": V5FormalMethod(
        method_id="hash_acg", display_name="Address Conflict Graph (ACG/Nezha)", role="baseline",
        plugin_overrides={"routing":"hash_routing_baseline","execution":"acg_execution","scheduler":"acg_scheduler","block_executor":"acg_block_executor","commit":"normal_commit"},
        plugin_config_overrides={"block_executor":{"worker_count":4}},
    ),
    "hash_bsx": V5FormalMethod(
        method_id="hash_bsx", display_name="Batch-Schedule-Execute (BSX)", role="baseline",
        plugin_overrides={"routing":"hash_routing_baseline","execution":"bsx_execution","scheduler":"bsx_scheduler","block_executor":"bsx_block_executor","commit":"normal_commit"},
        plugin_config_overrides={"block_executor":{"worker_count":4}},
    ),
}


BATCH_SI_BUILTIN_METHODS: dict[str, V5FormalMethod] = {
    "hash_batch_si": _batch_si_method(
        "hash_batch_si", "Batch-SI", role="main"
    ),
    "hash_batch_si_no_wrbp": _batch_si_method(
        "hash_batch_si_no_wrbp", "Batch-SI w/o WRBP", role="ablation", partition_mode="sequential"
    ),
    "hash_batch_si_no_ofas": _batch_si_method(
        "hash_batch_si_no_ofas", "Batch-SI w/o OFAS", role="ablation", ordering_mode="dependency_graph"
    ),
    "hash_batch_si_serial_batch": _batch_si_method(
        "hash_batch_si_serial_batch", "Batch-SI w/o Snapshot Parallelism", role="ablation", execution_mode="snapshot_serial"
    ),
    "hash_batch_si_txid_priority": _batch_si_method(
        "hash_batch_si_txid_priority", "Batch-SI w/o OFAS Priority", role="ablation", priority_mode="txid"
    ),
}


STATELESS_BUILTIN_METHODS: dict[str, V5FormalMethod] = {
    "stateless_hash_serial": V5FormalMethod(
        method_id="stateless_hash_serial",
        display_name="Stateless Hash + Serial",
        role="baseline",
        plugin_overrides={
            "routing": "stateless_hash_routing",
            "execution": "serial_execution_baseline",
            "scheduler": "fifo_serial_scheduler",
            "block_executor": "serial_block_executor",
            "commit": "normal_commit",
        },
        plugin_config_overrides={"block_executor": {"worker_count": 1, "versioned_wave_policy": "strict_single_tx_block_order_v1"}},
    ),
    "stateless_hash_block_stm": V5FormalMethod(
        method_id="stateless_hash_block_stm",
        display_name="Stateless Hash + Block-STM",
        role="compatibility",
        plugin_overrides={
            "routing": "stateless_hash_routing",
            "execution": "serial_execution_baseline",
            "scheduler": "fifo_serial_scheduler",
            "block_executor": "block_stm_block_executor",
            "commit": "normal_commit",
        },
        plugin_config_overrides={"block_executor": {"worker_count": 4, "execution_mode": "performance", "oracle_mode": "off", "maximum_incarnations": 0, "incarnation_limit_action": "fail", "scheduler_mode": "priority_heap_v1", "dependency_wait_mode": "suspend_same_incarnation_v1", "versioned_wave_policy": "maximal_compatible_exact_version_v2"}},
    ),
}


CALVIN_BUILTIN_METHODS: dict[str, V5FormalMethod] = {
    "stateful_calvin": V5FormalMethod(
        method_id="stateful_calvin", display_name="Calvin", role="baseline",
        plugin_overrides={
            "transaction_admission": "calvin_declared_access_admission",
            "routing": "calvin_global_routing",
            "execution": "calvin_execution",
            "scheduler": "calvin_deterministic_scheduler",
            "block_executor": "calvin_block_executor",
            "state_access": "calvin_partition_state_access",
            "state_storage": "calvin_partition_state_store",
            "cross_shard": "calvin_no_2pc_coordinator",
            "commit": "normal_commit",
        },
        plugin_config_overrides={"block_executor": {"worker_count": 4, "read_result_timeout_ms": 0, "outcome_timeout_ms": 0}},
    ),
    "stateless_calvin": V5FormalMethod(
        method_id="stateless_calvin", display_name="Stateless Calvin", role="compatibility",
        plugin_overrides={
            "transaction_admission": "calvin_declared_access_admission",
            "routing": "stateless_calvin_global_routing",
            "execution": "calvin_execution",
            "scheduler": "stateless_calvin_deterministic_scheduler",
            "block_executor": "stateless_calvin_block_executor",
            "state_access": "stateless_calvin_state_access",
            "state_storage": "calvin_partition_state_store",
            "cross_shard": "calvin_no_2pc_coordinator",
            "commit": "normal_commit",
        },
        plugin_config_overrides={"block_executor": {"worker_count": 4, "read_result_timeout_ms": 0, "outcome_timeout_ms": 0}},
    ),
}


OPTME_TXALLO_BUILTIN_METHODS: dict[str, V5FormalMethod] = {
# MBE_OPTME_V20_PLUGIN_PROFILE
    # MBE_OPTME_V22_GLOBAL_ORDER_PROFILE
    "stateful_optme": V5FormalMethod(
        method_id="stateful_optme", display_name="OptME", role="baseline",
        plugin_overrides={
            "transaction_admission": "signature_nonce_admission",
            "txpool": "fifo_per_node_mempool",
            "sharding": "deterministic_state_key_sharding",
            "routing": "optme_global_routing",
            "block_producer": "time_or_count_block_producer",
            "consensus": "pbft_style_consensus",
            "network": "localhost_tcp_typed_network",
            "execution": "optme_execution",
            "scheduler": "optme_scheduler",
            "block_executor": "optme_block_executor",
            "state_access": "direct_state_access",
            "state_storage": "persistent_local_state_store",
            "cross_shard": "optme_global_no_relay",
            "commit": "normal_commit",
            "metrics": "runtime_core_metrics",
            "observability": "node_network_consensus_observer",
        },
        plugin_config_overrides={"block_executor": {"worker_count": 4}},
    ),
    "stateless_optme": V5FormalMethod(
        method_id="stateless_optme", display_name="Stateless-OptME", role="baseline",
        plugin_overrides={
            "transaction_admission": "signature_nonce_admission",
            "txpool": "fifo_per_node_mempool",
            "sharding": "deterministic_state_key_sharding",
            "routing": "stateless_optme_routing",
            "block_producer": "time_or_count_block_producer",
            "consensus": "pbft_style_consensus",
            "network": "localhost_tcp_typed_network",
            "execution": "optme_execution",
            "scheduler": "optme_scheduler",
            "block_executor": "stateless_optme_block_executor",
            "state_access": "direct_state_access",
            "state_storage": "optme_partition_state_store",
            "cross_shard": "optme_global_no_relay",
            "commit": "normal_commit",
            "metrics": "runtime_core_metrics",
            "observability": "node_network_consensus_observer",
        },
        plugin_config_overrides={"block_executor": {"worker_count": 4}},
    ),
    "stateful_txallo": V5FormalMethod(
        method_id="stateful_txallo", display_name="TxAllo", role="baseline",
        plugin_overrides={
            "sharding": "txallo_account_sharding",
            "routing": "txallo_routing",
            "execution": "serial_execution_baseline",
            "scheduler": "fifo_serial_scheduler",
            "block_executor": "serial_block_executor",
            "commit": "normal_commit",
        },
        plugin_config_overrides={
            "sharding": {"eta": 2.0, "lambda": 0.0, "epsilon": 0.0, "history_ratio": 0.10, "allocation_mode": "paper_g_ratio_snapshot", "g_cache_enabled": True, "dynamic_a_txallo_runtime": True, "a_epoch_blocks": 15, "g_epoch_multiple": 20, "stateful_paper_replicated_state": True},
            "block_executor": {"worker_count": 1},
        },
    ),
    "stateless_txallo": V5FormalMethod(
        method_id="stateless_txallo", display_name="Stateless-TxAllo", role="baseline",
        plugin_overrides={
            "sharding": "txallo_account_sharding",
            "routing": "stateless_txallo_routing",
            "execution": "serial_execution_baseline",
            "scheduler": "fifo_serial_scheduler",
            "block_executor": "serial_block_executor",
            "commit": "normal_commit",
            "cross_shard": "txallo_no_relay",
        },
        plugin_config_overrides={
            "sharding": {"eta": 2.0, "lambda": 0.0, "epsilon": 0.0, "history_ratio": 0.10, "allocation_mode": "paper_g_ratio_snapshot", "g_cache_enabled": True, "dynamic_a_txallo_runtime": True, "a_epoch_blocks": 15, "g_epoch_multiple": 20},
            "block_executor": {"worker_count": 1},
        },
    ),
}


# MBE_PORYGON_PAPER_REPRO_20260921_V8_REFACTOR: separate family so existing STATELESS_BUILTIN_METHODS tests/semantics remain unchanged.
PORYGON_BUILTIN_METHODS: dict[str, V5FormalMethod] = {
    "stateless_porygon": V5FormalMethod(
        method_id="stateless_porygon",
        display_name="Porygon",
        role="baseline",
        plugin_overrides={
            "transaction_admission": "porygon_access_admission",
            "sharding": "porygon_object_sharding",
            "routing": "porygon_stateless_routing",
            "block_producer": "porygon_transaction_block_producer",
            "execution": "porygon_execution",
            "scheduler": "porygon_pipeline_scheduler",
            "block_executor": "porygon_block_executor",
            "state_access": "porygon_remote_state_access",
            "state_storage": "porygon_partition_state_store",
            "cross_shard": "porygon_cross_shard_coordinator",
            "commit": "normal_commit",
        },
        plugin_config_overrides={
            "block_producer": {"witness_threshold": 1},
            "scheduler": {"execution_committee_count": 3, "pipeline_enabled": True, "cross_batch_witness": True},
            "block_executor": {"worker_count": 4, "execution_committee_count": 3, "pipeline_enabled": True, "cross_batch_witness": True, "require_distributed_esc": True},
        },
    ),
}


# MBE_MT_OBS_PARITY_V1: independent, non-official diagnostics; Full unchanged.
def _mt_obs_parity_v1_variant(method_id: str, name: str, scheduler_id: str) -> V5FormalMethod:
    full = BUILTIN_METHODS["metatrack_latest"]
    plugins = dict(full.plugin_overrides)
    plugins["scheduler"] = scheduler_id
    return full.model_copy(
        deep=True,
        update={
            "method_id": method_id,
            "display_name": name,
            "role": "custom",
            "plugin_overrides": plugins,
        },
    )

MT_OBS_PARITY_V1_METHODS: dict[str, V5FormalMethod] = {
    "metatrack_diag_rr": _mt_obs_parity_v1_variant("metatrack_diag_rr", "诊断：等配置就绪轮次", "ready_round_control_scheduler"),
    "metatrack_diag_hd": _mt_obs_parity_v1_variant("metatrack_diag_hd", "诊断：等配置依赖影响", "dependency_influence_scheduler"),
    # MBE_MT_SLOW_LANE_V1: candidate method parity with Full except scheduler.
    # MBE_MT_WAIT_READY_V1: both use the Full parity helper, no formal Full or four-ablation edits.
    "metatrack_slowstate": _mt_obs_parity_v1_variant("metatrack_slowstate", "就绪驱动双轨（候选）", "metatrack_slow_state_scheduler"),
    "metatrack_waitfifo": _mt_obs_parity_v1_variant("metatrack_waitfifo", "消融：禁止未就绪绕行（FIFO 并行）", "metatrack_wait_fifo_scheduler"),
    # MBE_MT_DUALPRIO_V1: scheduler-only clone of Full, old dyntrack ID retained.
    "metatrack_dualprio": _mt_obs_parity_v1_variant("metatrack_dualprio", "关键前驱＋状态供应优先（候选）", "metatrack_hd_state_scheduler"),
}

# MBE_MT_BLOCKLANE_V1: preserve Full and all official ablations byte-for-byte.
def _mt_blocklane_variant_v1(method_id: str, display: str, no_bypass: bool) -> V5FormalMethod:
    full = BUILTIN_METHODS["metatrack_latest"]
    config = {key: dict(value) for key, value in full.plugin_config_overrides.items()}
    block_config = dict(config.get("block_executor", {}))
    block_config["blocking_lane_candidate_v1"] = True
    block_config["blocking_lane_no_bypass_v1"] = no_bypass
    config["block_executor"] = block_config
    return full.model_copy(deep=True, update={
        "method_id": method_id, "display_name": display, "role": "custom",
        "plugin_overrides": dict(full.plugin_overrides),
        "plugin_config_overrides": config,
    })

MT_BLOCKLANE_V1_METHODS: dict[str, V5FormalMethod] = {
    "metatrack_blocklane": _mt_blocklane_variant_v1("metatrack_blocklane", "Ready/StateReady 阻塞隔离双轨（候选）", False),
    "metatrack_blockfifo": _mt_blocklane_variant_v1("metatrack_blockfifo", "去阻塞绕行（消融·8 Worker）", True),
}

# MBE_MT_LANE_FINAL_V1: isolated parity clones of current Full; no formal ablation modified.
def _mt_lane_final_variant_v1(method_id: str, display_name: str, flag: str) -> V5FormalMethod:
    full = BUILTIN_METHODS["metatrack_latest"]
    config = {key: dict(value) for key, value in full.plugin_config_overrides.items()}
    block_config = dict(config.get("block_executor", {}))
    block_config[flag] = True
    config["block_executor"] = block_config
    return full.model_copy(deep=True, update={
        "method_id": method_id, "display_name": display_name, "role": "custom",
        "plugin_overrides": dict(full.plugin_overrides), "plugin_config_overrides": config,
    })

MT_LANE_FINAL_V1_METHODS = {
    "metatrack_lane_same8": _mt_lane_final_variant_v1("metatrack_lane_same8", "终轮对照：同序统一Ready 8W", "mt_lane_same_order_ready_v1"),
    "metatrack_lane_inherit": _mt_lane_final_variant_v1("metatrack_lane_inherit", "终轮候选：跨轨优先级继承", "mt_lane_inherit_v1"),
}

ALL_BUILTIN_METHODS: dict[str, V5FormalMethod] = {**BUILTIN_METHODS, **LITERATURE_BUILTIN_METHODS, **BATCH_SI_BUILTIN_METHODS, **STATELESS_BUILTIN_METHODS, **CALVIN_BUILTIN_METHODS, **PORYGON_BUILTIN_METHODS, **OPTME_TXALLO_BUILTIN_METHODS, **MT_OBS_PARITY_V1_METHODS, **MT_BLOCKLANE_V1_METHODS, **MT_LANE_FINAL_V1_METHODS}



# MBE_MT_NOCAP_V1: experimental clones. Do not modify registered originals.
for _source, _new_id, _label in (
    ("metatrack_latest", "metatrack_nocap_full", "MetaTrack Full-NoCap"),
    ("metatrack_online_dual", "metatrack_nocap_online", "MetaTrack Online-NoCap"),
):
    if _source not in ALL_BUILTIN_METHODS:
        raise RuntimeError(f"NoCap source method missing: {_source}")
    _original = ALL_BUILTIN_METHODS[_source]
    _configs = {category: dict(items) for category, items in _original.plugin_config_overrides.items()}
    _configs["routing"] = {**_configs.get("routing", {}), "experimental_no_global_capacity_v1": True}
    ALL_BUILTIN_METHODS[_new_id] = _original.model_copy(deep=True, update={
        "method_id": _new_id,
        "display_name": _label,
        "role": "custom",
        "plugin_config_overrides": _configs,
    })


# MT_BOUND_CARD_V1: isolated candidate; official Full and old Online IDs stay immutable.
_bound_full = ALL_BUILTIN_METHODS["metatrack_latest"]
_bound_configs = {k: dict(v) for k, v in _bound_full.plugin_config_overrides.items()}
_bound_configs["routing"] = {**_bound_configs["routing"], "bounded_batch_routing_v1": True}
ALL_BUILTIN_METHODS["metatrack_bound_v1"] = _bound_full.model_copy(deep=True, update={
    "method_id": "metatrack_bound_v1",
    "display_name": "MetaTrack：有界批次分片（micro10）",
    "role": "main",
    "plugin_config_overrides": _bound_configs,
})


# MT_SHADOW_CARD_V1: isolated overhead probe, cloned from existing micro10.
_shadow_source = ALL_BUILTIN_METHODS["metatrack_bound_v1"]
_shadow_configs = {category: dict(items) for category, items in _shadow_source.plugin_config_overrides.items()}
_shadow_configs["routing"] = {**_shadow_configs.get("routing", {}), "shadow_full_probe_v1": True}
ALL_BUILTIN_METHODS["metatrack_shadow_v1"] = _shadow_source.model_copy(deep=True, update={
    "method_id": "metatrack_shadow_v1",
    "display_name": "Shadow Full 在线维护开销探针（仅测量）",
    "role": "main",
    "plugin_config_overrides": _shadow_configs,
})


# MT_LOADISO_V1: REAL decisions. Clone the frozen Bound candidate configuration.
_loadiso_base = ALL_BUILTIN_METHODS["metatrack_bound_v1"]
_loadiso_configs = {category: dict(items) for category, items in _loadiso_base.plugin_config_overrides.items()}
_loadiso_configs["routing"] = {**_loadiso_configs.get("routing", {}), "load_iso_shadow_v1": True}
ALL_BUILTIN_METHODS["metatrack_loadiso_v1"] = _loadiso_base.model_copy(deep=True, update={
    "method_id": "metatrack_loadiso_v1",
    "display_name": "LoadIso：影子负载真实选片（候选）",
    "role": "main",
    "plugin_config_overrides": _loadiso_configs,
})


# MTBRIDGE_FROZEN10K_V1: independent profiles; legacy method IDs untouched.
_MT_FROZEN10K_METHOD_DATA = {'mtf_full10': {'method_id': 'mtf_full10', 'display_name': 'MetaTwine Full（冻结10K）', 'role': 'main', 'plugin_overrides': {'block_executor': 'metatrack_block_executor', 'block_producer': 'metatrack_nl_window_v669', 'commit': 'commutative_hot_update_aggregation', 'consensus': 'pbft_style_consensus', 'cross_shard': 'relay_certificate_protocol', 'execution': 'dual_track_execution', 'metrics': 'runtime_core_metrics', 'network': 'localhost_tcp_typed_network', 'observability': 'node_network_consensus_observer', 'routing': 'metatrack_coaccess_routing', 'scheduler': 'fast_first_scheduler', 'sharding': 'deterministic_state_key_sharding', 'state_access': 'metatrack_local_exact_access', 'state_storage': 'persistent_local_state_store', 'transaction_admission': 'metatrack_strict_admission_v1', 'txpool': 'fifo_per_node_mempool'}, 'plugin_config_overrides': {'block_executor': {'batch_entry_state_prefetch': True, 'batch_remote_writeback': True, 'control_policy': 'declared_access_frontier_v2', 'dependency_closed_consensus': True, 'diagnostic_single_business_execution_v1': False, 'diagnostic_single_business_execution_v28': False, 'diagnostic_unified_ready_v1': False, 'final_version_batch_writeback': True, 'safe_state_fold': True, 'single_final_seal': True, 'version_liveness': True, 'version_liveness_indexed': True, 'worker_count': 8, 'mt_bridge_fanout_v1': True, 'metatrack_durable_proposal_wakeup_v654': True}, 'block_producer': {'block_size': 1000, 'interval_ms': 100}, 'routing': {'control_policy': 'declared_access_frontier_v2', 'incremental_exact_continuity_routing_v65': True, 'micro_batch_size': 100, 'routing_epoch': 0, 'mt_bridge_frozen10k_v1': True}, 'txpool': {'capacity': 10000}}}, 'mtf_noflow10': {'method_id': 'mtf_noflow10', 'display_name': '去依赖感知执行分片（随机）', 'role': 'ablation', 'plugin_overrides': {'block_executor': 'metatrack_block_executor', 'block_producer': 'metatrack_nl_window_v669', 'commit': 'commutative_hot_update_aggregation', 'consensus': 'pbft_style_consensus', 'cross_shard': 'relay_certificate_protocol', 'execution': 'dual_track_execution', 'metrics': 'runtime_core_metrics', 'network': 'localhost_tcp_typed_network', 'observability': 'node_network_consensus_observer', 'routing': 'metatrack_coaccess_routing', 'scheduler': 'fast_first_scheduler', 'sharding': 'deterministic_state_key_sharding', 'state_access': 'metatrack_local_exact_access', 'state_storage': 'persistent_local_state_store', 'transaction_admission': 'metatrack_strict_admission_v1', 'txpool': 'fifo_per_node_mempool'}, 'plugin_config_overrides': {'block_executor': {'batch_entry_state_prefetch': True, 'batch_remote_writeback': True, 'control_policy': 'declared_access_frontier_v2', 'dependency_closed_consensus': True, 'diagnostic_single_business_execution_v1': False, 'diagnostic_single_business_execution_v28': False, 'diagnostic_unified_ready_v1': False, 'final_version_batch_writeback': True, 'safe_state_fold': True, 'single_final_seal': True, 'version_liveness': True, 'version_liveness_indexed': True, 'worker_count': 8, 'mt_bridge_fanout_v1': True, 'metatrack_durable_proposal_wakeup_v654': True}, 'block_producer': {'block_size': 1000, 'interval_ms': 100}, 'routing': {'control_policy': 'declared_access_frontier_v2', 'incremental_exact_continuity_routing_v65': False, 'micro_batch_size': 100, 'routing_epoch': 0, 'ablation_pure_random_v1': True, 'mt_random_seed_v1': 20261116, 'mt_bridge_frozen10k_v1': True}, 'txpool': {'capacity': 10000}}}, 'mtf_nocons10': {'method_id': 'mtf_nocons10', 'display_name': '去共识聚合', 'role': 'ablation', 'plugin_overrides': {'block_executor': 'metatrack_block_executor', 'block_producer': 'time_or_count_block_producer', 'commit': 'commutative_hot_update_aggregation', 'consensus': 'pbft_style_consensus', 'cross_shard': 'relay_certificate_protocol', 'execution': 'dual_track_execution', 'metrics': 'runtime_core_metrics', 'network': 'localhost_tcp_typed_network', 'observability': 'node_network_consensus_observer', 'routing': 'metatrack_coaccess_routing', 'scheduler': 'fast_first_scheduler', 'sharding': 'deterministic_state_key_sharding', 'state_access': 'metatrack_local_exact_access', 'state_storage': 'persistent_local_state_store', 'transaction_admission': 'metatrack_strict_admission_v1', 'txpool': 'fifo_per_node_mempool'}, 'plugin_config_overrides': {'block_executor': {'batch_entry_state_prefetch': True, 'batch_remote_writeback': True, 'control_policy': 'declared_access_frontier_v2', 'dependency_closed_consensus': True, 'diagnostic_single_business_execution_v1': False, 'diagnostic_single_business_execution_v28': False, 'diagnostic_unified_ready_v1': False, 'final_version_batch_writeback': True, 'safe_state_fold': True, 'single_final_seal': True, 'version_liveness': True, 'version_liveness_indexed': True, 'worker_count': 8, 'mt_bridge_fanout_v1': True, 'metatrack_durable_proposal_wakeup_v654': True}, 'block_producer': {'block_size': 1000, 'interval_ms': 100, 'dependency_closed_consensus': False}, 'routing': {'control_policy': 'declared_access_frontier_v2', 'incremental_exact_continuity_routing_v65': True, 'micro_batch_size': 100, 'routing_epoch': 0, 'mt_bridge_frozen10k_v1': True}, 'txpool': {'capacity': 10000}}}, 'mtf_nosup10': {'method_id': 'mtf_nosup10', 'display_name': '去协同状态供应', 'role': 'ablation', 'plugin_overrides': {'block_executor': 'metatrack_block_executor', 'block_producer': 'metatrack_nl_window_v669', 'commit': 'commutative_hot_update_aggregation', 'consensus': 'pbft_style_consensus', 'cross_shard': 'relay_certificate_protocol', 'execution': 'dual_track_execution', 'metrics': 'runtime_core_metrics', 'network': 'localhost_tcp_typed_network', 'observability': 'node_network_consensus_observer', 'routing': 'metatrack_coaccess_routing', 'scheduler': 'fast_first_scheduler', 'sharding': 'deterministic_state_key_sharding', 'state_access': 'metatrack_home_exact_access', 'state_storage': 'persistent_local_state_store', 'transaction_admission': 'metatrack_strict_admission_v1', 'txpool': 'fifo_per_node_mempool'}, 'plugin_config_overrides': {'block_executor': {'batch_entry_state_prefetch': False, 'batch_remote_writeback': False, 'control_policy': 'declared_access_frontier_v2', 'dependency_closed_consensus': True, 'diagnostic_single_business_execution_v1': False, 'diagnostic_single_business_execution_v28': False, 'diagnostic_unified_ready_v1': False, 'final_version_batch_writeback': False, 'safe_state_fold': True, 'single_final_seal': True, 'version_liveness': True, 'version_liveness_indexed': True, 'worker_count': 8, 'ablation_on_demand_state_fetch_v661': True, 'ablation_conservative_home_publish_v1': True, 'mt_bridge_fanout_v1': True, 'metatrack_durable_proposal_wakeup_v654': True}, 'block_producer': {'block_size': 1000, 'interval_ms': 100}, 'routing': {'control_policy': 'declared_access_frontier_v2', 'incremental_exact_continuity_routing_v65': True, 'micro_batch_size': 100, 'routing_epoch': 0, 'mt_bridge_frozen10k_v1': True}, 'txpool': {'capacity': 10000}}}, 'mtf_basic10': {'method_id': 'mtf_basic10', 'display_name': 'AllBasic（唤醒开启）', 'role': 'ablation', 'plugin_overrides': {'block_executor': 'metatrack_block_executor', 'block_producer': 'time_or_count_block_producer', 'commit': 'commutative_hot_update_aggregation', 'consensus': 'pbft_style_consensus', 'cross_shard': 'relay_certificate_protocol', 'execution': 'dual_track_execution', 'metrics': 'runtime_core_metrics', 'network': 'localhost_tcp_typed_network', 'observability': 'node_network_consensus_observer', 'routing': 'metatrack_coaccess_routing', 'scheduler': 'fast_first_scheduler', 'sharding': 'deterministic_state_key_sharding', 'state_access': 'metatrack_home_exact_access', 'state_storage': 'persistent_local_state_store', 'transaction_admission': 'metatrack_strict_admission_v1', 'txpool': 'fifo_per_node_mempool'}, 'plugin_config_overrides': {'block_executor': {'batch_entry_state_prefetch': False, 'batch_remote_writeback': False, 'control_policy': 'declared_access_frontier_v2', 'dependency_closed_consensus': True, 'diagnostic_single_business_execution_v1': False, 'diagnostic_single_business_execution_v28': False, 'diagnostic_unified_ready_v1': False, 'final_version_batch_writeback': False, 'safe_state_fold': True, 'single_final_seal': True, 'version_liveness': True, 'version_liveness_indexed': True, 'worker_count': 8, 'ablation_on_demand_state_fetch_v661': True, 'ablation_conservative_home_publish_v1': True, 'mt_bridge_fanout_v1': True, 'metatrack_durable_proposal_wakeup_v654': True}, 'block_producer': {'block_size': 1000, 'interval_ms': 100, 'dependency_closed_consensus': False}, 'routing': {'control_policy': 'declared_access_frontier_v2', 'incremental_exact_continuity_routing_v65': False, 'micro_batch_size': 100, 'routing_epoch': 0, 'ablation_pure_random_v1': True, 'mt_random_seed_v1': 20261116, 'mt_bridge_frozen10k_v1': True}, 'txpool': {'capacity': 10000}}}, 'mtf_wakeoff10': {'method_id': 'mtf_wakeoff10', 'display_name': 'BasicReference（关闭唤醒）', 'role': 'baseline', 'plugin_overrides': {'block_executor': 'metatrack_block_executor', 'block_producer': 'time_or_count_block_producer', 'commit': 'commutative_hot_update_aggregation', 'consensus': 'pbft_style_consensus', 'cross_shard': 'relay_certificate_protocol', 'execution': 'dual_track_execution', 'metrics': 'runtime_core_metrics', 'network': 'localhost_tcp_typed_network', 'observability': 'node_network_consensus_observer', 'routing': 'metatrack_coaccess_routing', 'scheduler': 'fast_first_scheduler', 'sharding': 'deterministic_state_key_sharding', 'state_access': 'metatrack_home_exact_access', 'state_storage': 'persistent_local_state_store', 'transaction_admission': 'metatrack_strict_admission_v1', 'txpool': 'fifo_per_node_mempool'}, 'plugin_config_overrides': {'block_executor': {'batch_entry_state_prefetch': False, 'batch_remote_writeback': False, 'control_policy': 'declared_access_frontier_v2', 'dependency_closed_consensus': True, 'diagnostic_single_business_execution_v1': False, 'diagnostic_single_business_execution_v28': False, 'diagnostic_unified_ready_v1': False, 'final_version_batch_writeback': False, 'safe_state_fold': True, 'single_final_seal': True, 'version_liveness': True, 'version_liveness_indexed': True, 'worker_count': 8, 'ablation_on_demand_state_fetch_v661': True, 'ablation_conservative_home_publish_v1': True, 'mt_bridge_fanout_v1': True, 'metatrack_durable_proposal_wakeup_v654': False}, 'block_producer': {'block_size': 1000, 'interval_ms': 100, 'dependency_closed_consensus': False}, 'routing': {'control_policy': 'declared_access_frontier_v2', 'incremental_exact_continuity_routing_v65': False, 'micro_batch_size': 100, 'routing_epoch': 0, 'ablation_pure_random_v1': True, 'mt_random_seed_v1': 20261116, 'mt_bridge_frozen10k_v1': True}, 'txpool': {'capacity': 10000}}}}
MT_FROZEN10K_METHOD_IDS = frozenset(_MT_FROZEN10K_METHOD_DATA)
MT_FROZEN10K_ABLATION_IDS = frozenset(_MT_FROZEN10K_METHOD_DATA) - {"mtf_wakeoff10"}
for _mt_id, _mt_body in _MT_FROZEN10K_METHOD_DATA.items():
    if _mt_id in ALL_BUILTIN_METHODS:
        raise RuntimeError("MTBRIDGE_ID_ALREADY_REGISTERED " + _mt_id)
    ALL_BUILTIN_METHODS[_mt_id] = V5FormalMethod(**_mt_body)

# The frozen experiment uses one measured 10K original-window input at a time.
# These dataset IDs are those from actual MTBAS/MTWAK source materialization.
MT_FROZEN10K_SOURCES = {
    "alien_worlds_layered_v2_historical": ("validated_prefix", "5a29e6842cd6d01006b857ef590ee77dceed5b5ea8a4eebd9c2e927bfd348ba9"),
    "dcl_sales_layered_v4": ("contiguous_window", "f690db630e061a15dfab3f2b8a654006bccb010517a8d67379817fdda522474e"),
    "fw_20260908_roles_v2": ("contiguous_window", "033e93f3c65627fc97ee4271da00a9a46d1a1b75de2e170969cd7a28c5852411"),
    "henesys_20250824_v4": ("validated_prefix", "5b7e66f0a2cfbaf85f8738942859f8bf4612994f006382aeabc8ecfe6d8e1d07"),
}
MT_FROZEN10K_DATASET_IDS = frozenset(MT_FROZEN10K_SOURCES)


def _mt_frozen10k_child_guard(plan: V5FormalExperimentPlan, child_spec) -> None:
    if plan.suites != ["ablation_experiment"] and plan.suites != ["comparison_experiment"]:
        raise ValueError("MetaTwine frozen10K only supports ablation or comparison suite")
    if len(plan.suites) != 1:
        raise ValueError("MetaTwine frozen10K requires exactly one suite")
    if plan.worker_count != 8 or child_spec.tx_count != 10000:
        raise ValueError("MetaTwine frozen10K requires 10000 transactions and 8 workers")
    t=child_spec.topology
    if t.nodes != 8 or t.shards != 2 or t.validators_per_shard != 4:
        raise ValueError("MetaTwine frozen10K requires 8 nodes, 2 shards, 4 validators/shard")
    source=child_spec.workload_source
    if (source is None or source.source_type != "dataset" or
        source.dataset_id not in MT_FROZEN10K_DATASET_IDS or
        source.variant_mode != "original_window" or
        source.requested_tx_count != 10000 or source.use_full_dataset or
        source.replay_mode != "max_throughput" or
        source.selection_mode != MT_FROZEN10K_SOURCES.get(source.dataset_id,(None,None))[0] or
        source.source_sha256 != MT_FROZEN10K_SOURCES.get(source.dataset_id,(None,None))[1] or
        source.seed != 11):
        raise ValueError("MetaTwine frozen10K requires the exact validated original 10K window (seed 11 and source SHA)")
    bp=next((sel for sel in child_spec.plugin_selections if sel.category=="block_producer"),None)
    be=next((sel for sel in child_spec.plugin_selections if sel.category=="block_executor"),None)
    routing=next((sel for sel in child_spec.plugin_selections if sel.category=="routing"),None)
    if (bp is None or int(bp.config.get("block_size",0)) != 1000 or
        int(bp.config.get("interval_ms",0)) != 100 or
        be is None or int(be.config.get("worker_count",0)) != 8 or
        routing is None or not routing.config.get("mt_bridge_frozen10k_v1")):
        raise ValueError("MetaTwine frozen10K requires 1000/block, 100 ms, 8 workers and frozen route flag")
    if child_spec.execution_backend != "real_cluster":
        raise ValueError("MetaTwine frozen10K requires real_cluster")

class FormalPlanValidationError(ValueError):
    pass


def validate_child_run_capacity(child_count: int) -> None:
    # Pure capacity guard; scheduler execution semantics remain unchanged.
    if child_count < 1:
        raise FormalPlanValidationError("formal matrix must contain at least one Child Run")
    if child_count > MAX_CHILD_RUNS:
        raise FormalPlanValidationError(
            f"formal matrix exceeds the {MAX_CHILD_RUNS} Child Run limit"
        )


@dataclass(frozen=True)
class ValidatedFormalPlan:
    plan: V5FormalExperimentPlan
    rows: list[dict]


def validate_request(payload: V5FormalRunRequest, *, allow_blocked_rows: bool = False) -> ValidatedFormalPlan:
    if payload.plan.base_spec.v6_management is not None or "v6_delay_events" in payload.plan.base_spec.fault_policy:
        raise FormalPlanValidationError("use V6 scenario.events for dynamic experiments")
    if payload.execution_backend != payload.plan.base_spec.execution_backend:
        raise FormalPlanValidationError("execution_backend must match plan.base_spec.execution_backend")
    if payload.execution_backend != "real_cluster":
        raise FormalPlanValidationError("formal RunGroup execution only supports real_cluster")

    plan = payload.plan.model_copy(deep=True)
    plan.methods = [_verified_method(method) for method in plan.methods]
    if plan.metatwine_runtime is not None and (
        not plan.methods or any(method.method_id not in MT_FROZEN10K_METHOD_IDS for method in plan.methods)
    ):
        raise FormalPlanValidationError("MetaTwine runtime options require frozen10K methods")
    _validate_fault_points(plan)
    _validate_suite_shape(plan)
    rows = expand(plan, payload.execution_backend)
    validate_child_run_capacity(len(rows))

    row_errors: list[str] = []
    for row in rows:
        try:
            child_spec = _spec_for(plan, row)
            if set(method.method_id for method in plan.methods) & MT_FROZEN10K_METHOD_IDS:
                if any(method.method_id not in MT_FROZEN10K_METHOD_IDS for method in plan.methods):
                    raise ValueError("MetaTwine frozen10K methods cannot mix legacy profiles")
                _mt_frozen10k_child_guard(plan, child_spec)
            # MBE_MT_FINAL_SWITCH_V1: fail closed before the Go LoadIso 100/2 gate.
            routing_cfg = row.get("method", {}).get("plugin_config_overrides", {}).get("routing", {})
            if routing_cfg.get("load_iso_shadow_v1") is True:
                if child_spec.topology.shards != 2:
                    raise ValueError("MetaTrack P2 requires exactly 2 execution shards")
                if child_spec.tx_count < 100 or child_spec.tx_count % 100 != 0:
                    raise ValueError("MetaTrack P2 requires positive complete RouteBatch=100 groups")
                if child_spec.workload_source and child_spec.workload_source.use_full_dataset:
                    raise ValueError("MetaTrack P2 requires a fixed validated transaction count; full-dataset auto count is unsupported")
            result = validate(child_spec)
            if not result.valid:
                row["blockers"] = sorted(set(row.get("blockers", []) + result.blockers))
                row["warnings"] = sorted(set(row.get("warnings", []) + result.warnings))
                row["runnable"] = False
        except (ValueError, TypeError) as exc:
            row["blockers"] = sorted(set(row.get("blockers", []) + [str(exc)]))
            row["runnable"] = False
        if row.get("blockers"):
            row_errors.extend(f"{row['child_run_id']}: {message}" for message in row["blockers"])
    if row_errors and not allow_blocked_rows:
        raise FormalPlanValidationError("; ".join(row_errors))
    return ValidatedFormalPlan(plan=plan, rows=rows)


def _verified_method(method: V5FormalMethod) -> V5FormalMethod:
    if method.method_id == CATALOG_DEFAULT_METHOD_ID:
        if method.plugin_overrides:
            raise FormalPlanValidationError("v5_catalog_default must not contain plugin overrides")
        return V5FormalMethod(method_id=CATALOG_DEFAULT_METHOD_ID, display_name="V5 Catalog Default", plugin_overrides={}, role="baseline")
    if method.method_id in ALL_BUILTIN_METHODS:
        expected = ALL_BUILTIN_METHODS[method.method_id]
        if not _builtin_method_payload_matches(method, expected):
            raise FormalPlanValidationError(f"builtin method payload does not match registry: {method.method_id}")
        verified = expected.model_copy(deep=True)
        verified.plugin_config_overrides = {category: dict(config) for category, config in method.plugin_config_overrides.items()}
        return verified
    try:
        saved = get_saved_config(method.method_id)
    except SavedConfigNotFound as exc:
        raise FormalPlanValidationError(f"unknown saved V5 method: {method.method_id}") from exc
    payload = saved.get("payload") if isinstance(saved.get("payload"), dict) else {}
    snapshot = payload.get("compatibility_snapshot") if isinstance(payload.get("compatibility_snapshot"), dict) else {}
    selections = payload.get("plugin_selections")
    if saved.get("config_kind") != "method" or saved.get("validation_status") != "runnable":
        raise FormalPlanValidationError(f"saved method is not runnable: {method.method_id}")
    if payload.get("schema_version") != "v5_plugin_profile_v1" or snapshot.get("valid") is not True or not isinstance(selections, list) or not selections:
        raise FormalPlanValidationError(f"saved method is not a valid V5 plugin profile: {method.method_id}")
    expected: dict[str, str] = {}
    for selection in selections:
        if not isinstance(selection, dict):
            raise FormalPlanValidationError(f"saved method has malformed plugin selection: {method.method_id}")
        category, plugin_id = selection.get("category"), selection.get("plugin_id")
        if not isinstance(category, str) or not category or not isinstance(plugin_id, str) or not plugin_id or category in METHOD_EXCLUDED_CATEGORIES or category in expected:
            raise FormalPlanValidationError(f"saved method has invalid plugin selection: {method.method_id}")
        try:
            manifest = STORE.get(plugin_id)
        except ValueError as exc:
            raise FormalPlanValidationError(f"saved method references unknown plugin: {plugin_id}") from exc
        if manifest.category != category:
            raise FormalPlanValidationError(f"saved method plugin category mismatch: {category}/{plugin_id}")
        expected[category] = manifest.plugin_id
    if "block_executor" not in expected:
        expected["block_executor"] = _default_plugin("block_executor")
    expected_config_overrides = payload.get("plugin_config_overrides") if isinstance(payload.get("plugin_config_overrides"), dict) else {}
    if method.display_name != saved.get("name") or method.plugin_overrides != expected or method.plugin_config_overrides != expected_config_overrides:
        raise FormalPlanValidationError(f"method profile payload does not match saved config: {method.method_id}")
    draft = payload.get("source_composer_draft") if isinstance(payload.get("source_composer_draft"), dict) else {}
    roles = {"main", "baseline", "ablation", "compatibility", "custom"}
    role = draft.get("role") if draft.get("role") in roles else next((tag for tag in saved.get("tags", []) if tag in roles), "custom")
    return V5FormalMethod(method_id=method.method_id, display_name=saved["name"], plugin_overrides=expected, plugin_config_overrides=expected_config_overrides, role=role)


# MBE_PORYGON_UNIFIED_SHARD_V15_BUILTIN_PAYLOAD_PARITY_20260921: empty
# per-category override maps are semantically identical to an omitted override.
# Keep all non-empty builtin method configuration strict.
def _normalized_builtin_config_overrides(value: dict[str, dict]) -> dict[str, dict]:
    return {category: dict(config) for category, config in value.items() if config}


def _builtin_method_payload_matches(method: V5FormalMethod, expected: V5FormalMethod) -> bool:
    return (
        method.display_name == expected.display_name
        and method.plugin_overrides == expected.plugin_overrides
        and _normalized_builtin_config_overrides(method.plugin_config_overrides)
        == _normalized_builtin_config_overrides(expected.plugin_config_overrides)
    )


def _validate_suite_shape(plan: V5FormalExperimentPlan) -> None:
    if not plan.methods:
        raise FormalPlanValidationError("at least one execution method is required")
    if not plan.suites:
        raise FormalPlanValidationError("at least one experiment suite is required")
    method_ids = [method.method_id for method in plan.methods]
    if "metatrack_loadiso_v1" in method_ids and len(method_ids) != 1:
        raise FormalPlanValidationError("LoadIso 候选必须单独运行，不能与其他方法并行启动")
    if "metatrack_shadow_v1" in method_ids and len(method_ids) != 1:
        raise FormalPlanValidationError("Shadow Full 探针必须单独运行，不能与其他方法并行启动")
    if len(set(method_ids)) != len(method_ids):
        raise FormalPlanValidationError("formal methods must be unique")
    for suite in plan.suites:
        # MBE_MT_ONE_METHOD_V1: comparison_experiment accepts one or more methods.
        # Keep the nonempty, uniqueness, and ablation suite guards intact.
        if suite == "ablation_experiment":
            # MBE_METATRACK_MECHPACK_V24_FORMAL_MATRIX
            # MBE_MT3_P0_V1: Full + 3 primary treatments. Legacy exact, dual-track,
            # placement and handoff IDs remain registered for historical parsing
            # and independent diagnostic runs, but not new formal paper suites.
            # The formal state treatment is the conservative Home-supply P1 combination.
            # Old ab_state stays registered for historical comparison/sub-ablation.
            frozen_ids = set(method_ids) & MT_FROZEN10K_METHOD_IDS
            if frozen_ids:
                if set(method_ids) - MT_FROZEN10K_ABLATION_IDS:
                    raise FormalPlanValidationError("frozen MetaTwine cannot mix legacy methods or WakeOff in main ablation")
                if "mtf_full10" not in method_ids:
                    raise FormalPlanValidationError("frozen MetaTwine ablation requires mtf_full10")
            if "metatrack_latest" in method_ids:
                official_metatrack_ids = {
                    "metatrack_latest",
                    "metatrack_ab_flow",
                    "metatrack_ab_supply",
                    "metatrack_ab_cons",
                }
                unexpected_metatrack_methods = sorted(set(method_ids) - official_metatrack_ids)
                if unexpected_metatrack_methods:
                    raise FormalPlanValidationError(
                        "formal MetaTrack ablation_experiment accepts only Full + "
                        "w/o Incremental Sharding + w/o State Supply Combination + w/o Consensus Window; "
                        f"unexpected methods: {unexpected_metatrack_methods}"
                    )
            mains = [method for method in plan.methods if method.role == "main"]
            controls = [method for method in plan.methods if method.role in {"ablation", "baseline"}]
            if len(plan.methods) < 2 or len(mains) != 1 or not controls:
                raise FormalPlanValidationError("ablation_experiment requires one main method and at least one ablation or baseline method")
            if not any(method.method_id != CATALOG_DEFAULT_METHOD_ID for method in mains):
                raise FormalPlanValidationError("ablation_experiment requires a saved main method")
            snapshots = {tuple(sorted(_effective_snapshot(plan, method).items())) for method in plan.methods}
            if len(snapshots) < 2:
                raise FormalPlanValidationError("ablation_experiment methods must differ in plugin selections")
            main_snapshot = _effective_snapshot(plan, mains[0])
            for method in (method for method in plan.methods if method.role in {"ablation", "baseline"}):
                if not _changed_categories(main_snapshot, _effective_snapshot(plan, method)):
                    raise FormalPlanValidationError("each ablation or baseline method must differ from the main method")
        if suite == "workload_sensitivity" and len(plan.workload_points) < 2:
            raise FormalPlanValidationError("workload_sensitivity requires at least two workload points")
        if suite == "topology_scaling" and len(plan.topology_points) < 2:
            raise FormalPlanValidationError("topology_scaling requires at least two topology points")
        if suite == "fault_recovery_experiment":
            if len(plan.fault_points) < 2:
                raise FormalPlanValidationError("fault_recovery_experiment requires at least two fault points")
            if not any(str(point.get("mode", "disabled")) == "disabled" for point in plan.fault_points):
                raise FormalPlanValidationError("fault_recovery_experiment requires a disabled baseline fault point")


def _effective_snapshot(plan: V5FormalExperimentPlan, method: V5FormalMethod) -> dict[str, str]:
    snapshot: dict[str, str] = {}
    for selection in plan.base_spec.plugin_selections:
        if selection.category in METHOD_EXCLUDED_CATEGORIES:
            continue
        plugin_id = method.plugin_overrides.get(selection.category, selection.plugin_id)
        manifest = STORE.get(plugin_id)
        config = dict(manifest.default_config)
        if plugin_id == selection.plugin_id:
            config |= dict(selection.config)
        config |= dict(method.plugin_config_overrides.get(selection.category, {}))
        snapshot[selection.category] = json.dumps(
            {"plugin_id": manifest.plugin_id, "config": config},
            sort_keys=True,
            separators=(",", ":"),
            default=str,
        )
    return snapshot


def _changed_categories(left: dict[str, str], right: dict[str, str]) -> list[str]:
    return sorted(category for category in sorted(set(left) | set(right)) if left.get(category) != right.get(category))


def _default_plugin(category: str) -> str:
    return next(item.plugin_id for item in STORE.list() if item.category == category and item.implementation_status == "implemented")


_FAULT_FIELDS = {
    "disabled": {"mode"},
    "delay_only": {"mode", "delay_ms"},
    "network_drop": {"mode", "delay_ms", "drop_rate", "drop_message_types", "drop_every"},
}


def _validate_fault_points(plan: V5FormalExperimentPlan) -> None:
    for point in plan.fault_points:
        if not isinstance(point, dict):
            raise FormalPlanValidationError("fault point must be an object")
        mode = point.get("mode")
        if mode not in _FAULT_FIELDS:
            if mode in {"kill_node", "restart_node"}:
                raise FormalPlanValidationError(f"{mode} is not connected to the V5 real_cluster node lifecycle and cannot run as a formal experiment")
            raise FormalPlanValidationError("fault point has an unsupported mode")
        if set(point) - _FAULT_FIELDS[mode]:
            raise FormalPlanValidationError(f"fault point fields do not match mode {mode}")
        if "drop_every" in point:
            raise FormalPlanValidationError("drop_every is not consumed by the V5 Runtime; use drop_rate")
        for key in {"delay_ms"} & set(point):
            value = point[key]
            if isinstance(value, bool) or not isinstance(value, int) or value < 0 or (key == "delay_ms" and value > 1000):
                raise FormalPlanValidationError(f"fault point {key} must be an in-range integer")
        if "drop_rate" in point:
            value = point["drop_rate"]
            if isinstance(value, bool) or not isinstance(value, Real) or not 0 < value <= 1:
                raise FormalPlanValidationError("fault point drop_rate must be greater than 0 and at most 1")
        if mode == "delay_only" and "delay_ms" not in point:
            raise FormalPlanValidationError("delay_only requires delay_ms")
        if mode == "network_drop" and "drop_rate" not in point:
            raise FormalPlanValidationError("network_drop requires drop_rate")
