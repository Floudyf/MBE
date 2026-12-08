from __future__ import annotations

from typing import Any, Literal

from pydantic import BaseModel, Field, SerializerFunctionWrapHandler, model_serializer, model_validator

from backend.app.models.v5_plugin import V5Backend
from backend.app.models.v6_scenario import V6ManagementPlan


class V5PluginSelection(BaseModel):
    category: str
    plugin_id: str
    config: dict[str, Any] = Field(default_factory=dict)


class V5Topology(BaseModel):
    nodes: int = Field(ge=1, le=64)
    shards: int = Field(ge=1, le=64)
    validators_per_shard: int = Field(ge=1, le=64)


class V5WorkloadSourceSpec(BaseModel):
    """Run-level workload source. Method profiles never own workload data."""
    schema_version: Literal["mbe_workload_source_v1"] = "mbe_workload_source_v1"
    source_type: Literal["synthetic", "dataset"] = "synthetic"
    plugin_id: Literal["deterministic_signed_synthetic", "canonical_trace_replay"] = "deterministic_signed_synthetic"
    dataset_id: str | None = None
    variant_mode: str | None = None
    variant_id: str | None = None
    requested_tx_count: int = Field(ge=1, le=1_000_000)
    use_full_dataset: bool = False
    seed: int
    selection_mode: Literal["contiguous_window", "validated_prefix"] = "contiguous_window"
    replay_mode: Literal["max_throughput", "fixed_rate"] = "max_throughput"
    target_submission_tps: int | None = Field(default=None, ge=1, le=1_000_000)
    skew_axis: str | None = None
    target_alpha: float | None = None
    materialized_id: str | None = None
    source_sha256: str | None = None
    variant_parameters: dict[str, str | int | float | bool] = Field(default_factory=dict)

    @model_validator(mode="after")
    def _validate_dataset_shape(self) -> "V5WorkloadSourceSpec":
        if self.replay_mode == "fixed_rate" and self.target_submission_tps is None:
            raise ValueError("fixed_rate workload_source requires target_submission_tps")
        if self.replay_mode == "max_throughput" and self.target_submission_tps is not None:
            raise ValueError("max_throughput workload_source must not carry target_submission_tps")
        if self.source_type == "synthetic":
            if self.plugin_id != "deterministic_signed_synthetic":
                raise ValueError("synthetic workload_source requires deterministic_signed_synthetic")
            if self.dataset_id or self.source_sha256:
                raise ValueError("synthetic workload_source must not carry dataset provenance")
            if self.target_alpha is not None:
                raise ValueError("synthetic workload_source must not carry target_alpha")
            return self
        if self.plugin_id != "canonical_trace_replay" or not self.dataset_id or not self.source_sha256:
            raise ValueError("dataset workload_source requires dataset_id, source_sha256, and canonical_trace_replay")
        if self.variant_mode is None:
            self.variant_mode = "original_window"
        if not self.variant_mode or not self.variant_mode.strip():
            raise ValueError("dataset workload_source requires variant_mode")
        if self.variant_mode == "original_window" and self.target_alpha is not None:
            raise ValueError("original_window workload_source does not allow target_alpha")
        if self.variant_mode in {"contract_zipf", "key_zipf"} and self.target_alpha is None:
            raise ValueError("derived workload_source requires target_alpha")
        if self.variant_mode in {"contract_zipf", "key_zipf"} and self.target_alpha not in {0.0, 0.2, 0.4, 0.6, 0.8, 1.0, 1.2, 1.4}:
            raise ValueError("derived workload_source target_alpha is not supported")
        if self.variant_mode in {"contract_zipf", "key_zipf"} and not self.skew_axis:
            raise ValueError("derived workload_source requires skew_axis")
        if self.selection_mode == "validated_prefix" and self.variant_mode != "original_window" and not self.variant_parameters:
            raise ValueError("parameterized validated_prefix workload_source requires variant_parameters")
        if self.use_full_dataset and self.requested_tx_count < 1:
            raise ValueError("full dataset workload_source requires a positive requested_tx_count mirror")
        return self


class V5ExperimentSpec(BaseModel):
    schema_version: Literal["v5_experiment_spec_v1"] = "v5_experiment_spec_v1"
    name: str = Field(default="v5_real_cluster_validation", min_length=1, max_length=160)
    execution_backend: V5Backend = "preview"
    plugin_selections: list[V5PluginSelection]
    topology: V5Topology
    tx_count: int = Field(default=1000, ge=1, le=1_000_000)
    seed: int = 1
    workload_source: V5WorkloadSourceSpec | None = None
    duration_ms: int = Field(default=5000, ge=1000, le=3600000)
    fault_policy: dict[str, Any] = Field(default_factory=lambda: {"mode": "disabled"})
    requested_metrics: list[str] = Field(default_factory=list)
    saved_config_id: str | None = None
    formal_plan_config_id: str | None = None
    method_config_id: str | None = None
    source_composer_draft: dict[str, Any] = Field(default_factory=dict)
    v6_management: V6ManagementPlan | None = None

    @model_serializer(mode="wrap")
    def _legacy_compatible_dump(self, serialize: SerializerFunctionWrapHandler):
        out = serialize(self)
        if self.v6_management is None:
            out.pop("v6_management", None)
        return out

    @model_validator(mode="after")
    def _normalize_workload_source(self) -> "V5ExperimentSpec":
        if self.workload_source is None:
            self.workload_source = V5WorkloadSourceSpec(requested_tx_count=self.tx_count, seed=self.seed)
        if self.workload_source.requested_tx_count != self.tx_count or self.workload_source.seed != self.seed:
            raise ValueError("top-level tx_count and seed must match workload_source compatibility mirrors")
        return self


class V5CompatibilityResult(BaseModel):
    valid: bool
    blockers: list[str] = Field(default_factory=list)
    warnings: list[str] = Field(default_factory=list)
    resolved_plugins: list[V5PluginSelection] = Field(default_factory=list)
    resource_estimate: dict[str, Any] = Field(default_factory=dict)
