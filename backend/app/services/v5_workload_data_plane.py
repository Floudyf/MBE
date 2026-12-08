"""Streaming, deterministic V5 workload data-plane primitives.

This module deliberately has no FastAPI or scheduler dependency.  It keeps the
raw dataset read-only and publishes only completed, content-addressed cache
directories.
"""
from __future__ import annotations

import gzip
import hashlib
import json
import math
import os
import shutil
import tempfile
import threading
from collections import Counter
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any, Literal, Iterator

from pydantic import BaseModel, Field, model_validator

from backend.app.core.paths import ROOT, WORKLOAD_CACHE_ROOT
from backend.app.services.workload_adapters.base import SourceValidationSummary
from backend.app.services.workload_adapters.registry import get_adapter

# 100 is the bounded four-method smoke tier retained by the V5 data-plane
# acceptance evidence.  It exercises the real dataset-derived path without
# silently falling back to synthetic workload generation.
SUPPORTED_COUNTS = frozenset({100, 1_000, 10_000, 50_000, 100_000, 250_000, 1_000_000})
SUPPORTED_ALPHAS = frozenset({0.0, 0.2, 0.4, 0.6, 0.8, 1.0, 1.2, 1.4})
GENERATOR_VERSION = "v5_workload_data_plane_v4_universal_access_list"
SELECTOR_VERSION = "universal_selector_v1"
BASE_WINDOW_POLICY_FIELD = "base_window_policy"
V6_ZIPF_MATCHED_WINDOW_POLICY = "mbe_v6_zipf_matched_window_v1"
MAX_JSONL_RECORD_BYTES = 1024 * 1024
MANIFEST_ROOT = ROOT / "data" / "workloads" / "manifests"

_SOURCE_IDENTITY_CACHE_LOCK = threading.Lock()
_SOURCE_IDENTITY_CACHE: dict[tuple[str, int, int, str], str] = {}


class WorkloadDataError(ValueError):
    pass


class _HashingSink:
    def __init__(self) -> None:
        self.digest = hashlib.sha256()

    def write(self, data: bytes) -> int:
        self.digest.update(data)
        return len(data)

    def flush(self) -> None:
        return None


class DatasetSummaryDTO(BaseModel):
    schema_version: Literal["mbe_dataset_registry_item_v2"] = "mbe_dataset_registry_item_v2"
    dataset_id: str
    display_name: str
    description: str
    source_platform: str
    source_chain: str
    truth_label: str
    row_count: int
    operation_counts: dict[str, int]
    category_counts: dict[str, int] = Field(default_factory=dict)
    source_sha256: str
    source_layout: str = "single_file"
    supported_variants: list[str] = Field(default_factory=list)
    variant_definitions: list[dict[str, Any]] = Field(default_factory=list)
    supported_tx_counts: list[int] = Field(default_factory=list)
    allow_full_dataset: bool = True
    supported_skew_axes: list[str] = Field(default_factory=list)
    default_skew_axis: str | None = None
    available: bool
    selectable: bool
    validation_status: str
    blockers: list[str] = Field(default_factory=list)
    warnings: list[str] = Field(default_factory=list)

class DatasetDetailDTO(DatasetSummaryDTO):
    source_platform: str
    source_chain: str
    dataset_type: str
    included_categories: list[str]
    excluded_categories: list[str]
    unique_source_tx_hash_count: int
    time_start_ms: int
    time_end_ms: int
    verification_method: str
    verification_sample_count: int
    verification_results: str
    usage_note: str
    generator_version: str
    variants: list[dict[str, Any]]
    adapter_id: str
    supported_variants: list[str]
    supported_skew_axes: list[str]
    default_skew_axis: str | None = None


class WorkloadPreviewRequest(BaseModel):
    schema_version: Literal["mbe_workload_source_v1"] = "mbe_workload_source_v1"
    source_type: Literal["synthetic", "dataset"]
    plugin_id: Literal["deterministic_signed_synthetic", "canonical_trace_replay"]
    dataset_id: str | None = None
    requested_tx_count: int = Field(ge=1, le=1_000_000)
    seed: int
    variant_mode: str | None = None
    selection_mode: Literal["contiguous_window", "validated_prefix"] = "contiguous_window"
    replay_mode: Literal["max_throughput", "fixed_rate"] = "max_throughput"
    target_submission_tps: int | None = Field(default=None, ge=1, le=1_000_000)
    target_alpha: float | None = None
    skew_axis: str | None = None
    variant_parameters: dict[str, str | int | float | bool] = Field(default_factory=dict)
    use_full_dataset: bool = False
    source_sha256: str | None = None

    @model_validator(mode="after")
    def _validate_replay_pacing(self) -> "WorkloadPreviewRequest":
        if self.replay_mode == "fixed_rate" and self.target_submission_tps is None:
            raise ValueError("fixed_rate workload preview requires target_submission_tps")
        if self.replay_mode == "max_throughput" and self.target_submission_tps is not None:
            raise ValueError("max_throughput workload preview must not carry target_submission_tps")
        return self


class WorkloadPreviewDTO(BaseModel):
    schema_version: Literal["mbe_workload_preview_v1"] = "mbe_workload_preview_v1"
    source_type: str
    plugin_id: str
    dataset_id: str | None = None
    tx_count: int
    dataset_summary: dict[str, Any] | None = None
    selected_window_preview: dict[str, Any] = Field(default_factory=dict)
    selected_time_range: dict[str, int | None]
    operation_counts: dict[str, int]
    category_counts: dict[str, int] = Field(default_factory=dict)
    natural_skew: dict[str, Any]
    derived_skew: dict[str, Any]
    expected_cross_shard: dict[str, Any]
    shard_distribution: dict[str, int]
    materialization_cache_status: dict[str, Any]
    blockers: list[str]
    warnings: list[str]


class WorkloadMaterializeDTO(BaseModel):
    schema_version: Literal["mbe_workload_materialization_v2"] = "mbe_workload_materialization_v2"
    dataset_id: str
    materialized_id: str
    variant_id: str
    variant_mode: str
    selection_mode: str
    variant_parameters: dict[str, str | int | float | bool] = Field(default_factory=dict)
    truth_label: str
    materialized_relative_path: str
    canonical_relative_path: str
    source_sha256: str
    source_file_sha256: str | None = None
    canonical_sha256: str
    materialized_sha256: str
    requested_tx_count: int
    actual_tx_count: int
    seed: int
    target_alpha: float | None = None
    cache_hit: bool
    no_fallback: bool = True
    summary: dict[str, Any]

@dataclass(frozen=True)
class CsvValidationSummary:
    source_sha256: str
    row_count: int
    unique_source_tx_hash_count: int
    time_start_ms: int
    time_end_ms: int
    operation_counts: dict[str, int]

    @property
    def category_counts(self) -> dict[str, int]:
        return self.operation_counts


def load_manifests() -> list[dict[str, Any]]:
    manifests = []
    if not MANIFEST_ROOT.is_dir():
        return manifests
    for path in sorted(MANIFEST_ROOT.glob("*.json")):
        manifests.append(json.loads(path.read_text(encoding="utf-8")))
    return manifests


def load_manifest(dataset_id: str) -> dict[str, Any]:
    for manifest in load_manifests():
        if manifest.get("dataset_id") == dataset_id:
            return manifest
    raise WorkloadDataError("unknown dataset")


def _safe_repo_path(relative_path: str, *, base: Path | None = None) -> Path:
    rel = str(relative_path or "").replace("\\", "/").strip()
    candidate = Path(rel)
    if not rel or candidate.is_absolute() or ".." in candidate.parts:
        raise WorkloadDataError("dataset manifest has unsafe local path")
    return (base or ROOT) / candidate


def _source_layout(manifest: dict[str, Any]) -> str:
    return str(manifest.get("source_layout") or "single_file")


def _variant_definitions(manifest: dict[str, Any]) -> list[dict[str, Any]]:
    definitions = list(manifest.get("variant_definitions") or [])
    if definitions:
        return definitions
    axes = list(manifest.get("supported_skew_axes") or [])
    result: list[dict[str, Any]] = []
    for mode in list(manifest.get("supported_variants") or ["original_window"]):
        result.append({
            "variant_mode": mode,
            "display_name": mode,
            "kind": "derived" if mode in {"contract_zipf", "key_zipf"} else "original",
            "selection_mode": "contiguous_window",
            "parameters": ([
                {"name": "skew_axis", "label": "偏斜轴", "type": "enum", "options": axes, "default": manifest.get("default_skew_axis") or (axes[0] if axes else None)},
                {"name": "target_alpha", "label": "偏斜度 alpha", "type": "number_enum", "options": sorted(SUPPORTED_ALPHAS), "default": 1.0},
            ] if mode in {"contract_zipf", "key_zipf"} else []),
        })
    return result


def _variant_definition(manifest: dict[str, Any], variant_mode: str) -> dict[str, Any]:
    for definition in _variant_definitions(manifest):
        if definition.get("variant_mode") == variant_mode:
            return definition
    raise WorkloadDataError("variant_mode is not supported by dataset")


def _validate_base_window_policy(parameters: dict[str, Any], variant_mode: str, selection_mode: str) -> None:
    if BASE_WINDOW_POLICY_FIELD not in parameters:
        return
    if parameters[BASE_WINDOW_POLICY_FIELD] != V6_ZIPF_MATCHED_WINDOW_POLICY:
        raise WorkloadDataError("unsupported base window policy")
    if not _is_derived_variant(variant_mode) or selection_mode != "contiguous_window":
        raise WorkloadDataError("matched base windows require contiguous Zipf-derived replay")


def _normalize_variant_parameters(request: WorkloadPreviewRequest, definition: dict[str, Any]) -> dict[str, str | int | float | bool]:
    values: dict[str, str | int | float | bool] = dict(request.variant_parameters)
    if request.skew_axis is not None:
        values.setdefault("skew_axis", request.skew_axis)
    if request.target_alpha is not None:
        values.setdefault("target_alpha", request.target_alpha)
    fields = list(definition.get("parameters") or [])
    allowed_names = {str(field.get("name") or "") for field in fields if field.get("name")}
    _validate_base_window_policy(
        values, str(definition["variant_mode"]), str(definition.get("selection_mode") or request.selection_mode)
    )
    allowed_names.add(BASE_WINDOW_POLICY_FIELD)
    unknown = sorted(set(values) - allowed_names)
    if unknown:
        raise WorkloadDataError("unknown variant parameter(s): " + ", ".join(unknown))
    for field in fields:
        name = str(field.get("name") or "")
        if not name:
            continue
        if name not in values and field.get("default") is not None:
            values[name] = field["default"]
        if field.get("required", True) and name not in values:
            raise WorkloadDataError(f"variant parameter {name} is required")
        if name not in values:
            continue
        options = field.get("options")
        if options is not None and values[name] not in options:
            # JSON may decode integral theta values as int while the request uses float.
            if not any(str(item) == str(values[name]) for item in options):
                raise WorkloadDataError(f"variant parameter {name} is not supported")
    return values


def _match_variant_value(left: Any, right: Any) -> bool:
    if isinstance(left, (int, float)) or isinstance(right, (int, float)):
        try:
            return abs(float(left) - float(right)) < 1e-12
        except (TypeError, ValueError):
            pass
    return str(left) == str(right)


def _axie_prefix_audit_entry(*, requested_tx_count: int, parameters: dict[str, Any]) -> dict[str, Any]:
    """Return the builder-side prefix audit for the controlled Axie family.

    The installed dataset manifest intentionally carries only the stable selection
    contract.  The builder's prefix_variant_index.json carries measured statistics
    for the exact selected prefix.  Keep the manifest authoritative for file
    selection, then merge only audit/measurement fields from the index.
    """
    audit_path = (
        ROOT
        / "dataset"
        / "Axie_Infinity"
        / "axie_controlled_account_skew_v1"
        / "prefix_variant_index.json"
    )
    if not audit_path.is_file():
        return {}
    try:
        payload = json.loads(audit_path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return {}
    for candidate in payload.get("variants") or []:
        if int(candidate.get("tx_count") or candidate.get("prefix_record_count") or 0) != requested_tx_count:
            continue
        if all(_match_variant_value(candidate.get(name), value) for name, value in parameters.items()):
            return dict(candidate)
    return {}


def _resolve_family_entry(manifest: dict[str, Any], *, requested_tx_count: int, parameters: dict[str, Any]) -> dict[str, Any]:
    for entry in manifest.get("prefix_variants") or []:
        if int(entry.get("tx_count") or entry.get("prefix_record_count") or 0) != requested_tx_count:
            continue
        if not all(_match_variant_value(entry.get(name), value) for name, value in parameters.items()):
            continue
        resolved = dict(entry)
        if str(manifest.get("adapter_id") or "") == "axie_controlled_rmw_v1":
            audit = _axie_prefix_audit_entry(
                requested_tx_count=requested_tx_count,
                parameters=parameters,
            )
            # Selection/file identity remains manifest-controlled.  Merge only
            # builder audit fields so measured theta values cannot redirect the
            # workload source selected by the reviewed manifest.
            for key in (
                "measured_account_write_theta",
                "measured_account_access_theta",
                "measured_read_ratio",
                "measured_write_ratio",
                "account_write_hhi",
                "account_write_top1_share",
                "account_write_top10_share",
                "account_write_top100_share",
                "unique_state_keys_per_tx",
                "theta_axis",
            ):
                if resolved.get(key) is None and audit.get(key) is not None:
                    resolved[key] = audit[key]
        return resolved
    raise WorkloadDataError("requested dataset variant/prefix is not present in the manifest")


def resolve_dataset_source(manifest: dict[str, Any], request: WorkloadPreviewRequest) -> tuple[Path, dict[str, Any], dict[str, Any], dict[str, Any]]:
    variant_mode = request.variant_mode or "original_window"
    definition = _variant_definition(manifest, variant_mode)
    parameters = _normalize_variant_parameters(request, definition)
    if _source_layout(manifest) == "single_file":
        path = raw_source_path(manifest)
        selected_manifest = dict(manifest)
        return path, selected_manifest, definition, {"variant_parameters": parameters}
    if BASE_WINDOW_POLICY_FIELD in parameters:
        raise WorkloadDataError("matched base windows require one canonical source file")
    if _source_layout(manifest) != "variant_file_family":
        raise WorkloadDataError("unsupported dataset source_layout")
    root = _safe_repo_path(str(manifest.get("local_raw_relative_path") or ""))
    entry = _resolve_family_entry(manifest, requested_tx_count=request.requested_tx_count, parameters=parameters)
    relative = str(entry.get("master_file") or "")
    path = _safe_repo_path(relative, base=root)
    selected_manifest = dict(manifest)
    selected_manifest["source_sha256"] = str(entry.get("master_file_sha256") or "")
    selected_manifest["row_count"] = int(entry.get("master_record_count") or 10_000)
    selected_manifest["selected_family_entry"] = entry
    return path, selected_manifest, definition, {"variant_parameters": parameters, "prefix_audit": entry}


def raw_source_path(manifest: dict[str, Any]) -> Path:
    return _safe_repo_path(str(manifest.get("local_raw_relative_path") or ""))

def adapter_for_manifest(manifest: dict[str, Any]):
    adapter_id = str(manifest.get("adapter_id") or "decentraland_sales_v1")
    try:
        return get_adapter(adapter_id)
    except ValueError as exc:
        raise WorkloadDataError(str(exc)) from exc


def dataset_status(manifest: dict[str, Any]) -> tuple[bool, str, list[str], CsvValidationSummary | None]:
    blockers: list[str] = []
    layout = _source_layout(manifest)
    if layout == "single_file":
        path = raw_source_path(manifest)
        if not path.is_file():
            return False, "unavailable", ["full dataset source is not present in this checkout"], None
        expected_size = int(manifest.get("source_size_bytes") or 0)
        if expected_size and path.stat().st_size != expected_size:
            return False, "invalid", ["source file size does not match manifest"], None
        if manifest.get("catalog_validation") == "full":
            try:
                summary = _csv_summary(adapter_for_manifest(manifest).validate_source(path, manifest, expected_sha256=manifest.get("source_sha256") or None))
            except (WorkloadDataError, ValueError) as exc:
                return False, "invalid", [str(exc)], None
            if manifest.get("row_count") and int(manifest["row_count"]) != summary.row_count:
                blockers.append("manifest row_count does not match source")
            return not blockers, "valid" if not blockers else "invalid", blockers, summary
        return True, "present_unvalidated", [], None
    if layout == "variant_file_family":
        root = raw_source_path(manifest)
        if not root.is_dir():
            return False, "unavailable", ["dataset family directory is not present in this checkout"], None
        missing: list[str] = []
        seen: set[str] = set()
        for entry in manifest.get("prefix_variants") or []:
            relative = str(entry.get("master_file") or "")
            if not relative or relative in seen:
                continue
            seen.add(relative)
            if not _safe_repo_path(relative, base=root).is_file():
                missing.append(relative)
                if len(missing) >= 3:
                    break
        if missing:
            return False, "unavailable", ["missing dataset family files: " + ", ".join(missing)], None
        if not seen:
            return False, "invalid", ["dataset family manifest contains no physical files"], None
        return True, "present_unvalidated", [], None
    return False, "invalid", ["unsupported dataset source_layout"], None

def dataset_summary(manifest: dict[str, Any]) -> DatasetSummaryDTO:
    available, status, blockers, _ = dataset_status(manifest)
    operations = dict(manifest.get("operation_counts") or manifest.get("category_counts") or {})
    definitions = _variant_definitions(manifest)
    # MT_COUNT_UI_V1: never advertise a count beyond the manifest's declared total.
    total_rows = int(manifest.get("row_count") or 0)
    counts = sorted({int(item) for item in manifest.get("supported_tx_counts") or supported_workload_counts()
                     if int(item) > 0 and int(item) <= total_rows
                     and (manifest.get("allow_full_dataset", True) or int(item) < total_rows)})
    warnings = list(manifest.get("warnings") or [])
    if status == "present_unvalidated":
        warnings.append("catalog checks file presence/size; full hash and schema validation runs before materialization")
    return DatasetSummaryDTO(
        dataset_id=manifest["dataset_id"],
        display_name=manifest.get("display_name", manifest["dataset_id"]),
        description=manifest.get("description", ""),
        source_platform=manifest.get("source_platform", ""),
        source_chain=manifest.get("source_chain", ""),
        truth_label=manifest.get("truth_label", "real_observed"),
        row_count=int(manifest.get("row_count") or 0),
        operation_counts=operations,
        category_counts=operations,
        source_sha256=str(manifest.get("source_sha256") or ""),
        source_layout=_source_layout(manifest),
        supported_variants=[str(item.get("variant_mode")) for item in definitions],
        variant_definitions=definitions,
        supported_tx_counts=counts,
        allow_full_dataset=bool(manifest.get("allow_full_dataset", True)),
        supported_skew_axes=list(manifest.get("supported_skew_axes") or []),
        default_skew_axis=manifest.get("default_skew_axis"),
        available=available,
        selectable=available and status in {"valid", "present_unvalidated"},
        validation_status=status,
        blockers=blockers,
        warnings=warnings,
    )

def dataset_detail(dataset_id: str) -> DatasetDetailDTO:
    manifest = load_manifest(dataset_id)
    summary = dataset_summary(manifest)
    variants = _variant_definitions(manifest)
    return DatasetDetailDTO(
        **summary.model_dump(),
        dataset_type=manifest.get("dataset_type", ""),
        included_categories=list(manifest.get("included_categories") or []),
        excluded_categories=list(manifest.get("excluded_categories") or []),
        unique_source_tx_hash_count=int(manifest.get("unique_source_tx_hash_count") or 0),
        time_start_ms=int(manifest.get("time_start_ms") or 0),
        time_end_ms=int(manifest.get("time_end_ms") or 0),
        verification_method=manifest.get("verification_method", ""),
        verification_sample_count=int(manifest.get("verification_sample_count") or 0),
        verification_results=manifest.get("verification_results", ""),
        usage_note=manifest.get("usage_note", ""),
        generator_version=manifest.get("generator_version", GENERATOR_VERSION),
        variants=variants,
        adapter_id=str(manifest.get("adapter_id") or "decentraland_sales_v1"),
    )

def preview_workload(request: WorkloadPreviewRequest, *, shards: int = 4) -> WorkloadPreviewDTO:
    if request.source_type == "synthetic":
        return WorkloadPreviewDTO(
            source_type="synthetic", plugin_id="deterministic_signed_synthetic", tx_count=request.requested_tx_count,
            selected_window_preview={"requested_tx_count": request.requested_tx_count, "actual_selected_count": request.requested_tx_count, "selection_digest": None},
            selected_time_range={"start_ms": None, "end_ms": None}, operation_counts={"synthetic": request.requested_tx_count}, category_counts={"synthetic": request.requested_tx_count},
            natural_skew={}, derived_skew={}, expected_cross_shard={"count": None, "ratio": None, "source": "synthetic_config"},
            shard_distribution={f"s{i}": 0 for i in range(max(1, shards))}, materialization_cache_status={"required": False, "cache_hit": None}, blockers=[], warnings=[],
        )
    blockers: list[str] = []
    warnings: list[str] = []
    manifest: dict[str, Any] = {}
    detail: DatasetDetailDTO | None = None
    selected_window_preview: dict[str, Any] = {}
    operation_counts: dict[str, int] = {}
    derived_skew: dict[str, Any] = {}
    tx_count = request.requested_tx_count
    try:
        manifest = load_manifest(request.dataset_id or "")
        detail = dataset_detail(manifest["dataset_id"])
        if request.plugin_id != "canonical_trace_replay":
            raise WorkloadDataError("dataset workload requires canonical_trace_replay")
        if request.source_sha256 and request.source_sha256.lower() != str(manifest.get("source_sha256") or "").lower():
            raise WorkloadDataError("workload_source source_sha256 does not match manifest")
        if not detail.selectable:
            raise WorkloadDataError("; ".join(detail.blockers or ["dataset is not selectable"]))
        definition = _variant_definition(manifest, request.variant_mode or "original_window")
        if request.use_full_dataset:
            if not manifest.get("allow_full_dataset", True):
                raise WorkloadDataError("full dataset mode is not supported")
            tx_count = int(manifest.get("row_count") or 0)
        total_rows = int(manifest.get("row_count") or 0)
        supported_counts = {int(item) for item in manifest.get("supported_tx_counts") or supported_workload_counts()
                            if 0 < int(item) <= total_rows
                            and (manifest.get("allow_full_dataset", True) or int(item) < total_rows)}
        if not request.use_full_dataset and tx_count not in supported_counts:
            raise WorkloadDataError(f"requested tx count {tx_count} is not supported; dataset total is {total_rows}")
        path, selected_manifest, definition, resolved = resolve_dataset_source(manifest, request.model_copy(update={"requested_tx_count": tx_count}))
        parameters = dict(resolved.get("variant_parameters") or {})
        selected_window_preview = _selection_preview_from_source(
            path, selected_manifest, requested_tx_count=tx_count, seed=request.seed,
            variant_mode=str(definition["variant_mode"]), target_alpha=float(parameters["target_alpha"]) if "target_alpha" in parameters else request.target_alpha,
            skew_axis=str(parameters["skew_axis"]) if "skew_axis" in parameters else request.skew_axis,
            shards=shards, selection_mode=str(definition.get("selection_mode") or request.selection_mode),
            supported_counts=supported_counts, variant_parameters=parameters,
        )
        audit = resolved.get("prefix_audit")
        if audit:
            selected_window_preview["validated_prefix_audit"] = audit
            target_account_write_theta = audit.get("target_account_write_theta")
            if target_account_write_theta is None and str(manifest.get("adapter_id") or "") != "alien_worlds_layered_v2":
                target_account_write_theta = parameters.get("target_theta")
            measured_account_write_theta = audit.get("measured_account_write_theta")
            measured_account_touch_theta = audit.get("measured_account_touch_theta")
            if measured_account_touch_theta is None:
                measured_account_touch_theta = audit.get("measured_account_access_theta")
            if measured_account_touch_theta is None:
                measured_account_touch_theta = audit.get("measured_access_theta")
            selected_window_preview["target_account_write_theta"] = target_account_write_theta
            selected_window_preview["measured_account_write_theta"] = measured_account_write_theta
            selected_window_preview["measured_account_touch_theta"] = measured_account_touch_theta
            # Keep the legacy preview key populated for old UI consumers, but its
            # meaning is explicitly the account-touch statistic rather than the
            # controlled account-write theta axis.
            if selected_window_preview.get("measured_access_theta") is None:
                selected_window_preview["measured_access_theta"] = measured_account_touch_theta
            selected_window_preview["measured_read_ratio"] = audit.get("measured_read_ratio")
            selected_window_preview["read_modify_write_topology_preserved"] = audit.get("read_modify_write_topology_preserved")
        operation_counts = dict(selected_window_preview.get("operation_counts") or manifest.get("operation_counts") or {})
        derived_skew = {"variant_mode": definition["variant_mode"], "variant_parameters": parameters}
    except (WorkloadDataError, ValueError) as exc:
        blockers.append(str(exc))
    shard_distribution = dict(selected_window_preview.get("shard_distribution") or {f"s{i}": 0 for i in range(max(1, shards))})
    return WorkloadPreviewDTO(
        source_type="dataset", plugin_id=request.plugin_id, dataset_id=request.dataset_id, tx_count=tx_count,
        dataset_summary=detail.model_dump() if detail else None, selected_window_preview=selected_window_preview,
        selected_time_range=selected_window_preview.get("selected_time_range") or {"start_ms": manifest.get("time_start_ms"), "end_ms": manifest.get("time_end_ms")},
        operation_counts=operation_counts, category_counts=operation_counts, natural_skew=dict(manifest.get("natural_skew_metrics") or {}),
        derived_skew=derived_skew, expected_cross_shard={"count": selected_window_preview.get("cross_shard_count"), "ratio": selected_window_preview.get("cross_shard_ratio"), "source": "compiled_from_routing_keys"},
        shard_distribution=shard_distribution, materialization_cache_status={"required": True, "cache_hit": None, "cache_root": ".cache/workloads"},
        blockers=blockers, warnings=warnings + (detail.warnings if detail else []),
    )

def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def validate_csv(path: Path, *, expected_sha256: str | None = None) -> CsvValidationSummary:
    """Validate a source through its adapter in one streaming pass."""
    manifest = {"dataset_id": "legacy_adapter_validation", "adapter_id": "decentraland_sales_v1"}
    try:
        summary = adapter_for_manifest(manifest).validate_source(path, manifest, expected_sha256=expected_sha256)
    except ValueError as exc:
        raise WorkloadDataError(str(exc)) from exc
    return _csv_summary(summary)


def _csv_summary(summary: SourceValidationSummary) -> CsvValidationSummary:
    return CsvValidationSummary(
        source_sha256=summary.source_sha256,
        row_count=summary.row_count,
        unique_source_tx_hash_count=summary.unique_source_tx_hash_count,
        time_start_ms=summary.time_start_ms,
        time_end_ms=summary.time_end_ms,
        operation_counts=summary.operation_counts,
    )


def _validate_canonical_record(record: dict[str, Any], *, dataset_id: str, row_number: int) -> dict[str, Any]:
    schema_version = record.get("schema_version")
    if schema_version not in {"mbe_workload_record_v1", "mbe_workload_record_v2", "mbe_workload_record_v3", "mbe_workload_record_v4"}:
        raise WorkloadDataError(f"canonical row {row_number}: unexpected schema_version")
    if record.get("dataset_id") != dataset_id:
        raise WorkloadDataError(f"canonical row {row_number}: dataset_id mismatch")
    for key in ("source_row_index", "source_event_id", "timestamp_ms", "sender_id", "operation_type", "runtime_value", "state_keys", "routing_source_key"):
        if record.get(key) in (None, "", []):
            raise WorkloadDataError(f"canonical row {row_number}: missing {key}")
    if not isinstance(record.get("state_keys"), list) or not record["state_keys"]:
        raise WorkloadDataError(f"canonical row {row_number}: state_keys must be a non-empty list")
    if len(record["state_keys"]) != len(set(record["state_keys"])):
        raise WorkloadDataError(f"canonical row {row_number}: duplicate state_keys")
    if not isinstance(record.get("skew_keys", {}), dict):
        raise WorkloadDataError(f"canonical row {row_number}: skew_keys must be an object")
    if schema_version == "mbe_workload_record_v2":
        _validate_access_template_record(record, row_number=row_number)
    elif schema_version == "mbe_workload_record_v3":
        _validate_direct_access_record(record, row_number=row_number)
    elif schema_version == "mbe_workload_record_v4":
        _validate_layered_v4_record(record, row_number=row_number)
    record.setdefault("source_tx_hash", None)
    record.setdefault("receiver_id", None)
    record.setdefault("routing_target_key", None)
    record.setdefault("skew_keys", {})
    record.setdefault("provenance", {})
    record.setdefault("metadata", {})
    return record

def _validate_access_template_record(record: dict[str, Any], *, row_number: int) -> None:
    if record.get("access_list_schema") != "dcl_sale_access_template_v1":
        raise WorkloadDataError(f"canonical row {row_number}: missing access_list_schema")
    if record.get("access_list_source") != "semantics_derived":
        raise WorkloadDataError(f"canonical row {row_number}: missing access_list_source")
    if not record.get("contract") or not record.get("category"):
        raise WorkloadDataError(f"canonical row {row_number}: missing contract/category for access template")
    template = record.get("access_template")
    if not isinstance(template, list) or not template:
        raise WorkloadDataError(f"canonical row {row_number}: missing access_template")
    required_roles = {
        "sender_balance",
        "sender_nonce",
        "receiver_balance",
        "receiver_nonce",
        "market_contract",
        "category_metadata",
    }
    roles = [str(item.get("role") or "") for item in template if isinstance(item, dict)]
    if set(roles) != required_roles or len(roles) != len(set(roles)):
        raise WorkloadDataError(f"canonical row {row_number}: invalid access_template roles")
    allowed_modes = {"read", "write", "read_write", "commutative_delta"}
    for item in template:
        if not isinstance(item, dict) or item.get("mode") not in allowed_modes or not item.get("semantics"):
            raise WorkloadDataError(f"canonical row {row_number}: invalid access_template item")
    by_role = {item["role"]: item for item in template}
    if by_role["market_contract"].get("mode") != "commutative_delta" or int(by_role["market_contract"].get("delta") or 0) != 1:
        raise WorkloadDataError(f"canonical row {row_number}: invalid market_contract template")
    if by_role["category_metadata"].get("mode") != "read":
        raise WorkloadDataError(f"canonical row {row_number}: invalid category_metadata template")



def _validate_direct_access_record(record: dict[str, Any], *, row_number: int) -> None:
    if not record.get("access_list_schema") or not record.get("access_list_source"):
        raise WorkloadDataError(f"canonical row {row_number}: missing direct access-list provenance")
    access_list = record.get("access_list")
    if not isinstance(access_list, list) or not access_list:
        raise WorkloadDataError(f"canonical row {row_number}: missing direct access_list")
    allowed_modes = {"read", "write", "read_write", "commutative_delta"}
    normalized: list[dict[str, Any]] = []
    keys: set[str] = set()
    for index, item in enumerate(access_list):
        if not isinstance(item, dict):
            raise WorkloadDataError(f"canonical row {row_number}: access_list[{index}] is not an object")
        key = str(item.get("key") or "").strip()
        mode = str(item.get("mode") or "")
        semantics = str(item.get("update_semantics") or "").strip()
        if not key or key in keys or mode not in allowed_modes or not semantics:
            raise WorkloadDataError(f"canonical row {row_number}: invalid direct access_list item")
        keys.add(key)
        entry: dict[str, Any] = {"key": key, "mode": mode, "update_semantics": semantics}
        if int(item.get("delta") or 0):
            entry["delta"] = int(item["delta"])
        normalized.append(entry)
    normalized.sort(key=lambda item: (item["key"], item["mode"], item["update_semantics"], int(item.get("delta") or 0)))
    if sorted(record["state_keys"]) != [item["key"] for item in normalized]:
        raise WorkloadDataError(f"canonical row {row_number}: state_keys/direct access_list mismatch")
    digest = hashlib.sha256(json.dumps(normalized, ensure_ascii=False, separators=(",", ":")).encode("utf-8")).hexdigest()
    if digest != str(record.get("access_list_digest") or "").lower():
        raise WorkloadDataError(f"canonical row {row_number}: direct access_list_digest mismatch")
    record["access_list"] = normalized


def _validate_layered_v4_record(record: dict[str, Any], *, row_number: int) -> None:
    _validate_direct_access_record(record, row_number=row_number)
    envelope = record.get("static_access_envelope")
    if not isinstance(envelope, dict) or envelope.get("complete") is not True:
        raise WorkloadDataError(f"canonical row {row_number}: incomplete static_access_envelope")
    envelope_keys = envelope.get("keys")
    if not isinstance(envelope_keys, list) or sorted(envelope_keys) != sorted(record["state_keys"]):
        raise WorkloadDataError(f"canonical row {row_number}: static envelope/state_keys mismatch")
    scheduling = record.get("scheduling_access_list")
    if not isinstance(scheduling, list) or not scheduling:
        raise WorkloadDataError(f"canonical row {row_number}: missing scheduling_access_list")
    if not record.get("scheduling_access_schema") or not record.get("scheduling_access_source"):
        raise WorkloadDataError(f"canonical row {row_number}: missing scheduling access provenance")
    allowed_modes = {"read", "write", "read_write", "commutative_delta", "unknown"}
    normalized: list[dict[str, Any]] = []
    keys: set[str] = set()
    for index, item in enumerate(scheduling):
        if not isinstance(item, dict):
            raise WorkloadDataError(f"canonical row {row_number}: scheduling_access_list[{index}] is not an object")
        key = str(item.get("key") or "").strip()
        mode = str(item.get("mode") or "").strip()
        semantics = str(item.get("update_semantics") or "").strip()
        if not key or key in keys or mode not in allowed_modes or not semantics:
            raise WorkloadDataError(f"canonical row {row_number}: invalid scheduling access item")
        keys.add(key)
        normalized.append({"key": key, "mode": mode, "update_semantics": semantics})
    normalized.sort(key=lambda item: (item["key"], item["mode"], item["update_semantics"], int(item.get("delta") or 0)))
    if sorted(record["state_keys"]) != [item["key"] for item in normalized]:
        raise WorkloadDataError(f"canonical row {row_number}: scheduling access/state key mismatch")
    digest = hashlib.sha256(json.dumps(normalized, ensure_ascii=False, separators=(",", ":")).encode("utf-8")).hexdigest()
    if digest != str(record.get("scheduling_access_digest") or "").lower():
        raise WorkloadDataError(f"canonical row {row_number}: scheduling_access_digest mismatch")
    record["scheduling_access_list"] = normalized
    state_keys = set(record["state_keys"])
    if record.get("routing_source_key") not in state_keys:
        raise WorkloadDataError(f"canonical row {row_number}: routing_source_key outside static envelope")
    if record.get("routing_target_key") and record.get("routing_target_key") not in state_keys:
        raise WorkloadDataError(f"canonical row {row_number}: routing_target_key outside static envelope")
    forbidden = {"source_execution_oracle", "runtime_execution_truth", "actual_read_keys", "actual_write_keys", "state_versions", "state_ready", "fast", "conservative", "classification"}
    if forbidden.intersection(record):
        raise WorkloadDataError(f"canonical row {row_number}: forbidden layered truth/classification field")


def _canonical_bytes(record: dict[str, Any]) -> bytes:
    return (json.dumps(record, ensure_ascii=False, separators=(",", ":"), sort_keys=False) + "\n").encode("utf-8")


def _verify_manifest_source_identity(path: Path, manifest: dict[str, Any]) -> str:
    # Exact source bytes are hashed once per unchanged file identity in this process.
    expected = str(manifest.get("source_sha256") or "").lower()
    if len(expected) != 64:
        raise WorkloadDataError("validated-prefix source requires manifest source_sha256")
    if not path.is_file():
        raise WorkloadDataError("validated-prefix source file is missing")
    stat = path.stat()
    expected_size = int(manifest.get("source_size_bytes") or 0)
    if expected_size and stat.st_size != expected_size:
        raise WorkloadDataError("validated-prefix source size does not match manifest")
    key = (str(path.resolve()), int(stat.st_size), int(stat.st_mtime_ns), expected)
    with _SOURCE_IDENTITY_CACHE_LOCK:
        cached = _SOURCE_IDENTITY_CACHE.get(key)
    if cached == expected:
        return expected
    actual = sha256_file(path).lower()
    if actual != expected:
        raise WorkloadDataError("validated-prefix source SHA-256 does not match manifest")
    with _SOURCE_IDENTITY_CACHE_LOCK:
        path_text = str(path.resolve())
        for old_key in list(_SOURCE_IDENTITY_CACHE):
            if old_key[0] == path_text and old_key != key:
                _SOURCE_IDENTITY_CACHE.pop(old_key, None)
        _SOURCE_IDENTITY_CACHE[key] = actual
    return actual


def build_validated_prefix_canonical(
    source_path: Path,
    cache_root: Path,
    manifest: dict[str, Any],
    *,
    requested_tx_count: int,
) -> dict[str, Any]:
    # Full reviewed source is authenticated by exact SHA; only the selected
    # prefix is parsed/schema-validated/canonicalized for this child.
    if str(manifest.get("materialization_policy") or "") != "validated_prefix_attested_prefix_v1":
        raise WorkloadDataError("validated-prefix canonical builder requires reviewed policy")
    total = int(manifest.get("row_count") or 0)
    count = int(requested_tx_count)
    if total <= 0 or count <= 0 or count > total:
        raise WorkloadDataError("invalid validated-prefix materialization count")
    source_file_sha256 = _verify_manifest_source_identity(source_path, manifest)
    identity_source_sha256 = str(
        manifest.get("dataset_source_sha256")
        or manifest.get("source_sha256")
        or source_file_sha256
    )
    adapter_id = str(manifest.get("adapter_id") or "decentraland_sales_v1")
    content_id = hashlib.sha256(
        json.dumps(
            {
                "dataset_id": manifest["dataset_id"],
                "adapter_id": adapter_id,
                "source_file_sha256": source_file_sha256,
                "generator_version": GENERATOR_VERSION,
                "selection_mode": "validated_prefix",
                "prefix_record_count": count,
                "materialization_policy": "validated_prefix_attested_prefix_v1",
            },
            sort_keys=True,
            separators=(",", ":"),
        ).encode()
    ).hexdigest()
    target = cache_root / "canonical_prefix" / content_id
    output = target / "workload.jsonl.gz"
    summary_path = target / "canonical_summary.json"
    if output.is_file() and summary_path.is_file():
        existing = json.loads(summary_path.read_text(encoding="utf-8"))
        if (
            existing.get("source_file_sha256") == source_file_sha256
            and int(existing.get("row_count") or 0) == count
            and existing.get("canonical_sha256") == sha256_file(output)
        ):
            existing = dict(existing)
            existing["cache_hit"] = True
            return existing
        raise WorkloadDataError("validated-prefix canonical cache hash mismatch")
    target.parent.mkdir(parents=True, exist_ok=True)
    temporary = Path(tempfile.mkdtemp(prefix=f".{content_id}.", dir=target.parent))
    adapter = adapter_for_manifest(manifest)
    operation_counts: Counter[str] = Counter()
    selected_count = 0
    previous_key: tuple[int, int] | None = None
    try:
        canonical_path = temporary / "workload.jsonl.gz"
        with canonical_path.open("wb") as raw:
            with gzip.GzipFile(
                filename="",
                mode="wb",
                fileobj=raw,
                compresslevel=9,
                mtime=0,
            ) as compressed:
                for index, item in enumerate(adapter.iter_canonical_records(source_path, manifest)):
                    if index >= count:
                        break
                    record = _validate_canonical_record(
                        item,
                        dataset_id=manifest["dataset_id"],
                        row_number=index,
                    )
                    key = (record["timestamp_ms"], int(record["source_row_index"]))
                    if previous_key is not None and key < previous_key:
                        raise WorkloadDataError(
                            "source order violates the canonical "
                            "(timestamp_ms, source_row_index) contract"
                        )
                    previous_key = key
                    compressed.write(_canonical_bytes(record))
                    operation_counts[str(record.get("operation_type") or "unknown")] += 1
                    selected_count += 1
        if selected_count != count:
            raise WorkloadDataError(
                f"validated-prefix source ended early: got {selected_count}, expected {count}"
            )
        result = {
            "dataset_id": manifest["dataset_id"],
            "source_sha256": identity_source_sha256,
            "source_file_sha256": source_file_sha256,
            "canonical_sha256": sha256_file(canonical_path),
            "row_count": selected_count,
            "canonical_relative_path": f"canonical_prefix/{content_id}/workload.jsonl.gz",
            "generator_version": GENERATOR_VERSION,
            "operation_counts": dict(operation_counts),
            "category_counts": dict(operation_counts),
            "cache_hit": False,
            "source_validation_scope": "exact_source_sha_plus_selected_prefix_schema",
            "full_source_schema_audit_provenance": str(
                manifest.get("verification_method") or ""
            ),
        }
        (temporary / "canonical_summary.json").write_text(
            json.dumps(result, sort_keys=True, indent=2) + "\n",
            encoding="utf-8",
        )
        try:
            os.replace(temporary, target)
            return result
        except OSError:
            if output.is_file() and summary_path.is_file():
                existing = json.loads(summary_path.read_text(encoding="utf-8"))
                if (
                    existing.get("source_file_sha256") == source_file_sha256
                    and int(existing.get("row_count") or 0) == count
                    and existing.get("canonical_sha256") == sha256_file(output)
                ):
                    shutil.rmtree(temporary, ignore_errors=True)
                    existing = dict(existing)
                    existing["cache_hit"] = True
                    return existing
            raise
    except Exception:
        shutil.rmtree(temporary, ignore_errors=True)
        raise


# MBE_FW_RUNPREP_V1_CACHE: safely reuse complete canonical files only after
# both the live source bytes and cached canonical bytes pass SHA256 checks.
def _fw_runprep_cached_canonical(csv_path: Path, cache_root: Path, manifest: dict[str, Any]) -> dict[str, Any] | None:
    ids = {
        "farmersworld_20260908_v4", "fw_20260908_roles_v2",
        "henesys_20250612_v4", "henesys_20250824_v4",
        "hene_20250612_calls_v2", "hene_20250824_calls_v2",
    }
    if str(manifest.get("dataset_id") or "") not in ids:
        return None
    expected = str(manifest.get("source_sha256") or "").lower()
    if len(expected) != 64 or any(c not in "0123456789abcdef" for c in expected):
        return None
    content_id = hashlib.sha256(json.dumps({
        "dataset_id": manifest["dataset_id"],
        "adapter_id": manifest.get("adapter_id") or "decentraland_sales_v1",
        "source_file_sha256": expected,
        "generator_version": GENERATOR_VERSION,
    }, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
    target = cache_root / "canonical" / content_id
    source = target / "workload.jsonl.gz"
    summary = target / "canonical_summary.json"
    if not source.is_file() or not summary.is_file():
        return None
    data = json.loads(summary.read_text(encoding="utf-8"))
    if (data.get("dataset_id") != manifest["dataset_id"] or
            data.get("generator_version") != GENERATOR_VERSION or
            str(data.get("source_file_sha256") or "").lower() != expected or
            data.get("canonical_relative_path") != f"canonical/{content_id}/workload.jsonl.gz" or
            int(data.get("row_count") or 0) != int(manifest.get("row_count") or 0)):
        raise WorkloadDataError("cached canonical manifest mismatch")
    source_size = int(manifest.get("source_size_bytes") or 0)
    if source_size and source_size != csv_path.stat().st_size:
        raise WorkloadDataError("cached canonical source size mismatch")
    if sha256_file(csv_path).lower() != expected:
        raise WorkloadDataError("cached canonical source SHA256 mismatch")
    if sha256_file(source).lower() != str(data.get("canonical_sha256") or "").lower():
        raise WorkloadDataError("cached canonical data SHA256 mismatch")
    return dict(data,cache_hit=True,cache_attestation="live_source_and_canonical_sha256")

def build_canonical(csv_path: Path, cache_root: Path, manifest: dict[str, Any]) -> dict[str, Any]:
    """Build a deterministic canonical JSONL.GZ file and atomically publish it."""
    # MBE_FW_RUNPREP_V1_EARLY_CACHE: do not re-project 1.2M verified rows.
    cached = _fw_runprep_cached_canonical(csv_path, cache_root, manifest)
    if cached is not None:
        return cached
    try:
        adapter = adapter_for_manifest(manifest)
        expected_file_hash = manifest.get("source_sha256") or None
        summary = _csv_summary(adapter.validate_source(csv_path, manifest, expected_sha256=expected_file_hash))
    except ValueError as exc:
        raise WorkloadDataError(str(exc)) from exc
    identity_source_sha256 = str(manifest.get("dataset_source_sha256") or manifest.get("source_sha256") or summary.source_sha256)
    content_id = hashlib.sha256(json.dumps({"dataset_id": manifest["dataset_id"], "adapter_id": manifest.get("adapter_id") or "decentraland_sales_v1", "source_file_sha256": summary.source_sha256, "generator_version": GENERATOR_VERSION}, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
    target = cache_root / "canonical" / content_id
    output = target / "workload.jsonl.gz"
    if output.is_file() and (target / "canonical_summary.json").is_file():
        existing = json.loads((target / "canonical_summary.json").read_text(encoding="utf-8"))
        if existing.get("canonical_sha256") == sha256_file(output):
            existing = dict(existing); existing["cache_hit"] = True; return existing
        raise WorkloadDataError("canonical cache hash mismatch")
    target.parent.mkdir(parents=True, exist_ok=True)
    temporary = Path(tempfile.mkdtemp(prefix=f".{content_id}.", dir=target.parent))
    try:
        canonical_path = temporary / "workload.jsonl.gz"
        with canonical_path.open("wb") as raw:
            with gzip.GzipFile(filename="", mode="wb", fileobj=raw, compresslevel=9, mtime=0) as compressed:
                previous_key: tuple[int, int] | None = None
                for index, item in enumerate(adapter.iter_canonical_records(csv_path, manifest)):
                    record = _validate_canonical_record(item, dataset_id=manifest["dataset_id"], row_number=index)
                    key = (record["timestamp_ms"], int(record["source_row_index"]))
                    if previous_key is not None and key < previous_key:
                        raise WorkloadDataError("source order violates the canonical (timestamp_ms, source_row_index) contract")
                    previous_key = key
                    compressed.write(_canonical_bytes(record))
        result = {
            "dataset_id": manifest["dataset_id"], "source_sha256": identity_source_sha256, "source_file_sha256": summary.source_sha256,
            "canonical_sha256": sha256_file(canonical_path), "row_count": summary.row_count,
            "canonical_relative_path": f"canonical/{content_id}/workload.jsonl.gz", "generator_version": GENERATOR_VERSION,
            "operation_counts": summary.operation_counts, "category_counts": summary.operation_counts, "cache_hit": False,
        }
        (temporary / "canonical_summary.json").write_text(json.dumps(result, sort_keys=True, indent=2) + "\n", encoding="utf-8")
        try:
            os.replace(temporary, target)
            return result
        except OSError:
            # On Windows two child runs can race to publish the same content-addressed
            # directory.  If the winner already published a complete byte-identical
            # cache entry, this run is a cache hit rather than an experiment failure.
            if output.is_file() and (target / "canonical_summary.json").is_file():
                existing = json.loads((target / "canonical_summary.json").read_text(encoding="utf-8"))
                if existing.get("canonical_sha256") == sha256_file(output):
                    shutil.rmtree(temporary, ignore_errors=True)
                    existing = dict(existing); existing["cache_hit"] = True
                    return existing
            raise
    except Exception:
        shutil.rmtree(temporary, ignore_errors=True)
        raise

def _iter_canonical(path: Path) -> Iterator[dict[str, Any]]:
    with gzip.open(path, "rt", encoding="utf-8", newline="") as stream:
        for line_number, line in enumerate(stream, 1):
            if len(line.encode("utf-8")) > MAX_JSONL_RECORD_BYTES:
                raise WorkloadDataError(f"canonical line {line_number}: record exceeds maximum size")
            try:
                record = json.loads(line)
            except json.JSONDecodeError as exc:
                raise WorkloadDataError(f"canonical line {line_number}: invalid JSON") from exc
            yield _validate_canonical_record(record, dataset_id=str(record.get("dataset_id") or ""), row_number=line_number)


def _canonical_count(path: Path) -> int:
    return sum(1 for _ in _iter_canonical(path))


def _window(path: Path, start: int, count: int) -> Iterator[dict[str, Any]]:
    end = start + count
    for index, record in enumerate(_iter_canonical(path)):
        if index >= end:
            break
        if index >= start:
            yield record


def _selection_start(spec: dict[str, Any], total: int, count: int) -> int:
    if spec.get("selection_mode") == "validated_prefix" or count == total:
        return 0
    span = total - count + 1
    normalized = {key: spec[key] for key in ("dataset_id", "source_sha256", "canonical_sha256", "requested_tx_count", "selection_mode", "selector_version", "generator_version", "variant_mode", "variant_parameters")}
    if normalized["variant_parameters"].get(BASE_WINDOW_POLICY_FIELD) == V6_ZIPF_MATCHED_WINDOW_POLICY:
        # The treatment parameter still contributes to the materialization identity.
        normalized["variant_parameters"] = {
            key: value for key, value in normalized["variant_parameters"].items() if key != "target_alpha"
        }
    base = int.from_bytes(hashlib.sha256(json.dumps(normalized, sort_keys=True, separators=(",", ":")).encode()).digest()[:8], "big") % span
    return (base + int(spec.get("seed") or 0)) % span

def _logical_event_id(record: dict[str, Any], variant_id: str, index: int, occurrence: int) -> str:
    raw = f"{record['dataset_id']}|{variant_id}|{index}|{record['source_event_id']}|{occurrence}".encode()
    return hashlib.sha256(raw).hexdigest()


def _materialized_record(record: dict[str, Any], variant_id: str, index: int, occurrence: int) -> dict[str, Any]:
    materialized = dict(record)
    materialized.update({"materialized_index": index, "logical_event_id": _logical_event_id(record, variant_id, index, occurrence), "occurrence_index": occurrence})
    return materialized


def _sample_unit(domain: str, counter: int) -> float:
    value = int.from_bytes(hashlib.sha256(f"{domain}|{counter}".encode()).digest()[:8], "big")
    return value / 2**64


def _zipf_records(base: list[dict[str, Any]], alpha: float, skew_axis: str, domain: str) -> list[dict[str, Any]]:
    by_operation: dict[str, list[dict[str, Any]]] = {}
    for record in base:
        key = record.get("skew_keys", {}).get(skew_axis)
        if not key:
            raise WorkloadDataError(f"canonical record is missing skew key for axis {skew_axis}")
        by_operation.setdefault(record["operation_type"], []).append(record)
    sampled: dict[str, list[dict[str, Any]]] = {}
    for operation, records in by_operation.items():
        buckets: dict[str, list[dict[str, Any]]] = {}
        for record in records:
            buckets.setdefault(record["skew_keys"][skew_axis], []).append(record)
        ranked = sorted(buckets.items(), key=lambda item: (-len(item[1]), item[0]))
        weights = [(rank + 1) ** (-alpha) for rank in range(len(ranked))]
        total = sum(weights)
        cumulative: list[float] = []
        running = 0.0
        for weight in weights:
            running += weight / total
            cumulative.append(running)
        chosen: list[dict[str, Any]] = []
        for draw in range(len(records)):
            unit = _sample_unit(f"{domain}|{operation}|{skew_axis}", draw)
            bucket_index = next((i for i, value in enumerate(cumulative) if unit < value), len(cumulative) - 1)
            choices = ranked[bucket_index][1]
            chosen.append(choices[min(int(_sample_unit(f"{domain}|{operation}|row", draw) * len(choices)), len(choices) - 1)])
        sampled[operation] = chosen
    cursors = {operation: 0 for operation in sampled}
    interleaved: list[dict[str, Any]] = []
    for record in base:
        operation = record["operation_type"]
        interleaved.append(sampled[operation][cursors[operation]])
        cursors[operation] += 1
    return interleaved


def _finite_zipf_metrics(counter: Counter[str]) -> dict[str, Any]:
    counts = sorted((float(v) for v in counter.values() if v > 0), reverse=True)
    if not counts:
        return {"theta": None, "ks": None, "unique_keys": 0, "touches": 0}
    logs = [math.log(i + 1.0) for i in range(len(counts))]
    touches = sum(counts)
    observed_mean = sum(c * lr for c, lr in zip(counts, logs)) / touches
    uniform_mean = sum(logs) / len(logs)
    if observed_mean >= uniform_mean - 1e-14:
        theta = 0.0
    else:
        theta = 0.5
        for _ in range(28):
            exponents = [-theta * x for x in logs]; shift = max(exponents)
            weights = [math.exp(x - shift) for x in exponents]; total = sum(weights); weights = [x / total for x in weights]
            model_mean = sum(w * lr for w, lr in zip(weights, logs))
            variance = sum(w * (lr - model_mean) ** 2 for w, lr in zip(weights, logs))
            difference = model_mean - observed_mean
            if abs(difference) < 1e-13 or variance <= 1e-18: break
            theta = min(80.0, max(0.0, theta + difference / variance))
        def model_mean_log_rank(value: float) -> float:
            exps=[-value*x for x in logs]; shift=max(exps); ws=[math.exp(x-shift) for x in exps]; total=sum(ws)
            return sum(w*lr for w,lr in zip(ws,logs))/total
        low, high = 0.0, max(1.0, theta * 1.25 + 0.25)
        while model_mean_log_rank(high) > observed_mean and high < 80.0: high *= 2.0
        for _ in range(28):
            middle=(low+high)/2.0
            if model_mean_log_rank(middle) > observed_mean: low=middle
            else: high=middle
        theta=(low+high)/2.0
    exps=[-theta*x for x in logs]; shift=max(exps); model=[math.exp(x-shift) for x in exps]; z=sum(model); model=[x/z for x in model]
    empirical=[x/touches for x in counts]; ec=0.0; mc=0.0; ks=0.0
    for e,m in zip(empirical,model): ec+=e; mc+=m; ks=max(ks,abs(ec-mc))
    return {"theta": float(theta), "ks": float(ks), "unique_keys": len(counts), "touches": int(round(touches))}


def _skew_statistics(skew_keys: Counter[str], senders: set[str], receivers: set[str], count: int, occurrences: Counter[int], skew_axis: str | None) -> dict[str, Any]:
    values = sorted(skew_keys.values())
    if not values:
        return {"gini": 0.0, "hhi": 0.0, "top_1_ratio": 0.0, "top_10_ratio": 0.0, "top_100_ratio": 0.0, "maximum_reuse": 0}
    weighted = sum((index + 1) * value for index, value in enumerate(values))
    gini = (2 * weighted / (len(values) * sum(values))) - (len(values) + 1) / len(values)
    ordered = sorted(values, reverse=True)
    return {
        "gini": gini,
        "hhi": sum((value / count) ** 2 for value in values),
        "top_1_ratio": sum(ordered[:1]) / count,
        "top_10_ratio": sum(ordered[:10]) / count,
        "top_100_ratio": sum(ordered[:100]) / count,
        "maximum_reuse": max(occurrences.values(), default=0),
        "unique_sender_count": len(senders),
        "unique_receiver_count": len(receivers),
        "unique_skew_key_count": len(skew_keys),
        "unique_buyer_count": len(senders),
        "unique_seller_count": len(receivers),
        "unique_contract_count": len(skew_keys),
        "skew_axis": skew_axis,
        "duplicate_source_row_count": sum(value - 1 for value in occurrences.values() if value > 1),
        "duplicate_source_row_ratio": sum(value - 1 for value in occurrences.values() if value > 1) / count,
    }


def supported_workload_counts() -> tuple[int, ...]:
    return tuple(sorted(SUPPORTED_COUNTS))


def _supported_counts() -> frozenset[int]:
    return SUPPORTED_COUNTS


def _is_derived_variant(variant_mode: str) -> bool:
    return variant_mode in {"contract_zipf", "key_zipf"}


def _zipf_seed(spec: dict[str, Any], base_window_sha256: str) -> str:
    policy = spec["variant_parameters"].get(BASE_WINDOW_POLICY_FIELD)
    treatment = policy if policy == V6_ZIPF_MATCHED_WINDOW_POLICY else spec["target_alpha"]
    return f"{spec['dataset_id']}|{spec['source_sha256']}|{base_window_sha256}|{spec['skew_axis']}|{treatment}|{spec['seed']}|{GENERATOR_VERSION}"


def _selection_spec(*, dataset_id: str, source_sha256: str, canonical_sha256: str, requested_tx_count: int, seed: int, total: int, variant_mode: str = "original_window", target_alpha: float | None = None, skew_axis: str | None = None, selection_mode: str = "contiguous_window", supported_counts: set[int] | frozenset[int] | None = None, variant_parameters: dict[str, Any] | None = None) -> tuple[dict[str, Any], int, str, str | None]:
    count = total if requested_tx_count == total else requested_tx_count
    allowed_counts = set(supported_counts or _supported_counts())
    if count <= 0 or count > total or (count != total and count not in allowed_counts):
        raise WorkloadDataError("requested tx count is not supported by this dataset")
    if selection_mode not in {"contiguous_window", "validated_prefix"}:
        raise WorkloadDataError("unsupported selection_mode")
    if variant_mode == "contract_zipf" and not skew_axis:
        skew_axis = "contract"
    if _is_derived_variant(variant_mode):
        if target_alpha not in SUPPORTED_ALPHAS:
            raise WorkloadDataError("unsupported key Zipf alpha")
        if not skew_axis:
            raise WorkloadDataError("derived workload requires skew_axis")
    elif variant_mode == "original_window" and target_alpha is not None:
        raise WorkloadDataError("original_window does not allow target_alpha")
    effective_parameters = dict(variant_parameters or {})
    _validate_base_window_policy(effective_parameters, variant_mode, selection_mode)
    if target_alpha is not None:
        effective_parameters.setdefault("target_alpha", target_alpha)
    if skew_axis is not None:
        effective_parameters.setdefault("skew_axis", skew_axis)
    spec = {
        "dataset_id": dataset_id, "source_sha256": source_sha256, "canonical_sha256": canonical_sha256,
        "requested_tx_count": count, "seed": seed, "selection_mode": selection_mode,
        "selector_version": SELECTOR_VERSION, "generator_version": GENERATOR_VERSION,
        "variant_mode": variant_mode, "target_alpha": target_alpha, "skew_axis": skew_axis,
        "variant_parameters": dict(sorted(effective_parameters.items())),
    }
    return spec, count, variant_mode, skew_axis

def _selection_digest(spec: dict[str, Any], *, start: int, count: int, base_window_sha256: str) -> str:
    payload = {**spec, "start_offset": start, "end_offset": start + count - 1, "base_window_sha256": base_window_sha256}
    return hashlib.sha256(json.dumps(payload, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def _operation_percentages(operation_counts: dict[str, int], count: int) -> dict[str, float]:
    if count <= 0:
        return {key: 0.0 for key in sorted(operation_counts)}
    return {key: value / count for key, value in sorted(operation_counts.items())}


def _stable_shard(value: object, shards: int) -> int:
    shard_count = max(1, shards)
    digest = hashlib.sha256(str(value or "").encode()).digest()
    return int.from_bytes(digest[:8], "big") % shard_count


def _canonical_sha256_from_source(csv_path: Path, manifest: dict[str, Any]) -> str:
    adapter = adapter_for_manifest(manifest)
    sink = _HashingSink()
    with gzip.GzipFile(filename="", mode="wb", fileobj=sink, compresslevel=9, mtime=0) as compressed:
        previous_key: tuple[int, int] | None = None
        for index, item in enumerate(adapter.iter_canonical_records(csv_path, manifest)):
            record = _validate_canonical_record(item, dataset_id=manifest["dataset_id"], row_number=index)
            key = (record["timestamp_ms"], int(record["source_row_index"]))
            if previous_key is not None and key < previous_key:
                raise WorkloadDataError("source order violates the canonical (timestamp_ms, source_row_index) contract")
            previous_key = key
            compressed.write(_canonical_bytes(record))
    return sink.digest.hexdigest()


def _selection_preview(canonical_path: Path, *, dataset_id: str, source_sha256: str, requested_tx_count: int, seed: int, variant_mode: str = "original_window", target_alpha: float | None = None, skew_axis: str | None = None, shards: int = 4, selection_mode: str = "contiguous_window", supported_counts: set[int] | frozenset[int] | None = None, variant_parameters: dict[str, Any] | None = None) -> dict[str, Any]:
    total = _canonical_count(canonical_path)
    spec, count, variant_mode, skew_axis = _selection_spec(dataset_id=dataset_id, source_sha256=source_sha256, canonical_sha256=sha256_file(canonical_path), requested_tx_count=requested_tx_count, seed=seed, total=total, variant_mode=variant_mode, target_alpha=target_alpha, skew_axis=skew_axis, selection_mode=selection_mode, supported_counts=supported_counts, variant_parameters=variant_parameters)
    start = _selection_start(spec, total, count)
    base_hash_builder = hashlib.sha256(); base_records: list[dict[str, Any]] = []
    selected_start_ms: int | None = None; selected_end_ms: int | None = None
    for record in _window(canonical_path, start, count):
        base_hash_builder.update(_canonical_bytes(record)); selected_start_ms = record["timestamp_ms"] if selected_start_ms is None else selected_start_ms; selected_end_ms = record["timestamp_ms"]; base_records.append(record)
    base_hash = base_hash_builder.hexdigest()
    selected = _zipf_records(base_records, float(target_alpha), str(skew_axis), _zipf_seed(spec, base_hash)) if _is_derived_variant(variant_mode) else base_records
    return _selected_window_preview(spec, selected, start=start, count=count, selected_start_ms=selected_start_ms, selected_end_ms=selected_end_ms, base_window_sha256=base_hash, shards=shards)

def _validated_prefix_streaming_preview(
    csv_path: Path,
    manifest: dict[str, Any],
    *,
    requested_tx_count: int,
    seed: int,
    variant_mode: str = "original_window",
    target_alpha: float | None = None,
    skew_axis: str | None = None,
    shards: int = 4,
    selection_mode: str = "validated_prefix",
    supported_counts: set[int] | frozenset[int] | None = None,
    variant_parameters: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Preview a reviewed validated prefix without rescanning the full 1M source.

    Preview validates every selected row. Formal materialization remains the
    authoritative full-file SHA/schema gate and is intentionally unchanged.
    """
    if selection_mode != "validated_prefix" or variant_mode != "original_window":
        raise WorkloadDataError("streaming prefix preview requires original validated_prefix mode")

    total = int(manifest.get("row_count") or 0)
    source_identity = str(manifest.get("dataset_source_sha256") or manifest.get("source_sha256") or "")
    if total <= 0 or len(source_identity) != 64:
        raise WorkloadDataError("streaming prefix preview requires reviewed row_count/source_sha256")

    preview_canonical_identity = hashlib.sha256(
        (
            "mbe_validated_prefix_preview_v1|"
            + str(manifest.get("dataset_id") or "")
            + "|"
            + source_identity
            + "|"
            + str(manifest.get("adapter_id") or "")
            + "|"
            + GENERATOR_VERSION
        ).encode("utf-8")
    ).hexdigest()

    spec, count, variant_mode, skew_axis = _selection_spec(
        dataset_id=manifest["dataset_id"],
        source_sha256=source_identity,
        canonical_sha256=preview_canonical_identity,
        requested_tx_count=requested_tx_count,
        seed=seed,
        total=total,
        variant_mode=variant_mode,
        target_alpha=target_alpha,
        skew_axis=skew_axis,
        selection_mode=selection_mode,
        supported_counts=supported_counts,
        variant_parameters=variant_parameters,
    )
    start = _selection_start(spec, total, count)
    if start != 0:
        raise WorkloadDataError("validated_prefix preview must start at row zero")

    adapter = adapter_for_manifest(manifest)
    base_hash_builder = hashlib.sha256()
    operation_counts: Counter[str] = Counter()
    shard_distribution: Counter[str] = Counter({f"s{i}": 0 for i in range(max(1, shards))})
    cross_shard_count = 0
    skew_keys: Counter[str] = Counter()
    senders: set[str] = set()
    receivers: set[str] = set()
    occurrences: Counter[int] = Counter()
    state_key_touches: Counter[str] = Counter()
    direct_access_count = 0
    selected_start_ms: int | None = None
    selected_end_ms: int | None = None
    previous_key: tuple[int, int] | None = None
    selected_count = 0

    for index, item in enumerate(adapter.iter_canonical_records(csv_path, manifest)):
        if index >= count:
            break
        record = _validate_canonical_record(item, dataset_id=manifest["dataset_id"], row_number=index)
        key = (record["timestamp_ms"], int(record["source_row_index"]))
        if previous_key is not None and key < previous_key:
            raise WorkloadDataError(
                "source order violates the canonical (timestamp_ms, source_row_index) contract"
            )
        previous_key = key

        base_hash_builder.update(_canonical_bytes(record))
        selected_start_ms = record["timestamp_ms"] if selected_start_ms is None else selected_start_ms
        selected_end_ms = record["timestamp_ms"]
        selected_count += 1

        # Preserve the existing preview semantics exactly.
        if record.get("schema_version") in {"mbe_workload_record_v3", "mbe_workload_record_v4"}:
            direct_access_count += 1
        operation_counts[str(record.get("operation_type") or "unknown")] += 1
        source_shard = _stable_shard(record.get("routing_source_key") or record.get("sender_id"), shards)
        target_shard = _stable_shard(
            record.get("routing_target_key") or record.get("receiver_id") or record.get("routing_source_key"),
            shards,
        )
        shard_distribution[f"s{source_shard}"] += 1
        if source_shard != target_shard:
            cross_shard_count += 1

        if skew_axis and record.get("skew_keys", {}).get(str(skew_axis)):
            skew_keys[record["skew_keys"][str(skew_axis)]] += 1
        elif record.get("routing_target_key"):
            skew_keys[str(record["routing_target_key"])] += 1

        senders.add(str(record.get("sender_id") or ""))
        if record.get("receiver_id"):
            receivers.add(str(record["receiver_id"]))
        occurrences[int(record.get("source_row_index", index))] += 1
        for state_key in set(str(k) for k in (record.get("state_keys") or []) if str(k)):
            state_key_touches[state_key] += 1

    if selected_count != count:
        raise WorkloadDataError(
            f"validated prefix preview ended early: got {selected_count}, expected {count}"
        )

    operation_data = dict(operation_counts)
    base_hash = base_hash_builder.hexdigest()
    theta_fit = _finite_zipf_metrics(state_key_touches)
    routing_source_basis = (
        "logical_routing_key"
        if selected_count and direct_access_count == selected_count
        else ("runtime_identity" if direct_access_count == 0 else "mixed")
    )
    return {
        "requested_tx_count": spec["requested_tx_count"],
        "actual_selected_count": selected_count,
        "selected_time_range": {"start_ms": selected_start_ms, "end_ms": selected_end_ms},
        "category_counts": operation_data,
        "operation_counts": operation_data,
        "category_percentages": _operation_percentages(operation_data, selected_count),
        "operation_percentages": _operation_percentages(operation_data, selected_count),
        "realized_skew": _skew_statistics(
            skew_keys, senders, receivers, max(1, selected_count), occurrences,
            str(skew_axis) if skew_axis else None,
        ),
        "target_access_theta": (spec.get("variant_parameters") or {}).get("target_theta"),
        "measured_access_theta": theta_fit["theta"],
        "theta_axis": "unique_transaction_state_key_touches",
        "theta_fit_ks": theta_fit["ks"],
        "theta_touch_count": theta_fit["touches"],
        "theta_unique_state_key_count": theta_fit["unique_keys"],
        "cross_shard_count": cross_shard_count,
        "cross_shard_ratio": cross_shard_count / selected_count if selected_count else 0,
        "routing_source_basis": routing_source_basis,
        "shard_distribution": dict(sorted(shard_distribution.items())),
        "selection_digest": _selection_digest(
            spec, start=0, count=count, base_window_sha256=base_hash
        ),
        "selection_mode": spec["selection_mode"],
        "selector_version": spec["selector_version"],
        "start_offset": 0,
        "end_offset": count - 1,
        "base_window_sha256": base_hash,
        "preview_validation_scope": "selected_prefix_only",
        "formal_materialization_revalidates_full_source": True,
    }


# MBE_FW_PICKERFIX_V1_CACHE: reuse only exact source-verified, content-addressed MBE materialization.
# No new sampling policy, no projection change, no trust in unverified metadata.
def _fw_verified_preview_cache(
    csv_path: Path, manifest: dict[str, Any], *,
    requested_tx_count: int, seed: int, variant_mode: str, target_alpha: float | None,
    skew_axis: str | None, shards: int, selection_mode: str,
    supported_counts: set[int] | frozenset[int] | None,
    variant_parameters: dict[str, Any] | None,
) -> dict[str, Any] | None:
    allowed = {
        "farmersworld_20260908_v4", "fw_20260908_roles_v2",
        "henesys_20250612_v4", "henesys_20250824_v4",
        "hene_20250612_calls_v2", "hene_20250824_calls_v2",
    }
    if (str(manifest.get("dataset_id")) not in allowed or
            requested_tx_count > 100_000 or
            not (variant_mode == "original_window" or (variant_mode == "historical_window" and
                 str(manifest.get("dataset_id") or "") in {'hene_20250612_calls_v2', 'hene_20250824_calls_v2', 'henesys_20250612_v4', 'henesys_20250824_v4'})) or
            selection_mode != "contiguous_window" or
            shards < 1 or target_alpha is not None or skew_axis is not None or
            str(manifest.get("source_layout") or "single_file") != "single_file"):
        return None
    expected_sha = str(manifest.get("source_sha256") or "").lower()
    if len(expected_sha) != 64:
        return None
    content_id = hashlib.sha256(json.dumps({
        "dataset_id": manifest["dataset_id"],
        "adapter_id": manifest.get("adapter_id") or "decentraland_sales_v1",
        "source_file_sha256": expected_sha,
        "generator_version": GENERATOR_VERSION,
    }, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
    root = WORKLOAD_CACHE_ROOT / "canonical" / content_id
    meta_path = root / "canonical_summary.json"
    canon_path = root / "workload.jsonl.gz"
    if not meta_path.is_file() or not canon_path.is_file():
        return None  # First preview follows the unmodified, full verification path.
    meta = json.loads(meta_path.read_text(encoding="utf-8"))
    if (meta.get("dataset_id") != manifest["dataset_id"] or
            meta.get("generator_version") != GENERATOR_VERSION or
            meta.get("source_file_sha256", "").lower() != expected_sha or
            int(meta.get("row_count") or 0) != int(manifest.get("row_count") or 0) or
            meta.get("canonical_relative_path") != f"canonical/{content_id}/workload.jsonl.gz"):
        raise WorkloadDataError("FW fast preview canonical metadata mismatch")
    if int(manifest.get("source_size_bytes") or 0) not in (0, csv_path.stat().st_size):
        raise WorkloadDataError("FW fast preview source size mismatch")
    # Verifying both compressed byte streams is substantially cheaper than 3 full Python projections.
    if sha256_file(csv_path).lower() != expected_sha:
        raise WorkloadDataError("FW fast preview source SHA256 mismatch")
    canonical_sha = str(meta.get("canonical_sha256") or "")
    if len(canonical_sha) != 64 or sha256_file(canon_path) != canonical_sha:
        raise WorkloadDataError("FW fast preview canonical SHA256 mismatch")
    identity_sha = str(manifest.get("dataset_source_sha256") or expected_sha)
    spec,count,_,_ = _selection_spec(
        dataset_id=manifest["dataset_id"], source_sha256=identity_sha,
        canonical_sha256=canonical_sha,
        requested_tx_count=requested_tx_count, seed=seed,
        total=int(meta["row_count"]),variant_mode=variant_mode,
        target_alpha=target_alpha,skew_axis=skew_axis,
        selection_mode=selection_mode,supported_counts=supported_counts,
        variant_parameters=variant_parameters)
    start=_selection_start(spec,int(meta["row_count"]),count)
    mid=hashlib.sha256(json.dumps(spec,sort_keys=True,separators=(",", ":")).encode()).hexdigest()
    material_root=WORKLOAD_CACHE_ROOT / "materialized" / mid
    material_meta=material_root / "materialization_summary.json"
    material_file=material_root / "workload.jsonl.gz"
    if shards == 4 and material_meta.is_file() and material_file.is_file():
        mm=json.loads(material_meta.read_text(encoding="utf-8"))
        candidate=mm.get("selected_window_preview") or {}
        if (mm.get("materialized_id")==mid and mm.get("canonical_sha256")==canonical_sha and
                int(mm.get("actual_tx_count") or 0)==count and
                candidate.get("start_offset")==start and
                candidate.get("end_offset")==start+count-1 and
                candidate.get("actual_selected_count")==count and
                mm.get("selection_digest")==candidate.get("selection_digest") and
                candidate.get("selection_digest")==_selection_digest(
                    spec,start=start,count=count,base_window_sha256=candidate.get("base_window_sha256") or "") and
                mm.get("materialized_sha256")==sha256_file(material_file)):
            return dict(candidate,preview_cache_policy="source_and_canonical_and_materialized_sha256")
    # A canonical cache may exist without the same materialization/seed.
    # Preserve the exact selection window, digest, and operation statistics.
    rows=list(_window(canon_path,start,count))
    if len(rows)!=count:
        raise WorkloadDataError("FW fast preview selected cache window too short")
    h=hashlib.sha256()
    for record in rows:h.update(_canonical_bytes(record))
    result=_selected_window_preview(
        spec, rows, start=start,count=count,
        selected_start_ms=rows[0]["timestamp_ms"],selected_end_ms=rows[-1]["timestamp_ms"],
        base_window_sha256=h.hexdigest(),shards=shards)
    result["preview_cache_policy"]="source_and_canonical_sha256_exact_window"
    return result


def _selection_preview_from_source(csv_path: Path, manifest: dict[str, Any], *, requested_tx_count: int, seed: int, variant_mode: str = "original_window", target_alpha: float | None = None, skew_axis: str | None = None, shards: int = 4, selection_mode: str = "contiguous_window", supported_counts: set[int] | frozenset[int] | None = None, variant_parameters: dict[str, Any] | None = None) -> dict[str, Any]:
    # MBE_MV_UIFIX_V1 exact-window preverified sparse preview. Full SHA and
    # the original canonical projection still run before real materialization.
    if str(manifest.get("preview_policy") or "") == "mv_verified_window_index_v1":
        from backend.app.services.mv_window_preview_v1 import fast_preview
        # MBE_HENE_PREVIEW_SCOPEFIX_V2: use module-level WORKLOAD_CACHE_ROOT; do not shadow it locally
        return fast_preview(csv_path=csv_path, manifest=manifest, cache_root=WORKLOAD_CACHE_ROOT,
                            requested_tx_count=requested_tx_count, seed=seed,
                            variant_mode=variant_mode, target_alpha=target_alpha,
                            skew_axis=skew_axis, shards=shards, selection_mode=selection_mode,
                            supported_counts=supported_counts, variant_parameters=variant_parameters)
    # MBE_FW_PICKERFIX_V1_CACHE_CALL
    cached = _fw_verified_preview_cache(
        csv_path, manifest, requested_tx_count=requested_tx_count, seed=seed,
        variant_mode=variant_mode, target_alpha=target_alpha, skew_axis=skew_axis,
        shards=shards, selection_mode=selection_mode, supported_counts=supported_counts,
        variant_parameters=variant_parameters)
    if cached is not None:
        return cached
    # MBE_HENE_HISTORY_PREVIEW_CACHE_V1: materialize the verified full Canonical once on a cold
    # historical preview, then compute only the selected real window.
    # Source hashes, canonical hashes and materialized window SHA stay unchanged.
    if (str(manifest.get("dataset_id") or "") in {'hene_20250612_calls_v2', 'hene_20250824_calls_v2', 'henesys_20250612_v4', 'henesys_20250824_v4'} and
            variant_mode == "historical_window" and selection_mode == "contiguous_window"):
        if target_alpha is not None or skew_axis is not None:
            raise WorkloadDataError("Henesys historical_window cannot use derived Zipf axes")
        build_canonical(csv_path, WORKLOAD_CACHE_ROOT, manifest)
        cached = _fw_verified_preview_cache(
            csv_path, manifest, requested_tx_count=requested_tx_count, seed=seed,
            variant_mode=variant_mode, target_alpha=target_alpha, skew_axis=skew_axis,
            shards=shards, selection_mode=selection_mode, supported_counts=supported_counts,
            variant_parameters=variant_parameters)
        if cached is None:
            raise WorkloadDataError("verified Henesys historical Canonical cache unavailable after build")
        return dict(cached, preview_cache_policy="hene_historical_verified_full_canonical_v1")
    adapter = adapter_for_manifest(manifest)
    if (
        str(manifest.get("preview_policy") or "") == "validated_prefix_streaming_v1"
        and selection_mode == "validated_prefix"
        and variant_mode == "original_window"
    ):
        return _validated_prefix_streaming_preview(
            csv_path,
            manifest,
            requested_tx_count=requested_tx_count,
            seed=seed,
            variant_mode=variant_mode,
            target_alpha=target_alpha,
            skew_axis=skew_axis,
            shards=shards,
            selection_mode=selection_mode,
            supported_counts=supported_counts,
            variant_parameters=variant_parameters,
        )
    summary = _csv_summary(adapter.validate_source(csv_path, manifest, expected_sha256=manifest.get("source_sha256") or None))
    canonical_sha256 = _canonical_sha256_from_source(csv_path, manifest)
    identity_hash = str(manifest.get("dataset_source_sha256") or summary.source_sha256)
    spec, count, variant_mode, skew_axis = _selection_spec(dataset_id=manifest["dataset_id"], source_sha256=identity_hash, canonical_sha256=canonical_sha256, requested_tx_count=requested_tx_count, seed=seed, total=summary.row_count, variant_mode=variant_mode, target_alpha=target_alpha, skew_axis=skew_axis, selection_mode=selection_mode, supported_counts=supported_counts, variant_parameters=variant_parameters)
    start = _selection_start(spec, summary.row_count, count)
    base_hash_builder = hashlib.sha256(); base_records: list[dict[str, Any]] = []
    selected_start_ms: int | None = None; selected_end_ms: int | None = None; previous_key: tuple[int, int] | None = None
    end = start + count
    for index, item in enumerate(adapter.iter_canonical_records(csv_path, manifest)):
        record = _validate_canonical_record(item, dataset_id=manifest["dataset_id"], row_number=index)
        key = (record["timestamp_ms"], int(record["source_row_index"]))
        if previous_key is not None and key < previous_key: raise WorkloadDataError("source order violates the canonical (timestamp_ms, source_row_index) contract")
        previous_key = key
        if index >= end: break
        if index < start: continue
        base_hash_builder.update(_canonical_bytes(record)); selected_start_ms = record["timestamp_ms"] if selected_start_ms is None else selected_start_ms; selected_end_ms = record["timestamp_ms"]; base_records.append(record)
    base_hash = base_hash_builder.hexdigest()
    selected = _zipf_records(base_records, float(target_alpha), str(skew_axis), _zipf_seed(spec, base_hash)) if _is_derived_variant(variant_mode) else base_records
    return _selected_window_preview(spec, selected, start=start, count=count, selected_start_ms=selected_start_ms, selected_end_ms=selected_end_ms, base_window_sha256=base_hash, shards=shards)

def _selected_window_preview(spec: dict[str, Any], selected: list[dict[str, Any]], *, start: int, count: int, selected_start_ms: int | None, selected_end_ms: int | None, base_window_sha256: str, shards: int) -> dict[str, Any]:
    operation_counts: Counter[str] = Counter()
    shard_distribution: Counter[str] = Counter({f"s{i}": 0 for i in range(max(1, shards))})
    cross_shard_count = 0
    skew_keys: Counter[str] = Counter()
    senders: set[str] = set()
    receivers: set[str] = set()
    occurrences: Counter[int] = Counter()
    state_key_touches: Counter[str] = Counter()
    direct_access_count = 0
    skew_axis = spec.get("skew_axis")
    for index, record in enumerate(selected):
        if record.get("schema_version") in {"mbe_workload_record_v3", "mbe_workload_record_v4"}:
            direct_access_count += 1
        operation_counts[str(record.get("operation_type") or "unknown")] += 1
        source_shard = _stable_shard(record.get("routing_source_key") or record.get("sender_id"), shards)
        target_shard = _stable_shard(record.get("routing_target_key") or record.get("receiver_id") or record.get("routing_source_key"), shards)
        shard_distribution[f"s{source_shard}"] += 1
        if source_shard != target_shard:
            cross_shard_count += 1
        if skew_axis and record.get("skew_keys", {}).get(str(skew_axis)):
            skew_keys[record["skew_keys"][str(skew_axis)]] += 1
        elif record.get("routing_target_key"):
            skew_keys[str(record["routing_target_key"])] += 1
        senders.add(str(record.get("sender_id") or ""))
        if record.get("receiver_id"):
            receivers.add(str(record["receiver_id"]))
        occurrences[int(record.get("source_row_index", index))] += 1
        for state_key in set(str(key) for key in (record.get("state_keys") or []) if str(key)):
            state_key_touches[state_key] += 1
    operation_data = dict(operation_counts)
    selection_digest = _selection_digest(spec, start=start, count=count, base_window_sha256=base_window_sha256)
    routing_source_basis = "logical_routing_key" if selected and direct_access_count == len(selected) else ("runtime_identity" if direct_access_count == 0 else "mixed")
    theta_fit = _finite_zipf_metrics(state_key_touches)
    target_access_theta = (spec.get("variant_parameters") or {}).get("target_theta")
    return {
        "requested_tx_count": spec["requested_tx_count"],
        "actual_selected_count": len(selected),
        "selected_time_range": {"start_ms": selected_start_ms, "end_ms": selected_end_ms},
        "category_counts": operation_data,
        "operation_counts": operation_data,
        "category_percentages": _operation_percentages(operation_data, len(selected)),
        "operation_percentages": _operation_percentages(operation_data, len(selected)),
        "realized_skew": _skew_statistics(skew_keys, senders, receivers, max(1, len(selected)), occurrences, str(skew_axis) if skew_axis else None),
        "target_access_theta": target_access_theta,
        "measured_access_theta": theta_fit["theta"],
        "theta_axis": "unique_transaction_state_key_touches",
        "theta_fit_ks": theta_fit["ks"],
        "theta_touch_count": theta_fit["touches"],
        "theta_unique_state_key_count": theta_fit["unique_keys"],
        "cross_shard_count": cross_shard_count,
        "cross_shard_ratio": cross_shard_count / len(selected) if selected else 0,
        "routing_source_basis": routing_source_basis,
        "shard_distribution": dict(sorted(shard_distribution.items())),
        "selection_digest": selection_digest,
        "selection_mode": spec["selection_mode"],
        "selector_version": spec["selector_version"],
        "start_offset": start,
        "end_offset": start + count - 1,
        "base_window_sha256": base_window_sha256,
    }


def materialize(canonical_path: Path, cache_root: Path, *, dataset_id: str, source_sha256: str, requested_tx_count: int, seed: int, variant_mode: str = "original_window", target_alpha: float | None = None, skew_axis: str | None = None, selection_mode: str = "contiguous_window", supported_counts: set[int] | frozenset[int] | None = None, variant_parameters: dict[str, Any] | None = None, truth_label: str = "real_observed", source_file_sha256: str | None = None, audit_metadata: dict[str, Any] | None = None) -> dict[str, Any]:
    # MBE_FW_RUNPREP_V1_COUNT: canonical bytes are verified against a complete receipt.
    canonical_hash = sha256_file(canonical_path)
    meta_path = canonical_path.parent / "canonical_summary.json"
    if dataset_id in {
        "farmersworld_20260908_v4", "fw_20260908_roles_v2",
        "henesys_20250612_v4", "henesys_20250824_v4",
        "hene_20250612_calls_v2", "hene_20250824_calls_v2",
    } and meta_path.is_file():
        meta = json.loads(meta_path.read_text(encoding="utf-8"))
        if meta.get("canonical_sha256") != canonical_hash or int(meta.get("row_count") or 0) <= 0:
            raise WorkloadDataError("canonical row-count receipt SHA256 mismatch")
        total = int(meta["row_count"])
    else:
        total = _canonical_count(canonical_path)
    spec, count, variant_mode, skew_axis = _selection_spec(
        dataset_id=dataset_id,
        source_sha256=source_sha256,
        canonical_sha256=canonical_hash,
        requested_tx_count=requested_tx_count,
        seed=seed,
        total=total,
        variant_mode=variant_mode,
        target_alpha=target_alpha,
        skew_axis=skew_axis,
        selection_mode=selection_mode,
        supported_counts=supported_counts,
        variant_parameters=variant_parameters,
    )
    materialized_id = hashlib.sha256(json.dumps(spec, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
    target = cache_root / "materialized" / materialized_id
    output = target / "workload.jsonl.gz"
    if output.is_file() and (target / "materialization_summary.json").is_file():
        summary = json.loads((target / "materialization_summary.json").read_text(encoding="utf-8"))
        if summary.get("materialized_sha256") == sha256_file(output):
            summary = dict(summary)
            summary["cache_hit"] = True
            if not summary.get("selection_digest"):
                selected_preview = _selection_preview(
                    canonical_path,
                    dataset_id=dataset_id,
                    source_sha256=source_sha256,
                    requested_tx_count=requested_tx_count,
                    seed=seed,
                    variant_mode=variant_mode,
                    target_alpha=target_alpha,
                    skew_axis=skew_axis,
                    selection_mode=selection_mode,
                    supported_counts=supported_counts,
                    variant_parameters=variant_parameters,
                )
                summary["selection_digest"] = selected_preview["selection_digest"]
                summary["selected_window_preview"] = selected_preview
            return summary
        raise WorkloadDataError("materialization cache hash mismatch")
    start = _selection_start(spec, total, count)
    base_hash_builder = hashlib.sha256()
    base_records: list[dict[str, Any]] | None = [] if _is_derived_variant(variant_mode) else None
    # MBE_FW_RUNPREP_V1_WINDOW: identical records, offsets, and V4 digests.
    fast_exact = (
        dataset_id in {"farmersworld_20260908_v4", "fw_20260908_roles_v2",
                       "henesys_20250612_v4", "henesys_20250824_v4",
                       "hene_20250612_calls_v2", "hene_20250824_calls_v2"}
        and variant_mode == "original_window" and count <= 100_000
    )
    if fast_exact:
        base_records = []
    selected_start_ms: int | None = None
    selected_end_ms: int | None = None
    for record in _window(canonical_path, start, count):
        base_hash_builder.update(_canonical_bytes(record))
        selected_start_ms = record["timestamp_ms"] if selected_start_ms is None else selected_start_ms
        selected_end_ms = record["timestamp_ms"]
        if base_records is not None:
            base_records.append(record)
    base_hash = base_hash_builder.hexdigest()
    selected: Iterator[dict[str, Any]] | list[dict[str, Any]]
    if fast_exact:
        if base_records is None or len(base_records) != count:
            raise WorkloadDataError("bounded window selection incomplete")
        selected = iter(base_records)
        selected_preview = _selected_window_preview(
            spec, base_records, start=start, count=count,
            selected_start_ms=selected_start_ms, selected_end_ms=selected_end_ms,
            base_window_sha256=base_hash, shards=4,
        )
    else:
        if base_records is None:
            selected = _window(canonical_path, start, count)
        else:
            selected = _zipf_records(base_records, float(target_alpha), str(skew_axis), _zipf_seed(spec, base_hash))
        selected_preview = _selection_preview(
            canonical_path,
            dataset_id=dataset_id,
            source_sha256=source_sha256,
            requested_tx_count=requested_tx_count,
            seed=seed,
            variant_mode=variant_mode,
            target_alpha=target_alpha,
            skew_axis=skew_axis,
            selection_mode=selection_mode,
            supported_counts=supported_counts,
            variant_parameters=variant_parameters,
        )
    target.parent.mkdir(parents=True, exist_ok=True)
    temporary = Path(tempfile.mkdtemp(prefix=f".{materialized_id}.", dir=target.parent))
    try:
        occurrences: Counter[int] = Counter()
        skew_keys: Counter[str] = Counter()
        materialized_state_key_touches: Counter[str] = Counter()
        senders: set[str] = set()
        receivers: set[str] = set()
        operation_counts: Counter[str] = Counter()
        total_count = 0
        with (temporary / "workload.jsonl.gz").open("wb") as raw:
            with gzip.GzipFile(filename="", mode="wb", fileobj=raw, compresslevel=9, mtime=0) as compressed:
                for index, record in enumerate(selected):
                    occurrence = occurrences[record["source_row_index"]]
                    occurrences[record["source_row_index"]] += 1
                    if skew_axis and record.get("skew_keys", {}).get(skew_axis):
                        skew_keys[record["skew_keys"][skew_axis]] += 1
                    elif record.get("routing_target_key"):
                        skew_keys[str(record["routing_target_key"])] += 1
                    senders.add(str(record["sender_id"]))
                    if record.get("receiver_id"):
                        receivers.add(str(record["receiver_id"]))
                    operation_counts[str(record["operation_type"])] += 1
                    for state_key in set(str(key) for key in (record.get("state_keys") or []) if str(key)):
                        materialized_state_key_touches[state_key] += 1
                    total_count += 1
                    compressed.write(_canonical_bytes(_materialized_record(record, materialized_id, index, occurrence)))
        skew = _skew_statistics(skew_keys, senders, receivers, total_count, occurrences, skew_axis)
        theta_fit = _finite_zipf_metrics(materialized_state_key_touches)
        effective_audit = dict(audit_metadata or {})
        if dataset_id == "alien_worlds_layered_v2_controlled":
            effective_audit.update({
                "target_access_theta": (spec.get("variant_parameters") or {}).get("target_theta"),
                "measured_access_theta": theta_fit["theta"],
                "theta_axis": "unique_transaction_state_key_touches",
                "theta_fit_ks": theta_fit["ks"],
                "theta_touch_count": theta_fit["touches"],
                "theta_unique_state_key_count": theta_fit["unique_keys"],
            })
        summary = dict(spec)
        routing_source_basis = str(selected_preview.get("routing_source_basis") or "runtime_identity")
        expected_cross_shard_count = int(selected_preview.get("cross_shard_count") or 0) if routing_source_basis == "logical_routing_key" else 0
        expected_cross_shard_ratio = float(selected_preview.get("cross_shard_ratio") or 0.0) if routing_source_basis == "logical_routing_key" else 0.0
        summary.update({"materialized_id": materialized_id, "actual_tx_count": total_count, "truth_label": truth_label, "source_file_sha256": source_file_sha256, "audit_metadata": effective_audit, "start_offset": start, "end_offset": start + total_count - 1, "selected_time_start_ms": selected_start_ms, "selected_time_end_ms": selected_end_ms, "base_window_sha256": base_hash, "selection_digest": selected_preview["selection_digest"], "selected_window_preview": selected_preview, "routing_source_basis": routing_source_basis, "expected_cross_shard_count": expected_cross_shard_count, "expected_cross_shard_ratio": expected_cross_shard_ratio, "materialized_sha256": sha256_file(temporary / "workload.jsonl.gz"), "materialized_relative_path": f"materialized/{materialized_id}/workload.jsonl.gz", "operation_counts": dict(operation_counts), "category_counts": dict(operation_counts), "target_access_theta": effective_audit.get("target_access_theta"), "measured_access_theta": effective_audit.get("measured_access_theta"), "theta_axis": effective_audit.get("theta_axis"), "theta_fit_ks": effective_audit.get("theta_fit_ks"), "cache_hit": False, **skew})
        (temporary / "materialization_summary.json").write_text(json.dumps(summary, sort_keys=True, indent=2) + "\n", encoding="utf-8")
        (temporary / ".ready").write_text("ready\n", encoding="utf-8")
        try:
            os.replace(temporary, target)
            return summary
        except OSError:
            if output.is_file() and (target / "materialization_summary.json").is_file() and (target / ".ready").is_file():
                existing = json.loads((target / "materialization_summary.json").read_text(encoding="utf-8"))
                if existing.get("materialized_sha256") == sha256_file(output):
                    shutil.rmtree(temporary, ignore_errors=True)
                    existing = dict(existing); existing["cache_hit"] = True
                    return existing
            raise
    except Exception:
        shutil.rmtree(temporary, ignore_errors=True)
        raise


def materialize_request(request: WorkloadPreviewRequest) -> WorkloadMaterializeDTO:
    if request.source_type != "dataset" or request.plugin_id != "canonical_trace_replay":
        raise WorkloadDataError("dataset materialization requires canonical_trace_replay")
    manifest = load_manifest(request.dataset_id or "")
    available, _, blockers, _ = dataset_status(manifest)
    if not available:
        raise WorkloadDataError("; ".join(blockers or ["dataset is not selectable"]))
    if request.source_sha256 and request.source_sha256.lower() != str(manifest.get("source_sha256", "")).lower():
        raise WorkloadDataError("workload_source source_sha256 does not match manifest")
    definition = _variant_definition(manifest, request.variant_mode or "original_window")
    requested = int(manifest["row_count"]) if request.use_full_dataset else request.requested_tx_count
    if request.use_full_dataset and not manifest.get("allow_full_dataset", True):
        raise WorkloadDataError("full dataset mode is not supported")
    effective_request = request.model_copy(update={"requested_tx_count": requested})
    source_path, selected_manifest, definition, resolved = resolve_dataset_source(manifest, effective_request)
    selected_manifest["dataset_source_sha256"] = str(manifest.get("source_sha256") or "")
    parameters = dict(resolved.get("variant_parameters") or {})
    target_alpha = float(parameters["target_alpha"]) if "target_alpha" in parameters else request.target_alpha
    skew_axis = str(parameters["skew_axis"]) if "skew_axis" in parameters else request.skew_axis
    selection_mode = str(definition.get("selection_mode") or request.selection_mode)
    total_rows = int(manifest.get("row_count") or 0)
    supported_counts = {int(item) for item in manifest.get("supported_tx_counts") or supported_workload_counts()
                        if 0 < int(item) <= total_rows
                        and (manifest.get("allow_full_dataset", True) or int(item) < total_rows)}
    if not request.use_full_dataset and requested not in supported_counts:
        raise WorkloadDataError(f"requested tx count {requested} is not supported; dataset total is {total_rows}")
    if (
        selection_mode == "validated_prefix"
        and str(selected_manifest.get("source_layout") or "single_file") == "single_file"
        and str(selected_manifest.get("materialization_policy") or "")
        == "validated_prefix_attested_prefix_v1"
    ):
        canonical = build_validated_prefix_canonical(
            source_path,
            WORKLOAD_CACHE_ROOT,
            selected_manifest,
            requested_tx_count=requested,
        )
    else:
        canonical = build_canonical(source_path, WORKLOAD_CACHE_ROOT, selected_manifest)
    summary = materialize(
        WORKLOAD_CACHE_ROOT / canonical["canonical_relative_path"], WORKLOAD_CACHE_ROOT,
        dataset_id=manifest["dataset_id"], source_sha256=str(manifest.get("source_sha256") or canonical["source_sha256"]),
        requested_tx_count=requested, seed=request.seed, variant_mode=str(definition["variant_mode"]),
        target_alpha=target_alpha, skew_axis=skew_axis, selection_mode=selection_mode,
        supported_counts=supported_counts, variant_parameters=parameters, truth_label=str(manifest.get("truth_label") or "real_observed"),
        source_file_sha256=canonical.get("source_file_sha256"), audit_metadata=resolved.get("prefix_audit"),
    )
    parameter_text = ",".join(f"{key}={parameters[key]}" for key in sorted(parameters))
    variant_id = f"{definition['variant_mode']}:count={requested}:seed={request.seed}:{parameter_text}"
    summary.update({"variant_id": variant_id, "variant_parameters": parameters, "selection_mode": selection_mode})
    return WorkloadMaterializeDTO(
        dataset_id=manifest["dataset_id"], materialized_id=summary["materialized_id"], variant_id=variant_id,
        variant_mode=str(definition["variant_mode"]), selection_mode=selection_mode, variant_parameters=parameters,
        truth_label=str(manifest.get("truth_label") or "real_observed"), materialized_relative_path=summary["materialized_relative_path"],
        canonical_relative_path=canonical["canonical_relative_path"], source_sha256=str(manifest.get("source_sha256") or canonical["source_sha256"]),
        source_file_sha256=canonical.get("source_file_sha256"), canonical_sha256=canonical["canonical_sha256"], materialized_sha256=summary["materialized_sha256"],
        requested_tx_count=requested, actual_tx_count=summary["actual_tx_count"], seed=request.seed, target_alpha=target_alpha,
        cache_hit=bool(summary.get("cache_hit")), summary=summary,
    )

def materialized_absolute_path(relative_path: str) -> Path:
    candidate = (WORKLOAD_CACHE_ROOT / relative_path).resolve()
    root = WORKLOAD_CACHE_ROOT.resolve()
    try:
        candidate.relative_to(root)
    except ValueError as exc:
        raise WorkloadDataError("materialized path escapes workload cache") from exc
    return candidate


def workload_artifact_snapshots(source: dict[str, Any], materialized: dict[str, Any], manifest: dict[str, Any]) -> dict[str, dict[str, Any]]:
    redacted_manifest = {
        key: value for key, value in manifest.items()
        if key not in {"local_raw_path", "local_raw_relative_path"}
    }
    selection = {
        key: materialized.get(key)
        for key in ("materialized_id", "variant_id", "variant_mode", "selection_mode", "variant_parameters", "requested_tx_count", "actual_tx_count", "seed", "start_offset", "end_offset", "selected_time_start_ms", "selected_time_end_ms", "base_window_sha256", "source_file_sha256", "audit_metadata")
        if key in materialized
    }
    skew = {
        key: materialized.get(key)
        for key in ("target_alpha", "skew_axis", "target_access_theta", "measured_access_theta", "theta_axis", "theta_fit_ks", "theta_touch_count", "theta_unique_state_key_count", "gini", "hhi", "top_1_ratio", "top_10_ratio", "top_100_ratio", "duplicate_source_row_count", "duplicate_source_row_ratio", "unique_sender_count", "unique_receiver_count", "unique_skew_key_count", "unique_buyer_count", "unique_seller_count", "unique_contract_count")
        if key in materialized
    }
    return {
        "workload_manifest_snapshot.json": redacted_manifest,
        "workload_source_spec.json": source,
        "workload_selection.json": selection,
        "workload_skew_report.json": skew,
        "workload_materialization_summary.json": materialized,
    }


def write_validation_report(summary: CsvValidationSummary, reports_root: Path) -> Path:
    reports_root.mkdir(parents=True, exist_ok=True)
    target = reports_root / f"validation-{summary.source_sha256[:16]}.json"
    target.write_text(json.dumps(asdict(summary), sort_keys=True, indent=2) + "\n", encoding="utf-8")
    return target
