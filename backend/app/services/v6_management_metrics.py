"""Aggregate verified management receipts outside the business runtime."""

import json
import math
from pathlib import Path


def _percentile(durations: list[float], percentile: float) -> float | None:
    if not durations:
        return None
    return sorted(durations)[math.ceil(len(durations) * percentile) - 1]


def _availability(directory: Path, receipts: list[dict]) -> dict:
    path = directory / "availability.jsonl"
    if not path.is_file():
        return {"status": "not_collected"}
    with path.open("rb") as source:
        raw = source.read((16 << 20) + 1)
    if len(raw) > 16 << 20:
        raise ValueError("availability evidence exceeds the read budget")
    samples = [json.loads(line) for line in raw.splitlines()]
    if not samples:
        return {"status": "not_collected"}
    spans = []
    first = None
    last_available = None
    failures = 0
    blocking_refusals = 0
    nonces = set()
    for index, sample in enumerate(samples):
        result = sample["result"]
        members = result["head"]["members"]
        proofs = result["proofs"] or []
        signer_ids = {row["node_id"] for row in proofs}
        accepts = sum(row["accepting"] is True for row in proofs)
        if (
            len(members) != len(set(members)) or not members
            or len(signer_ids) != len(proofs) or not signer_ids.issubset(members)
            or any(type(row["accepting"]) is not bool for row in proofs)
            or result["quorum"] != 2 * len(members) // 3 + 1
            or result["accepts"] != accepts or result["nonce"] in nonces
        ):
            raise ValueError("inconsistent management probe proof metadata")
        nonces.add(result["nonce"])
        started, finished = sample["started_at_unix_nano"], sample["completed_at_unix_nano"]
        if finished < started or (index and started < samples[index - 1]["completed_at_unix_nano"]):
            raise ValueError("availability observations are out of order")
        available = result["accepts"] >= result["quorum"]
        if not available:
            failures += 1
            if len(proofs) - accepts > len(members) - result["quorum"]:
                blocking_refusals += 1
            if first is None:
                first = index
        if first is not None and (available or index == len(samples) - 1):
            opening = samples[first]["started_at_unix_nano"]
            last_failed = samples[index - int(available)]["completed_at_unix_nano"]
            epochs = [
                row["epoch"] for row in receipts if row["kind"] == "rotate_committee"
                and row["started_at_unix_nano"] <= last_failed and row["completed_at_unix_nano"] >= opening
            ]
            spans.append({
                "first_unsuccessful_probe_at_unix_nano": opening,
                "last_unsuccessful_probe_at_unix_nano": last_failed,
                "recovery_observed_at_unix_nano": finished if available else None,
                "previous_available_probe_at_unix_nano": last_available,
                "failed_sample_span_ms": (last_failed - opening) / 1_000_000,
                "bracketing_sample_span_ms": (finished - last_available) / 1_000_000 if available and last_available is not None else None,
                "overlapping_rotation_epochs": epochs,
            })
            first = None
        if available:
            last_available = started
    return {
        "status": "sampled",
        "metric_source": "signed_write_admission_readiness_at_observed_certified_head",
        "sample_count": len(samples),
        "unsuccessful_sample_count": failures,
        "samples_with_blocking_signed_refusals": blocking_refusals,
        "configured_interval_ms": samples[0]["configured_interval_ms"],
        "configured_deadline_ms": samples[0]["configured_deadline_ms"],
        "unsuccessful_runs": spans,
    }


def summarize_management(directory: Path, expected_operations: int, *, allow_incomplete: bool = False) -> dict:
    with (directory / "evidence.json").open("rb") as source:
        raw = source.read((8 << 20) + 1)
    if len(raw) > 8 << 20:
        raise ValueError("management evidence exceeds the read budget")
    evidence = json.loads(raw)
    published = [receipt for receipt in evidence["receipts"] if receipt["kind"] == "publish_config"]
    started = [item["started_at_unix_nano"] for item in published]
    completed = [item["completed_at_unix_nano"] for item in published]
    durations = [(last - first) / 1_000_000 for first, last in zip(started, completed, strict=True)]
    if len(published) > expected_operations or (not allow_incomplete and len(published) != expected_operations) or any(duration < 0 for duration in durations):
        raise ValueError("management publish receipts differ from the validated experiment")
    interval_ns = max(completed) - min(started) if started else 0
    rotations = [
        {
            "operation_id": item["operation_id"],
            "epoch": item["epoch"],
            "replaced": len(set(item["members"]) - set(item["before_members"])),
            "authorization_ms": (item["authorized_at_unix_nano"] - item["started_at_unix_nano"]) / 1_000_000,
            "readiness_ms": (item["ready_at_unix_nano"] - item["authorized_at_unix_nano"]) / 1_000_000,
            "application_ms": (item["completed_at_unix_nano"] - item["ready_at_unix_nano"]) / 1_000_000,
        }
        for item in evidence["receipts"] if item["kind"] == "rotate_committee"
    ]
    availability = _availability(directory, evidence["receipts"])
    return {
        "metric_source": "verified_management_receipts_relay_clock",
        "completed_configuration_publications": len(published),
        "planned_configuration_publications": expected_operations,
        "publication_completion_ratio": len(published) / expected_operations,
        "publication_window_ms": interval_ns / 1_000_000,
        "publication_ops_per_second": len(published) * 1_000_000_000 / interval_ns if interval_ns > 0 else None,
        "publication_latency_p50_ms": _percentile(durations, 0.50),
        "publication_latency_p99_ms": _percentile(durations, 0.99),
        "rotation_phases": rotations,
        "http_application_traffic": evidence["http_application_traffic"],
        "availability": availability,
        "service_unavailable_ms": None,
        "service_unavailable_reason": (
            "readiness is sampled; see observation and recovery windows"
            if availability["status"] == "sampled" else "independent availability probes were not collected"
        ),
    }
