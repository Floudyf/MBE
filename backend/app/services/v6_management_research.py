"""Read management research evidence without running a committee policy."""

from __future__ import annotations

import csv
import json
import math
from collections import Counter
from collections.abc import Iterable
from pathlib import Path

from backend.app.services.v6_committee_statistics import summarize_public_statistics
from backend.app.models.v6_scenario import V6ManagementBehavior, V6ManagementResearch
from backend.app.services.v6_management_method_registry import FIXED_METHOD_ID, PERIODIC_METHOD_ID

MAX_RESEARCH_FILE_BYTES = 4 << 20
RESEARCH_STREAMS = {
    key: f"management/{key}.jsonl"
    for key in ("policy_decisions", "round_observations", "management_requests", "fault_truth", "membership_timeline", "rotation_phases")
}
RESEARCH_CONFIG = "management/research_config.json"
RESEARCH_RUNTIME_SUMMARY = "management/research_summary.json"
RESEARCH_SUMMARY = "management/research_analysis.json"
RESEARCH_REQUESTS_CSV = "management/research_requests.csv"
RESEARCH_RISK_CSV = "management/research_risk.csv"
REQUEST_STATES = ("offered", "admitted", "started", "certified", "applied", "failed", "timed_out", "unfinished")
_REQUEST_TERMINAL = ("applied", "failed", "timed_out", "unfinished")


def _read(root: Path, name: str) -> bytes:
    path = (root / name).resolve()
    if not path.is_relative_to(root.resolve()):
        raise ValueError("research evidence path leaves the run directory")
    with path.open("rb") as source:
        raw = source.read(MAX_RESEARCH_FILE_BYTES + 1)
    if len(raw) > MAX_RESEARCH_FILE_BYTES:
        raise ValueError("management research evidence exceeds read budget")
    return raw


def _rows(root: Path, stream: str, *, optional: bool = False) -> list[dict]:
    try:
        raw = _read(root, RESEARCH_STREAMS[stream])
    except FileNotFoundError:
        if optional:
            return []
        raise
    if raw and not raw.endswith(b"\n"):
        raise ValueError(f"incomplete {stream} record")
    records = [json.loads(line) for line in raw.splitlines()]
    if any(not isinstance(record, dict) for record in records):
        raise ValueError(f"invalid {stream} evidence")
    return records


def _timestamp(row: dict) -> int:
    value = row.get("timestamp_unix_nano")
    if type(value) is not int or value < 0:
        raise ValueError("invalid research evidence timestamp")
    return value


def _request_histories(records: Iterable[dict], expected: int) -> dict[str, dict]:
    histories: dict[str, dict] = {}
    offered_rounds: dict[int, str] = {}
    for row in records:
        rid, round_number, state = row.get("request_id"), row.get("offered_round"), row.get("status")
        if not isinstance(rid, str) or not rid or type(round_number) is not int or not 1 <= round_number <= expected:
            raise ValueError("invalid management request identity")
        if offered_rounds.setdefault(round_number, rid) != rid or state not in REQUEST_STATES:
            raise ValueError("duplicate offered round or unknown research request state")
        history = histories.setdefault(rid, {"request_id": rid, "offered_round": round_number, "states": {}})
        if history["offered_round"] != round_number or state in history["states"]:
            raise ValueError("repeated management request state or inconsistent offered round")
        history["states"][state] = _timestamp(row)
        if state == "offered" and type(row.get("planned_at_unix_nano")) is int:
            history["planned_at_unix_nano"] = row["planned_at_unix_nano"]
        if row.get("detail"):
            history["detail"] = str(row["detail"])
    for history in histories.values():
        states = history["states"]
        present = [state for state in _REQUEST_TERMINAL if state in states]
        if len(present) > 1 or "offered" not in states:
            raise ValueError("invalid terminal management request history")
        if "applied" in states and "certified" not in states:
            raise ValueError("management request applied without certification")
        sequence = [states[key] for key in ("offered", "admitted", "started", "certified", *present) if key in states]
        if sequence != sorted(sequence):
            raise ValueError("out-of-order management request state timestamps")
    return histories


def _counts_for_histories(histories: dict[str, dict], expected: int) -> dict[str, int]:
    seen = Counter(state for history in histories.values() for state in history["states"])
    return {
        **{state: seen[state] for state in REQUEST_STATES},
        "planned": expected,
        "not_observed": expected - seen["offered"],
        "unsettled_observed": seen["offered"] - sum(seen[state] for state in _REQUEST_TERMINAL),
    }


def request_counts(records: Iterable[dict], expected: int) -> dict[str, int]:
    return _counts_for_histories(_request_histories(records, expected), expected)


def _percentile(samples: list[float], p: float) -> float | None:
    if not samples:
        return None
    return sorted(samples)[math.ceil(len(samples) * p) - 1]


def _duration_ms(histories: Iterable[dict], first: str, last: str) -> list[float]:
    return [
        (history["states"][last] - history["states"][first]) / 1_000_000
        for history in histories if first in history["states"] and last in history["states"]
    ]


def _service(histories: dict[str, dict], config: dict) -> dict:
    values = histories.values()
    observations = [timestamp for history in values for timestamp in history["states"].values()]
    window_ns = max(observations) - min(observations) if observations else 0
    certification = _duration_ms(values, "offered", "certified")
    applied = _duration_ms(values, "offered", "applied")
    waiting = _duration_ms(values, "offered", "started")
    start, end = config.get("observation_started_at_unix_nano"), config.get("observation_ends_at_unix_nano")
    fixed_window = type(start) is int and type(end) is int and start < end
    certified_in_window, applied_in_window = None, None
    if fixed_window:
        certified_in_window = sum(start <= item["states"].get("certified", -1) <= end for item in values)
        applied_in_window = sum(start <= item["states"].get("applied", -1) <= end for item in values)
    return {
        "metric_source": "management_request_wall_clock_events",
        "observed_window_ms": window_ns / 1_000_000 if observations else None,
        "configured_window_ms": (end - start) / 1_000_000 if fixed_window else None,
        "certified_within_window": certified_in_window,
        "applied_within_window": applied_in_window,
        "certified_tps": certified_in_window * 1_000_000_000 / (end - start) if fixed_window else None,
        "applied_tps": applied_in_window * 1_000_000_000 / (end - start) if fixed_window else None,
        "latency_p50_ms": _percentile(certification, 0.5),
        "latency_p99_ms": _percentile(certification, 0.99),
        "application_p50_ms": _percentile(applied, 0.5),
        "application_p99_ms": _percentile(applied, 0.99),
        "queue_p50_ms": _percentile(waiting, 0.5),
        "queue_p99_ms": _percentile(waiting, 0.99),
        "certification_sample_count": len(certification),
        "application_sample_count": len(applied),
        "queue_sample_count": len(waiting),
    }


def _risk_samples(membership: list[dict], truth: list[dict], histories: dict[str, dict]) -> list[dict]:
    snapshots = sorted(membership, key=_timestamp)
    offered = sorted(histories.values(), key=lambda history: (history["states"]["offered"], history["offered_round"]))
    samples = []
    position = 0
    for history in offered:
        time = history["states"]["offered"]
        round_number = history["offered_round"]
        while position + 1 < len(snapshots) and _timestamp(snapshots[position + 1]) <= time:
            position += 1
        if not snapshots or _timestamp(snapshots[position]) > time:
            continue
        snapshot = snapshots[position]
        committee = snapshot["members"]
        if not committee or not all(isinstance(node_id, str) for node_id in committee) or len(set(committee)) != len(committee):
            raise ValueError("invalid research membership evidence")
        active = {
            row["node_id"] for row in truth if row["malicious"] is True
            and row["start_round"] <= round_number <= row["end_round"]
            and (round_number - row["start_round"]) % row.get("every", 1) == 0
        }
        count = len(active.intersection(committee))
        fault_budget = (len(committee) - 1) // 3
        samples.append({
            "offered_round": round_number, "timestamp_unix_nano": time, "epoch": snapshot["epoch"],
            "committee_size": len(committee), "malicious_member_count": count, "fault_budget": fault_budget,
            "above_fault_budget": count > fault_budget,
        })
    return samples


def _write_csv(path: Path, columns: tuple[str, ...], rows: Iterable[dict]) -> None:
    with path.open("w", encoding="utf-8", newline="") as output:
        writer = csv.DictWriter(output, fieldnames=columns)
        writer.writeheader()
        writer.writerows(rows)


def write_research_summary(root: Path, plan: dict, *, runtime: dict | None = None) -> dict:
    config = json.loads(_read(root, RESEARCH_CONFIG))
    observed_research = V6ManagementResearch.model_validate(config.get("research"))
    planned_research = V6ManagementResearch.model_validate(plan["research"])
    if observed_research != planned_research or any(config.get(key) != plan.get(key) for key in ("method", "operations")):
        raise ValueError("runtime research configuration differs from the frozen plan")
    requests = _rows(root, "management_requests")
    histories = _request_histories(requests, plan["operations"])
    counts = _counts_for_histories(histories, plan["operations"])
    if runtime is not None and (
        any(runtime.get(state) != counts[state] for state in REQUEST_STATES)
        or runtime.get("not_offered") != counts["not_observed"]
    ):
        raise ValueError("management research runtime summary disagrees with request events")
    observations = _rows(root, "round_observations")
    decisions = _rows(root, "policy_decisions", optional=plan.get("method") is None)
    memberships = _rows(root, "membership_timeline")
    rotations = _rows(root, "rotation_phases")
    truth = _rows(root, "fault_truth")
    observed_faults = [V6ManagementBehavior.model_validate({key: value for key, value in row.items() if key != "malicious"}) for row in truth]
    if observed_faults != planned_research.faults or any(
        row.get("malicious") is not (fault.behavior != "slow")
        for row, fault in zip(truth, observed_faults, strict=True)
    ):
        raise ValueError("management fault truth differs from the frozen trajectory")
    samples = _risk_samples(memberships, truth, histories)
    count_over_budget = sum(row["above_fault_budget"] for row in samples)
    status = (
        "partial_evidence" if runtime is None or counts["not_observed"] or counts["unsettled_observed"]
        else "all_requests_observed"
    )
    method = plan.get("method")
    method_id = method["id"] if method else PERIODIC_METHOD_ID if plan["replace_count"] else FIXED_METHOD_ID
    summary = {
        "schema_version": "mbe_v6_management_research_summary_v1",
        "run_type": "real_cluster",
        "status": status,
        "method_id": method_id,
        "parameters": method["parameters"] if method else {
            "replace_count": plan["replace_count"], "member_selection_policy": plan.get("member_selection_policy", "sha256_seeded_v1"),
        },
        "request_counts": counts,
        "service": _service(histories, config),
        "risk": {
            "source": "configured_fault_truth_at_public_offers_and_observed_certified_membership",
            "samples": samples,
            "sample_count": len(samples),
            "above_fault_budget_count": count_over_budget,
            "above_fault_budget_rate": count_over_budget / len(samples) if samples else None,
            "above_fault_budget_sample_span_ms": sum(
                (second["timestamp_unix_nano"] - first["timestamp_unix_nano"]) / 1_000_000
                for first, second in zip(samples, samples[1:])
                if first["above_fault_budget"] and second["offered_round"] == first["offered_round"] + 1
            ) if len(samples) >= 2 else None,
            "certificate_history_correctness_passed": runtime.get("certificate_integrity_passed") if runtime else None,
            "observed_uncertified_round_count": sum(row["outcome"] == "failed" for row in observations),
        },
        "analysis_v4": summarize_public_statistics(histories, plan["operations"], memberships, truth, observations),
        "rotation_decisions": {
            "decision_count": len(decisions),
            "by_status": dict(Counter(row["status"] for row in decisions)),
            "activated_count": sum(snapshot["epoch"] > 0 for snapshot in memberships),
            "phases_by_status": dict(Counter(row["status"] for row in rotations)),
        },
        "runtime": runtime,
        "artifacts": {
            **{key: value for key, value in RESEARCH_STREAMS.items() if (root / value).is_file()},
            "research_config": RESEARCH_CONFIG,
            **({"runtime_summary": RESEARCH_RUNTIME_SUMMARY} if (root / RESEARCH_RUNTIME_SUMMARY).is_file() else {}),
            "summary_json": RESEARCH_SUMMARY,
            "requests_csv": RESEARCH_REQUESTS_CSV,
            "risk_csv": RESEARCH_RISK_CSV,
        },
    }
    _write_csv(root / RESEARCH_REQUESTS_CSV, ("request_id", "offered_round", "planned_at_unix_nano", *REQUEST_STATES, "detail"), (
        {key: value for key, value in history.items() if key != "states"} | history["states"]
        for history in sorted(histories.values(), key=lambda item: item["offered_round"])
    ))
    _write_csv(root / RESEARCH_RISK_CSV, ("offered_round", "timestamp_unix_nano", "epoch", "committee_size", "malicious_member_count",
                                        "fault_budget", "above_fault_budget"), samples)
    (root / RESEARCH_SUMMARY).write_text(json.dumps(summary, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    return summary
