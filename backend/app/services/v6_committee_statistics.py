"""Versioned descriptive statistics over existing management evidence."""

from __future__ import annotations

from bisect import bisect_right
from collections import Counter
from statistics import median


TERMINALS = ("applied", "failed", "timed_out", "unfinished")
PHASES = ("offered", "admitted", "started", "certified", "applied")


def terminal_class(history: dict) -> str:
    states = history["states"]
    detail = history.get("detail", "")
    terminal = next((key for key in TERMINALS if key in states), None)
    if terminal == "applied":
        return "applied"
    if terminal is None:
        return "certified_unapplied_unsettled" if "certified" in states else "unsettled"
    if "certified" in states:
        return "certified_unapplied_" + terminal
    if terminal in {"failed", "timed_out"}:
        return "uncertified_" + terminal
    if "admitted" not in states:
        return "queue_full" if detail == "queue_full" else "not_admitted_unknown"
    if "started" not in states:
        return "admitted_unstarted_" + ("no_further_proposal" if detail == "no_further_proposal" else "other")
    return "started_unfinished_" + ("no_further_proposal" if detail == "no_further_proposal" else "unknown")


def request_distribution(histories: dict, planned: int) -> dict:
    outcomes = Counter(terminal_class(item) for item in histories.values())
    counts = Counter(stage for item in histories.values() for stage in item["states"])
    violations = []
    for request, history in histories.items():
        states = history["states"]
        if any(right in states and left not in states for left, right in zip(PHASES, PHASES[1:])):
            violations.append(request)
    if counts["offered"] > planned or sum(outcomes.values()) != counts["offered"]:
        raise ValueError("management request counts are not conserved")
    return {
        "planned": planned, "not_observed": planned - counts["offered"], "offered": counts["offered"],
        "stages_nonexclusive": {stage: counts[stage] for stage in PHASES},
        "terminal_or_unsettled_exclusive": dict(sorted(outcomes.items())),
        "event_count_matches_denominator": True,
        "stage_order_violations": violations,
    }


def at_phase(histories: dict, memberships: list[dict], truth: list[dict], phase: str) -> dict:
    timed = sorted(memberships, key=lambda item: item["timestamp_unix_nano"])
    times = [item["timestamp_unix_nano"] for item in timed]
    result = []
    unresolved = 0
    for history in sorted(histories.values(), key=lambda item: item["offered_round"]):
        timestamp = history["states"].get(phase)
        if timestamp is None:
            continue
        index = bisect_right(times, timestamp) - 1
        if index < 0:
            unresolved += 1
            continue
        round_number = history["offered_round"]
        members = set(timed[index]["members"])
        planned = [fault for fault in truth if fault["node_id"] in members
                   and fault["start_round"] <= round_number <= fault["end_round"]
                   and (round_number - fault["start_round"]) % fault.get("every", 1) == 0]
        malicious = {item["node_id"] for item in planned if item["malicious"] is True}
        f = (len(members) - 1) // 3
        result.append({
            "offered_round": round_number, "timestamp_unix_nano": timestamp, "epoch": timed[index]["epoch"],
            "planned_malicious_behavior_members": len(malicious), "fault_budget": f,
            "above_fault_budget": len(malicious) > f,
            "planned_behaviors": dict(sorted(Counter(item["behavior"] for item in planned).items())),
        })
    above = sum(row["above_fault_budget"] for row in result)
    return {"phase": phase, "sample_count": len(result), "unresolved_membership": unresolved,
            "above_fault_budget": above, "above_fault_budget_ratio": above / len(result) if result else None,
            "samples": result}


def observed_behavior(observations: list[dict]) -> dict:
    outcomes = Counter()
    rounds = Counter()
    quorum_delays = []
    missing_timing = 0
    for row in observations:
        exchanges = [item for item in (row.get("exchanges") or []) if item.get("stage") == "vote"]
        members = set(row.get("members") or [])
        rounds[row["outcome"]] += 1
        outcomes.update(item["outcome"] for item in exchanges)
        if not members or not exchanges or any(not isinstance(item.get("completed_at_unix_nano"), int) for item in exchanges):
            missing_timing += 1
            continue
        finishes = [item["completed_at_unix_nano"] for item in exchanges]
        verified = {}
        for item in exchanges:
            if item["node_id"] in members and item["outcome"] == "verified_signature":
                timestamp = item["completed_at_unix_nano"]
                verified[item["node_id"]] = min(timestamp, verified.get(item["node_id"], timestamp))
        quorum = 2 * len(members) // 3 + 1
        if len(verified) >= quorum:
            quorum_delays.append((max(finishes) - sorted(verified.values())[quorum - 1]) / 1_000_000)
    return {
        "vote_exchange_outcomes": dict(outcomes), "publication_round_outcomes": dict(rounds),
        "quorum_timing": {
            "scope": "publication_vote_only_counterfactual_rpc_wait",
            "timed_quorum_samples": len(quorum_delays), "unavailable_timing_samples": missing_timing,
            "median_tail_ms": median(quorum_delays) if quorum_delays else None,
            "max_tail_ms": max(quorum_delays) if quorum_delays else None,
            "tail_ge_100ms": sum(value >= 100 for value in quorum_delays),
        },
    }


def summarize_public_statistics(histories: dict, planned: int, memberships: list[dict], truth: list[dict],
                                observations: list[dict]) -> dict:
    return {
        "schema_version": "mbe_management_statistics_v4",
        "requests": request_distribution(histories, planned),
        "risk": {
            "identity_corruption": None,
            "continuous_wall_clock_exposure": None,
            "sampling_scope": "planned_round_behavior_with_certified_membership_at_each_request_phase",
            "phases": {phase: at_phase(histories, memberships, truth, phase) for phase in ("offered", "started", "certified")},
        },
        "observations": observed_behavior(observations),
    }
