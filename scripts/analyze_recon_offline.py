"""Summarize the pinned Table 4 point and matched small-pool runs."""

from __future__ import annotations

import argparse
import json
import math
from pathlib import Path
from statistics import mean, stdev


def load(path: Path):
    return json.loads(path.read_text(encoding="utf-8-sig"))


def describe(samples: list[float]) -> dict:
    # These are the two prespecified replication sizes, with Student t
    # intervals across replicate seeds rather than correlated rounds.
    quantile = {10: 2.262157, 100: 1.984217}[len(samples)]
    center = mean(samples)
    radius = quantile * stdev(samples) / math.sqrt(len(samples))
    return {"mean": center, "lower95": center - radius, "upper95": center + radius, "seeds": len(samples)}


def summarize(directory: Path) -> dict:
    table = {}
    for mode in ("paper", "author_code"):
        source = load(directory / f"{mode}-table4-replicates.json")
        replicates = source["replicates"]
        assert [row["seed"] for row in replicates] == list(range(1, 101))
        for row in replicates:
            parameters = row["parameters"]
            assert parameters["nodes"] == 5000 and parameters["committee_size"] == 100
            assert parameters["rounds"] == 10000 and parameters["alpha0"] == 0.4
            assert parameters["initial_reputation"] == "zero" and parameters["distribution"] == "exponential"
            assert row["normal_success"] + row["failure"] + row["simulated_forgery"] == parameters["rounds"]
        normal_all = describe([row["normal_success"] / 10000 for row in replicates])
        final_window = describe([row["last_window_normal_success"] / row["last_window_size"] for row in replicates])
        table[mode] = {
            "model": source["model"],
            "all_rounds": normal_all,
            "last_100_rounds": final_window,
            "difference_from_publication_final_100": final_window["mean"] - 0.987,
            "simulated_forgeries": sum(row["simulated_forgery"] for row in replicates),
        }

    comparisons = []
    for nodes in (16, 32, 64):
        for committee in (7, 10):
            for risk in ("fixed", "progressive"):
                arms = {
                    arm: load(directory / "offline-small-pool" / f"{nodes}-{committee}-{risk}-{arm}.json")["replicates"]
                    for arm in ("fixed", "periodic_partial", "paper")
                }
                for arm in arms.values():
                    assert [row["seed"] for row in arm] == list(range(21, 31))
                for left, middle, right in zip(*arms.values(), strict=True):
                    assert left["exogenous_input_digest"] == middle["exogenous_input_digest"] == right["exogenous_input_digest"]
                metrics = ("normal_success", "rounds_exceeding_f", "simulated_forgery", "total_replacements")
                comparisons.append({
                    "nodes": nodes,
                    "committee": committee,
                    "risk": risk,
                    "rounds": 200,
                    "arms": {arm: {metric: describe([item[metric] for item in rows]) for metric in metrics}
                             for arm, rows in arms.items()},
                    "paired_recon_minus_fixed_risk_rounds": describe([
                        row["rounds_exceeding_f"] - ref["rounds_exceeding_f"]
                        for row, ref in zip(arms["paper"], arms["fixed"], strict=True)
                    ]),
                    "paired_recon_minus_periodic_risk_rounds": describe([
                        row["rounds_exceeding_f"] - ref["rounds_exceeding_f"]
                        for row, ref in zip(arms["paper"], arms["periodic_partial"], strict=True)
                    ]),
                })
    return {
        "schema": "mbe_recon_offline_analysis_v1",
        "paper_table4_point": {"published_success_after_10000": 0.987, "results": table},
        "small_pool_native_budget": comparisons,
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    args = parser.parse_args()
    print(json.dumps(summarize(args.directory), indent=2))
