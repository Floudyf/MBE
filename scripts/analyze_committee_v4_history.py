"""Read V3's preserved raw timeline and emit independently versioned V4 analysis."""

from __future__ import annotations

import argparse
import csv
from hashlib import sha256
import json
from pathlib import Path

from backend.app.services.v6_committee_statistics import summarize_public_statistics
from backend.app.services.v6_management_research import _request_histories, _service


def load_json(path: Path):
    return json.loads(path.read_bytes())


def recalculate(root: Path, output: Path) -> None:
    rows = load_json(root / "compare.json")["children"]
    output.mkdir(parents=True, exist_ok=False)
    summary = []
    for item in rows:
        run = item["run_id"]
        directory = root / run / "management"
        inputs: dict[str, str] = {}

        def evidence(name: str):
            raw = (directory / name).read_bytes()
            inputs[name] = sha256(raw).hexdigest()
            if name.endswith(".jsonl"):
                return [json.loads(line) for line in raw.splitlines() if line.strip()]
            return json.loads(raw)

        config = evidence("research_config.json")
        planned = config["operations"]
        histories = _request_histories(evidence("management_requests.jsonl"), planned)
        stats = summarize_public_statistics(histories, planned, evidence("membership_timeline.jsonl"),
                                           evidence("fault_truth.jsonl"), evidence("round_observations.jsonl"))
        evidence("rotation_phases.jsonl")
        service = _service(histories, config)
        stats.update(run_id=run, case=item["case"], method_id=item["method_id"], seed=item["seed"],
                     input_sha256=inputs, prior_certified=item["certified"], prior_applied=item["applied"],
                     service=service, latency_scope="samples_that_reached_the_respective_stage",
                     prior_offered_risk_above_budget=item["above_fault_budget"])
        assert stats["requests"]["stages_nonexclusive"]["certified"] == int(item["certified"])
        assert stats["requests"]["stages_nonexclusive"]["applied"] == int(item["applied"])
        assert stats["risk"]["phases"]["offered"]["above_fault_budget"] == int(item["above_fault_budget"])
        assert not stats["requests"]["stage_order_violations"]
        assert all(sha256((directory / name).read_bytes()).hexdigest() == value for name, value in inputs.items())
        (output / f"{run}.json").write_text(json.dumps(stats, indent=2) + "\n", encoding="utf-8")
        summary.append({
            "run_id": run, "case": item["case"], "method": item["method_id"], "seed": item["seed"],
            "offered": stats["requests"]["offered"],
            "certified": item["certified"], "applied": item["applied"],
            "terminal": stats["requests"]["terminal_or_unsettled_exclusive"],
            "offered_above_f": stats["risk"]["phases"]["offered"]["above_fault_budget"],
            "started_above_f": stats["risk"]["phases"]["started"]["above_fault_budget"],
            "certified_above_f": stats["risk"]["phases"]["certified"]["above_fault_budget"],
            **stats["observations"]["quorum_timing"],
        })
    (output / "history_v4.json").write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")
    with (output / "history_v4.csv").open("x", encoding="utf-8-sig", newline="") as stream:
        writer = csv.DictWriter(stream, list(summary[0]))
        writer.writeheader()
        writer.writerows({**row, "terminal": json.dumps(row["terminal"], sort_keys=True)} for row in summary)


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("history", type=Path)
    cli.add_argument("output", type=Path)
    args = cli.parse_args()
    recalculate(args.history, args.output)
