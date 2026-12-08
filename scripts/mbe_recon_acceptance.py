"""Prepare or run a paired ReCon management experiment through the V6 API."""

from __future__ import annotations

import argparse
import json
from pathlib import Path
import time

from mbe_v6 import V5_GROUPS, V6_GROUPS, read_json


ROOT = Path(__file__).resolve().parents[1]
METHOD = "recon_feedback_mbe_v1"
ARMS = ("fixed_v1", "periodic_partial_v1", METHOD)
TERMINAL = {"completed", "completed_with_failures", "cancelled", "failed", "interrupted"}


def fault(node: int, first: int, last: int, behavior: str, *, delay: int = 0, every: int = 1) -> dict:
    return {
        "node_id": f"m{node:02d}", "start_round": first, "end_round": last,
        "behavior": behavior, "delay_ms": delay, "every": every,
    }


def prepare(profile: str, seed: int, smoke: bool = False) -> dict:
    baseline = ROOT / "configs" / "experiments" / "v6_management_committee.json"
    experiment = json.loads(baseline.read_text(encoding="utf-8"))
    plan = experiment["experiment"]["plan"]
    plan["name"] = f"ReCon management comparison · {profile} · seed {seed}"
    plan["seeds"] = [seed]
    operations = 16 if smoke else 100
    candidate_count, committee_size = (8, 4) if smoke else (16, 7)
    interval = 4 if smoke else 10
    research = {
        "arrival_interval_ms": 50,
        "queue_capacity": 32,
        "drain_timeout_ms": 20000,
        "request_timeout_ms": 500,
        "faults": [],
    }
    if profile == "progressive":
        research["faults"] = (
            [fault(0, 4, 15, "withhold"), fault(1, 9, 13, "invalid_signature", every=2)]
            if smoke else [
                fault(0, 11, 90, "withhold"),
                fault(1, 25, 90, "invalid_signature", every=2),
                fault(2, 45, 85, "slow", delay=1200),
                fault(3, 60, 70, "withhold"),
                fault(8, 70, 90, "withhold"),
            ]
        )
    experiment["scenario"] = {
        "management": {
            "candidate_count": candidate_count, "committee_size": committee_size,
            "replace_count": 1 if smoke else 2, "operations": operations,
            "method": {
                "id": METHOD,
                "parameters": {
                    "mode": "paper", "distribution": "exponential", "initial_reputation": "zero",
                    "feedback_window": 100, "divisor": 10, "schedule": "terminal_v1",
                    "warmup_rounds": 0, "evaluation_every": interval,
                },
            },
            "research": research,
        },
        "events": [
            {
                "id": f"rotation_{count}", "type": "management_rotation",
                "trigger": {"kind": "management_operations", "value": count},
            }
            for count in range(interval, operations, interval)
        ],
    }
    experiment["scan"] = {"axes": [{"parameter": "management.method_id", "values": list(ARMS)}]}
    return experiment


def write_json(path: Path, record: dict) -> None:
    with path.open("x", encoding="utf-8", newline="\n") as stream:
        json.dump(record, stream, ensure_ascii=False, indent=2)
        stream.write("\n")


def run(url: str, request: dict, output: Path, timeout: int) -> dict:
    preview = read_json(url + "/api/v6/experiments/preview", data=request)
    write_json(output / "preview.json", preview)
    rows = preview.get("rows", [])
    if preview.get("blockers") or [row.get("scan_value") for row in rows] != list(ARMS) or not all(
        row.get("runnable") is True for row in rows
    ):
        raise RuntimeError(f"paired preflight did not produce three runnable arms: {output / 'preview.json'}")
    conditions = [row["v6"]["management_comparison"]["conditions_digest"] for row in rows]
    if not conditions[0] or len(set(conditions)) != 1:
        raise RuntimeError("the reference arms do not share the same frozen conditions")
    launch = read_json(url + V6_GROUPS, data={**request, "preview_digest": preview["preview_digest"]})
    write_json(output / "launch.json", launch)
    group = launch["run_group_id"]
    print(f"{group} started", flush=True)
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        current = read_json(url + f"{V5_GROUPS}/{group}")
        status = current["group"]["status"]
        if status in TERMINAL:
            write_json(output / "terminal.json", current)
            return {"run_group_id": group, "status": status, "conditions_digest": conditions[0]}
        time.sleep(2)
    raise TimeoutError(f"{group} is still active, see the RunGroup or resume observation")


def main() -> None:
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--url", default="http://127.0.0.1:8000")
    cli.add_argument("--profile", choices=("normal", "progressive"), required=True)
    cli.add_argument("--seed", type=int, default=11)
    cli.add_argument("--output", type=Path, required=True)
    cli.add_argument("--smoke", action="store_true")
    cli.add_argument("--prepare-only", action="store_true")
    cli.add_argument("--timeout", type=int, default=1800)
    args = cli.parse_args()
    args.output.mkdir(parents=True, exist_ok=False)
    request = prepare(args.profile, args.seed, args.smoke)
    write_json(args.output / "request.json", request)
    if not args.prepare_only:
        print(json.dumps(run(args.url.rstrip("/"), request, args.output, args.timeout)))


if __name__ == "__main__":
    main()
