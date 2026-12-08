"""Run the small, independent committee V4 API acceptance matrix."""

from __future__ import annotations

import argparse
import json
from pathlib import Path
from statistics import mean, stdev
import subprocess
import time
from urllib.error import HTTPError

from mbe_v6 import read_json


PAPER = "recon_paper_model_v1"
AUTHOR = "recon_author_model_v1"
FIXED = "offline_fixed_v1"
PERIODIC = "offline_periodic_partial_v1"
ROOT = Path(__file__).resolve().parents[1]


def write(path: Path, data) -> None:
    with path.open("x", encoding="utf-8") as file:
        json.dump(data, file, indent=2, ensure_ascii=False)
        file.write("\n")


def rejected(call, status: int) -> None:
    try:
        call()
    except HTTPError as exc:
        assert exc.code == status, exc.read().decode("utf-8")
    else:
        raise AssertionError(f"request should return HTTP {status}")


def check(base: str, output: Path) -> None:
    output.mkdir(parents=True, exist_ok=False)
    send = lambda path, data=None: read_json(base + path, data=data)
    defaults = send("/capabilities")["default"]
    params = defaults["parameters"]
    cases = {
        "repeated_comparison": {**defaults, "methods": [FIXED, PERIODIC, PAPER], "replicates": 3, "workers": 2},
        "alpha_comparison": {**defaults, "methods": [FIXED, PERIODIC, PAPER], "replicates": 3,
                             "scan": {"parameter": "alpha0", "values": [0.1, 0.2, 0.3]}},
        "author_model": {**defaults, "methods": [AUTHOR], "seed": "71", "trace": True,
                         "parameters": {**params, "distribution": "triangular", "initial_reputation": "normal"}},
        "paper_point": {**defaults, "replicates": 2, "workers": 2,
                        "parameters": {**params, "nodes": 5000, "committee_size": 100, "rounds": 10000, "alpha0": .4}},
    }
    large_preview = send("/preview", {**cases["paper_point"], "replicates": 100})
    assert large_preview["estimated_work"] == 5_000_000_000
    assert large_preview["total_replicates"] == 100
    write(output / "paper_100_preflight.json", large_preview)
    for bad in ({**defaults, "unknown": True}, {**defaults, "parameters": {**params, "alpha0": "0.2"}},
                {**defaults, "scan": {"parameter": "alpha0", "values": [0.1, 0.1]}},
                {**cases["paper_point"], "replicates": 101},
                {**defaults, "seed": "9223372036854775807", "replicates": 2},
                {**defaults, "parameters": {**params, "committee_size": 17}}):
        rejected(lambda: send("/preview", bad), 422)
    plan = send("/preview", defaults)
    rejected(lambda: send("/runs", {"request": {**defaults, "seed": "12"}, "preview_digest": plan["preview_digest"]}), 409)
    groups = {}
    for case, config in cases.items():
        config = {**config, "name": f"V4 {case}"}
        plan = send("/preview", config)
        launch = send("/runs", {"request": config, "preview_digest": plan["preview_digest"]})
        run = launch["run_id"]
        print(f"{case} {run}", flush=True)
        for _ in range(250):
            state = send("/runs/" + run)
            if state["status"] not in {"queued", "running", "cancelling"}:
                break
            time.sleep(.2)
        assert state["status"] == "completed", state
        result = send(f"/runs/{run}/result")
        assert len(result["rows"]) == len(plan["rows"])
        assert sum(len(row["replicates"]) for row in result["rows"]) == plan["total_replicates"]
        for row in result["rows"]:
            rates = [rep["normal_success"] / rep["parameters"]["rounds"] for rep in row["replicates"]]
            metric = row["metrics"]["normal_success_rate"]
            assert metric["mean"] == mean(rates) and metric["sample_stddev"] == (stdev(rates) if len(rates) > 1 else None)
        if len(config["methods"]) > 1:
            assert result["paired_inputs"] and all(item["matched"] for item in result["paired_inputs"])
        assert send(f"/runs/{run}/configuration") == plan["configuration"]
        write(output / f"{case}_plan.json", plan)
        write(output / f"{case}_result.json", result)
        groups[case] = run
        if case == "author_model":
            row = plan["rows"][0]["row_id"]
            prefix = f"/runs/{run}/children/{row}/artifacts/"
            native = send(prefix + "stdout.json")
            info = send(prefix + "process.json")
            args = info["command"][:]
            args.remove("-watch-parent")
            trace = args.index("-trace")
            del args[trace:trace + 2]
            independent = json.loads(subprocess.run(args, cwd=ROOT / "executor", capture_output=True, check=True).stdout)
            assert independent == native
            write(output / "author_cli_match.json", {"command": args, "match": True, "native": native})
    first = next(item for item in send("/runs")["items"] if item["name"] == "V4 单方法真实仿真" and item["status"] == "completed")
    revived = send(f"/runs/{first['run_id']}/retry", {})
    for _ in range(100):
        end = send(f"/runs/{revived['run_id']}")
        if end["status"] == "completed":
            break
        time.sleep(.1)
    assert end["status"] == "completed" and end["retry_of"] == first["run_id"]
    assert end["run_id"] != first["run_id"]
    assert send(f"/runs/{first['run_id']}/result") == send(f"/runs/{revived['run_id']}/result")
    write(output / "acceptance.json", {"runs": groups, "retry_of": first["run_id"], "retry": end["run_id"],
                                       "invalid_and_stale_rejections": 7})


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    parser.add_argument("--url", default="http://127.0.0.1:8000")
    args = parser.parse_args()
    check(args.url.rstrip("/") + "/api/v6/committee-simulations", args.output)
