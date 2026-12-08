"""Persistent, separately bounded execution for the existing offline Go tool."""

from __future__ import annotations

from contextlib import suppress
import csv
from datetime import UTC, datetime
from hashlib import file_digest
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
from tempfile import NamedTemporaryFile
from threading import Lock, Thread
import time
from uuid import uuid4

from backend.app.core.paths import CACHE_ROOT, ROOT
from backend.app.models.v6_committee_simulation import (
    CROSS_ENGINE, METHODS, RAPIDCHAIN_MODEL, ZHANG_MODEL, CommitteeRequest, parse_configuration,
)
from backend.app.services.v5_real_cluster_runner import _terminate_process_tree
from backend.app.services.v6_cluster_coordination import try_file_lock
from backend.app.services.v6_committee_plans import ENGINE_SCHEMA, compile_plan, command, engine_version, validate_result
from backend.app.services import v6_committee_cross as cross
from backend.app.services import v6_committee_multishard as multi
from backend.app.services import v6_committee_zhang as zhang


ACTIVE = {"queued", "running", "cancelling"}
RUN_ID = re.compile(r"csim_[a-f0-9]{32}\Z")
ROW_ID = re.compile(r"[a-f0-9]{64}\Z")
EXECUTOR = ROOT / "executor"
RUN_FILES = {"plan.json", "result.json", "results.csv", "build_stdout.log", "build_stderr.log", "build_process.json"}
CHILD_FILES = {"stdout.json", "stderr.log", "process.json", "rounds.jsonl", "input.json", "build_stdout.log", "build_stderr.log", "build_process.json"}
WORKER_TIMEOUT = 1800
_worker_lock = Lock()
_workers = {}


class RunConflict(Exception):
    pass


class RunCancelled(Exception):
    pass


def now() -> str:
    return datetime.now(UTC).isoformat()


def root() -> Path:
    return Path(os.environ.get("MBE_COMMITTEE_SIM_ROOT") or CACHE_ROOT / "v6_committee_simulation").resolve()


def path_for(run_id: str) -> Path:
    if not RUN_ID.fullmatch(run_id):
        raise FileNotFoundError("unknown committee simulation")
    destination = root() / "runs" / run_id
    if not (destination / "run.json").is_file():
        raise FileNotFoundError("unknown committee simulation")
    return destination


def read(path: Path):
    with path.open(encoding="utf-8") as handle:
        return json.load(handle)


def _save_state(path: Path, record: dict) -> None:
    # Keep the temporary name short for deep Windows run directories.
    with NamedTemporaryFile(dir=path.parent, prefix=".cs", suffix=".tmp", delete=False) as handle:
        stage = Path(handle.name)
    try:
        with stage.open("w", encoding="utf-8") as output:
            json.dump(record, output, allow_nan=False)
            output.flush()
            os.fsync(output.fileno())
        for attempt in range(5):
            try:
                os.replace(stage, path)
                return
            except PermissionError:
                if attempt == 4:
                    raise
                time.sleep(.02)
    finally:
        stage.unlink(missing_ok=True)


def save(directory: Path, record: dict) -> None:
    _save_state(directory / "run.json", record)


def view(run_id: str) -> dict:
    dest = path_for(run_id)
    record = read(dest / "run.json")
    if record["status"] in ACTIVE:
        owner = try_file_lock(dest / "owner.lock")
        if owner:
            with owner:
                record = read(dest / "run.json")
                if record["status"] in ACTIVE:
                    for item in record["children"]:
                        if item["status"] in ACTIVE:
                            item["status"] = "interrupted"
                    record.update(status="interrupted", finished_at=now(), error="工作进程已退出，保留原始结果供核对")
                    save(dest, record)
        elif (dest / "cancel").exists():
            record["status"] = "cancelling"
    return record


def listing(project_id: str | None, limit: int) -> list[dict]:
    base = root() / "runs"
    cursor = sorted(base.glob("csim_*/run.json"), key=lambda path: path.stat().st_mtime_ns, reverse=True)
    results = []
    for record_path in cursor:
        record = read(record_path)
        if project_id and record["project_id"] != project_id:
            continue
        record = view(record["run_id"])
        results.append({k: v for k, v in record.items() if k != "children"})
        if len(results) >= limit:
            break
    return results


def stop(run_id: str) -> dict:
    dest = path_for(run_id)
    record = view(run_id)
    if record["status"] in ACTIVE:
        (dest / "cancel").touch(exist_ok=True)
    return view(run_id)


def cancelled(dest: Path) -> None:
    if (dest / "cancel").exists():
        raise RunCancelled()


def launch(request: CommitteeRequest, digest: str, parent_id: str | None = None) -> dict:
    plan = zhang.compile_committee(request)
    if plan["preview_digest"] != digest:
        raise RunConflict("预检已过期，请重新预检")
    base = root()
    base.mkdir(parents=True, exist_ok=True)
    host = Path(os.environ.get("MBE_COMMITTEE_SIM_LOCK") or Path.home() / ".mbe" / "committee-simulation.lock")
    host.parent.mkdir(parents=True, exist_ok=True)
    lease = try_file_lock(host)
    if not lease:
        raise RunConflict("本机已有委员会仿真实验运行")
    owner = None
    run_id = "csim_" + uuid4().hex
    dest = base / "runs" / run_id
    try:
        if shutil.disk_usage(base).free < 256 * 1024 * 1024:
            raise RunConflict("仿真实验所需磁盘空间不足")
        dest.mkdir(parents=True, exist_ok=False)
        owner = try_file_lock(dest / "owner.lock")
        if owner is None:
            raise RunConflict("无法取得仿真工作锁")
        _save_state(dest / "plan.json", plan)
        record = {
            "run_id": run_id, "name": request.name, "project_id": request.project_id,
            "execution_kind": "committee_simulation", "status": "queued",
            "preview_digest": digest, "created_at": now(), "retry_of": parent_id,
            "children": [{"row_id": row["row_id"], "model_id": row["model_id"], "status": "queued"}
                         for row in plan["rows"]],
        }
        save(dest, record)
        response = {**record, "children": [child.copy() for child in record["children"]]}
        with _worker_lock:
            worker = Thread(target=execute, args=(dest, plan, record, owner, lease), daemon=True)
            _workers[dest] = worker
            worker.start()
        return response
    except BaseException:
        if owner:
            owner.close()
        lease.close()
        with _worker_lock:
            _workers.pop(dest, None)
        raise


def retry(run_id: str) -> dict:
    if view(run_id)["status"] in ACTIVE:
        raise RunConflict("当前仿真实验尚未结束")
    plan = read(path_for(run_id) / "plan.json")
    return launch(parse_configuration(plan["configuration"]), plan["preview_digest"], run_id)


def run_process(args: list[str], dest: Path, stdout: Path, stderr: Path, *, watch_parent=False) -> dict:
    cancelled(dest)
    options = {"creationflags": subprocess.CREATE_NEW_PROCESS_GROUP} if os.name == "nt" else {"start_new_session": True}
    with stdout.open("xb") as output, stderr.open("xb") as errors:
        process = subprocess.Popen(args, cwd=EXECUTOR, stdin=subprocess.PIPE if watch_parent else subprocess.DEVNULL,
                                   stdout=output, stderr=errors, **options)
        started = now()
        stop = time.monotonic() + WORKER_TIMEOUT
        status = "exited"
        try:
            while process.poll() is None:
                if (dest / "cancel").exists() or time.monotonic() >= stop:
                    status = "cancelled" if (dest / "cancel").exists() else "timed_out"
                    break
                time.sleep(.05)
        finally:
            if process.poll() is None:
                _terminate_process_tree(process)
            if process.stdin:
                process.stdin.close()
            if process.poll() is None:
                process.kill()
            process.wait(timeout=10)
    return {
        "pid": process.pid, "command": args, "started_at": started, "finished_at": now(),
        "return_code": process.returncode, "status": status, "process_reaped": True,
    }


def binary_for(dest: Path, plan: dict, *, build_dir: Path | None = None) -> Path:
    version = plan["executor_version"]
    engine = plan.get("engine_id")
    if engine is None:
        source_version, entry = engine_version, "./cmd/mbe-recon-model"
    elif engine == multi.ENGINE_ID:
        source_version, entry = multi.version, multi.GO_PACKAGE
    elif engine == zhang.ENGINE_ID:
        source_version, entry = zhang.version, zhang.GO_PACKAGE
    else:
        raise ValueError("未知离线执行器")
    if source_version() != version:
        raise ValueError("离线执行器源码已改变，需要重新预检")
    folder = root() / "engine"
    folder.mkdir(exist_ok=True)
    file = folder / (version + (".exe" if os.name == "nt" else ""))
    if not file.is_file():
        build_dir = build_dir or dest
        temporary = file.with_name("building-" + uuid4().hex + file.suffix)
        try:
            launcher = shutil.which("go")
            if not launcher:
                raise RuntimeError("找不到 Go 工具链")
            info = run_process([launcher, "build", "-trimpath", "-o", str(temporary), entry],
                               dest, build_dir / "build_stdout.log", build_dir / "build_stderr.log")
            _save_state(build_dir / "build_process.json", info)
            if info["status"] == "cancelled":
                raise RunCancelled()
            if info["return_code"] != 0:
                raise RuntimeError("离线执行器构建失败，参见构建日志")
            if source_version() != version:
                raise ValueError("离线执行器源码在构建中改变")
            os.replace(temporary, file)
        finally:
            temporary.unlink(missing_ok=True)
    return file


def execute(dest: Path, plan: dict, record: dict, owner, lease) -> None:
    outputs = []
    current = None
    multishard = plan.get("engine_id") == multi.ENGINE_ID
    mixed = plan.get("engine_id") == "mixed"
    is_cross = plan.get("engine_id") == CROSS_ENGINE
    try:
        record.update(status="running", started_at=now())
        save(dest, record)
        if is_cross:
            execute_cross(dest, plan, record, outputs)
            return
        if mixed:
            execute_mixed(dest, plan, record, outputs)
            return
        binary = binary_for(dest, plan)
        with binary.open("rb") as stream:
            fingerprint = file_digest(stream, "sha256").hexdigest()
        for row, current in zip(plan["rows"], record["children"], strict=True):
            cancelled(dest)
            current.update(status="running")
            save(dest, record)
            target = dest / "children" / row["row_id"]
            target.mkdir(parents=True)
            output = target / "stdout.json"
            if multishard:
                frozen = target / "input.json"
                _save_state(frozen, row["input"])
                args = [str(binary), "-input", str(frozen), "-watch-parent-stdin"]
            else:
                args = command(binary, row, plan, target)
            info = run_process(args, dest, output, target / "stderr.log", watch_parent=True)
            info["executor_sha256"] = fingerprint
            _save_state(target / "process.json", info)
            if info["status"] == "cancelled":
                raise RunCancelled()
            if info["return_code"] != 0 or info["status"] != "exited":
                raise RuntimeError(f"Go 离线程序退出码 {info['return_code']}，状态 {info['status']}，参见日志")
            if output.stat().st_size > 12 * 1024 * 1024:
                raise ValueError("Go 输出超过读取上限")
            result = read(output)
            metrics = multi.validate_multishard(result, row) if multishard else validate_result(result, row)
            outputs.append({
                "row_id": row["row_id"], "model_id": row["model_id"], "scan_value": row["scan_value"],
                "metrics": metrics, "replicates": [{**item, "seed": str(item["seed"])} for item in result["replicates"]],
            })
            current["status"] = "completed"
            save(dest, record)
        cancelled(dest)
        record["status"] = "completed"
    except RunCancelled:
        record.update(status="cancelled", error="仿真实验已取消")
    except Exception as exc:
        record.update(status="failed", error=str(exc))
    finally:
        try:
            for child in record["children"]:
                if child["status"] == "queued":
                    child["status"] = "not_started"
                elif child["status"] == "running":
                    child["status"] = record["status"]
            if is_cross:
                write_cross_results(dest, plan, outputs, record["children"])
                record["result_available"] = True
            elif outputs:
                if mixed:
                    write_mixed_results(dest, plan, outputs)
                    record["result_available"] = True
                elif multishard:
                    write_multishard_results(dest, plan, outputs)
                else:
                    write_results(dest, outputs)
            record["finished_at"] = now()
            save(dest, record)
        except Exception as exc:
            record.update(status="failed", error=f"写入仿真结果失败：{exc}", finished_at=now())
            with suppress(OSError):
                save(dest, record)
        finally:
            owner.close()
            lease.close()
            with _worker_lock:
                _workers.pop(dest, None)


def execute_cross(dest, plan, record, outputs):
    for row, child in zip(plan["rows"], record["children"], strict=True):
        cancelled(dest)
        child["status"] = "running"
        save(dest, record)
        try:
            metrics, samples = run_cross_row(dest, plan, row)
            failed = sum(item.get("status", "completed") != "completed" for item in samples)
            child.update(status="failed" if failed else "completed", failed_samples=failed,
                         completed_samples=len(samples) - failed)
            if failed:
                child["error"] = "部分或全部种子由仿真模型判定失败，详情见原始样本。"
            outputs.append({"row_id": row["row_id"], "metrics": metrics, "replicates": samples})
        except RunCancelled:
            raise
        except Exception as exc:
            child.update(status="failed", error=str(exc), completed_samples=0, failed_samples=0)
        save(dest, record)
    cancelled(dest)
    if any(child["status"] == "failed" for child in record["children"]):
        record.update(status="failed", error="有子实验或种子未完成，已保留原始输出及失败原因。")
    else:
        record["status"] = "completed"


def cross_validator(row):
    identity = (row["topology"], row["engine_id"], row["engine_schema"])
    if identity == ("single", None, ENGINE_SCHEMA) and row["model_id"] in METHODS:
        return validate_result
    if identity == ("multi", multi.ENGINE_ID, multi.ENGINE_SCHEMA) and row["model_id"] == RAPIDCHAIN_MODEL:
        return multi.validate_multishard
    if identity == ("multi", zhang.ENGINE_ID, zhang.ENGINE_SCHEMA) and row["model_id"] == ZHANG_MODEL:
        return zhang.validate_zhang
    raise ValueError("冻结行的研究拓扑、模型和执行器不匹配")


def run_cross_row(dest, plan, row):
    validate = cross_validator(row)
    target = dest / "children" / row["row_id"]
    target.mkdir(parents=True)
    if row["topology"] == "multi":
        frozen = target / "input.json"
        _save_state(frozen, row["input"])
    binary = binary_for(dest, row, build_dir=target)
    with binary.open("rb") as stream:
        fingerprint = file_digest(stream, "sha256").hexdigest()
    if row["topology"] == "single":
        args = command(binary, row, plan, target)
    else:
        args = [str(binary), "-input", str(frozen), "-watch-parent-stdin"]
    output = target / "stdout.json"
    info = run_process(args, dest, output, target / "stderr.log", watch_parent=True)
    _save_state(target / "process.json", {**info, "executor_sha256": fingerprint, "engine_id": row["engine_id"]})
    if info["status"] == "cancelled":
        raise RunCancelled()
    if info["return_code"] != 0 or info["status"] != "exited":
        raise ValueError(f"Go 离线程序退出码 {info['return_code']}，状态 {info['status']}，参见日志")
    if output.stat().st_size > 12 * 1024 * 1024:
        raise ValueError("Go 输出超过读取上限")
    raw = read(output)
    metrics = validate(raw, row)
    return metrics, [{**sample, "seed": str(sample["seed"])} for sample in raw["replicates"]]


def write_cross_results(dest, plan, outputs, children):
    result = cross.build_result(plan, outputs, children)
    with (dest / "results.csv").open("x", encoding="utf-8-sig", newline="") as stream:
        writer = csv.DictWriter(stream, cross.CSV_FIELDS, extrasaction="ignore")
        writer.writeheader()
        writer.writerows(cross.csv_rows(result))
    _save_state(dest / "result.json", result)


def execute_mixed(dest, plan, record, outputs):
    for row, child in zip(plan["rows"], record["children"], strict=True):
        cancelled(dest)
        child["status"] = "running"
        save(dest, record)
        try:
            target = dest / "children" / row["row_id"]
            target.mkdir(parents=True)
            _save_state(target / "input.json", row["input"])
            binary = binary_for(dest, row, build_dir=target)
            with binary.open("rb") as stream:
                fingerprint = file_digest(stream, "sha256").hexdigest()
            output = target / "stdout.json"
            info = run_process([str(binary), "-input", str(target / "input.json"), "-watch-parent-stdin"],
                               dest, output, target / "stderr.log", watch_parent=True)
            _save_state(target / "process.json", {**info, "executor_sha256": fingerprint, "engine_id": row["engine_id"]})
            if info["status"] == "cancelled":
                raise RunCancelled()
            if info["return_code"] or info["status"] != "exited":
                raise ValueError(f"Go 离线程序退出码 {info['return_code']}，状态 {info['status']}，参见日志")
            if output.stat().st_size > 12 * 1024 * 1024:
                raise ValueError("Go 输出超过读取上限")
            raw = read(output)
            validate = zhang.validate_zhang if row["engine_id"] == zhang.ENGINE_ID else multi.validate_multishard
            metrics = validate(raw, row)
            samples = raw["replicates"]
            failed = sum(item.get("status", "completed") != "completed" for item in samples)
            child.update(status="failed" if failed else "completed", failed_samples=failed,
                         completed_samples=len(samples) - failed)
            outputs.append({"row_id": row["row_id"], "model_id": row["model_id"], "scan_value": row["scan_value"],
                            "metrics": metrics, "replicates": samples})
        except RunCancelled:
            raise
        except Exception as exc:
            child.update(status="failed", error=str(exc))
        save(dest, record)
    cancelled(dest)
    if any(child["status"] == "failed" for child in record["children"]):
        record.update(status="failed", error="部分子实验或种子未完成，保留已获得的结果及失败原因。")
    else:
        record["status"] = "completed"


def write_mixed_results(dest, plan, rows):
    _save_state(dest / "result.json", {"schema_version": zhang.RESULT_SCHEMA, "execution_kind": "committee_simulation",
                "metric_schema": zhang.METRICS, "rows": rows, "paired_inputs": zhang.paired_results(plan, rows)})
    fields = ("row_id", "model_id", "scan_value", "seed", "status", "termination", "scope", "unsafe_shard_epochs",
              "defined_shard_epochs", "unsafe_epochs", "defined_epochs", "joined", "left", "expelled", "honest_expelled",
              "skipped_departure", "cross_shard_moves", "net_moved_members", "role_unavailable_epochs", "role_changes", "active_nodes",
              "size_histogram", "decision_ns", "exogenous_input_digest", "initial_layout_digest", "observation_model_digest")
    with (dest / "results.csv").open("x", encoding="utf-8-sig", newline="") as stream:
        writer = csv.DictWriter(stream, fields, extrasaction="ignore")
        writer.writeheader()
        for row in rows:
            for sample in row["replicates"]:
                for scope in ("native", "reputation", "collusion", "pbft"):
                    if scope in sample:
                        writer.writerow({**sample, **sample[scope], "scope": scope, "status": sample.get("status", "completed"),
                                         "row_id": row["row_id"], "model_id": row["model_id"], "scan_value": row["scan_value"],
                                         "size_histogram": json.dumps(sample["size_histogram"], sort_keys=True)})


def write_results(dest: Path, rows: list[dict]) -> None:
    paired = {}
    for row in rows:
        key = json.dumps(row["scan_value"])
        for sample in row["replicates"]:
            seed = paired.setdefault(key, {}).setdefault(sample["seed"], {})
            seed[row["model_id"]] = sample["exogenous_input_digest"]
    analysis = {
        "schema_version": "mbe_committee_simulation_analysis_v1", "execution_kind": "committee_simulation",
        "rows": rows,
        "paired_inputs": [{"scan_value": json.loads(key), "matched": all(len(set(v.values())) == 1 for v in seeds.values()),
                           "seeds": seeds} for key, seeds in paired.items() if any(len(v) > 1 for v in seeds.values())],
    }
    _save_state(dest / "result.json", analysis)
    columns = ["row_id", "model_id", "scan_value", "seed", "normal_success", "failure", "simulated_forgery",
               "last_window_normal_success", "last_window_size", "rounds_exceeding_f", "committee_changes",
               "total_replacements", "distinct_members", "final_risky_population", "first_simulated_forgery_round",
               "exogenous_input_digest", "final_ranking_digest"]
    with (dest / "results.csv").open("x", encoding="utf-8-sig", newline="") as stream:
        writer = csv.DictWriter(stream, columns, extrasaction="ignore")
        writer.writeheader()
        for row in rows:
            writer.writerows({**item, "row_id": row["row_id"], "model_id": row["model_id"], "scan_value": row["scan_value"]}
                             for item in row["replicates"])


def write_multishard_results(dest: Path, plan: dict, rows: list[dict]) -> None:
    _save_state(dest / "result.json", {
        "schema_version": multi.RESULT_SCHEMA, "execution_kind": "committee_simulation",
        "metric_schema": multi.METRICS, "rows": rows, "paired_inputs": multi.paired_inputs(plan, rows),
    })
    denominator_columns = ("unsafe_shard_epochs", "defined_shard_epochs", "unsafe_epochs", "defined_epochs")
    columns = ["row_id", "model_id", "scan_value", "seed", "cross_shard_moves", "net_moved_members", "decision_ns",
               "joined", "left", "empty_shard_epochs", "max_risky_fraction", "size_histogram",
               "exogenous_input_digest", "initial_layout_digest"]
    columns.extend(f"{scope}_{column}" for scope in ("native", "pbft") for column in denominator_columns)
    with (dest / "results.csv").open("x", encoding="utf-8-sig", newline="") as stream:
        writer = csv.DictWriter(stream, columns, extrasaction="ignore")
        writer.writeheader()
        for row in rows:
            for item in row["replicates"]:
                writer.writerow({**item, "row_id": row["row_id"], "model_id": row["model_id"], "scan_value": row["scan_value"],
                                 "size_histogram": json.dumps(item["size_histogram"], sort_keys=True),
                                 **{f"{scope}_{column}": item[scope][column] for scope in ("native", "pbft") for column in denominator_columns}})


def artifact(run_id: str, name: str, row_id: str | None = None) -> Path:
    base = path_for(run_id)
    if row_id:
        if not ROW_ID.fullmatch(row_id) or name not in CHILD_FILES:
            raise FileNotFoundError("unknown committee artifact")
        result = base / "children" / row_id / name
    elif name in RUN_FILES:
        result = base / name
    else:
        raise FileNotFoundError("unknown committee artifact")
    if not result.is_file() or not result.resolve().is_relative_to(base.resolve()):
        raise FileNotFoundError("committee artifact is absent")
    return result


def shutdown() -> None:
    with _worker_lock:
        active = list(_workers.items())
    for dest, _ in active:
        (dest / "cancel").touch(exist_ok=True)
    for _, worker in active:
        worker.join(timeout=12)
