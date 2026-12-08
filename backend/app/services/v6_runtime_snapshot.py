from __future__ import annotations

import csv
import json
import math
import re
from collections import deque
from contextlib import closing
from io import BytesIO, StringIO
from pathlib import Path

from backend.app.services import v5_artifact_storage as storage, v5_formal_run_store as store
from backend.app.services import v5_real_cluster_runner as runner
from backend.app.services.v6_management_research import RESEARCH_STREAMS, request_counts
from backend.app.services.v6_runtime_events import EVENT_PATH, MAX_EVENT_FILE_BYTES, TERMINAL, _read_page


METADATA_LIMIT = 256 * 1024
SERIES_LIMIT = 1024 * 1024
MAX_NODES = 128
NODE_ID = re.compile(r"[a-zA-Z0-9_-]{1,40}")


def _inside(path: Path, root: Path) -> Path:
    resolved = path.resolve()
    if not resolved.is_relative_to(root.resolve()):
        raise FileNotFoundError("runtime record is outside its data root")
    return resolved


def _artifact(run_dir: Path, name: str, maximum: int, *, archived: bool = False) -> bytes | None:
    # Validate both the active file and the storage metadata path before opening either.
    try:
        path = _inside(run_dir / name, run_dir)
        with path.open("rb") as handle:
            content = handle.read(maximum + 1)
    except FileNotFoundError:
        if not archived:
            return None
        try:
            _inside(run_dir / storage.STORAGE_SUMMARY_NAME, run_dir)
            if not storage.read_storage_summary(run_dir).get("archive_relative_path"):
                return None
            content = bytearray()
            with closing(storage.stream_archived_artifact(run_dir, name)) as chunks:
                for chunk in chunks:
                    content.extend(chunk)
                    if len(content) > maximum:
                        return None
        except (OSError, ValueError, storage.ArtifactStorageError):
            return None
    except OSError:
        return None
    return bytes(content) if len(content) <= maximum else None


def _json(run_dir: Path, name: str, *, archived: bool = False) -> dict:
    raw = _artifact(run_dir, name, METADATA_LIMIT, archived=archived)
    try:
        data = json.loads(raw) if raw else {}
    except (ValueError, UnicodeDecodeError):
        return {}
    return data if isinstance(data, dict) else {}


def _select(data: dict, keys: tuple[str, ...]) -> dict:
    return {key: value if isinstance(value := data.get(key), (int, str)) else None for key in keys}


def _nodes(run_dir: Path, terminal: bool, management: bool) -> list[dict]:
    nodes = []
    manifests = [("business", "process_manifest.json")]
    if management:
        manifests.append(("management", "management/processes.json"))
    for kind, name in manifests:
        if kind == "management":
            raw = _artifact(run_dir, name, METADATA_LIMIT, archived=terminal)
            try:
                processes = json.loads(raw) if raw else []
            except (ValueError, UnicodeDecodeError):
                processes = []
        else:
            processes = _json(run_dir, name, archived=terminal).get("processes", [])
        if not isinstance(processes, list):
            continue
        for process in processes[:MAX_NODES - len(nodes)]:
            node_id = process.get("node_id") if isinstance(process, dict) else None
            if not isinstance(node_id, str) or not NODE_ID.fullmatch(node_id):
                continue
            status = _json(run_dir, f"nodes/{node_id}/node_runtime_status.json") if kind == "business" else {}
            network = _json(run_dir, f"nodes/{node_id}/v6_network_status.json") if kind == "business" else {}
            source = "business_p2p_successful_application_envelopes"
            nodes.append({
                **_select(process, ("node_id", "shard_id", "pid")),
                "kind": kind,
                **_select(status, ("role", "ready", "stopping", "committed_height", "mempool_depth",
                                   "pbft_stage", "last_progress_at")),
                "network": {
                    "source": source,
                    **{key: _nonnegative(network.get(key)) for key in (
                        "observed_at_ms", "received_messages", "received_bytes", "sent_messages", "sent_bytes",
                    )},
                } if network.get("source") == source else None,
            })
    return nodes


def _csv_rows(run_dir: Path, name: str, *, archived: bool = False) -> list[dict[str, str]]:
    raw = _artifact(run_dir, name, SERIES_LIMIT, archived=archived)
    if not raw:
        return []
    try:
        # A writer may still be serializing the file. Only parse complete records.
        end = raw.rfind(b"\n")
        if end < 0:
            return []
        return list(deque(csv.DictReader(StringIO(raw[:end + 1].decode("utf-8")), strict=True), maxlen=240))
    except (csv.Error, UnicodeDecodeError):
        return []


def _nonnegative(value: str | int | float | None, number: type[int] | type[float] = int) -> int | float | None:
    try:
        result = number(value) if type(value) in (str, int, float) else None
        return result if result is not None and 0 <= result and math.isfinite(result) else None
    except (OverflowError, ValueError):
        return None


def _resources(run_dir: Path, prefix: str, *, archived: bool = False) -> dict | None:
    keys = ("timestamp_ms", "cluster_cpu_time_ms", "cluster_rss_bytes", "sampled_process_count",
            "expected_process_count", "failed_process_count")
    artifact = prefix + "resource_usage_timeseries.csv"
    rows = _csv_rows(run_dir, artifact, archived=archived)
    summary = _json(run_dir, prefix + "resource_sampler_summary.json", archived=archived)
    if not rows and not archived:
        artifact = prefix + "resource_usage_live.json"
        summary = _json(run_dir, artifact)
        live_rows = summary.get("points")
        if isinstance(live_rows, list):
            rows = [row for row in live_rows[-120:] if isinstance(row, dict)]
    points = []
    for row in rows:
        point = {key: _nonnegative(row.get(key), float if key == "cluster_cpu_time_ms" else int) for key in keys}
        if point["timestamp_ms"] is None:
            continue
        if not point["sampled_process_count"]:
            point.update(cluster_cpu_time_ms=None, cluster_rss_bytes=None)
        points.append(point)
    if not points:
        return None
    return {
        "source": artifact.rsplit("/", 1)[-1],
        "sample_interval_ms": _select(summary, ("sample_interval_ms",))["sample_interval_ms"],
        "points": points,
    }


def _throughput(run_dir: Path, *, terminal: bool, drain_points: list[dict]) -> list[dict]:
    fields = ("window_start_ms", "window_end_ms", "finalized_unique_logical_txs", "duration_ms", "throughput_tps")
    official = [
        {
            "window_name": row["window_name"],
            **{key: _nonnegative(row.get(key), int if key == "finalized_unique_logical_txs" else float) for key in fields},
        }
        for row in _csv_rows(run_dir, "throughput_windows.csv", archived=terminal)
        if row.get("window_name") in {"logical_finality", "end_to_end_completion"}
    ]
    if official or terminal or not drain_points:
        return official
    started, ended = drain_points[0]["start_ms"], drain_points[-1]["end_ms"]
    total = sum(point["terminal_delta"] for point in drain_points)
    duration = sum(point["end_ms"] - point["start_ms"] for point in drain_points)
    return [{
        "window_name": "live_drain_terminal_observation",
        "window_start_ms": started,
        "window_end_ms": ended,
        "finalized_unique_logical_txs": total,
        "duration_ms": duration,
        "throughput_tps": total * 1000 / duration,
    }]


def _drain_points(run_dir: Path) -> list[dict]:
    # The supervisor already records these terminal counts while draining. Read
    # only a bounded tail and derive a diagnostic slope between real samples.
    try:
        with _inside(run_dir / "drain_progress.csv", run_dir).open("rb") as handle:
            header = handle.readline(4096)
            size = handle.seek(0, 2)
            start = max(len(header), size - 64 * 1024)
            handle.seek(start)
            content = handle.read(size - start)
        if start > len(header):
            content = content.partition(b"\n")[2]
        end = content.rfind(b"\n")
        if end < 0:
            return []
        text = (header + content[:end + 1]).decode("utf-8")
        rows = list(deque(csv.DictReader(StringIO(text), strict=True), maxlen=12))
    except (OSError, ValueError, csv.Error):
        return []
    points = []
    for first, last in zip(rows, rows[1:]):
        started, ended = (_nonnegative(row.get("timestamp")) for row in (first, last))
        before, after = (_nonnegative(row.get("terminal")) for row in (first, last))
        if None in (started, ended, before, after) or ended <= started or after < before:
            continue
        if points and started < points[-1]["end_ms"]:
            continue
        points.append({
            "start_ms": started, "end_ms": ended, "terminal_delta": after - before,
            "terminal_tps": (after - before) * 1000 / (ended - started),
        })
    return points


def _committee(run_dir: Path, terminal: bool) -> dict | None:
    raw = _artifact(run_dir, EVENT_PATH, MAX_EVENT_FILE_BYTES, archived=terminal)
    try:
        events, _ = _read_page(BytesIO(raw or b""), 0, 200)
    except OSError:
        events = []
    for event in reversed(events):
        if event.get("type") != "management_rotation" or event.get("status") != "completed":
            continue
        members = event.get("members")
        if _member_ids(members):
            return {
                **_select(event, ("epoch",)), "members": members, "observed_at_ms": event.get("timestamp_ms"),
                "source": "management_rotation_completion_event",
            }
    probe = _latest_probe(run_dir)
    result = probe.get("result")
    head = result.get("head") if isinstance(result, dict) else None
    sampled_at = probe.get("completed_at_unix_nano")
    if not isinstance(head, dict) or not isinstance(sampled_at, int) or not _member_ids(head.get("members")):
        return None
    return {
        **_select(head, ("epoch",)), "members": head["members"], "observed_at_ms": sampled_at // 1_000_000,
        "source": "management_admission_probe_head",
    }


def _member_ids(members: object) -> bool:
    return isinstance(members, list) and bool(members) and all(
        isinstance(item, str) and NODE_ID.fullmatch(item) for item in members
    )


def _complete_research_records(run_dir: Path, stream: str, terminal: bool) -> list[dict] | None:
    raw = _artifact(run_dir, RESEARCH_STREAMS[stream], MAX_EVENT_FILE_BYTES, archived=terminal)
    if raw is None:
        return None
    records = []
    cursor = 0
    try:
        with BytesIO(raw) as handle:
            while cursor < len(raw):
                batch, next_cursor = _read_page(handle, cursor, 200)
                records.extend(batch)
                if cursor == next_cursor:
                    break    # The active writer has not completed this row yet.
                cursor = next_cursor
    except OSError:
        return None
    return records


def _research_runtime(run_dir: Path, terminal: bool, operations: int) -> dict:
    decisions = _complete_research_records(run_dir, "policy_decisions", terminal)
    observations = _complete_research_records(run_dir, "round_observations", terminal)
    requests = _complete_research_records(run_dir, "management_requests", terminal)
    try:
        progress = request_counts(requests, operations) if requests is not None else None
    except ValueError:
        progress = None
    return {
        "latest_decision": decisions[-1] if decisions else None,
        "latest_observation": observations[-1] if observations else None,
        "request_counts": progress,
    }


def _latest_probe(run_dir: Path) -> dict:
    try:
        path = _inside(run_dir / "management/availability.jsonl", run_dir)
        with path.open("rb") as handle:
            size = handle.seek(0, 2)
            start = max(0, size - METADATA_LIMIT)
            handle.seek(start)
            content = handle.read(size - start)
        if start:
            content = content.partition(b"\n")[2]
        complete_lines = content.split(b"\n")[:-1]
        data = json.loads(complete_lines[-1]) if complete_lines else {}
    except (OSError, ValueError):
        return {}
    return data if isinstance(data, dict) else {}


def read_snapshot(group_id: str, child_id: str, *, attempt: int | None) -> dict:
    group_dir = store.group_dir(group_id)
    _inside(group_dir / "children" / f"{child_id}.json", store.ROOT_DIR)
    child = store.read_child(group_id, child_id)
    attempt_number = child["attempt"] if attempt is None else attempt
    _inside(group_dir / "children" / child_id / f"attempt_{attempt_number}.json", store.ROOT_DIR)
    record = store.read_attempt(group_id, child_id, attempt_number)
    run_id = record.get("run_id") or (record.get("result") or {}).get("run_id")
    status = record.get("status")
    terminal = status in TERMINAL
    result = {
        "schema_version": "mbe_v6_runtime_snapshot_v1",
        "attempt": attempt_number,
        "status": status,
        "terminal": terminal,
        "run_id": run_id,
        "sampled_at": store.now(),
        "supervisor": None,
        "nodes": [],
        "committee": None,
        "resources": {"business": None, "management": None},
        "drain_throughput": None,
        "throughput_windows": [],
    }
    if not run_id:
        return result
    run_dir = _inside(runner.run_dir(run_id), runner.RUNS_ROOT)
    supervisor = _json(run_dir, "supervisor_process.json", archived=terminal)
    if supervisor:
        result["supervisor"] = _select(supervisor, ("pid", "status", "started_at", "reaped_at",
                                                   "returncode", "termination_reason"))
    v6 = child.get("v6")
    management = isinstance(v6, dict) and v6.get("research_object") == "management_committee"
    result["nodes"] = _nodes(run_dir, terminal, management)
    if management:
        committee = _committee(run_dir, terminal)
        result["committee"] = committee
        if committee is not None:
            members = set(committee["members"])
            for node in result["nodes"]:
                if node["kind"] == "management":
                    node["role"] = "committee_member" if node["node_id"] in members else "candidate"
        result["resources"]["management"] = _resources(run_dir, "management/", archived=terminal)
        effective = v6.get("effective_management") or {}
        if effective.get("research") is not None and type(effective.get("operations")) is int:
            result["research"] = _research_runtime(run_dir, terminal, effective["operations"])
    result["resources"]["business"] = _resources(run_dir, "", archived=terminal)
    drain_points = _drain_points(run_dir)
    if drain_points:
        result["drain_throughput"] = {"source": "drain_progress.csv", "points": drain_points}
    result["throughput_windows"] = _throughput(run_dir, terminal=terminal, drain_points=drain_points)
    return result
