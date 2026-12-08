from __future__ import annotations

import json
from io import BytesIO
from pathlib import Path
from typing import BinaryIO

from backend.app.services import v5_artifact_storage, v5_real_cluster_runner
from backend.app.services.v5_formal_run_store import read_attempt, read_child
from backend.app.services.v6_management_research import RESEARCH_STREAMS


EVENT_PATH = "management/events.jsonl"
MAX_EVENT_FILE_BYTES = 4 * 1024 * 1024
MAX_EVENT_LINE_BYTES = 32 * 1024
TERMINAL = {"completed", "failed", "blocked", "cancelled", "timed_out", "interrupted"}


def _read_page(handle: BinaryIO, cursor: int, limit: int) -> tuple[list[dict], int]:
    if cursor:
        handle.seek(cursor - 1)
        if handle.read(1) != b"\n":
            raise OSError("cursor is outside complete events")
    events = []
    for _ in range(limit):
        line = handle.readline(MAX_EVENT_LINE_BYTES + 1)
        if len(line) > MAX_EVENT_LINE_BYTES or handle.tell() > MAX_EVENT_FILE_BYTES:
            raise OSError("event log limit exceeded")
        if not line.endswith(b"\n"):
            break
        try:
            event = json.loads(line)
        except (ValueError, UnicodeDecodeError) as exc:
            raise OSError("invalid event log record") from exc
        if not isinstance(event, dict):
            raise OSError("invalid event log record")
        events.append(event)
        cursor = handle.tell()
    return events, cursor


def _cold_events(run_dir: Path, event_path: str, cursor: int, limit: int) -> tuple[list[dict], int]:
    if not v5_artifact_storage.read_storage_summary(run_dir).get("archive_relative_path"):
        raise FileNotFoundError(event_path)
    chunks = bytearray()
    try:
        for chunk in v5_artifact_storage.stream_archived_artifact(run_dir, event_path):
            chunks.extend(chunk)
            if len(chunks) > MAX_EVENT_FILE_BYTES:
                raise OSError("archived event log limit exceeded")
    except v5_artifact_storage.ArtifactStorageError as exc:
        raise OSError("archived event log failed integrity validation") from exc
    return _read_page(BytesIO(chunks), cursor, limit)


def _event_path(child: dict, node: str | None, stream: str | None = None) -> str:
    v6 = child.get("v6") or {}
    if stream is not None:
        if node is None and (v6.get("effective_management") or {}).get("research") is not None and stream in RESEARCH_STREAMS:
            return RESEARCH_STREAMS[stream]
        raise FileNotFoundError("unknown research event stream")
    if node is None:
        if v6.get("research_object") == "management_committee":
            return EVENT_PATH
    else:
        events = (v6.get("scenario") or {}).get("events", [])
        candidate_count = (v6.get("effective_management") or {}).get("candidate_count", 0)
        business_nodes = (child.get("estimated_processes") or 0) - candidate_count
        has_network_events = any(event.get("type") == "business_network_delay" for event in events)
        if has_network_events and node in {f"n{index}" for index in range(business_nodes)}:
            return f"nodes/{node}/v6_network_events.jsonl"
    raise FileNotFoundError("unknown event stream")


def read_events(
    group_id: str, child_id: str, *, attempt: int | None, cursor: int, limit: int, node: str | None = None,
    stream: str | None = None,
) -> dict:
    child = read_child(group_id, child_id)
    event_path = _event_path(child, node, stream)
    attempt_number = attempt if attempt is not None else child["attempt"]
    record = read_attempt(group_id, child_id, attempt_number)
    run_id = record.get("run_id") or (record.get("result") or {}).get("run_id")
    result = {
        "attempt": attempt_number, "available": False, "terminal": record.get("status") in TERMINAL,
        "events": [], "next_cursor": cursor,
    }
    if not run_id or (stream == "fault_truth" and not result["terminal"]):
        return result
    run_dir = v5_real_cluster_runner.run_dir(run_id)
    event_file = (run_dir / event_path).resolve()
    if not event_file.is_relative_to(run_dir.resolve()):
        raise FileNotFoundError("event stream outside the run")
    try:
        with event_file.open("rb") as handle:
            events, next_cursor = _read_page(handle, cursor, limit)
    except FileNotFoundError:
        if not result["terminal"]:
            return result
        try:
            events, next_cursor = _cold_events(run_dir, event_path, cursor, limit)
        except FileNotFoundError:
            return result
    return {**result, "available": True, "events": events, "next_cursor": next_cursor}
