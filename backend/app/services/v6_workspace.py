from __future__ import annotations

import json
import os
import platform
import shutil
import sqlite3
import subprocess
import time
from collections import Counter
from contextlib import contextmanager
from functools import lru_cache
from pathlib import Path
from typing import Iterator
from uuid import uuid4

from backend.app.core.paths import CACHE_ROOT, RUNTIME_ROOT
from backend.app.models.v5_experiment_spec import V5Topology
from backend.app.models.v6_experiment import V6Experiment, V6Scenario
from backend.app.models.v6_committee_simulation import CommitteeSimulation, parse_configuration
from backend.app.models.v6_workspace import ManagementMethod, ProjectAssociation
from backend.app.services import v3_saved_config_store, v5_formal_run_store
from backend.app.services.v3_saved_config_store import get_saved_config
from backend.app.services.v5_cleanup_service import scan_legacy_saved_configs
from backend.app.services.v5_formal_dto import group_summary
from backend.app.services.v5_formal_plan_validator import ALL_BUILTIN_METHODS


ROOT = Path(os.environ.get("MBE_V6_WORKSPACE_ROOT") or CACHE_ROOT / "v6_workspace")
QUEUE_STATES = ("queued", "starting", "running", "cancelling")
TEMPLATE_MODELS = {
    "draft": V6Experiment, "scenario": V6Scenario, "topology": V5Topology,
    "management_method": ManagementMethod, "committee_simulation": CommitteeSimulation,
}


class RevisionConflict(ValueError):
    pass


@contextmanager
def _db(*, write: bool = False) -> Iterator[sqlite3.Connection]:
    ROOT.mkdir(parents=True, exist_ok=True)
    connection = sqlite3.connect(ROOT / "workspace.sqlite3", timeout=5)
    try:
        connection.execute(
            "CREATE TABLE IF NOT EXISTS records "
            "(kind TEXT NOT NULL, id TEXT PRIMARY KEY, body TEXT NOT NULL)"
        )
        connection.execute(
            "CREATE TABLE IF NOT EXISTS run_group_links "
            "(run_group_id TEXT PRIMARY KEY, project_id TEXT)"
        )
        if write:
            connection.execute("BEGIN IMMEDIATE")
        with connection:
            yield connection
    finally:
        connection.close()


def _decode_record(connection: sqlite3.Connection, kind: str, record_id: str) -> dict:
    row = connection.execute("SELECT body FROM records WHERE kind = ? AND id = ?", (kind, record_id)).fetchone()
    if row is None:
        raise FileNotFoundError(f"unknown {kind}: {record_id}")
    return json.loads(row[0])


def _save(connection: sqlite3.Connection, kind: str, record: dict) -> None:
    connection.execute(
        "INSERT INTO records (kind, id, body) VALUES (?, ?, ?) "
        "ON CONFLICT(id) DO UPDATE SET body = excluded.body",
        (kind, record["id"], json.dumps(record, ensure_ascii=False, allow_nan=False)),
    )


def _require_active_project(connection: sqlite3.Connection, project_id: str | None) -> None:
    if project_id and _decode_record(connection, "project", project_id)["archived"]:
        raise RevisionConflict("project is archived")


def validate_project(project_id: str | None) -> None:
    if project_id is not None:
        with _db() as connection:
            _require_active_project(connection, project_id)


def normalize_template(kind: str, payload: dict) -> dict:
    if kind == "committee_simulation":
        return parse_configuration(payload).model_dump(mode="json")
    model = TEMPLATE_MODELS[kind]
    normalized = model.model_validate(payload, strict=True, extra="forbid").model_dump(mode="json")
    if kind == "draft" and ((normalized.get("scenario") or {}).get("management") or {}).get("research") is not None:
        # Research comparisons distinguish an implicit synthetic source from
        # explicit replay settings in the legacy fairness snapshot.
        original_spec = payload["experiment"]["plan"]["base_spec"]
        normalized_spec = normalized["experiment"]["plan"]["base_spec"]
        if "workload_source" not in original_spec:
            normalized_spec.pop("workload_source", None)
        elif original_spec["workload_source"] is None:
            normalized_spec["workload_source"] = None
    return normalized


def _normalize_template_record(connection: sqlite3.Connection, record: dict) -> dict:
    _require_active_project(connection, record["project_id"])
    payload = normalize_template(record["kind"], record["payload"])
    if record["kind"] in {"draft", "committee_simulation"}:
        payload["project_id"] = record["project_id"]
    return {**record, "payload": payload}


def create_record(kind: str, values: dict) -> dict:
    timestamp = v5_formal_run_store.now()
    new = {
        **values,
        "id": f"v6{kind}_{uuid4().hex}",
        "created_at": timestamp,
        "updated_at": timestamp,
        "revision": 1,
        "archived": False,
    }
    with _db(write=True) as connection:
        if kind == "project":
            new.update(method_ids=[], plan_ids=[], run_group_ids=[])
        else:
            new = _normalize_template_record(connection, new)
            new["schema_version"] = "mbe_v6_workspace_template_v1"
        _save(connection, kind, new)
    return new


def update_record(kind: str, record_id: str, revision: int, changes: dict) -> dict:
    with _db(write=True) as connection:
        record = _decode_record(connection, kind, record_id)
        if record["revision"] != revision:
            raise RevisionConflict("the record changed; reload before saving")
        updated = {**record, **changes, "revision": revision + 1, "updated_at": v5_formal_run_store.now()}
        if kind == "template" and ("payload" in changes or "project_id" in changes):
            updated = _normalize_template_record(connection, updated)
        _save(connection, kind, updated)
    return project_with_groups(updated) if kind == "project" else updated


def read_record(kind: str, record_id: str) -> dict:
    with _db() as connection:
        record = _decode_record(connection, kind, record_id)
    return project_with_groups(record) if kind == "project" else record


def list_records(kind: str) -> list[dict]:
    with _db() as connection:
        return [json.loads(row[0]) for row in connection.execute("SELECT body FROM records WHERE kind = ?", (kind,))]


def _record_group(group_id: str) -> dict:
    path = v5_formal_run_store.group_dir(group_id) / "run_group.json"
    if not path.resolve().is_relative_to(v5_formal_run_store.ROOT_DIR.resolve()):
        raise FileNotFoundError("run group is outside the formal run root")
    record = v5_formal_run_store.read_group(group_id)
    if not isinstance(record, dict) or record.get("run_group_id") != group_id:
        raise ValueError(f"invalid persisted run group: {group_id}")
    return record


def formal_records() -> tuple[list[dict], int]:
    """Read metadata directly. V5 list routes can perform stale-run reconciliation."""
    records: list[dict] = []
    unreadable = 0
    for candidate in v5_formal_run_store.ROOT_DIR.glob("v5grp_*"):
        try:
            records.append(_record_group(candidate.name))
        except (OSError, ValueError):
            unreadable += 1
    records.sort(key=lambda record: str(record.get("created_at") or record["run_group_id"]), reverse=True)
    return records, unreadable


def grouped_project_ids(records: list[dict]) -> dict[str, str | None]:
    with _db() as connection:
        links = dict(connection.execute("SELECT run_group_id, project_id FROM run_group_links"))
    return {
        group["run_group_id"]: links.get(group["run_group_id"], _original_project_id(group))
        for group in records
    }


def _original_project_id(record: dict) -> str | None:
    metadata = record.get("v6")
    return metadata.get("project_id") if isinstance(metadata, dict) else None


def project_with_groups(project: dict, projects_by_group: dict[str, str | None] | None = None) -> dict:
    if projects_by_group is None:
        projects_by_group = grouped_project_ids(formal_records()[0])
    return {**project, "run_group_ids": [key for key, owner in projects_by_group.items() if owner == project["id"]]}


def projects(archived: bool | None, query: str) -> dict:
    records = list_records("project")
    known_ids = {item["id"] for item in records}
    projects_by_group = grouped_project_ids(formal_records()[0])
    search = query.strip().casefold()
    matches = [
        project_with_groups(item, projects_by_group)
        for item in records
        if (archived is None or item["archived"] == archived)
        and (search in item["name"].casefold() or search in item["description"].casefold())
    ]
    matches.sort(key=lambda item: item["updated_at"], reverse=True)
    return {
        "items": matches,
        "unclassified_group_count": sum(project_id not in known_ids for project_id in projects_by_group.values()),
    }


def templates(kind: str | None, project_id: str | None, archived: bool | None) -> list[dict]:
    if project_id is not None:
        with _db() as connection:
            _decode_record(connection, "project", project_id)
    matches = [
        item for item in list_records("template")
        if (kind is None or item["kind"] == kind)
        and (project_id is None or item["project_id"] == project_id)
        and (archived is None or item["archived"] == archived)
    ]
    return sorted(matches, key=lambda item: item["updated_at"], reverse=True)


def template_experiment(template_id: str, context: V6Experiment | None) -> V6Experiment:
    template = read_record("template", template_id)
    kind = template["kind"]
    if kind == "draft":
        return V6Experiment.model_validate(template["payload"])
    if context is None:
        raise ValueError(f"a V6 experiment is required to validate a {kind} template")
    payload = context.model_dump(mode="json")
    if kind == "topology":
        payload["experiment"]["plan"]["base_spec"]["topology"] = template["payload"]
    elif kind == "scenario":
        payload["scenario"] = template["payload"]
    elif kind == "management_method":
        if context.research_object != "management_committee" or context.scenario is None or context.scenario.management is None:
            raise ValueError("a management committee experiment is required for a management method")
        axes = {axis.parameter for axis in context.scan.axes} if context.scan else set()
        settings = payload["scenario"]["management"]
        if "method" in template["payload"]:
            if "management.member_selection_policy" in axes or any(key.startswith("management.method.") for key in axes):
                raise ValueError("the scan already controls a management method parameter or legacy ranker")
            if "management.method_id" not in axes:
                if axes.intersection({"management.replace_count", "management.replace_fraction", "management.rotation_every_operations"}):
                    raise ValueError("a dynamic management method conflicts with a fixed rotation scan")
                settings["replace_count"] = 0
                payload["scenario"]["events"] = [event for event in payload["scenario"]["events"] if event["type"] != "management_rotation"]
            settings.pop("member_selection_policy", None)
        else:
            if "management.member_selection_policy" in axes or "management.method_id" in axes or any(key.startswith("management.method.") for key in axes):
                raise ValueError("the scan already controls the management method or member selection policy")
            settings.pop("method", None)
        settings.update(template["payload"])
    return V6Experiment.model_validate(payload)


def legacy_scan() -> dict:
    root = v3_saved_config_store.SAVED_CONFIG_ROOT
    if root.is_dir():
        scan = scan_legacy_saved_configs(saved_config_root=root)
    else:
        scan = {
            "schema_version": "mbe_v5_legacy_saved_config_scan_v1",
            "candidate_configs": [],
            "preserved_configs": [],
            "candidate_count": 0,
        }
    return {**scan, "read_only": True}


def _check_association_target(connection: sqlite3.Connection, kind: str, object_id: str) -> dict | None:
    if kind == "run_group":
        return _record_group(object_id)
    if kind == "method" and object_id in ALL_BUILTIN_METHODS:
        return None
    if kind == "plan" and object_id.startswith("v6template_"):
        if _decode_record(connection, "template", object_id)["kind"] != "draft":
            raise ValueError("only draft templates can be associated as plans")
        return None
    if not object_id.startswith("v3cfg_"):
        raise FileNotFoundError(f"unknown {kind}: {object_id}")
    config = get_saved_config(object_id, root=v3_saved_config_store.SAVED_CONFIG_ROOT)
    expected = {"method": "method", "plan": "formal_plan"}[kind]
    if config.get("config_kind") != expected:
        raise ValueError(f"saved config is not a {kind}")
    return None


def associate(project_id: str, request: ProjectAssociation) -> dict:
    with _db(write=True) as connection:
        project = _decode_record(connection, "project", project_id)
        if project["revision"] != request.revision:
            raise RevisionConflict("the record changed; reload before saving")
        if project["archived"] and request.associated:
            raise RevisionConflict("project is archived")
        if request.kind == "run_group":
            record = _check_association_target(connection, request.kind, request.object_id) or {}
            row = connection.execute(
                "SELECT project_id FROM run_group_links WHERE run_group_id = ?", (request.object_id,)
            ).fetchone()
            owner = row[0] if row else _original_project_id(record)
            if request.associated and owner not in (None, project_id):
                raise RevisionConflict("run group is associated with another project")
            if request.associated or owner == project_id:
                connection.execute(
                    "INSERT INTO run_group_links (run_group_id, project_id) VALUES (?, ?) "
                    "ON CONFLICT(run_group_id) DO UPDATE SET project_id = excluded.project_id",
                    (request.object_id, project_id if request.associated else None),
                )
        else:
            if request.associated:
                _check_association_target(connection, request.kind, request.object_id)
            key = "method_ids" if request.kind == "method" else "plan_ids"
            objects = set(project[key])
            (objects.add if request.associated else objects.discard)(request.object_id)
            project[key] = sorted(objects)
        project["revision"] += 1
        project["updated_at"] = v5_formal_run_store.now()
        _save(connection, "project", project)
    return project_with_groups(project)


def _disk_usage() -> dict:
    path = RUNTIME_ROOT.resolve()
    while not path.exists() and path.parent != path:
        path = path.parent
    try:
        usage = shutil.disk_usage(path)
    except OSError:
        return {"total_bytes": None, "free_bytes": None}
    return {"total_bytes": usage.total, "free_bytes": usage.free}


def environment_base() -> dict:
    return {"platform": platform.system(), "logical_cpus": os.cpu_count(), "disk": _disk_usage(), "backend_pid": os.getpid()}


def _tool_version(argv: list[str]) -> str | None:
    try:
        completed = subprocess.run(argv, capture_output=True, text=True, timeout=2, check=True)
    except (OSError, subprocess.SubprocessError):
        return None
    return completed.stdout.strip() or None


@lru_cache(maxsize=2)
def _tool_versions(_minute: int) -> dict:
    return {"python": platform.python_version(), "go": _tool_version(["go", "version"]), "node": _tool_version(["node", "--version"])}


def environment() -> dict:
    return {
        "schema_version": "mbe_v6_workspace_environment_v1",
        **environment_base(),
        "tools": _tool_versions(int(time.monotonic() // 60)),
        "support": {
            "runtime": "local_multi_process",
            "production_bft": False,
            "multi_host_verified": False,
            "data_source": "backend_os_sample",
        },
    }


def _scoped_groups(project_id: str | None) -> tuple[list[dict], dict[str, str | None], int]:
    if project_id is not None:
        with _db() as connection:
            _decode_record(connection, "project", project_id)
    records, unreadable = formal_records()
    projects_by_group = grouped_project_ids(records)
    selected = [group for group in records if project_id is None or projects_by_group[group["run_group_id"]] == project_id]
    return selected, projects_by_group, unreadable


def run_groups(
    project_id: str | None, limit: int, offset: int, *, status: str | None, method_id: str | None,
    suite: str | None, search: str, include_tests: bool, management_method_id: str | None = None,
) -> dict:
    selected, projects_by_group, unreadable = _scoped_groups(project_id)
    needle = search.strip().casefold()
    matches = []
    for group in selected:
        if status and group.get("status") != status:
            continue
        item = _workspace_group_summary(group)
        management_ids = item.get("management_method_ids", [])
        if ((not include_tests and item["is_test"])
                or (method_id and method_id not in item["method_ids"])
                or (management_method_id and management_method_id not in management_ids)
                or (suite and suite not in item["suite_names"])):
            continue
        if needle and not any(needle in str(value).casefold() for value in
                              [item["run_group_id"], item["plan_name"], *item["method_ids"], *item["method_names"], *management_ids]):
            continue
        matches.append({**item, "project_id": projects_by_group[item["run_group_id"]]})
    end = offset + limit
    return {
        "items": matches[offset:end],
        "total": len(matches),
        "next_cursor": str(end) if end < len(matches) else None,
        "unreadable_group_count": unreadable,
    }


def _workspace_group_summary(group: dict) -> dict:
    summary = group_summary(group)
    if (group.get("v6") or {}).get("research_object") == "management_committee":
        method_ids = sorted({
            method for row in (group.get("matrix") or [])
            if isinstance(method := ((row.get("v6") or {}).get("management_comparison") or {}).get("management_method_id"), str)
        })
        if method_ids:
            summary["management_method_ids"] = method_ids
    return summary


def overview(project_id: str | None, limit: int) -> dict:
    selected, projects_by_group, unreadable = _scoped_groups(project_id)
    statuses = Counter(group.get("status") for group in selected)
    return {
        "schema_version": "mbe_v6_workspace_overview_v1",
        "project_id": project_id,
        "queue": {status: statuses[status] for status in QUEUE_STATES},
        "recent_groups": [
            {**_workspace_group_summary(group), "project_id": projects_by_group[group["run_group_id"]]} for group in selected[:limit]
        ],
        "recorded_group_count": len(selected),
        "unreadable_group_count": unreadable,
        "group_status_source": "persisted_run_group_metadata",
        "environment": environment_base(),
    }
