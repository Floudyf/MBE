from __future__ import annotations

import hmac
from typing import Literal

from fastapi import APIRouter, HTTPException, Query

from backend.app.api.v5_formal_experiments import start_validated_group
from backend.app.models.v6_experiment import SCHEMA_VERSION, V6Experiment, V6Launch
from backend.app.services import v6_workspace
from backend.app.services.v5_formal_plan_validator import ValidatedFormalPlan
from backend.app.services.v5_formal_run_store import read_group
from backend.app.services.v6_experiment_kernel import capabilities, compile_experiment
from backend.app.services.v6_runtime_events import MAX_EVENT_FILE_BYTES, read_events
from backend.app.services.v6_runtime_snapshot import read_snapshot


router = APIRouter(prefix="/api/v6", tags=["v6"])


@router.get("/capabilities")
def get_capabilities() -> dict:
    return capabilities()


@router.post("/experiments/preview")
def preview(payload: V6Experiment) -> dict:
    try:
        v6_workspace.validate_project(payload.project_id)
        result = compile_experiment(payload).preview()
        if payload.project_id is not None:
            result["project_id"] = payload.project_id
        return result
    except FileNotFoundError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except v6_workspace.RevisionConflict as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc


@router.post("/experiments/run-groups")
def launch(payload: V6Launch) -> dict:
    try:
        v6_workspace.validate_project(payload.project_id)
        checked = compile_experiment(payload)
    except FileNotFoundError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except v6_workspace.RevisionConflict as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    if not hmac.compare_digest(checked.metadata["preview_digest"], payload.preview_digest):
        raise HTTPException(status_code=409, detail="experiment configuration changed; preview the current matrix again")
    if blockers := checked.preview()["blockers"]:
        raise HTTPException(status_code=422, detail="; ".join(blockers))
    metadata = dict(checked.metadata)
    metadata["reproduction_request"] = payload.model_dump(mode="json", exclude={"preview_digest", "project_id"})
    if payload.project_id is not None:
        metadata["project_id"] = payload.project_id
    return start_validated_group("real_cluster", ValidatedFormalPlan(checked.plan, checked.rows), v6=metadata)


@router.get("/experiments/run-groups/{group_id}/configuration", response_model=V6Experiment)
def archived_configuration(group_id: str) -> V6Experiment:
    try:
        group = read_group(group_id)
    except (FileNotFoundError, ValueError) as exc:
        raise HTTPException(status_code=404, detail="unknown experiment group") from exc
    if group.get("execution_backend") != "real_cluster" or not isinstance(group.get("plan"), dict):
        raise HTTPException(status_code=404, detail="historical group has no reusable real experiment configuration")
    metadata = group.get("v6") or {}
    saved = group.get("v6_reproduction_request")
    if saved is None:
        if metadata.get("scan"):
            raise HTTPException(status_code=404, detail="historical scan did not record its original experiment request")
        saved = {
            "schema_version": SCHEMA_VERSION,
            "research_object": metadata.get("research_object", "transaction_processing"),
            "experiment": {"execution_backend": group["execution_backend"], "plan": group["plan"]},
            "scenario": metadata.get("scenario"),
        }
    try:
        return V6Experiment.model_validate(saved)
    except ValueError as exc:
        raise HTTPException(status_code=404, detail="historical configuration is incomplete") from exc


@router.get("/experiments/run-groups/{group_id}/children/{child_id}/events")
def events(
    group_id: str, child_id: str, attempt: int | None = Query(default=None, ge=1),
    cursor: int = Query(default=0, ge=0, le=MAX_EVENT_FILE_BYTES), limit: int = Query(default=100, ge=1, le=200),
    node: str | None = Query(default=None, pattern=r"^n(?:0|[1-9][0-9]?)$"),
    stream: Literal["policy_decisions", "round_observations", "management_requests", "fault_truth", "membership_timeline", "rotation_phases"] | None = None,
) -> dict:
    try:
        return read_events(group_id, child_id, attempt=attempt, cursor=cursor, limit=limit, node=node, stream=stream)
    except (FileNotFoundError, ValueError) as exc:
        raise HTTPException(status_code=404, detail="unknown Child, attempt or event stream") from exc
    except OSError as exc:
        raise HTTPException(status_code=409, detail="event log is unavailable or failed integrity validation") from exc


@router.get("/experiments/run-groups/{group_id}/children/{child_id}/snapshot")
def snapshot(group_id: str, child_id: str, attempt: int | None = Query(default=None, ge=1)) -> dict:
    try:
        return read_snapshot(group_id, child_id, attempt=attempt)
    except (FileNotFoundError, ValueError) as exc:
        raise HTTPException(status_code=404, detail="unknown Child or attempt") from exc
