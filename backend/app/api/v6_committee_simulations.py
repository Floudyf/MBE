from __future__ import annotations

from fastapi import APIRouter, HTTPException, Query
from fastapi.responses import FileResponse

from backend.app.models.v6_committee_simulation import CommitteeRequest, Launch, capability
from backend.app.services import v6_committee_runs as runs
from backend.app.services.v6_committee_zhang import compile_committee
from backend.app.services.v6_workspace import validate_project


router = APIRouter(prefix="/api/v6/committee-simulations", tags=["v6-committee-simulation"])
router.add_event_handler("shutdown", runs.shutdown)


def call(operation, *args):
    try:
        return operation(*args)
    except FileNotFoundError as exc:
        raise HTTPException(404, str(exc)) from exc
    except runs.RunConflict as exc:
        raise HTTPException(409, str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(422, str(exc)) from exc


@router.get("/capabilities")
def capabilities():
    return capability()


@router.post("/preview")
def preview(request: CommitteeRequest):
    call(validate_project, request.project_id)
    return call(compile_committee, request)


@router.get("/runs")
def list_runs(project_id: str | None = None, limit: int = Query(30, ge=1, le=100)):
    call(validate_project, project_id)
    return {"items": call(runs.listing, project_id, limit)}


@router.post("/runs", status_code=202)
def launch(payload: Launch):
    call(validate_project, payload.request.project_id)
    return call(runs.launch, payload.request, payload.preview_digest)


@router.get("/runs/{run_id}")
def status(run_id: str):
    return call(runs.view, run_id)


@router.post("/runs/{run_id}/cancel")
def cancel(run_id: str):
    return call(runs.stop, run_id)


@router.post("/runs/{run_id}/retry", status_code=202)
def retry(run_id: str):
    return call(runs.retry, run_id)


@router.get("/runs/{run_id}/configuration")
def configuration(run_id: str):
    return runs.read(call(runs.artifact, run_id, "plan.json"))["configuration"]


@router.get("/runs/{run_id}/result")
def result(run_id: str):
    return runs.read(call(runs.artifact, run_id, "result.json"))


@router.get("/runs/{run_id}/artifacts/{name}")
def download(run_id: str, name: str):
    file = call(runs.artifact, run_id, name)
    return FileResponse(file, filename=file.name)


@router.get("/runs/{run_id}/children/{row_id}/artifacts/{name}")
def download_child(run_id: str, row_id: str, name: str):
    file = call(runs.artifact, run_id, name, row_id)
    return FileResponse(file, filename=file.name)
