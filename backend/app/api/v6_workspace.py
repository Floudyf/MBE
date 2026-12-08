from __future__ import annotations

from collections.abc import Callable
from typing import TypeVar

from fastapi import APIRouter, HTTPException, Query

from backend.app.models.v6_experiment import V6Experiment
from backend.app.models.v6_workspace import (
    Project, ProjectAssociation, ProjectCreate, ProjectId, ProjectList, ProjectUpdate,
    Template, TemplateClone, TemplateCreate, TemplateId, TemplateKind, TemplateList, TemplateUpdate,
)
from backend.app.services import v6_workspace as workspace
from backend.app.services.v6_experiment_kernel import compile_experiment


router = APIRouter(prefix="/api/v6", tags=["v6-workspace"])
Result = TypeVar("Result")


def _call(operation: Callable[..., Result], *args: object, **kwargs: object) -> Result:
    try:
        return operation(*args, **kwargs)
    except FileNotFoundError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except workspace.RevisionConflict as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc


@router.get("/projects", response_model=ProjectList)
def projects(archived: bool | None = False, q: str = Query(default="", max_length=120)) -> dict:
    return _call(workspace.projects, archived, q)


@router.post("/projects", response_model=Project, status_code=201)
def create_project(request: ProjectCreate) -> dict:
    return _call(workspace.create_record, "project", request.model_dump())


@router.get("/projects/{project_id}", response_model=Project)
def get_project(project_id: ProjectId) -> dict:
    return _call(workspace.read_record, "project", project_id)


@router.patch("/projects/{project_id}", response_model=Project)
def update_project(project_id: ProjectId, request: ProjectUpdate) -> dict:
    changes = request.model_dump(exclude_unset=True, exclude_none=True, exclude={"revision"})
    return _call(workspace.update_record, "project", project_id, request.revision, changes)


@router.post("/projects/{project_id}/associations", response_model=Project)
def associate_project(project_id: ProjectId, request: ProjectAssociation) -> dict:
    return _call(workspace.associate, project_id, request)


@router.get("/workspace/environment")
def environment() -> dict:
    return workspace.environment()


@router.get("/workspace/overview")
def overview(project_id: ProjectId | None = None, limit: int = Query(default=12, ge=1, le=100)) -> dict:
    return _call(workspace.overview, project_id, limit)


@router.get("/workspace/run-groups")
def run_groups(
    project_id: ProjectId | None = None, limit: int = Query(default=20, ge=1, le=100),
    offset: int = Query(default=0, ge=0), status: str | None = Query(default=None, max_length=40),
    method_id: str | None = Query(default=None, max_length=120), suite: str | None = Query(default=None, max_length=120),
    management_method_id: str | None = Query(default=None, max_length=120),
    search: str = Query(default="", max_length=120), include_tests: bool = False,
) -> dict:
    return _call(
        workspace.run_groups, project_id, limit, offset, status=status, method_id=method_id,
        suite=suite, search=search, include_tests=include_tests, management_method_id=management_method_id,
    )


@router.get("/workspace/legacy-scan")
def legacy_scan() -> dict:
    return _call(workspace.legacy_scan)


@router.get("/workspace/templates", response_model=TemplateList)
def templates(kind: TemplateKind | None = None, project_id: ProjectId | None = None, archived: bool | None = False) -> dict:
    return {"items": _call(workspace.templates, kind, project_id, archived)}


@router.post("/workspace/templates", response_model=Template, status_code=201)
def create_template(request: TemplateCreate) -> dict:
    return _call(workspace.create_record, "template", request.model_dump())


@router.get("/workspace/templates/{template_id}", response_model=Template)
def get_template(template_id: TemplateId) -> dict:
    return _call(workspace.read_record, "template", template_id)


@router.patch("/workspace/templates/{template_id}", response_model=Template)
def update_template(template_id: TemplateId, request: TemplateUpdate) -> dict:
    changes = request.model_dump(exclude_unset=True, exclude_none=True, exclude={"revision"})
    if "project_id" in request.model_fields_set:
        changes["project_id"] = request.project_id
    return _call(workspace.update_record, "template", template_id, request.revision, changes)


@router.post("/workspace/templates/{template_id}/clone", response_model=Template, status_code=201)
def clone_template(template_id: TemplateId, request: TemplateClone) -> dict:
    template = _call(workspace.read_record, "template", template_id)
    values = {key: template[key] for key in ("kind", "description", "project_id", "payload")}
    values.update(request.model_dump(exclude_unset=True))
    return _call(workspace.create_record, "template", values)


@router.post("/workspace/templates/{template_id}/validate")
def validate_template(template_id: TemplateId, context: V6Experiment | None = None) -> dict:
    payload = _call(workspace.template_experiment, template_id, context)
    return _call(lambda: compile_experiment(payload).preview())
