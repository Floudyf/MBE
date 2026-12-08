from __future__ import annotations

from typing import Annotated, Literal

from pydantic import BaseModel, ConfigDict, Field, StringConstraints, model_serializer, model_validator
from backend.app.models.v6_recon import V6RegisteredManagementMethod
from backend.app.models.v6_scenario import MemberSelectionPolicy


ProjectId = Annotated[str, Field(pattern=r"^v6project_[a-f0-9]{32}$")]
TemplateId = Annotated[str, Field(pattern=r"^v6template_[a-f0-9]{32}$")]
Name = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=120)]
Description = Annotated[str, StringConstraints(strip_whitespace=True, max_length=2_000)]
ObjectId = Annotated[str, Field(min_length=1, max_length=120, pattern=r"^[A-Za-z0-9_-]+$")]
TemplateKind = Literal["draft", "topology", "scenario", "management_method", "committee_simulation"]


class WorkspaceModel(BaseModel):
    model_config = ConfigDict(extra="forbid")


class ManagementMethod(WorkspaceModel):
    member_selection_policy: MemberSelectionPolicy | None = None
    method: V6RegisteredManagementMethod | None = None

    @model_validator(mode="after")
    def one_method(self) -> ManagementMethod:
        if (self.member_selection_policy is None) == (self.method is None):
            raise ValueError("save exactly one registered management method or legacy ranker")
        return self

    @model_serializer(mode="wrap")
    def omit_unused_method(self, serialize):
        return {key: value for key, value in serialize(self).items() if value is not None}


class ProjectCreate(WorkspaceModel):
    name: Name
    description: Description = ""


class Revision(WorkspaceModel):
    revision: int = Field(strict=True, ge=1)


class ProjectUpdate(Revision):
    name: Name | None = None
    description: Description | None = None
    archived: bool | None = Field(default=None, strict=True)


class ProjectAssociation(Revision):
    kind: Literal["method", "plan", "run_group"]
    object_id: ObjectId
    associated: bool = Field(strict=True)


class Project(ProjectCreate):
    id: ProjectId
    revision: int
    archived: bool
    created_at: str
    updated_at: str
    method_ids: list[str]
    plan_ids: list[str]
    run_group_ids: list[str]


class ProjectList(WorkspaceModel):
    items: list[Project]
    unclassified_group_count: int


class TemplateCreate(WorkspaceModel):
    kind: TemplateKind
    name: Name
    description: Description = ""
    project_id: ProjectId | None = None
    payload: dict


class TemplateUpdate(Revision):
    name: Name | None = None
    description: Description | None = None
    project_id: ProjectId | None = None
    payload: dict | None = None
    archived: bool | None = Field(default=None, strict=True)


class TemplateClone(WorkspaceModel):
    name: Name
    project_id: ProjectId | None = None


class Template(TemplateCreate):
    id: TemplateId
    revision: int
    archived: bool
    created_at: str
    updated_at: str
    schema_version: Literal["mbe_v6_workspace_template_v1"]


class TemplateList(WorkspaceModel):
    items: list[Template]
