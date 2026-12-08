from __future__ import annotations

from typing import Annotated, Literal

from pydantic import Field, field_validator

from backend.app.models.v5_formal_experiment import V5FormalRunRequest
from backend.app.models.v6_scenario import ScenarioModel, V6ManagementSettings, V6ScenarioEvent
from backend.app.models.v6_workspace import ProjectId


SCHEMA_VERSION = "mbe_experiment_v6"
ResearchObject = Literal["transaction_processing", "management_committee"]
ScanValue = (
    Annotated[bool, Field(strict=True)]
    | Annotated[int, Field(strict=True)]
    | Annotated[float, Field(strict=True, allow_inf_nan=False)]
    | Annotated[str, Field(strict=True, min_length=1, max_length=80)]
)


class V6Scenario(ScenarioModel):
    management: V6ManagementSettings | None = None
    events: list[V6ScenarioEvent] = Field(default_factory=list, max_length=32)


class V6ScanAxis(ScenarioModel):
    parameter: str = Field(min_length=1, max_length=80)
    values: list[ScanValue] = Field(min_length=2, max_length=64)


class V6Scan(ScenarioModel):
    axes: list[V6ScanAxis] = Field(min_length=1, max_length=5)
    mode: Literal["joint", "cartesian"] = "cartesian"
    order: Literal["sequential", "abba"] = "sequential"


class V6Experiment(ScenarioModel):
    schema_version: Literal["mbe_experiment_v6"]
    research_object: ResearchObject
    experiment: V5FormalRunRequest
    scenario: V6Scenario | None = None
    scan: V6Scan | None = None
    project_id: ProjectId | None = None

    @field_validator("experiment", mode="before")
    @classmethod
    def validate_experiment_keys(cls, value: object) -> V5FormalRunRequest:
        return V5FormalRunRequest.model_validate(value, extra="forbid")


class V6Launch(V6Experiment):
    preview_digest: str = Field(pattern=r"^[a-f0-9]{64}$")
