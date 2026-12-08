from __future__ import annotations

from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, model_validator


RECON_METHOD_ID = "recon_feedback_mbe_v1"


class ReConParameters(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)

    mode: Literal["paper", "author_code"] = "paper"
    distribution: Literal["exponential", "triangular"] = "exponential"
    initial_reputation: Literal["zero", "normal", "exponential"] = "zero"
    feedback_window: int = Field(default=100, ge=1, le=1000)
    divisor: float = Field(default=10, ge=1, le=1000, allow_inf_nan=False)
    schedule: Literal["terminal_v1", "mbe_interpolated_v1"] = "terminal_v1"
    warmup_rounds: int = Field(default=0, ge=0, le=1000)
    evaluation_every: int = Field(default=5, ge=1, le=100)

    @model_validator(mode="after")
    def check_sampling_schedule(self) -> ReConParameters:
        if self.schedule == "mbe_interpolated_v1":
            if self.initial_reputation != "zero" or not self.warmup_rounds:
                raise ValueError("MBE warmup requires zero initial reputation and at least one round")
        elif self.warmup_rounds:
            raise ValueError("warmup rounds require the MBE interpolated schedule")
        if self.distribution == "triangular" and "divisor" not in self.model_fields_set:
            self.divisor = 35.0
        return self


class V6RegisteredManagementMethod(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)

    id: Literal["recon_feedback_mbe_v1"]
    parameters: ReConParameters
