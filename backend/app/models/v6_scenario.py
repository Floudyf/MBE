from __future__ import annotations

from typing import Annotated, Literal

from pydantic import BaseModel, ConfigDict, Field, model_serializer, model_validator

from backend.app.models.v6_recon import V6RegisteredManagementMethod


class ScenarioModel(BaseModel):
    model_config = ConfigDict(extra="forbid")


MAX_TRIGGER_INTEGER = (1 << 53) - 1
MAX_ELAPSED_MS = 120_000
MAX_OPERATIONS = 100
MemberSelectionPolicy = Literal["sha256_seeded_v1", "canonical_order_v1"]
TRIGGER_DEFINITIONS = {
    "management_operations": {"title": "已完成管理操作数", "maximum": MAX_OPERATIONS, "requires_domain": False},
    "elapsed_ms": {"title": "业务客户端启动后的毫秒数", "maximum": MAX_ELAPSED_MS, "requires_domain": False},
    "business_height": {"title": "业务排序域持久提交高度", "maximum": MAX_TRIGGER_INTEGER, "requires_domain": True},
    "management_epoch": {"title": "已生效管理纪元", "maximum": 31, "requires_domain": False},
}
ROTATION_TIMEOUT = {"title": "触发及交接等待上限（毫秒）", "minimum": 1, "maximum": 120_000, "default": 10_000}
DELAY_PARAMETERS = {
    "delay_ms": {"title": "注入的网络延迟（毫秒）", "minimum": 1, "maximum": 250},
    "duration_ms": {"title": "延迟窗口（毫秒）", "minimum": 25, "maximum": 30_000},
}


class V6EventTrigger(ScenarioModel):
    kind: Literal["management_operations", "elapsed_ms", "business_height", "management_epoch"]
    value: int = Field(strict=True, ge=1, le=MAX_TRIGGER_INTEGER)
    domain: str | None = Field(default=None, min_length=1, max_length=64, pattern=r"^[a-z][a-z0-9_-]*$")

    @model_validator(mode="after")
    def check_trigger(self) -> V6EventTrigger:
        definition = TRIGGER_DEFINITIONS[self.kind]
        if (self.domain is not None) != definition["requires_domain"]:
            raise ValueError("a business_height trigger must specify a business ordering domain and other triggers must omit it")
        if self.value > definition["maximum"]:
            raise ValueError(f"{self.kind} trigger exceeds its supported range")
        return self


class V6DelayTrigger(ScenarioModel):
    kind: Literal["elapsed_ms"]
    value: int = Field(strict=True, ge=1, le=MAX_ELAPSED_MS)


class V6Event(ScenarioModel):
    id: str = Field(min_length=1, max_length=64, pattern=r"^[A-Za-z0-9][A-Za-z0-9_-]*$")


class V6RotationEvent(V6Event):
    type: Literal["management_rotation"]
    trigger: V6EventTrigger
    timeout_ms: int = Field(default=ROTATION_TIMEOUT["default"], strict=True, ge=ROTATION_TIMEOUT["minimum"], le=ROTATION_TIMEOUT["maximum"])


class V6NetworkDelayEvent(V6Event):
    type: Literal["business_network_delay"]
    trigger: V6DelayTrigger
    delay_ms: int = Field(strict=True, ge=DELAY_PARAMETERS["delay_ms"]["minimum"], le=DELAY_PARAMETERS["delay_ms"]["maximum"])
    duration_ms: int = Field(strict=True, ge=DELAY_PARAMETERS["duration_ms"]["minimum"], le=DELAY_PARAMETERS["duration_ms"]["maximum"])


V6ScenarioEvent = Annotated[V6RotationEvent | V6NetworkDelayEvent, Field(discriminator="type")]


class V6ManagementBehavior(ScenarioModel):
    node_id: str = Field(pattern=r"^m(?:[012][0-9]|3[01])$")
    start_round: int = Field(strict=True, ge=1, le=MAX_OPERATIONS)
    end_round: int = Field(strict=True, ge=1, le=MAX_OPERATIONS)
    behavior: Literal["withhold", "invalid_signature", "slow"]
    delay_ms: int = Field(default=0, strict=True, ge=0, le=10_000)
    every: int = Field(default=1, strict=True, ge=1, le=100)

    @model_validator(mode="after")
    def check_window(self) -> V6ManagementBehavior:
        if self.start_round > self.end_round:
            raise ValueError("management behavior must end on or after its start")
        if (self.behavior == "slow") != (self.delay_ms > 0):
            raise ValueError("only slow management behavior requires a positive delay")
        return self


class V6ManagementResearch(ScenarioModel):
    arrival_interval_ms: int = Field(default=100, strict=True, ge=25, le=2000)
    queue_capacity: int = Field(default=32, strict=True, ge=1, le=100)
    drain_timeout_ms: int = Field(default=10_000, strict=True, ge=100, le=MAX_ELAPSED_MS)
    request_timeout_ms: int = Field(default=1000, strict=True, ge=25, le=10_000)
    faults: list[V6ManagementBehavior] = Field(default_factory=list, max_length=32)

    @model_validator(mode="after")
    def check_faults(self) -> V6ManagementResearch:
        previous_end: dict[str, int] = {}
        self.faults = sorted(self.faults, key=lambda item: (item.node_id, item.start_round))
        for item in self.faults:
            if item.start_round <= previous_end.get(item.node_id, 0):
                raise ValueError("management behavior windows cannot overlap on the same candidate")
            previous_end[item.node_id] = item.end_round
        return self


class V6ManagementSettings(ScenarioModel):
    candidate_count: int = Field(strict=True, ge=4, le=32)
    committee_size: int = Field(strict=True, ge=4, le=16)
    replace_count: int = Field(strict=True, ge=0, le=16)
    operations: int = Field(strict=True, ge=1, le=MAX_OPERATIONS)
    member_selection_policy: MemberSelectionPolicy | None = None
    method: V6RegisteredManagementMethod | None = None
    research: V6ManagementResearch | None = None

    @model_serializer(mode="wrap")
    def _preserve_previous_strategy_wire(self, serialize):
        data = serialize(self)
        for key in ("member_selection_policy", "method", "research"):
            if getattr(self, key) is None:
                data.pop(key, None)
        return data

    @model_validator(mode="after")
    def check_capacity(self) -> V6ManagementSettings:
        if self.committee_size not in {4, 7, 10, 13, 16}:
            raise ValueError("committee_size must support the 3f+1 management safety model")
        if self.committee_size > self.candidate_count:
            raise ValueError("committee_size exceeds the candidate pool")
        if self.replace_count > min(self.committee_size, self.candidate_count - self.committee_size):
            raise ValueError("replace_count exceeds the current committee or eligible spare candidates")
        if self.research is not None:
            research = self.research
            if (self.operations - 1) * research.arrival_interval_ms + research.drain_timeout_ms > MAX_ELAPSED_MS:
                raise ValueError("management arrivals and drain exceed the 120000 ms window")
            if any(int(item.node_id[1:]) >= self.candidate_count or item.end_round > self.operations for item in research.faults):
                raise ValueError("management behavior references a candidate or round outside the experiment")
        return self


class V6ManagementPlan(V6ManagementSettings):
    events: list[V6RotationEvent] = Field(default_factory=list, max_length=32)

    @model_validator(mode="after")
    def check_events(self) -> V6ManagementPlan:
        if self.method is not None:
            if self.research is None:
                raise ValueError("a registered management method requires explicit research arrivals")
            if self.replace_count or self.events or self.member_selection_policy is not None:
                raise ValueError("dynamic management decisions cannot use fixed replacements, rankers or rotation events")
            if self.method.parameters.evaluation_every > self.operations:
                raise ValueError("management evaluation interval exceeds the offered request count")
        check_rotation_events(self.events, self.operations)
        if bool(self.replace_count) != bool(self.events):
            raise ValueError("rotating committees require events and fixed committees require none")
        return self


def check_rotation_events(events: list[V6RotationEvent], operations: int) -> None:
    check_event_ids(events)
    published = 1 if events else 0
    for index, event in enumerate(events):
        trigger = event.trigger
        if index == 0 and trigger.kind == "elapsed_ms" and trigger.value >= event.timeout_ms:
            raise ValueError("the first elapsed rotation must be scheduled before its timeout")
        if trigger.kind == "management_operations":
            published = max(published, trigger.value)
        elif trigger.kind == "management_epoch" and trigger.value > index:
            raise ValueError("management_epoch requires sufficient preceding management rotations")
        # The runtime publishes at least one operation after every handoff.
        published += 1
    if published > operations:
        raise ValueError("rotation must leave at least one operation after the final handoff")


def check_event_ids(events: list[V6ScenarioEvent] | list[V6RotationEvent]) -> None:
    ids = {event.id for event in events}
    if len(ids) != len(events):
        raise ValueError("scenario event IDs must be unique")


def check_delay_windows(events: list[V6NetworkDelayEvent]) -> None:
    end = 0
    for event in events:
        if event.trigger.value < end:
            raise ValueError("business network delay windows must be ordered with no overlap")
        end = event.trigger.value + event.duration_ms
