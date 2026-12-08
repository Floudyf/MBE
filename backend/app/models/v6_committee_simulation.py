"""Independent committee simulation wire contract."""

from __future__ import annotations

from typing import Annotated, Literal

from pydantic import BaseModel, ConfigDict, Field, StrictFloat, StrictInt, TypeAdapter, field_validator, model_validator


METHODS = {
    "recon_paper_model_v1": ("paper", "ReCon · 论文模型"),
    "recon_author_model_v1": ("author_code", "ReCon · 作者模型"),
    "offline_fixed_v1": ("fixed", "固定委员会"),
    "offline_periodic_partial_v1": ("periodic_partial", "周期部分轮换"),
}
MAX_WORK = 5_000_000_000
MAX_CHILDREN = 32
MAX_WORKERS = 4
INT64_MIN, INT64_MAX = -(1 << 63), (1 << 63) - 1

Method = Literal["recon_paper_model_v1", "recon_author_model_v1", "offline_fixed_v1", "offline_periodic_partial_v1"]
Distribution = Literal["exponential", "triangular"]
Risk = Literal["fixed", "progressive"]
Initial = Literal["zero", "normal", "exponential"]
ScanField = Literal["alpha0", "nodes", "committee_size", "periodic_interval", "periodic_replacements", "distribution"]
ScanValue = StrictInt | StrictFloat | Distribution


class StrictModel(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True, allow_inf_nan=False)


class Parameters(StrictModel):
    distribution: Distribution = "exponential"
    initial_reputation: Initial = "zero"
    nodes: int = Field(16, ge=1, le=100_000)
    committee_size: int = Field(7, ge=1, le=1024)
    rounds: int = Field(200, ge=1, le=100_000)
    alpha0: float = Field(0.2, ge=0, le=1)
    risk: Risk = "fixed"
    periodic_interval: int = Field(10, ge=1, le=INT64_MAX)
    periodic_replacements: int = Field(2, ge=1, le=1024)

    @field_validator("alpha0", mode="before")
    @classmethod
    def strict_alpha(cls, value):
        if type(value) not in (float, int):
            raise ValueError("alpha0 must be a finite number")
        return 0.0 if value == 0 else value

    @model_validator(mode="after")
    def validate_conditions(self):
        if self.committee_size > self.nodes:
            raise ValueError("committee_size cannot exceed nodes")
        if self.initial_reputation != "zero" and self.alpha0 < .05:
            raise ValueError("nonzero initial reputation requires alpha0 >= 0.05")
        return self


class Scan(StrictModel):
    parameter: ScanField
    values: list[ScanValue] = Field(min_length=2, max_length=16)


class CommitteeSimulation(StrictModel):
    schema_version: Literal["mbe_committee_simulation_v1"] = "mbe_committee_simulation_v1"
    execution_kind: Literal["committee_simulation"] = "committee_simulation"
    name: str = Field("ReCon 委员会仿真", min_length=1, max_length=160)
    project_id: str | None = Field(default=None, pattern=r"^v6project_[a-f0-9]{32}$")
    methods: list[Method] = Field(default_factory=lambda: ["recon_paper_model_v1"], min_length=1, max_length=4)
    parameters: Parameters = Field(default_factory=Parameters)
    seed: str = "11"
    replicates: int = Field(1, ge=1, le=1000)
    workers: int = Field(1, ge=1, le=MAX_WORKERS)
    trace: bool = False
    scan: Scan | None = None

    @field_validator("seed", mode="before")
    @classmethod
    def exact_int64_seed(cls, value):
        if type(value) not in (int, str) or len(str(value)) > 20:
            raise ValueError("seed must be a signed int64 decimal")
        try:
            canonical = str(int(value))
        except ValueError as exc:
            raise ValueError("seed must be a signed int64 decimal") from exc
        if canonical != str(value):
            raise ValueError("seed must use canonical decimal")
        return canonical

    @model_validator(mode="after")
    def validate_experiment(self):
        if len(self.methods) != len(set(self.methods)):
            raise ValueError("committee methods must be unique")
        if not INT64_MIN <= int(self.seed) <= INT64_MAX - self.replicates + 1:
            raise ValueError("seed or final replicate seed exceeds int64")
        if self.trace and self.replicates != 1:
            raise ValueError("per-round trace requires a single replicate")
        return self


MULTISHARD_SCHEMA = "mbe_committee_multishard_v1"
RAPIDCHAIN_MODEL = "rapidchain_bounded_cuckoo_v1"
MULTISHARD_WORK = 100_000_000
MULTISHARD_TRACE = 20_000
MultiScanField = Literal["alpha0", "joins_per_epoch", "cuckoo_draw"]


class MultiParameters(StrictModel):
    nodes: int = Field(64, ge=4, le=4000)
    shards: int = Field(4, ge=2, le=16)
    epochs: int = Field(12, ge=1, le=10000)
    alpha0: float = Field(0.2, ge=0, le=1)
    joins_per_epoch: int = Field(1, ge=0, le=10)
    leaves_per_epoch: int = Field(1, ge=0, le=10)
    cuckoo_draw: int = Field(1, ge=1, le=5)
    observations_per_epoch: Literal[0] = 0

    @model_validator(mode="after")
    def topology(self):
        if self.shards % 2 or self.nodes % self.shards or self.joins_per_epoch and self.shards < 4:
            raise ValueError("需要均衡初始布局、偶数分片，有新节点加入时至少四片")
        if self.nodes + self.joins_per_epoch * self.epochs > 15000:
            raise ValueError("初始及累计新节点超过 15000")
        ending = self.nodes + (self.joins_per_epoch - self.leaves_per_epoch) * self.epochs
        smallest_start = min(self.nodes, ending + self.leaves_per_epoch - self.joins_per_epoch)
        if smallest_start < self.leaves_per_epoch or ending < 0:
            raise ValueError("冻结离开计划超过活跃集合")
        return self


class MultiScan(StrictModel):
    parameter: MultiScanField
    values: list[StrictInt | StrictFloat] = Field(min_length=2, max_length=16)


class MultiSimulation(CommitteeSimulation):
    schema_version: Literal["mbe_committee_multishard_v1"]
    name: str = Field("RapidChain 多委员会仿真", min_length=1, max_length=160)
    methods: list[Literal["rapidchain_bounded_cuckoo_v1"]] = Field(default_factory=lambda: [RAPIDCHAIN_MODEL], min_length=1, max_length=1)
    parameters: MultiParameters = Field(default_factory=MultiParameters)
    replicates: int = Field(1, ge=1, le=100)
    workers: Literal[1] = 1
    scan: MultiScan | None = None

    @field_validator("seed", mode="before")
    @classmethod
    def seed_wire(cls, value):
        if not isinstance(value, str):
            raise ValueError("多委员会种子须使用十进制字符串")
        return value


MIXED_SCHEMA = "mbe_committee_multishard_v2"
ZHANG_MODEL = "zhang2024_reorganization_assumed_v1"
MixedAxis = Literal["alpha0", "joins_per_epoch", "cuckoo_draw", "rho", "expulsion_threshold", "extraction_fraction", "observations_per_epoch"]


class MixedParameters(MultiParameters):
    observations_per_epoch: int = Field(1, ge=1, le=20)
    rho: float = Field(.6, gt=0, lt=1)
    expulsion_threshold: float = Field(3.2, ge=0, le=7)
    extraction_fraction: float = Field(.2, gt=0, le=1)
    leader_weight: float = Field(2, gt=1, le=10)
    supervisor_weight: float = Field(2, gt=1, le=10)
    initial_score: float = Field(5, ge=0, le=10)
    assumption_profile: Literal["v1"] = "v1"
    initial_layout_mode: Literal["shared", "native_seniority"] = "shared"

    @model_validator(mode="after")
    def topology(self):
        if self.shards % 2 or self.nodes % self.shards:
            raise ValueError("初始布局须均分至偶数分片")
        if self.nodes + self.joins_per_epoch * self.epochs > 15000:
            raise ValueError("初始及累计新节点超过 15000")
        end = self.nodes + (self.joins_per_epoch - self.leaves_per_epoch) * self.epochs
        if end < 0 or min(self.nodes, end + self.leaves_per_epoch - self.joins_per_epoch) < self.leaves_per_epoch:
            raise ValueError("冻结离开计划超过活跃集合")
        return self


class MixedScan(StrictModel):
    parameter: MixedAxis
    values: list[StrictInt | StrictFloat] = Field(min_length=2, max_length=16)


class MixedSimulation(MultiSimulation):
    schema_version: Literal["mbe_committee_multishard_v2"]
    name: str = Field("Zhang 2024 多委员会仿真", min_length=1, max_length=160)
    methods: list[Literal["rapidchain_bounded_cuckoo_v1", "zhang2024_reorganization_assumed_v1"]] = Field(
        default_factory=lambda: [ZHANG_MODEL], min_length=1, max_length=2,
    )
    parameters: MixedParameters = Field(default_factory=MixedParameters)
    scan: MixedScan | None = None

    @model_validator(mode="after")
    def method_compatibility(self):
        if RAPIDCHAIN_MODEL in self.methods and self.parameters.initial_layout_mode != "shared":
            raise ValueError("RapidChain 及混合方案必须使用共享初始布局")
        if RAPIDCHAIN_MODEL in self.methods and self.parameters.joins_per_epoch and self.parameters.shards < 4:
            raise ValueError("含 RapidChain 的加入计划至少需要四片")
        axis = self.scan.parameter if self.scan else None
        if axis and axis not in {"alpha0", "joins_per_epoch"}:
            required = RAPIDCHAIN_MODEL if axis == "cuckoo_draw" else ZHANG_MODEL
            if self.methods != [required]:
                raise ValueError("方法专属参数仅在单独选择对应方法时可扫描")
        return self


CROSS_SCHEMA = "mbe_committee_cross_topology_v1"
CROSS_ENGINE = "cross_topology"
CROSS_COMPARISON = "nominal_conditions_v1"
CrossMethod = Method | Literal["rapidchain_bounded_cuckoo_v1", "zhang2024_reorganization_assumed_v1"]


class CrossSingleParameters(StrictModel):
    periodic_interval: int = Field(2, ge=1, le=INT64_MAX)
    periodic_replacements: int = Field(2, ge=1, le=1024)
    distribution: Distribution = "exponential"


class CrossMultiParameters(StrictModel):
    joins_per_epoch: int = Field(1, ge=0, le=10)
    leaves_per_epoch: int = Field(1, ge=0, le=10)
    cuckoo_draw: int = Field(1, ge=1, le=5)
    observations_per_epoch: int = Field(1, ge=1, le=20)
    rho: float = Field(.6, gt=0, lt=1)
    expulsion_threshold: float = Field(3.2, ge=0, le=7)
    extraction_fraction: float = Field(.2, gt=0, le=1)
    leader_weight: float = Field(2, gt=1, le=10)
    supervisor_weight: float = Field(2, gt=1, le=10)
    initial_score: float = Field(5, ge=0, le=10)
    assumption_profile: Literal["v1"] = "v1"


class CrossParameters(StrictModel):
    nodes: int = Field(64, ge=4, le=4000)
    shards: int = Field(4, ge=2, le=16)
    steps: int = Field(4, ge=1, le=10000)
    alpha0: float = Field(.2, ge=0, le=1)
    single: CrossSingleParameters = Field(default_factory=CrossSingleParameters)
    multi: CrossMultiParameters = Field(default_factory=CrossMultiParameters)

    @model_validator(mode="after")
    def balanced(self):
        if self.shards % 2 or self.nodes % self.shards:
            raise ValueError("候选节点数须整除偶数分片数")
        return self


class CrossScan(StrictModel):
    parameter: Literal["alpha0"]
    values: list[Annotated[StrictFloat, Field(ge=0, le=1)]] = Field(min_length=2, max_length=16)

    @field_validator("values")
    @classmethod
    def unique(cls, values):
        if len(set(values)) != len(values):
            raise ValueError("风险扫描点须唯一")
        return values


class CrossSimulation(StrictModel):
    schema_version: Literal["mbe_committee_cross_topology_v1"]
    execution_kind: Literal["committee_simulation"] = "committee_simulation"
    name: str = Field("跨拓扑委员会仿真", min_length=1, max_length=160)
    project_id: str | None = Field(default=None, pattern=r"^v6project_[a-f0-9]{32}$")
    methods: list[CrossMethod] = Field(default_factory=lambda: [*METHODS, RAPIDCHAIN_MODEL, ZHANG_MODEL], min_length=2, max_length=6)
    parameters: CrossParameters = Field(default_factory=CrossParameters)
    seed: str = "11"
    replicates: int = Field(1, ge=1, le=100)
    workers: int = Field(1, ge=1, le=1)
    trace: bool = False
    scan: CrossScan | None = None

    @field_validator("seed")
    @classmethod
    def exact_seed(cls, value):
        return CommitteeSimulation.exact_int64_seed(value)

    @model_validator(mode="after")
    def validate_experiment(self):
        CommitteeSimulation.validate_experiment(self)
        if all(method in METHODS for method in self.methods) or all(method not in METHODS for method in self.methods):
            raise ValueError("跨拓扑配置须各选择至少一种单委员会与多委员会方法")
        rows = len(self.methods) * (len(self.scan.values) if self.scan else 1)
        if rows > MAX_CHILDREN:
            raise ValueError(f"仿真子实验最多 {MAX_CHILDREN} 个")
        return self


CommitteeRequest = CommitteeSimulation | MultiSimulation | MixedSimulation | CrossSimulation
parse_configuration = TypeAdapter(CommitteeRequest).validate_python


class Launch(StrictModel):
    request: CommitteeRequest
    preview_digest: Annotated[str, Field(pattern=r"^[0-9a-f]{64}$")]


def capability() -> dict:
    result = {
        "execution_kind": "committee_simulation",
        "methods": [{"id": key, "mode": mode, "title": title, "version": "1"}
                    for key, (mode, title) in METHODS.items()],
        "default": CommitteeSimulation().model_dump(mode="json"),
        "parameter_schema": Parameters.model_json_schema()["properties"],
        "limits": {"work": MAX_WORK, "children": MAX_CHILDREN, "workers": MAX_WORKERS, "trace_pairs": 1_000_000},
        "scan_fields": list(ScanField.__args__),
        "multishard": {
            "methods": [{"id": RAPIDCHAIN_MODEL, "title": "RapidChain · Bounded Cuckoo", "mode": "bounded_cuckoo", "version": "1"}],
            "default": MultiSimulation(schema_version=MULTISHARD_SCHEMA).model_dump(mode="json"),
            "parameter_schema": MultiParameters.model_json_schema()["properties"],
            "limits": {"workers": 1, "work": MULTISHARD_WORK, "children": MAX_CHILDREN, "trace_pairs": MULTISHARD_TRACE},
            "scan_fields": list(MultiScanField.__args__),
        },
        "multishard_v2": {
            "methods": [
                {"id": RAPIDCHAIN_MODEL, "title": "RapidChain · Bounded Cuckoo", "mode": "bounded_cuckoo", "version": "1"},
                {"id": ZHANG_MODEL, "title": "Zhang 2024 · 论文机制独立仿真", "mode": "reorganization_assumed", "version": "1"},
            ],
            "default": MixedSimulation(schema_version=MIXED_SCHEMA).model_dump(mode="json"),
            "parameter_schema": MixedParameters.model_json_schema()["properties"],
            "limits": {"workers": 1, "work": MULTISHARD_WORK, "children": MAX_CHILDREN, "trace_pairs": MULTISHARD_TRACE},
            "scan_fields": list(MixedAxis.__args__),
        },
    }
    schema = CrossParameters.model_json_schema()
    result["cross_topology"] = {
        "methods": [*result["methods"], *result["multishard_v2"]["methods"]],
        "default": CrossSimulation(schema_version=CROSS_SCHEMA).model_dump(mode="json"),
        "parameter_schema": {key: value for key, value in schema["properties"].items() if key not in {"single", "multi"}},
        "single_parameter_schema": CrossSingleParameters.model_json_schema()["properties"],
        "multi_parameter_schema": CrossMultiParameters.model_json_schema()["properties"],
        "limits": {"workers": 1, "children": MAX_CHILDREN},
        "scan_fields": ["alpha0"],
    }
    return result
