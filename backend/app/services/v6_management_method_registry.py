"""Capability metadata for independently versioned management methods."""

from __future__ import annotations

import os

from backend.app.models.v6_committee_simulation import METHODS, RAPIDCHAIN_MODEL, ZHANG_MODEL
from backend.app.models.v6_recon import RECON_METHOD_ID, ReConParameters


FIXED_METHOD_ID = "fixed_v1"
PERIODIC_METHOD_ID = "periodic_partial_v1"
MANAGEMENT_RESEARCH_METHOD_IDS = (FIXED_METHOD_ID, PERIODIC_METHOD_ID, RECON_METHOD_ID)
ACCEPTED_METHODS: frozenset[str] = frozenset({RECON_METHOD_ID})

_PARAMETER_TITLES = {
    "mode": "机制模式",
    "distribution": "秩抽样分布",
    "initial_reputation": "外部初始信誉",
    "feedback_window": "信誉反馈窗口",
    "divisor": "奖惩除数",
    "schedule": "抽样预热方式",
    "warmup_rounds": "预热轮数",
    "evaluation_every": "重选评价间隔（已观测轮次）",
}


def recon_parameter_schema() -> list[dict]:
    properties = ReConParameters.model_json_schema()["properties"]
    definitions = []
    for key, title in _PARAMETER_TITLES.items():
        field = properties[key]
        entry = {"id": key, "title": title, "kind": "enum" if "enum" in field else field["type"]}
        if "enum" in field:
            entry["values"] = field["enum"]
        else:
            entry.update(minimum=field["minimum"], maximum=field["maximum"])
        if key == "warmup_rounds":
            entry.update(
                minimum=1, visible_when={"schedule": "mbe_interpolated_v1"},
                inactive_value=0, active_default=10,
            )
        definitions.append(entry)
    return definitions


def acceptance_execution_enabled() -> bool:
    return os.environ.get("MBE_V6_RECON_ACCEPTANCE") == "1"


def management_method_blocker(method_id: str) -> str | None:
    if method_id in ACCEPTED_METHODS or acceptance_execution_enabled():
        return None
    return "ReCon 尚待真实认证重选与故障实验验收。"


def management_methods() -> list[dict]:
    accepted = RECON_METHOD_ID in ACCEPTED_METHODS
    return [{
        "id": RECON_METHOD_ID,
        "title": "ReCon",
        "description": "依据管理认证轮次更新整届信誉并进行概率重选，允许新旧成员重叠。",
        "version": "1",
        "run_type": "real_cluster",
        "status": "runnable" if accepted else "pending_acceptance",
        "unavailable_reason": None if accepted else "真实认证重选与故障实验待验收。",
        "acceptance_execution_enabled": acceptance_execution_enabled(),
        "mechanism_steps": ["运行反馈", "信誉更新", "概率重选", "认证交接"],
        "mechanism_boundary": "本机许可管理域使用既有认证日志与新旧法定人数交接。原论文的 VDF、开放加入及理论安全保证不随适配继承。",
        "paper": {
            "title": "ReCon: Sybil-Resistant Consensus from Reputation",
            "authors": ["Alex Biryukov", "Daniel Feher"],
            "year": 2020,
            "venue": "Pervasive and Mobile Computing",
            "doi": "10.1016/j.pmcj.2019.101109",
            "url": "https://publications.uni.lu/handle/10993/41325",
            "source_url": "https://github.com/cryptolu/ReCon/blob/3390611f2219d964c0adf538bb155ae46aef6a25/recondemo.py",
            "source_commit": "3390611f2219d964c0adf538bb155ae46aef6a25",
        },
        "method_schema": recon_parameter_schema(),
        "default_parameters": ReConParameters().model_dump(mode="json"),
        "reproduction": "docs/reproductions/recon",
        "offline_models": [
            {
                "id": "recon_paper_model_v1", "title": "论文机制模型", "run_type": "offline",
                "command": "go run ./cmd/mbe-recon-model -mode paper",
            },
            {
                "id": "recon_author_model_v1", "title": "作者仿真机制模型", "run_type": "offline",
                "command": "go run ./cmd/mbe-recon-model -mode author_code",
            },
        ],
    }]


def committee_method_catalog() -> list[dict]:
    """Display choices for both execution modes; only ReCon is a registered decider."""
    recon = management_methods()[0]
    offline_by_mode = {mode: model_id for model_id, (mode, _) in METHODS.items()}
    return [
        {
            "id": FIXED_METHOD_ID, "title": "Fixed", "category": "baseline",
            "subtitle": "固定委员会", "description": "初始化委员会后保持成员不变。",
            "mechanism_steps": ["初始化委员会", "保持成员", "持续认证"],
            "offline_model_ids": [offline_by_mode["fixed"]],
            "default_offline_model_id": offline_by_mode["fixed"],
            "real": {"kind": "fixed", "supported": True},
        },
        {
            "id": PERIODIC_METHOD_ID, "title": "Periodic", "category": "baseline",
            "subtitle": "周期部分轮换", "description": "按预设间隔替换部分成员，真实实验由显式事件触发。",
            "mechanism_steps": ["固定间隔", "部分替换", "继续运行"],
            "offline_model_ids": [offline_by_mode["periodic_partial"]],
            "default_offline_model_id": offline_by_mode["periodic_partial"],
            "real": {"kind": "periodic", "supported": True},
        },
        {
            "id": recon["id"], "title": recon["title"], "category": "paper",
            "subtitle": "基于信誉反馈的委员会重选", "description": recon["description"],
            "mechanism_steps": recon["mechanism_steps"],
            "offline_model_ids": [offline_by_mode["paper"], offline_by_mode["author_code"]],
            "default_offline_model_id": offline_by_mode["paper"],
            "real": {"kind": "registered", "registered_method_id": recon["id"],
                     "supported": recon["status"] == "runnable" or recon["acceptance_execution_enabled"]},
        },
        {
            "id": RAPIDCHAIN_MODEL, "title": "RapidChain", "category": "offline_paper", "topology": "multishard",
            "subtitle": "Bounded Cuckoo · 正文委员会级模型", "description": "区分新入与旧成员，依据续留人数划分接收组。",
            "mechanism_steps": ["移除离开成员", "冻结 A/I 分组", "逐新入节点抽调旧成员", "迁入 I 组"],
            "offline_model_ids": [RAPIDCHAIN_MODEL], "default_offline_model_id": RAPIDCHAIN_MODEL,
            "status": "runnable", "real": {"kind": "unsupported", "supported": False},
            "paper": {"title": "RapidChain: Scaling Blockchain via Full Sharding", "url": "https://eprint.iacr.org/2018/460.pdf", "year": 2018},
        },
        {
            "id": ZHANG_MODEL, "title": "Zhang 2024 · 论文机制独立仿真", "category": "offline_paper", "topology": "multishard",
            "subtitle": "基于信誉的部分重组 · assumption_profile_v1", "description": "角色奖惩、观测与边界为明确仿真假设。论文数值未精确复现。",
            "mechanism_steps": ["观察并更新信誉", "抽取可信分片成员", "按信誉分配与选举"],
            "offline_model_ids": [ZHANG_MODEL], "default_offline_model_id": ZHANG_MODEL, "status": "runnable",
            "real": {"kind": "unsupported", "supported": False},
            "paper": {"title": "A reputation-based dynamic reorganization scheme for blockchain network sharding", "url": "https://doi.org/10.1080/09540091.2024.2327438", "year": 2024},
        },
    ]
