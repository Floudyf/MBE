# ReCon 到 MBE 源码与证据的映射

ReCon 是控制平面方法。业务处理仍使用原 V5 正式运行计划，包括原有方法选择、工作负载、PBFT 业务排序域和执行器。

| 链路 | 原仓库实际文件与职责 |
| --- | --- |
| 内置方法卡与方法库 | `frontend/src/v6/ManagementMethodCard.tsx` 从能力目录读取 `recon_feedback_mbe_v1` 的身份、来源、状态和字段定义。`WorkspacePages.tsx` 在控制平面与资源方法库复用卡片。 |
| 配置、快照与模板 | `frontend/src/v6/ExperimentControls.tsx`、`ManagementResearchEditor.tsx`、`experimentDraft.ts` 和 `pages/V5FormalRunPage.tsx` 将同一个参数对象传给模板与七步编排。`backend/app/models/v6_workspace.py` 和 `services/v6_workspace.py` 校验并保存。 |
| 后端权威注册与冻结 | `backend/app/services/v6_management_method_registry.py` 发布卡片身份和参数 Schema。`models/v6_recon.py` 与 `models/v6_scenario.py` 校验策略和共享实验条件。`services/v6_experiment_kernel.py` 展开三臂并冻结到 `v6_management`。 |
| Go 计划入口 | `executor/v5/management_plan.go` 验证管理方法、候选池、请求与故障边界。`executor/cmd/mbe-supervisor/v6_management.go` 启动单独管理节点，`v6_management_research.go` 处理同一外生序列。 |
| 决策注册与专属算法 | `executor/v6/management/policy.go` 保存通用注册和决策证明。`recon_adapter.go` 将观测转到 `recon/policy.go`、`reputation.go`、`selection.go`。独立包没有网络请求、故障真值输入或业务算法依赖。 |
| 实机签名与故障对照 | `executor/v6/management/research_client.go` 获取实际票据和校验结果。`model.go`、`node.go` 和 `client.go` 保持在任授权与新届就绪门槛。`research_behavior.go` 在单独本地测试进程中启用预设行为。 |
| 有效 handoff 与应用 | `executor/cmd/mbe-supervisor/v6_management_research.go` 处理认证和结果回放，`v6_scene.go` 与 `executor/cmd/mbe-node/v6_management_consumer.go` 分别提交和验证业务配置。 |
| API、展示和导出 | `backend/app/services/v6_management_research.py` 按冻结轨迹、实际事件和证书完整性生成分析。 `v6_runtime_events.py`、`v6_runtime_snapshot.py` 读取原始证据，`frontend/src/v6/ManagementResearchEvidence.tsx` 和 `ScenarioResult.tsx` 展示证据与统计。 |
| 离线身份 | `executor/cmd/mbe-recon-model/main.go` 通过同一独立算法包执行论文模型及作者模型，各自记录 RNG、输入、逐轮核对和排名摘要。 |

Go 的管理证明用本地受信中继固定观察截止和失败记录。候选验证实际成功发布的完整签名证书前缀，再重算同一个决策。无变动只记一次决策。旧届签名或新届就绪不足保留实际未认证状态，不推进纪元。故障真值仅用于局部行为控制与终态风险评价。

## 执行及数据说明

`python scripts/mbe_v6.py preview configs/experiments/v6_recon_committee.json` 预检通过实际运行验收的三角配置。`python scripts/mbe_recon_acceptance.py --profile progressive --seed 11 --output <新的证据目录> --prepare-only` 生成确切的三臂请求。在同一仓库根目录移除 `--prepare-only` 可由现有 V6 API 执行，或在资源管理导入草稿，再在工作台预检和启动。管理启动沿用既有跨进程锁及 60 秒冷却。
