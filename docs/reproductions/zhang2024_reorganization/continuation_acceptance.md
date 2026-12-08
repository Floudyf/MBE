# Zhang 2024 专项续接验收

复现 ID `zhang2024_reorganization_assumed_v1`。源码位于 `executor/v6/management/zhang2024/`，入口 `executor/cmd/mbe-zhang2024-model/`。独立模型 PASS，论文数值 PARTIAL，离线平台接入 PASS。基线为双基线已验收工作树，HEAD `9998bcacf763ce78226fdd2ecdbb86ecda8e6f99`。

| 门禁 | 状态 | 验证 |
| --- | --- | --- |
| Z0 | PASS | 续接包校验及 20/20 锚点匹配。来源锁逐页记录原文与欠定项；历史阻塞记录留档。 |
| Z1 | PASS | Go 手算与独立有理数参考核对 δ、R、无观测、退化归一化、T+C、阈值、监督过半和角色倍率。 |
| Z2 | PASS | 固定抽取与实时总信誉分配、同分排序、原片不计迁移、主备唯一、前任排除、超时需批准、成员守恒、驱逐后已排定退出跳过、失败不污染输入。 |
| Z3 | PASS | 原生信誉、51% 风险和 PBFT 人数分别验证。人工样本覆盖边界及零分母，独立脚本从真实浏览器 Go 轨迹重算分母、阈值与 14 次 Zhang 迁移。角色失败记录与完成样本统计分开。 |
| Z4 | PASS | v2 实际传入两引擎的冻结字段，与旧 v1 分支隔离。覆盖兼容模板、int64 种子、预算、禁止旧 blocked ID、错误配置、摘要变化及原始结果。混合失败仍保存其他行，实际取消回收。 |
| Z5 | PASS | 预先核对种子 11/12/13，C2 的 30 对外生与布局摘要逐一相同；实际内生驱逐导致部分条件不可用于完整对照。 |
| Z6 | PARTIAL | 已按原预算执行独立 profile 的 Fig.4、7、8 代表条件。论文未提供全套运行输入或原始数值，未声称精确复现。见 `offline_results.md`。 |
| Z7 | PASS | 假设版方法卡、现有多委员会工作台、冻结两行、实际 Go、CSV、公共与原生图表、v1/v2 历史恢复、部分结果计数和取消回收均由 Chromium 验证。 |
| Z8 | PASS | Go 全量和 vet、前端构建、`git diff --check` 通过；定向 Python 39 项，全量 1278 项通过、18 项失败名称与历史一致。浏览器先通过 13 项，读取既有结果的复验通过 2 项；首次旧 α 用例缺取消样本，已有结果补齐后复验。原有 opt-in 跳过 5 项。Windows 缺少 GCC，未将 race 记为通过。 |

原始证据位于 `.cache/committee-zhang-acceptance-20261201/`。该目录包含 `evidence-index.json`、`checked-summary.json`、三个真实 Run 的计划与原始结果、Fig.4/7/8 结果、日志、截图、状态、逐文件差异及摘要。旧 RapidChain、ReCon、业务和认证源码保持原样。本轮未运行真实协议矩阵，未提交、推送或删除历史数据。
