# ReCon 源码对照

| 机制 | 论文与作者位置 | MBE 独立实现 | 直接验证 |
| --- | --- | --- | --- |
| 外部信誉 | §3.1、§4.2–4.3，`InitialRepu` 和 `StartSim` | `executor/v6/management/recon/reputation.go` 的 `InitialScore`，离线命令生成独立真值 | 17/6 外部信誉逐轮核对，来源证据记录正态重试差异 |
| 降序排行与合法抽样 | §3.2，`WeightedRandom` 444–568，及稳定排序 441 | `policy.go` 的 `rank`，`selection.go` 的 `RankScale`、`selectRanks` | 重复秩、向两侧补位、越界重抽、100 轮退火边界 |
| 启动期和终态 | §3.2、§4.1，`WeightedRandom` 的指数和三角分支 | `selection.go` 的 `RankScale` 及显式调度版本 | 原作者指数和三角 120 轮选择流，表 4 代表点 |
| 成功与失败边界 | §3.3 逐项定义，`RBRound` 422–442 | `SimulatedOutcome` | m=4、6、7 的严格边界测试 |
| 整届奖惩、历史窗口 | §3.3 式 (1)/(2)，循环 132–144，`reconNode` 596–610 | `Reward`、`Penalty`、`Policy.Observe` | 0.418/0.372、过 100 轮、失败与仿真伪造分支，固定源码逐轮对照 |
| 命令与重放 | 论文 §4，原作者 GUI | `executor/cmd/mbe-recon-model/main.go` | 固定种子、原始采样轨迹、独立风险流、重复统计 |

`scripts/verify_recon_author_trace.py` 对输入文件强制校验 SHA-256，然后在独立命令中执行固定源码的 headless 函数。Python 3 仅把上游两处整数尺度除法显式改为 Python 2 等价语义，随机分布由固定逆 CDF 样本流提供。比较委员集合、尺度、完整排名、浮点信誉、结果分类与 100 轮成功窗口。它不依赖原版 GUI 或作者文件进入仓库。
