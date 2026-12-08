# 委员会实验 V4 验收

工作区为 `C:/Projects/Metaverse_Blockchain_Env` 的 `main`，HEAD 为 `9998bcacf763ce78226fdd2ecdbb86ecda8e6f99`。本轮改动与此前 V3 的未提交变更共同保留。V4 独立源码差异、文件清单和 Git 状态见 `.cache/committee-v4-acceptance-20261130/`。

## 交付

- 从原 ReCon 内置卡片可以进入委员会仿真，也可继续使用原有真实联合实验。仿真编排确认参数、预检冻结、实际执行、取消、历史恢复以及 JSON/CSV 下载。运行中心和实验档案增加仿真视图。仿真不用业务节点、业务数据集、业务方法或交易吞吐。
- `backend/app/models/v6_committee_simulation.py` 定义版本化仿真配置、方法身份和 Schema。`v6_committee_plans.py` 冻结扫描、种子、实际 Go 参数和执行器版本。`v6_committee_runs.py` 用本机单仿真锁和持久运行记录控制子进程，保存计划、子实验 stdout/stderr、实际参数、退出、二进制哈希。保存和恢复复用原 Workspace 模板，并兼容旧模板 kind。
- 前端接线在 `frontend/src/v6/CommitteeSimulation.tsx`、`ManagementMethodCard.tsx` 与 `App.tsx`。API 为 `/api/v6/committee-simulations`。真实联合实验继续走原 `v6_experiments.py` 与实机 RunGroup。Go 复用 `executor/cmd/mbe-recon-model/main.go`，本轮只给命令入口加了监控父进程管道的开关。原独立算法和真实管理协议文件保持逐字节一致。
- 公共统计新增 `mbe_management_statistics_v4`。新运行的研究分析附加 `analysis_v4`，旧历史留原处，使用分析脚本对既有证据复算到新目录。真实结果组件兼容没有新版字段的历史记录。

## 门禁

| 项目 | 状态 | 实际证据 |
| --- | --- | --- |
| B0 | PASS | 开工核对原 ZIP 的 1,573 份源码，全部匹配。收尾复核 184 个历史证据及 27 个受保护的 Go 文件逐字节一致。 |
| A1、A1b | PASS | Chromium 从原 ReCon 卡片执行 16 候选、7 委员、200 轮、0.2、种子 11 的论文模式，运行 `csim_f54eae24cac2424d9ad72d10d6e8831d`。结果为 200 正常成功、0 未达成、0 模拟伪造。预检、原始 stdout 和归档恢复一致。进程是现有 Go 离线工具。 |
| A2、A2b | PASS | Fixed、周期部分轮换和 ReCon paper 每行种子 11–13。原条件 3 行 9 次，α=.1/.2/.3 对照 9 行 27 次。逐种子核对同条件外生摘要，基于原始计数重算均值和样本标准差。拒绝重复的有效配置。 |
| A3 | PASS | 作者模式使用三角抽样、截断正态初始信誉和种子 71，与相同 CLI 参数的输出逐 JSON 字段一致。原 360 轮作者验证保持只读。 |
| A4 | PASS | 5000/100/10000、α=.4 的预检接收 100 次，预算 50 亿候选轮次，实际完成 2 个代表种子。旧论文/作者两组各 100 次的原始结果复用。 |
| A5 | PASS | 7 个 API 负向检查覆盖非法类型、重复点、预算、种子溢出、容量及失效摘要。浏览器修改参数后禁用旧预检。 |
| A5b | PASS | Chromium 取消实际 Go 子进程，记录 PID 36224、退出码 1、已回收，取消没有生成成功结果。受控非零进程退出用例保留 stderr 和退出码 3。重试创建独立运行 ID，原归档结果保持一致。 |
| A5c | PASS | 浏览器保存到 Workspace、刷新恢复，归档重新填充原参数并要求重新预检。旧联合模板测试通过。 |
| A6、A6b | PASS | 使用已有 12 臂原始事件复算，认证、应用和旧 offered 风险计数逐臂一致。新口径满足请求守恒，拆分阶段和互斥终态，并记录 started/certified 实际时点下的离散风险样本。原始输入哈希写入新版分析。 |
| A7 | PASS | 使用历史 RPC 完成时间核对可消除等待的上界，详见下节。 |
| A7b | NOT_APPLICABLE | 没有修改票据收集、证书或真实执行路径，未启动新真实集群。 |
| A8、A8b | PASS / BLOCKED | 37 项定向 Python 测试通过。全量 Python 1260 通过，18 项失败名单与旧基线一致。Go 全量测试、vet、前端构建、两项仿真 Playwright 与四项旧浏览器回归通过。真实数据 α 浏览器用例的 opt-in 未开启。Go race 因缺少 GCC 阻塞。默认 5173 的仿真能力和原 ReCon 联合入口可用。 |
| D1、D2 | PASS | 配置、运行 ID、原始结果、截图、日志、增量源码差异和方法接线见本报告及证据目录。本轮在 V4 停止。 |

## 公共统计及是否提前推进

互斥终态以实际到达请求为分母。计划数等于未观察到的计划数加已到达数。认证和应用是可先后发生的阶段计数，独立于互斥终态。延迟 P99 只使用到达对应阶段的样本，提供样本数。窗口内吞吐沿用 V3 的冻结观察窗口。计划行为与同时点已认证成员构成的风险采样同实际回复分开。现有历史无法恢复持续腐化身份或连续墙钟风险时长，相关字段为 null。

在 progressive seed 37，Fixed 和 ReCon 各有 49 个满队列、6 个已入队但停提未启动、1 个未认证超时及 44 个已应用。周期部分轮换有 19 个满队列、3 个已入队但未启动、1 个已认证但应用超时及 77 个已应用。Fixed 和 ReCon 都有 5 次到达采样超出 f，在 started 与 certified 的可观测采样中都是 0。慢节点单列为计划行为。

同一 seed 的三臂各有 34 次成功取得发布 vote 法定人数后，仍等待至少 100 ms 才得到最后回复。Fixed 和 ReCon 的等待中位数分别为约 499.24 和 499.17 ms，周期部分轮换为 0 ms，三者的最大值均约 500 ms。该差值是按旧日志计算的 RPC 等待上界，未量化协议优化后的实际收益。

`executor/v6/management/client.go` 的 `submit` 分别请求旧届 vote 和新届 ready；`finish` 另行请求 apply。`collect` 校验并排序回复、更新候选进度以及收集交换证据。`research_client.go` 读取最终观测以确定后续决策。直接提前返回会改变签名集合、证据截止、候选前缀同步和迟到回复归类。节点的持久投票围栏、就绪和应用需分阶段验证。基于现有证据，本轮保留原行为和完整观测语义。

## 证据及复用

- `.cache/committee-v4-acceptance-20261130/matrix/` 保存冻结配置、纯 Go 实际运行结果、CLI 一致性核对及可重复运行 ID。
- 同根下 `simulations/runs/<id>/` 保存每个独立仿真运行与子实验的原始输出，`screens/` 保存卡片、参数、预检、实时状态、结果和归档六张实际截图。
- `history/history_v4.csv` 及逐臂 JSON 保存历史复算和 RPC 等待口径，`baseline-verification.json` 记录原证据保护检查。
- `scripts/verify_committee_v4.py` 使用正式 API 复验；`scripts/analyze_committee_v4_history.py` 只读重算历史；统计逻辑位于 `backend/app/services/v6_committee_statistics.py`。
- 后续方法可以复用版本化仿真计划、真实 Go 进程生命周期、结果归档、配对摘要及公共统计。本轮没有复现其它算法，也没有修改 V3 的实验历史、提交或推送。

## 实际验证命令

```powershell
python scripts/verify_committee_v4.py --url http://127.0.0.1:8264 .cache/committee-v4-acceptance-20261130/matrix
$env:PYTHONPATH = (Get-Location).Path
python scripts/analyze_committee_v4_history.py .cache/recon-reproduction-20261129/final-analysis .cache/committee-v4-acceptance-20261130/history
python -m pytest tests backend/tests -q --basetemp <隔离短目录>
python scripts/mbe_v6_capability_snapshot.py --compare docs/mbe_v6_legacy_capabilities.json
```

Go 目录运行 `go test ./...`、`go vet ./...` 以及尝试 `go test -race ./v6/management/...`。前端目录运行 `npm.cmd run build`，Chromium 测试为 `tests/v6-committee-simulation.spec.ts` 与定向旧 ReCon、V6 用例。复验新运行需使用空输出目录。执行日志见证据根。
