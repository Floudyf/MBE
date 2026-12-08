# MBE V6 全栈开发与验收

本轮使用新版全栈设计包的四份规格、交互原型和 19 张参考图。开发位于 `mbe-v6` 隔离工作树。基准提交为 `9998bcacf763ce78226fdd2ecdbb86ecda8e6f99`。工作树保留此前未提交的 V6 源码，历史实验及原始数据保留原处。当前本机 V6 工作台使用 `127.0.0.1:5177`，代理到同工作树的 `127.0.0.1:8007`。

## 19 页实现与证据

截图目录为 `.cache/v6-fullstack-acceptance-20261129/screens/`，`screens.json` 记录每张截图的 SHA-256。截图来自 Chromium 和真实 API。图 11–13 使用已执行的 RunGroup 和证据文件。图 04–10、17–18 是同一编排器的不同状态，图 12–13 是同一结果工作区的按能力选项卡。页面布局使用现有可操作结果组件和资源库，图中示例指标由当前后端数据替换。

| 图 | 页面 | API 与实际消费点 | 浏览器验证 |
| --- | --- | --- | --- |
| 01 | 平台总览 | V6 capabilities、workspace overview、项目与真实 RunGroup 队列 | 规划状态、近期实验、入口 |
| 02 | 研究项目 | V6 projects、associations，SQLite 管理归类 | 项目新建、归类、刷新 |
| 03 | 方法设计 | V5 插件清单及校验、保存方法 API、现有 Go 工厂 | 三栏目录、方法状态与旧导航 |
| 04 | 研究对象 | V6 capabilities，实验模型验证对象与运行模式 | 已验收对象和规划中状态 |
| 05 | 方案选择 | V5 保存方法和方法目录、V6 预检及冻结矩阵 | 方法选择、已有保存方法复用 |
| 06 | 负载设置 | V5 负载目录及预览，V5 物化器与 Go 回放 | 真实数据集元数据和合成负载预览 |
| 07 | 拓扑设计 | V6 矩阵各行返回与 Go 计划共享的业务布局、候选和进程数 | 检查正式拓扑预览、分域、角色 |
| 08 | 动态场景 | V6 事件目录、场景模板和预检。Supervisor 执行轮换，业务传输层执行延迟 | 混合事件提交、模板持久与还原 |
| 09 | 对照变量 | V6 类型化扫描、独立及联合展开、ABBA，参数进入有效 spec | 策略扫描、矩阵展开、摘要失效 |
| 10 | 预检运行 | V6 preview 和 launch，摘要检查及 V5 RunGroup 调度 | 冻结矩阵下载、真实启动 |
| 11 | 运行中心 | V5 组生命周期、V6 按 Attempt 快照和事件，实际进程、P2P 累计应用封包以及有界的排空吞吐和资源时序 | 真实组和四个业务节点均提供网络证据。取消回收后，同一子实验完成第 2 次尝试 |
| 12 | 通用结果 | V5 metrics、analysis、storage、artifacts，保留旧正式资格门禁 | 历史真实结果和下载入口 |
| 13 | 委员会专项 | V6 轮换事件、认证管理发布速率与延迟、HTTP 消息体、签名可用性样本、业务入场与节点持久证据 | 从真实组展示纪元矩阵并下载证书、入场记录，按相同业务条件展示三种策略 |
| 14 | 资源管理 | V5 方法/负载 API、V6 templates 及同一编译器校验 | 拓扑模板保存和克隆 |
| 15 | 实验档案 | V5 RunGroup 归档产物包、V6 按项目历史和原始请求恢复 | 历史组、产物包、配置导向预检 |
| 16 | 运行环境 | V6 environment，服务进程、系统、磁盘、工具链实测 | 实际诊断、旧版入口 |
| 17 | 原方法对照 | V5 正式方法目录、保存配置、六类 suite 及旧编译规则 | 原 MetaTrack 四方法草稿迁移、选择与矩阵 |
| 18 | 原专项扫描 | V5 拓扑、负载、故障专项及方法兼容检查 | 检查 Worker 点位和编排恢复，实机逐点覆盖仍待补 |
| 19 | 控制平面方法 | V6 策略能力、management_method 模板、Go 成员选择注册表 | 保存和应用策略，两个策略由 TCP 测试验证实际不同成员 |

## B1–B9 门禁

| 门禁 | 状态 | 本轮观察及边界 |
| --- | --- | --- |
| B1 旧能力 | 通过库存、冻结等价和定向回归 | 旧库存逐项存在。69 个注册方法在 363 个 V5 已接受的负载和拓扑组合中与 V6 生成相同有效 spec。旧布局、方法交接和历史结果等 10 项浏览器回归通过。实机覆盖集中于公共路径变更和代表性旧方法。 |
| B2 接口 | 通过定向验证 | 项目、模板、管理方法、按 Attempt 读取、摘要 409、参数 422、归档配置复用覆盖。项目归类操作保留原历史文件字节。 |
| B3 扫描与拓扑 | 通过编译、物化及定向实机 | 整数、实数、离散策略值和布尔配置进入冻结计划。两个 OptME 卡从正式编译器验证同一排序域和原 PBFT。真实 DCL 的四个浏览器 alpha 子实验共享同一基础窗口，同档两方法的物化哈希一致。两档 Serial 冻结输入进入实际 Go 回放，各 1,000 笔均到达终态。 |
| B4 管理业务 | 通过本机正确性 | 部分、固定、完整和动态轮换在实际独立进程上通过。业务节点逐步验证认证头并持久化真实入场，拒绝伪造证书、无邀请、旧头、伪造身份和重放。作用域为受管场景，不改变普通交易的 PBFT/执行。 |
| B5 运行管理 | 通过定向验证 | 真实节点、快照、纪元、资源时序及排空阶段终态采样。浏览器真实取消使旧 Supervisor 回收，同一子实验在 60.942 秒后创建独立 Attempt 并完成。更新后的后端入口与验收脚本共用主机文件锁及持久冷却，跨进程续时、取消和异常恢复由专项测试验证。 |
| B6 算法保真 | 通过代表性验证 | 最新 Frozen10K、Calvin、OptME、Porygon 全局域和 Batch-SI 的 16/32 Worker 实机通过正式资格。通过实际失败定位并修复既有合成转账的签名访问声明，局限于启用严格访问检查的已识别方法。全部历史研究变体的同输入实机矩阵仍未重跑。 |
| B7 对照性能 | 通过代表性配对 | 同机串行运行的 V5 与 V6 无场景 Frozen10K 都通过正式资格，计划、拓扑、输入和最终状态摘要一致，端到端实测为 1229.1 和 1327.0 TPS。同一浏览器 RunGroup 中固定、部分和全量各完成 240 笔，正式资格、单实验正确性和受管证据均通过，三组最终状态摘要一致。当前结果用于代表性核对，统计性能排名需要重复观测。 |
| B8 软件与浏览器 | 通过新增路径及基线对照 | Go 测试和 vet、前端生产构建、V0 健全性、19 页截图和定向 Playwright 通过。Python 1,245 项通过，18 个失败项与原基准集合一致。另测 14 项旧浏览器用例，11 项通过，3 项失败均在干净基线复现。Windows 环境缺少 CGO 所需的 C 编译器，race 仍阻塞。 |
| B9 复现与保留 | 通过定向验证 | 真实运行保留源码文件和二进制哈希、输入摘要、RunGroup/Child/Attempt 身份和归档证据。Web 与 CLI 经同一预检和启动。缺少原始请求的历史扫描组仍可打开结果和产物，配置复用提示缺失。 |

## 真实运行目录

- `.cache/v6_management_acceptance_r5z8gj5t/partial/`。8 个业务进程和 8 个管理进程。两次部分交接，业务侧持久化 64 个合法入场，逐节点拒绝了 8 次无效证书。旧交易路径 240 笔业务交易全部到达终态。
- `.cache/v6_management_acceptance_d5mw8w3a/acceptance.json`。动态、固定、全量、无管理旧路径共四组。组间 60 秒冷却，各组 240 笔业务交易全部到达终态。动态组有四种真实触发条件，并使用节点 ID 排序策略。
- `.cache/v6-real-browser-20261129/`。Chromium 从 UI 预检、启动、观察并下载结果，组 `v5grp_20261129_010531_51f53658`。4 个业务进程验证 8 个认证步骤，管理轮换完成两次。
- `.cache/v6-live-network-browser/browser.log`。真实新组 `v5grp_20261129_062047_f4219e06` 验证最新运行中心。四个业务进程记录成功发送及接收的应用封包和字节。诊断速率由真实排空采样计算，与正式终态窗口分开。网络计数覆盖应用帧，包括分隔符，范围以业务 P2P 为限。
- `.cache/v6-real-strategy-comparison-main/browser.log`。Chromium 从预检、启动到同条件结果页验证组 `v5grp_20261129_063135_53b82b07`。8 个业务节点、2 个业务分片固定，每域更换 0、1、4 名委员。三子实验均完成 240 笔，具有相同最终状态摘要 `16a03d34b0aaa0fe…`。补充截图和结构化证据分别为 `.cache/v6-fullstack-acceptance-20261129/13-management-policy-comparison.png` 和 `management-policy-comparison.json`。
- `.cache/v6-real-recovery-20261129-final/browser-recovery.log`。浏览器真实取消并恢复组 `v5grp_20261129_011739_f84575c7`。旧运行 `v5_20261129_011739_bc1c8ba0` 已回收。新运行 `v5_20261129_011847_3a5d72a2` 复用原 Child 配置并完成。
- `.cache/v6-fullstack-frozen10k/acceptance.json`。Decentraland Frozen10K，`mtf_full10`，种子 11，运行 `v5_20261129_010947_404ae2db`。源和物化哈希匹配，10,000 笔终态，0 笔未完成，状态根一致并取得正式资格。对照 `v5_20261128_005759_cc15cc04` 的计划、全局最终及业务状态摘要相同。
- `.cache/v6-compatibility-real-20261129/report/acceptance.json`。同机 Frozen10K V5 组 `v5_20261129_055755_231bffe2` 与 V6 无场景组 `v5_20261129_055943_e8c159f0` 均完成 10,000 笔。历史只读证据索引 `.cache/v6-fullstack-acceptance-20261129/legacy-run-evidence-index.json` 关联了已有 249 次终态运行和 12 个已注册方法，旧历史与本轮新软件验证分别记录。
- `.cache/v6-derived-alpha-acceptance/materialization-evidence.json`。真实 Decentraland、1,000 笔，alpha 0.2 和 1.2 各按 Serial、Block-STM 构建。基础行范围 56,772–57,771。两档 HHI 分别为 0.066222 和 0.196762。相邻的旧 V5 摘要证据记录原有窗口与物化身份未变。
- `.cache/v6-acceptance-final-python.log`。最终完整 Python 回归 1,245 通过、18 失败，失败列表与 `.cache/v6-pytest-clean-baseline.log` 逐项相同。首次复跑遇到的 11 个额外路径报错在改用短 Windows 临时目录后消失，另两个受源码重构影响的断言已恢复语义覆盖。
- `.cache/v6-workbench-browser/smoke.log`、`legacy-tests-final.log` 和 `.cache/v6-composer-browser-20261129/final-regression/`。工作台、真实 API、四种窗口宽度及旧流程相关证据。前端生产主包约 457 kB，构建通过。
- `.cache/v6-browser-legacy-matrix/browser.log` 和 `.cache/v6-browser-legacy-baseline/browser.log`。三项旧浏览器失败逐项匹配，分别是派生负载按钮不可用、拓扑默认点估算为 30 个子实验及负载扫描预选的方法控件缺失。
- `.cache/v6-representative-methods-20261129/report/acceptance.json`。含真实 Porygon 和 Batch-SI 验收，以及修复前 OptME 诊断。补验结果与失败证据分别保留。
- `.cache/v6-compatibility-final-20261129/report/acceptance.json`。修复后 Stateful Calvin 和 Stateless OptME 各 96 笔通过严格读写检查及正式资格。两档 Decentraland 的 Go 签名、读取和终态均为 1,000。物化哈希分别为 `620b8d05aec76e04…` 和 `57314a7195994617…`，与浏览器冻结计划的物化证据逐档一致。该批次实际相邻 Supervisor 启动间隔从前次回收到下次启动为 62.400、68.079、68.580 秒。
- `.cache/v6-fullstack-acceptance-20261129/legacy-frozen-spec-comparison.json`。包括每个旧注册方法的已接受输入组合、等价配置判定及异常集合。

## 已知验收范围

正式结果沿用既有业务正确性门槛。早期单分片合成转账三策略探针虽全部完成，但其旧串行排序 oracle 给出 `serial_oracle_business_digest_mismatch`，因此结果页保留诊断并将它们排除在同条件性能数据之外。最终合格三策略对照使用双分片的样例配置。旧历史变体的验证包括能力清单、冻结配置、历史证据和代表性实机，未重跑全部论文矩阵。运行证据来自 Windows 单机独立进程集群。

## 复现与回滚

使用 `scripts/mbe_v6.py` 通过同一 API 预检、启动、查看配置、读取快照和导出产物。使用 V6 工作台也可从实验档案打开可恢复的请求，再运行预检。管理矩阵复验命令为 `python scripts/mbe_v6_management_acceptance.py --cases fixed partial full dynamic legacy`。每次复验会创建新的产物目录。

可用 `scripts/mbe_v6_compatibility_acceptance.py` 选择性复验全局域、Worker 扫描、已冻结的输入对照和基于真实浏览器请求的派生负载。该工具使用相同正式预检、计划编译和运行器。批次结果逐项保存，失败保留独立诊断。

V5 兼容工作区通过 `?workspace=legacy` 进入。继续使用此前的旧 checkout 或旧实例即可回到原平台。新项目和模板数据在独立 SQLite 文件中。禁用管理计划和 V6 场景时，旧业务节点不启动受管入场服务，Go 仍使用原工作负载和正式执行路径。此轮 Git HEAD 保持基准提交，修改为工作树改动，未提交、未推送。
