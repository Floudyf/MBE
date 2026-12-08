# V6 实验契约与命令行

V6 的 `mbe_experiment_v6` 请求封装现有正式实验配置。研究对象、动态场景和扫描轴在外层声明，原有方法注册、保存方法、工作负载、六类实验和专项校验继续由 V5 组件处理。V6 和 V5 共用现有 RunGroup、Child、Attempt、结果、归档和复现接口。旧请求沿用原配置序列化及身份规则。V6 在自己的矩阵中记录有效配置摘要和独立 Child ID。

## 预览与启动

1. `GET /api/v6/capabilities` 提供研究对象、机制、可扫描参数和事件能力。未实现协议标为规划中。
2. `POST /api/v6/experiments/preview` 返回矩阵、阻塞原因、节点数量以及 `preview_digest`。每个有效 Child 的 `v6.topology` 来自与 Go 编译器共享的布局模型，分别列出业务、管理和辅助进程。重复集合和扫描模式会影响计划身份。
3. 把同一请求与 `preview_digest` 发送给 `POST /api/v6/experiments/run-groups`。后端重新验证，内容变化返回 HTTP 409。有效的 Child 配置在启动前持久化。恢复和重试使用该配置并再次核对机制版本与解析后的参数。
4. 结果沿用 `/api/v5/formal/run-groups`。V6 组和 Child 附带 `v6` 元数据。通过 `/api/v6/experiments/run-groups/{group_id}/children/{child_id}/events` 查询管理事件，通过同一接口加 `?node=n0` 查询该业务节点的网络事件。`next_cursor` 对应特定 attempt 和事件流。该接口只返回已写完的事件行，终态后的归档读取沿用归档成员完整性检查。正式资格以 Child 的验证结果为准。

## 扫描与对照

`cartesian` 展开各扫描轴的笛卡尔积。`joint` 按同一索引组合各轴取值。`abba` 要求两个条件和偶数次重复，按同一方法、种子及旧实验条件执行 `A B B A`。扫描轴在后端白名单中注册，方法与资源约束仍可阻止不合法的取值。每个新旧条件组合单独进入现有统计分组。V6 下的未扫描交易处理请求复用与 V5 等价的 Child 配置，解析后的插件默认值另行绑定到 V6 摘要。

能力目录描述 `integer`、`number`、`enum` 和 `boolean` 轴。管理成员选择策略及委员会规模使用离散值。替换比例乘以本轮委员会规模，四舍五入为实际人数，再检查候选容量。发布间隔轴以该间隔的整数倍构建顺序事件，只适用于按发布次数触发的轮换。Worker 轴最高 32，具体方法的 schema 和冻结约束决定合法值。MetaTwine Home 快路径预取轴绑定原有布尔配置，要求方法支持批次入口预取。旧拓扑专项沿用原入口。

真实派生 Zipf 负载的 alpha 轴透传到物化器。`mbe_v6_zipf_matched_window_v1` 在同源、相同计数和种子下固定连续源窗口及抽样随机序列。每档 alpha 保留独立物化身份及实现偏斜度，V5 无标记请求沿用原窗口和物化身份。合成负载跨分片比例使用现有 Go 负载计划，真实数据集的重放分布保持源数据驱动。

管理实验的 `management_comparison.conditions_digest` 绑定业务条件、物理进程数、候选池和委员会规模、操作预算、计划触发点和安全模型。仅改变 `management.replace_count` 时，同种子同重复的固定、部分和全量条件共用这个摘要，实际结果及产物分组按独立条件保留。固定委员会用于性能参照。

## 动态事件

`management_rotation` 依照计划中的顺序处理，支持已完成管理操作数 `management_operations`、业务客户端启动后的时间 `elapsed_ms`、指定业务排序域的持久提交高度 `business_height` 和已生效的管理纪元 `management_epoch`。达到阈值只触发轮换请求，配置生效和后续发布由协议验证。每次交接预留一次成功发布的操作预算。节点和客户端记录实际触发与完成证据。

`business_network_delay` 按 `elapsed_ms` 给实际业务节点传输层施加延迟，并在窗口结束后恢复。它可用于交易处理和管理实验。延迟窗口必须按时间排列，且各窗口不可重叠。预览拒绝同时启用旧 V5 故障条件的 Child。实际应用和恢复事件按节点保存在 `nodes/<id>/v6_network_events.jsonl`。原有故障实验仍可独立运行。

## 项目、模板与复现

`/api/v6/projects` 管理研究归类。`/api/v6/workspace/templates` 保存草稿、拓扑、场景和管理方法，用原编译器执行上下文校验。管理方法只保存策略 ID。项目归类可独立变更，预检摘要不受影响。

运行快照路径为 `GET /api/v6/experiments/run-groups/{group_id}/children/{child_id}/snapshot?attempt=1`。诊断吞吐采样相邻排空记录中的新增终态数。业务 P2P 网络累计使用成功收发的应用封包长度，包含帧分隔符。正式终态吞吐在独立窗口返回。未采集的历史数据在快照中留空。

新实验保存原始请求，并由 `GET /api/v6/experiments/run-groups/{group_id}/configuration` 提供复用。可恢复的旧组使用现有计划建立草稿。原始扫描请求缺失的历史组继续开放结果和证据下载。

## 命令行

启动现有 FastAPI 服务后可用以下命令。示例计划在同一双分片八业务节点与八管理候选节点拓扑上比较固定、部分和全量轮换。各轮独立采集证据。

```powershell
python scripts/mbe_v6.py capabilities
python scripts/mbe_v6.py preview configs/experiments/v6_management_committee.json
python scripts/mbe_v6.py launch configs/experiments/v6_management_committee.json --preview-digest <digest>
python scripts/mbe_v6.py status <group-id>
python scripts/mbe_v6.py events <group-id> <child-id> --attempt 1
python scripts/mbe_v6.py snapshot <group-id> <child-id> --attempt 1
python scripts/mbe_v6.py configuration <group-id>
python scripts/mbe_v6.py export <group-id> v6-reproducibility.zip
```

使用 `--url http://127.0.0.1:<port>` 指定实际 API 端口。
