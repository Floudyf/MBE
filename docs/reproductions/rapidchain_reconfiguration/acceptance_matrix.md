# RapidChain 与公共接入验收

证据根为原仓库 `.cache/committee-dual-acceptance-20261130/`。冻结版本与边界见 `source_lock.md`、`mechanism_spec.md` 和 `multishard_contract.md`。

| 门禁 | 状态 | 证据与范围 |
| --- | --- | --- |
| S1 RapidChain 来源锁 | PASS | ePrint §4.6.3 正文为机制来源，Protocol 1 和 Fig.6 单位差异单列。作者 Go 源码未取得，保存的是独立实现。 |
| S1 Zhang | BLOCKED | 见 `../zhang2024_reorganization/source_lock.md`。 |
| R1 核心 | PASS | `logs/go-rapidchain.log` 的手算 A/I、最小布局、平局、空分片、无加入、非法重复/重叠、迁移守恒和盲化测试通过。 |
| R2 理论与机制 | PASS | 61 个超几何尾概率与独立整数参考一致至 6×10⁻¹² 相对容差。全网加入 1/5/10 的 Go 输出在 `representative/`，参见 `offline_results.md`。 |
| R2 Fig.6 及整套论文实验原值 | PARTIAL | 对照了论文理论计算和成员迁移机制；没有执行真实网络随机生成、配置块共识和同步开销，Figure 6 秒数不比较。 |
| Z1、Z2 | BLOCKED | 见 `../zhang2024_reorganization/acceptance_matrix.md`。 |
| C1 契约与度量 | PASS | 风险输入与算法隔离、初始布局摘要与外生摘要分列。配对校验拒绝缺行、缺种子和不同初始布局；新结果为独立风险口径和迁移及规模计数。 |
| C2 双算法对照 | BLOCKED | Zhang 文献门禁未过，不启动双算法共享矩阵。 |
| P1 接口 | PASS | Python 定向 32 项，覆盖旧 schema、模板、参数版本、隐藏未就绪 ID、预算、字符串种子、新引擎版本失效与配对。 |
| U1 浏览器 | PASS | `runs/pilot/` 的实际 Go 试跑, 64 节点、4 片、4 纪元、α=0.2、种子 11；4 新入、4 离开、16 次跨片迁移。冻结入参等于 Go 实际消费。浏览器覆盖图表、CSV、复原历史配置及跨拓扑草稿隔离。 |
| U2 生命周期与旧历史 | PASS | `runs/cancel/` 保存实际 Go 取消与进程回收。旧 α 对照使用本轮前的 9 个子实验和 27 次重复。短路径的环境修复前，Windows 长路径导致的一次未执行子进程失败亦保留。 |
| G1 回归 | PASS（有旧失败与环境限制） | TypeScript/Vite、Go 全量测试、go vet、隔离 V0 通过；Python 1,271 通过、18 项历史同名失败。本轮浏览器 13 项初次通过，1 项网络缓冲区错误经独立重验通过，6 项现有 opt-in 检查按原条件跳过。race 受 Windows C 工具链限制，见日志。 |
| G2 保护与交付 | PASS | `changes.tsv`、`source-vs-ui.patch`、`git-status.txt`、`source-protection.json`、`SHA256SUMS.txt`。不修改 V5/业务 Go、ReCon 核心、真实认证文件和历史产物。本轮未提交或推送。 |
