# MBE V6 委员会实验使用流程验收

2026-11-30。在 `C:/Projects/Metaverse_Blockchain_Env` 的现有 V4 工作树上实施。Git HEAD 为 `9998bcacf763ce78226fdd2ecdbb86ecda8e6f99`。桌面实施包的 17 个源码锚点与开工源码逐字节一致。界面对照了三张目标图、HTML 原型和三张 V4 实际截图。浏览器验收使用原仓库前后端、隔离的存储目录与已有 V4 历史副本。

## 方法与执行路径

| 方法 | 独立仿真 | 真实联合实验 |
| --- | --- | --- |
| Fixed `fixed_v1` | `offline_fixed_v1` | 无动态方法、零替换、无轮换事件。 |
| Periodic `periodic_partial_v1` | `offline_periodic_partial_v1` | 无动态方法，替换数大于零并由明确发布计数事件触发。首次进入有一个默认事件，界面标明单次部分轮换，可通过动态事件编辑器配置多次。 |
| ReCon `recon_feedback_mbe_v1` | `recon_paper_model_v1`（默认）、`recon_author_model_v1` | 已登记的 ReCon 动态决策器。保留旧的真实参数与模板。 |

`committee_method_catalog()` 是展示目录。`management_methods()` 仍只提供 ReCon 动态定义。三个入口共用原 V6 预检接口，真实组使用原认证协议；离线组使用已有 Go 仿真和持久化调度。历史恢复保留方法组合、扫描轴、冻结参数和字符串种子。更改任何有效参数后必须重新预检。真实结果页面与原产物入口保留，仿真图表读取已保存的冻结计划和实际统计。

## A1–A10 验收索引

以下路径相对于原仓库 `.cache/committee-ui-acceptance-20261130/`。

| 场景 | 证据 |
| --- | --- |
| A1 方法设计同级入口、搜索、未保存确认、ReCon 配置和旧业务方法 | `screens/01-methods.png`；`logs/browser-delivery.log` 的目录、ReCon 模板与旧工作区测试。 |
| A2 离线方法进入、草稿公共字段和扫描清理 | `screens/02-composer.png`；浏览器验证 Fixed 草稿进入 ReCon 以及 ReCon 分布扫描进入 Periodic，重新选择后旧摘要失效。 |
| A3 资源管理进入 | 浏览器从资源管理的同一方法库启动 Periodic 编辑，核对实际选中的模型和保留的公共字段。 |
| A4 三种实验切换、各类草稿、刷新和项目隔离 | 浏览器覆盖侧栏默认类型、交易与联合各自保存、原离线入口、按项目恢复、跨项目历史结果拒绝和清空。 |
| A5 三种真实方法身份 | `previews/*-joint-preview.json`、`screens/05-fixed.png` 至 `screens/07-recon.png`。三个实际后端冻结结果证明仅 ReCon 带动态 `method`。 |
| A6 V4 α 预检和实际运行 | `previews/alpha-preview-as-restored.json` 的 9 行、27 个独立重复与 V4 冻结行逐字段相同。`runs/a1/` 保存一项浏览器发起的实际 Go 运行。 |
| A7 双 ReCon 模型和专属扫描 | 真正的预检返回两个独立 ReCon 模型 ID，混合 Fixed 后分布扫描返回 422；编辑器清除不兼容的旧扫描。 |
| A8 运行中心、统一结果、档案恢复和换组 | `screens/03-results-alpha.png`、`screens/04-history-restored-preview.png`、`screens/06-archive-restore.png`。浏览器核对原始均值、种子、配置、JSON/CSV 下载、快速换组及刷新。 |
| A9 取消、部分结果、类目轴与误差棒 | `runs/a5/` 保存实际 Go 取消和回收。浏览器以受控响应验证有一个已完成子实验的失败组、离散轴顺序、缺失点、单样本、输入摘要差异。定向 Python 测试验证实际非零进程退出。 |
| A10 旧草稿、模板和工作区 | 浏览器核对旧草稿按原类型迁移且源键保留；旧 V4 仿真模板、ReCon 模板、V5 方法和旧链接保持可用。动态 registry 仍只有原 ID。 |

## 校验与边界

- `logs/pytest-targeted.log` 有 37 项通过。`logs/pytest-full.log` 有 1,260 项通过、18 项失败，`logs/pytest-baseline-comparison.json` 记录与 V4 历史失败名单逐项比较，差集为空。
- `logs/build-latest.log` 包含最终 TypeScript 检查和生产构建。`logs/browser.log` 保存两项实际 Go 浏览器用例，`logs/browser-delivery.log` 有 14 项浏览器回归通过、5 项按原 opt-in 条件跳过，`logs/browser-latest.log` 有 4 项最终截图复验通过。原 Go 测试、`go vet` 和隔离 V0 smoke 证据在 `reference/`。
- `source-vs-v4.patch`、`files.tsv`、`git-head.txt`、`git-status.txt` 与 `source-preservation.json` 给出本轮差异、完整 Git 状态以及 V4 源文件核对。`SHA256SUMS.txt` 可校验证据文件。
- 业务算法、ReCon Go 核心和真实认证协议保持原样。本轮真实联合实验以 API 冻结配置验收。α 仿真矩阵使用已有结果，未重复启动。没有开发 RapidChain、提交、推送或删除历史证据。
