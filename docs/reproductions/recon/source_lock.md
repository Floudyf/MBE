# ReCon 来源锁定

本轮范围为 V6 管理委员会研究的 ReCon 决策机制。实施目录是原仓库 `C:/Projects/Metaverse_Blockchain_Env`，基线为 `9998bcacf763ce78226fdd2ecdbb86ecda8e6f99` 上已合并的 V6 工作区。保留既有未提交变更、实验和原始数据。

## 论文

Alex Biryukov 与 Daniel Feher，*ReCon: Sybil-Resistant Consensus from Reputation*，Pervasive and Mobile Computing 61，101109，2020。DOI `10.1016/j.pmcj.2019.101109`。

- [作者机构仓储](https://publications.uni.lu/handle/10993/41325)
- [作者存档 PDF](https://orbilu.uni.lu/bitstream/10993/41325/1/biryukov-feher-recon.pdf)
- [期刊记录](https://doi.org/10.1016/j.pmcj.2019.101109)

下载的是作者存档版，334,024 字节，SHA-256 为 `2218b6d8ae888fe50a8508e6e490e75f01492dd6f889966a977de01616abadb7`。已查看 §3.1–3.3、§3.5–3.8、§4.1–4.3 的规则和表格。表 4 的代表点为 5,000 个节点、100 名委员、无外部信誉、指数选择、恶意比例参数 0.4，报告 98.7% 成功率。论文规定 10,000 轮和每组合 100 次重复，未公开逐次种子。

## 作者仿真

- 仓库 [cryptolu/ReCon](https://github.com/cryptolu/ReCon)
- 提交 `3390611f2219d964c0adf538bb155ae46aef6a25` 的 [recondemo.py](https://github.com/cryptolu/ReCon/blob/3390611f2219d964c0adf538bb155ae46aef6a25/recondemo.py)
- [GPL-3.0 许可证](https://github.com/cryptolu/ReCon/blob/3390611f2219d964c0adf538bb155ae46aef6a25/LICENSE)

从固定提交 URL 下载，`git hash-object` 得到 `db8d3320b4dfa4142e98dbfb14680a212e20e204`，文件 SHA-256 为 `e3c09f662e5488fc6206800320b0cb7fa7009636915382f8fb8ba87d5905c4c1`。检查了初始化 84–124、统计循环 126–151、动态事件 224–290、`RBRound` 420–442、`WeightedRandom` 444–568、`InitialRepu` 570–583 及 `reconNode` 586–610。上游是 Python 2.7 仿真 GUI。其源码、PDF 和临时核对材料留在工作缓存。MBE 实现独立编写。

仅在对应机制、参数贯通、认证负向验证和真实集群门禁通过后，才将 `recon_feedback_mbe_v1` 标记为可运行适配。论文与作者离线模型分别使用 `recon_paper_model_v1` 和 `recon_author_model_v1`。VDF、公开身份加入、作者原共识与理论安全保证在本轮适配范围之外。
