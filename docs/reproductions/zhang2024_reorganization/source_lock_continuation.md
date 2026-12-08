# 论文证据锁：已解除原文获取阻塞
Shuhui Zhang, Hanwen Tian, Lianhai Wang, Shujiang Xu, Wei Shao, *A reputation-based dynamic reorganization scheme for blockchain network sharding*, Connection Science 36(1), 2327438 (2024), DOI 10.1080/09540091.2024.2327438。
- DOI https://doi.org/10.1080/09540091.2024.2327438
- 出版商提供的 ResearchGate 全文（22页）：https://www.researchgate.net/journal/Connection-Science-1360-0494/publication/378924099_A_reputation-based_dynamic_reorganization_scheme_for_blockchain_network_sharding/links/660fd807f5a5de0a9ffba661/A-reputation-based-dynamic-reorganization-scheme-for-blockchain-network-sharding.pdf
- 入口 https://www.researchgate.net/publication/378924099_A_reputation-based_dynamic_reorganization_scheme_for_blockchain_network_sharding
- CC BY-NC 4.0；已实际在线读取并视觉核对 PDF 页9、10、12、13、15、17、18。页码为论文印刷页码（PDF zero-based 页号=印刷页码−1）。本包未取得本地PDF字节，不能给出原文文件哈希。旧 source_lock 的“无法取得 Algorithm 1/Table 2”已被新证据解除；保留旧锁为历史记录。
- 论文使用 Python ShardEval（https://github.com/vishishtpriyadarshi/ShardEval），未发现可核验的作者改版。通用项目不能当作作者实现。不要再花资源找同一文献。

| 页/章节 | 已确认证据 | 仍未规定或冲突 |
|---|---|---|
| p6 §3.2 Eq1–3 | 人数风险、信誉权重风险、51%合谋阈值 | 空/零权重分母 |
| p7 §4.1 | 初始资深监督者；后续最高总信誉片；top50%随机正/备用，排除上纪元领导；超时替代 | 取整、同分、候选不足、超时模型 |
| p9–10 §4.2 Eq4–5 | 历史因子递推、排名奖惩参考、C、正确/错误符号、全局归一化；新人 T+C | 精确S、角色倍数、无反馈行为、全同分处理、历史初值与图4关系 |
| p10 §4.2.2 | 低于T、监督者严格过半同意才驱逐；重新加入不保留信誉 | 具体投票行为/网络时延 |
| p11–12 §4.3 Algorithm1 Fig3 | 总信誉分组、可信片抽取含领导、新人合并、最低总信誉分片分配、选举 | 正文降序与伪代码随机措辞不一致；新人伪代码T与正文T+C冲突；比例、同分及规模约束未定 |
| p13 Table2 | C=3/2/1 对应效率100%/50%/33.3% | C分布及实际时延生成 |
| p14–15 §5.2 Fig4 | 6节点10轮，ρ=.6，初始显示分5，T=4；1/2恶意，3/4/6诚实，5第5轮领导时恶意 | 每轮观测、性能逐节点、角色系数、归一化总体未定；图4非零极小值和非10极大值与六节点直接全体归一化不相容 |
| p14–15 §5.3 Fig5 | 1200节点4片10纪元；平均信誉 | 风险比例、抽取比例、加入量 |
| p16–17 §5.4 Fig7 | 4×200，恶意0–50%，T=3.2，每点100次，新人保留该风险比例；人数与信誉阈值严格>1/3 | 纪元数、抽取、精确分母、行为与角色参数 |
| p17–18 Fig8 | 恶意40%，4/6/8/10/12片，12片论文方法<5%；按Eq3合谋阈值≥.51 | 规模、重复、其他参数 |
| p18–19 Fig9–10 | 网络/分片时延，非本轮复现范围 | 作者模拟器修改及网络参数 |

**数值边界**：Fig4不能通过本包假设声称逐点复现。Fig7/8只做代表条件重建并如实对照，不要求达到论文曲线。Fig7 原文报告约1/3恶意时接近0，40%以上渐升；Fig8 12片<5%。这是原文结论，不是验收目标。未提供原始实验数据，不把图形目测当精确值。原文规则的简要实现映射见01；其余仿真决策由本包明确给出。
