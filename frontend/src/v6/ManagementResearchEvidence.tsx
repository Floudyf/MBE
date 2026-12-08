import { useEffect, useState } from "react";
import { v5RealClusterArtifactURL, type V5FormalChildRun } from "../api";
import {
  fetchManagementEvents,
  type ManagementDecision, type ManagementEvent, type ManagementMembership,
  type ManagementRequestCounts, type ManagementRequestTransition, type ManagementResearchStream, type ManagementResearchSummary,
} from "./api";
import { messageText, Pill, WorkbenchError } from "./Workbench";

const requestLabels: Record<keyof ManagementRequestCounts, string> = {
  planned: "计划", offered: "已发出", admitted: "已进入队列", started: "已开始", certified: "已认证",
  applied: "已应用", failed: "失败", timed_out: "超时", unfinished: "未完成", not_observed: "未观测",
};
const v4TerminalLabels: Record<string, string> = {
  applied: "已应用", queue_full: "队列满未入队", admitted_unstarted_no_further_proposal: "已入队但停止提议",
  not_admitted_unknown: "未入队，原因未知", admitted_unstarted_other: "已入队未启动",
  uncertified_failed: "未认证且失败", uncertified_timed_out: "未认证且超时", certified_unapplied_timed_out: "已认证但应用超时",
  certified_unapplied_failed: "已认证但应用失败", certified_unapplied_unfinished: "已认证未完成应用",
};
const decisionsLabels: Record<string, string> = {
  keep: "保留", no_change: "保持现有委员会", request_rotation: "请求轮换", requested: "请求轮换", completed: "已完成",
  failed: "失败", no_feasible_set: "无可行成员集", proposed: "已提议", activated: "已激活",
};
const serviceLabels = {
  certified_tps: ["管理认证吞吐", "次/s"], applied_tps: ["业务配置应用吞吐", "次/s"], latency_p50_ms: ["请求延迟 P50", "ms"], latency_p99_ms: ["请求延迟 P99", "ms"],
  queue_p50_ms: ["排队 P50", "ms"], queue_p99_ms: ["排队 P99", "ms"],
  application_p50_ms: ["应用延迟 P50", "ms"], application_p99_ms: ["应用延迟 P99", "ms"], observed_window_ms: ["观察窗口", "ms"],
} as const;
const artifactLabels: Record<string, string> = {
  "research_config.json": "有效研究配置",
  "policy_decisions.jsonl": "管理策略决策",
  "round_observations.jsonl": "真实轮次观测",
  "management_requests.jsonl": "管理请求轨迹",
  "membership_timeline.jsonl": "认证成员时间线",
  "fault_truth.jsonl": "事后故障评价计划",
  "research_requests.csv": "管理请求 CSV",
  "research_risk.csv": "事后风险 CSV",
  "research_summary.json": "研究摘要 JSON",
  "research_analysis.json": "研究分析 JSON",
  "rotation_phases.jsonl": "认证轮换阶段",
};

export function managementRequestLabel(key: string): string {
  return requestLabels[key as keyof ManagementRequestCounts] ?? key;
}

export function managementDecisionLabel(status: string): string {
  return decisionsLabels[status] ?? status;
}

export function managementMethodLabel(id?: string): string {
  return id === "recon_feedback_mbe_v1" ? "ReCon"
    : id === "fixed_v1" ? "固定参照"
    : id === "periodic_partial_v1" ? "周期部分轮换" : id ?? "—";
}

function metric(value: number | null | undefined, unit = "") {
  if (typeof value !== "number" || !Number.isFinite(value)) return "—";
  return value.toLocaleString(undefined, { maximumFractionDigits: 3 }) + (unit ? " " + unit : "");
}

type StreamData = {
  policy_decisions: ManagementDecision[];
  management_requests: ManagementRequestTransition[];
  membership_timeline: ManagementMembership[];
};

const streamNames: Array<keyof StreamData> = ["policy_decisions", "management_requests", "membership_timeline"];

async function loadStream<T extends ManagementEvent>(child: V5FormalChildRun, stream: ManagementResearchStream, signal: AbortSignal): Promise<T[] | undefined> {
  const rows: T[] = [];
  let cursor = 0;
  for (;;) {
    const page = await fetchManagementEvents<T>(child.run_group_id, child.child_run_id, child.attempt, cursor, signal, undefined, stream);
    if (!page.available) return undefined;
    rows.push(...page.events);
    if (page.events.length < 100 || page.next_cursor <= cursor) return rows;
    cursor = page.next_cursor;
  }
}

function MemberHeatmap({ timeline }: { timeline: ManagementMembership[] }) {
  const ids = [...new Set(timeline.flatMap(({ members }) => members))].sort();
  if (!ids.length) return <p className="muted">未取得认证成员时间线。</p>;
  return <div className="table-wrap"><table className="wb-membership-heatmap" aria-label="认证成员生命周期热图">
    <thead><tr><th scope="col">成员</th>{timeline.map(({ epoch }, index) => <th scope="col" key={index}>纪元 {epoch}</th>)}</tr></thead>
    <tbody>{ids.map((id) => <tr key={id}><th scope="row">{id}</th>{timeline.map(({ members }, index) =>
      <td key={index} data-active={members.includes(id)}>{members.includes(id) ? "在任" : "—"}</td>)}</tr>)}</tbody>
  </table></div>;
}

function ResearchTrend({ title, points, maximum, threshold }: {
  title: string; points: Array<{ round: number; value: number }>; maximum: number; threshold?: number;
}) {
  if (!points.length) return null;
  const first = points[0].round;
  const last = points[points.length - 1].round;
  const x = (round: number) => first === last ? 255 : 57 + (round - first) / (last - first) * 420;
  const y = (value: number) => 112 - value / maximum * 96;
  return <figure className="wb-resource-trend wb-research-trend">
    <figcaption><strong>{title}</strong><span>{points.length} 个观测值</span></figcaption>
    <svg role="img" aria-label={title} viewBox="0 0 500 150">
      {[0, maximum].map((value) => <g key={value}><line className="wb-resource-trend-grid" x1="57" x2="477" y1={y(value)} y2={y(value)} />
        <text x="50" y={y(value) + 4} textAnchor="end">{value}</text></g>)}
      {threshold !== undefined && <g><line className="wb-research-threshold" x1="57" x2="477" y1={y(threshold)} y2={y(threshold)} />
        {threshold !== 0 && <text x="50" y={y(threshold) + 4} textAnchor="end">f={threshold}</text>}</g>}
      <polyline className="wb-resource-trend-line" fill="none" points={points.map(({ round, value }) => `${x(round)},${y(value)}`).join(" ")} />
      {points.map(({ round, value }, index) => <circle key={index} cx={x(round)} cy={y(value)} r="2.75"><title>{`第 ${round} 轮 · ${metric(value)}`}</title></circle>)}
      {(first === last ? [first] : [first, last]).map((round) => <text x={x(round)} y="135" textAnchor={first === last ? "middle" : round === first ? "start" : "end"} key={round}>第 {round} 轮</text>)}
    </svg>
  </figure>;
}

function ReputationTrend({ decisions }: { decisions: ManagementDecision[] }) {
  const ids = [...new Set(decisions.flatMap(({ ranking }) => ranking?.map(({ id }) => id) ?? []))].sort();
  const [selected, setSelected] = useState("");
  const id = ids.includes(selected) ? selected : ids[0];
  if (!id) return <p className="muted">未取得信誉快照。</p>;
  const points = decisions.flatMap(({ round, ranking }) => {
    const candidate = ranking?.find((item) => item.id === id);
    return candidate ? [{ round, value: candidate.reputation }] : [];
  }).sort((a, b) => a.round - b.round);
  return <div>
    <label className="wb-score-filter">候选节点<select value={id} onChange={(event) => setSelected(event.target.value)}>
      {ids.map((candidate) => <option key={candidate}>{candidate}</option>)}
    </select></label>
    <ResearchTrend title={id + " · 决策快照信誉"} points={points} maximum={1} />
  </div>;
}

function RiskTrend({ risk }: { risk: NonNullable<ManagementResearchSummary["risk"]> }) {
  const points = risk.samples.map(({ offered_round, malicious_member_count }) => ({ round: offered_round, value: malicious_member_count }));
  if (!points.length) return <p className="muted">未取得事后风险观测。</p>;
  const bound = risk.samples[0].fault_budget;
  return <div>
    <ResearchTrend title="观测委员会中的恶意配置成员数" points={points} maximum={Math.max(1, bound + 1, ...points.map(({ value }) => value))} threshold={bound} />
    <p className="muted">越过 f 的轮次 {risk.above_fault_budget_count} / {risk.sample_count}，未认证轮次 {risk.observed_uncertified_round_count}。证书历史验证 {risk.certificate_history_correctness_passed === true ? "通过" : risk.certificate_history_correctness_passed === false ? "失败" : "缺少证据"}。</p>
  </div>;
}

function RequestLatencyTrend({ requests }: { requests: ManagementRequestTransition[] }) {
  const offered = new Map(requests.filter(({ status }) => status === "offered").map((row) => [row.request_id, row.timestamp_unix_nano]));
  const points = requests.flatMap((row) => {
    if (row.status !== "certified") return [];
    const start = offered.get(row.request_id);
    return start !== undefined && row.timestamp_unix_nano >= start
      ? [{ round: row.offered_round, value: (row.timestamp_unix_nano - start) / 1_000_000 }]
      : [];
  }).sort((a, b) => a.round - b.round);
  return <ResearchTrend title="请求发出至认证（ms）" points={points} maximum={Math.max(1, Math.ceil(Math.max(0, ...points.map(({ value }) => value))))} />;
}

function downloadCsv(decisions: ManagementDecision[], requests: ManagementRequestTransition[]) {
  function save(filename: string, rows: Array<Array<string | number | undefined>>) {
    const csv = rows.map((row) => row.map((value) => '"' + String(value ?? "").replace(/"/g, '""') + '"').join(",")).join("\r\n");
    const url = URL.createObjectURL(new Blob([csv + "\r\n"], { type: "text/csv;charset=utf-8" }));
    const link = document.createElement("a");
    link.href = url;
    link.download = filename;
    link.click();
    window.setTimeout(() => URL.revokeObjectURL(url), 1000);
  }
  if (requests.length) {
    save("management-requests.csv", [["request_id", "offered_round", "status", "timestamp_unix_nano"],
      ...requests.map((row) => [row.request_id, row.offered_round, row.status, row.timestamp_unix_nano])]);
  } else {
    save("committee-reputation.csv", [["round", "epoch", "node_id", "reputation"],
      ...decisions.flatMap((decision) => decision.ranking?.map((row) => [decision.round, decision.epoch, row.id, row.reputation]) ?? [])]);
  }
}

export default function ManagementResearchEvidence({ child, summary }: { child: V5FormalChildRun; summary?: ManagementResearchSummary }) {
  const [streams, setStreams] = useState<Partial<StreamData>>();
  const [failure, setFailure] = useState("");
  const terminal = ["completed", "failed", "cancelled", "timed_out", "blocked"].includes(child.status);
  const hasResearch = Boolean(child.v6?.effective_management?.research || summary);
  const { run_group_id: groupId, child_run_id: childId, attempt } = child;
  useEffect(() => {
    if (!hasResearch || !terminal || !attempt) return;
    const controller = new AbortController();
    void Promise.allSettled(streamNames.map(async (stream) => [stream, await loadStream(child, stream, controller.signal)] as const)).then((results) => {
      if (controller.signal.aborted) return;
      const data = Object.fromEntries(results.flatMap((result) => result.status === "fulfilled" ? [result.value] : []));
      setStreams(data);
      setFailure(results.filter((result): result is PromiseRejectedResult => result.status === "rejected").map(({ reason }) => messageText(reason)).join(" · "));
    });
    return () => controller.abort();
  }, [groupId, childId, attempt, hasResearch, terminal]);

  if (!hasResearch || !terminal) return null;
  const methodId = summary?.method_id ?? child.v6?.management_comparison?.management_method_id ?? child.v6?.effective_management?.method?.id;
  const parameters = summary?.parameters ?? child.v6?.effective_management?.method?.parameters;
  const downloads = child.result?.artifacts?.flatMap((artifact) => {
    const name = artifact.name.split("/").pop();
    return name && artifactLabels[name] ? [{ ...artifact, title: artifactLabels[name] }] : [];
  }) ?? [];
  const decisions = streams?.policy_decisions ?? [];
  const requests = streams?.management_requests ?? [];
  return <section className="v6-evidence" data-testid="v6-management-research-evidence">
    <h3>管理委员会研究结果</h3>
    <div className="wb-actions"><Pill tone="blue">本机实机</Pill>
      <strong>{managementMethodLabel(methodId)}</strong>{methodId && <code>{methodId}</code>}
      {child.v6?.management_comparison?.management_method_version && <span>{`版本 ${child.v6.management_comparison.management_method_version}`}</span>}
    </div>
    <WorkbenchError message={failure} />
    {!summary && <p className="muted">本次尝试未提供完整管理研究摘要。</p>}
    {parameters && <details><summary>生效方法参数</summary><pre>{JSON.stringify(parameters, null, 2)}</pre></details>}
    {downloads.length > 0 && <div className="button-row">{downloads.map(({ name, title, download_url }) =>
      <a key={name} href={v5RealClusterArtifactURL(download_url)} download>下载{title}</a>)}</div>}
    <div className="button-row">
      {requests.length > 0 && <button type="button" className="ghost-button" onClick={() => downloadCsv([], requests)}>导出管理请求 CSV</button>}
      {decisions.some(({ ranking }) => ranking?.length) && <button type="button" className="ghost-button" onClick={() => downloadCsv(decisions, [])}>导出信誉 CSV</button>}
    </div>
    {summary?.analysis_v4 && <details>
      <summary>管理请求互斥终态与离散风险样本</summary>
      <dl className="stage-flow-kpis">{Object.entries(summary.analysis_v4.requests.terminal_or_unsettled_exclusive).map(([reason, count]) =>
        <div key={reason}><dt>{v4TerminalLabels[reason] || reason}</dt><dd>{metric(count)}</dd></div>)}</dl>
      <p className="wb-muted">下表基于计划行为与各阶段的在任集合。实际签名回复另计，连续风险时长及永久腐化身份无观测。</p>
      <div className="wb-table-wrap"><table className="wb-table"><thead><tr><th>请求阶段</th><th>有效样本</th><th>计划行为超过 f</th><th>缺少成员记录</th></tr></thead>
        <tbody>{Object.entries(summary.analysis_v4.risk.phases).map(([phase, value]) => <tr key={phase}>
          <td>{managementRequestLabel(phase)}</td><td>{value.sample_count}</td><td>{value.above_fault_budget}</td><td>{value.unresolved_membership}</td>
        </tr>)}</tbody></table></div>
      <p>实际投票回复 · {Object.entries(summary.analysis_v4.observations.vote_exchange_outcomes).map(([outcome, count]) => outcome + " " + count).join(" · ") || "无记录"}</p>
    </details>}
    {summary?.request_counts && <dl className="stage-flow-kpis">{Object.entries(requestLabels).map(([key, label]) =>
      <div key={key}><dt>{label}</dt><dd>{metric(summary.request_counts?.[key as keyof ManagementRequestCounts])}</dd></div>)}</dl>}
    {summary?.service && <dl className="stage-flow-kpis">{Object.entries(serviceLabels).map(([key, [label, unit]]) =>
      <div key={key}><dt>{label}</dt><dd>{metric(summary.service?.[key as keyof typeof serviceLabels], unit)}</dd></div>)}</dl>}
    {summary?.rotation_decisions && <dl className="stage-flow-kpis">
      <div><dt>策略决策</dt><dd>{summary.rotation_decisions.decision_count}</dd></div>
      <div><dt>认证激活</dt><dd>{summary.rotation_decisions.activated_count}</dd></div>
      {Object.entries(summary.rotation_decisions.by_status).map(([status, count]) => <div key={status}><dt>{managementDecisionLabel(status)}</dt><dd>{count}</dd></div>)}
    </dl>}
    <h4>认证成员生命周期</h4>
    {streams ? <MemberHeatmap timeline={streams.membership_timeline ?? []} /> : !failure && <p role="status">正在读取原始研究证据…</p>}
    <div className="wb-grid-two">
      {parameters && streams && <ReputationTrend decisions={decisions} />}
      {summary?.risk && <RiskTrend risk={summary.risk} />}
      {requests.length > 0 && <RequestLatencyTrend requests={requests} />}
    </div>
    {decisions.length > 0 && <div className="table-wrap"><table aria-label="管理策略决策">
      <thead><tr><th>观察轮次</th><th>纪元</th><th>结果</th><th>退出</th><th>加入</th><th>目标成员</th></tr></thead>
      <tbody>{decisions.map((row, index) => <tr key={row.observation_digest + "/" + index}><td>{row.round}</td><td>{row.epoch}</td>
        <td>{managementDecisionLabel(row.status)}</td><td>{row.departing?.join("、") || "—"}</td><td>{row.joining?.join("、") || "—"}</td>
        <td>{row.target_members?.join("、") || "—"}</td></tr>)}</tbody>
    </table></div>}
    {summary && <details><summary>研究指标与证据范围</summary><pre>{JSON.stringify(summary, null, 2)}</pre></details>}
  </section>;
}
