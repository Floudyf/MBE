import { useEffect, useState } from "react";
import { request } from "../api";
import { statusLabel } from "../v5Labels";
import { formatBytes, messageText, Panel, Pill, WorkbenchError } from "./Workbench";
import { managementDecisionLabel, managementMethodLabel, managementRequestLabel } from "./ManagementResearchEvidence";
import type { ManagementDecision, ManagementObservation, ManagementRequestCounts } from "./api";

type Node = {
  node_id: string; kind: "business" | "management"; shard_id: string | number | null; pid: number | null;
  role: string | null; ready: boolean | null; stopping: boolean | null; committed_height: number | null;
  mempool_depth: number | null; pbft_stage: string | null; last_progress_at: string | null;
  network?: { source: string; received_messages: number | null; received_bytes: number | null; sent_messages: number | null; sent_bytes: number | null } | null;
};
type ResourcePoint = {
  timestamp_ms: number; cluster_cpu_time_ms: number | null; cluster_rss_bytes: number | null; sampled_process_count: number | null;
  expected_process_count: number | null; failed_process_count: number | null;
};
type Resource = { source: string; sample_interval_ms: number | null; points: ResourcePoint[] };
type DrainThroughput = {
  source: string;
  points: Array<{ start_ms: number; end_ms: number; terminal_delta: number; terminal_tps: number }>;
};
type Snapshot = {
  attempt: number; status: string; terminal: boolean; run_id: string | null; sampled_at: string;
  supervisor: { pid: number | null; status: string | null; returncode: number | null; termination_reason: string | null } | null;
  nodes: Node[];
  committee: { epoch: number | null; members: string[]; observed_at_ms: number | null; source: string } | null;
  resources: Record<"business" | "management", Resource | null>;
  drain_throughput?: DrainThroughput | null;
  research?: { latest_decision?: ManagementDecision | null; latest_observation?: ManagementObservation | null; request_counts?: ManagementRequestCounts };
  throughput_windows: Array<{ window_name: string; duration_ms: number | null; finalized_unique_logical_txs: number | null; throughput_tps: number | null }>;
};

export default function RuntimeSnapshot({ groupId, childId, attempt, showManagement }: {
  groupId: string; childId: string; attempt?: number; showManagement: boolean;
}) {
  const [snapshot, setSnapshot] = useState<Snapshot>();
  const [error, setError] = useState("");
  const [revision, setRevision] = useState(0);
  useEffect(() => {
    const controller = new AbortController();
    let timer: number | undefined;
    const path = `/api/v6/experiments/run-groups/${encodeURIComponent(groupId)}/children/${encodeURIComponent(childId)}/snapshot` +
      (attempt ? `?attempt=${attempt}` : "");
    async function load() {
      let terminal = false;
      try {
        const data = await request<Snapshot>(path, { signal: controller.signal });
        if (controller.signal.aborted) return;
        terminal = data.terminal;
        setSnapshot(data);
        setError("");
      } catch (caught) {
        if (!controller.signal.aborted) setError(messageText(caught));
      } finally {
        if (!controller.signal.aborted && !terminal) timer = window.setTimeout(() => void load(), 4000);
      }
    }
    void load();
    return () => { controller.abort(); window.clearTimeout(timer); };
  }, [groupId, childId, attempt, revision]);

  return <Panel title="真实运行快照" actions={<button type="button" className="wb-secondary" onClick={() => setRevision((value) => value + 1)}>刷新快照</button>}>
    <WorkbenchError message={error} />
    {!snapshot && !error && <p role="status">正在读取运行产物…</p>}
    {snapshot && <>
      <div className="wb-actions"><Pill tone={snapshot.terminal ? "neutral" : "blue"}>{statusLabel(snapshot.status)}</Pill><span className="wb-muted">尝试 {snapshot.attempt} · 读取时间 {snapshot.sampled_at}</span></div>
      <div className="wb-grid-two wb-snapshot-columns">
        <div><h3>Supervisor</h3>
          {snapshot.supervisor ? <dl className="wb-kv">
            <div><dt>PID</dt><dd>{snapshot.supervisor.pid ?? "—"}</dd></div><div><dt>状态</dt><dd>{snapshot.supervisor.status ? statusLabel(snapshot.supervisor.status) : "—"}</dd></div>
            <div><dt>结束原因</dt><dd>{snapshot.supervisor.termination_reason ?? "—"}</dd></div>
          </dl> : <p className="wb-empty">暂无进程记录。</p>}
        </div>
        {showManagement && <div><h3>最近观测到的委员会</h3>
          {snapshot.committee ? <dl className="wb-kv"><div><dt>纪元</dt><dd>{snapshot.committee.epoch ?? "—"}</dd></div><div><dt>成员</dt><dd>{snapshot.committee.members.join(" · ")}</dd></div><div><dt>来源</dt><dd>{snapshot.committee.source}</dd></div></dl>
            : <p className="wb-empty">暂无已完成的委员会轮换事件。</p>}
        </div>}
      </div>
      {showManagement && snapshot.research && <ResearchSnapshot research={snapshot.research} />}
      <h3>{snapshot.terminal ? "节点拓扑与最后状态记录" : "节点拓扑与状态"}</h3>
      {snapshot.nodes.length ? <div className="wb-table-wrap"><table className="wb-table" aria-label="真实运行节点">
        <thead><tr><th>节点</th><th>域 / 分片</th><th>PID</th><th>角色</th><th>就绪</th><th>提交高度</th><th>交易池</th><th>共识阶段</th></tr></thead>
        <tbody>{snapshot.nodes.map((node) => <tr key={node.kind + node.node_id}>
          <td><code>{node.node_id}</code></td><td>{node.kind === "business" ? "业务" : "管理"} / {node.shard_id ?? "—"}</td><td>{node.pid ?? "—"}</td>
          <td>{node.role ?? "—"}</td><td>{node.stopping ? "正在停止" : node.ready == null ? "—" : node.ready ? "就绪" : "未就绪"}</td>
          <td>{node.committed_height ?? "—"}</td><td>{node.mempool_depth ?? "—"}</td><td>{node.pbft_stage ?? "—"}</td>
        </tr>)}</tbody>
      </table></div> : <p className="wb-empty">暂无节点清单。</p>}
      <NodeNetwork nodes={snapshot.nodes.filter(({ kind }) => kind === "business")} />
      <div className="wb-grid-two wb-snapshot-columns">
        <section aria-label="业务资源采样"><h3>业务资源采样</h3><ResourceSample resource={snapshot.resources.business} domain="业务" /></section>
        {showManagement && <section aria-label="管理资源采样"><h3>管理资源采样</h3><ResourceSample resource={snapshot.resources.management} domain="管理" /></section>}
      </div>
      <DrainTrend drain={snapshot.drain_throughput} />
      <h3>业务交易完成速率</h3>
      {snapshot.throughput_windows.length ? <div className="wb-table-wrap"><table className="wb-table" aria-label="实际交易完成速率">
        <thead><tr><th>测量窗口</th><th>确认交易</th><th>时长（ms）</th><th>TPS</th></tr></thead>
        <tbody>{snapshot.throughput_windows.map((item, index) => <tr key={item.window_name + index}><td>{item.window_name === "live_drain_terminal_observation" ? "排空阶段终态采样" : item.window_name}</td><td>{item.finalized_unique_logical_txs ?? "—"}</td><td>{item.duration_ms ?? "—"}</td><td>{item.throughput_tps?.toLocaleString(undefined, { maximumFractionDigits: 2 }) ?? "—"}</td></tr>)}</tbody>
      </table></div> : <p className="wb-empty">暂无交易完成窗口记录。</p>}
    </>}
  </Panel>;
}

function ResearchSnapshot({ research }: { research: NonNullable<Snapshot["research"]> }) {
  const { latest_decision: decision, latest_observation: observation, request_counts: requests } = research;
  return <section className="v6-evidence" aria-label="真实管理研究进度">
    <h3>管理研究进度</h3>
    {requests && <dl className="stage-flow-kpis">{Object.entries(requests).map(([key, value]) => <div key={key}><dt>{managementRequestLabel(key)}</dt><dd>{value ?? "—"}</dd></div>)}</dl>}
    {observation && <p>最近观测轮次 {observation.round} · 纪元 {observation.epoch ?? "—"} · {observation.outcome === "certified" ? "已认证" : "认证未完成"} · {observation.members.join("、")}</p>}
    {decision ? <>
      <p>最近策略决策 · {managementMethodLabel(decision.method_id)} · 第 {decision.round} 轮 · {managementDecisionLabel(decision.status)}</p>
      {decision.target_members?.length ? <p>目标成员 {decision.target_members.join("、")}</p> : null}
      {decision.ranking?.length ? <details><summary>最近决策的信誉快照</summary>
        <div className="table-wrap"><table aria-label="最新信誉快照">
          <thead><tr><th>候选节点</th><th>信誉</th></tr></thead>
          <tbody>{decision.ranking.map(({ id, reputation }) => <tr key={id}><th scope="row">{id}</th><td>{reputation.toLocaleString(undefined, { maximumFractionDigits: 5 })}</td></tr>)}</tbody>
        </table></div>
      </details> : null}
    </> : <p className="wb-empty">尚未记录动态重选决策。</p>}
  </section>;
}

type ResourceMetric = "cluster_cpu_time_ms" | "cluster_rss_bytes";
const formatCpu = (value: number) => value.toLocaleString(undefined, { maximumFractionDigits: 3 }) + " ms";
const formatTps = (value: number) => value.toLocaleString(undefined, { maximumFractionDigits: 2 }) + " TPS";
const count = (value: number | null | undefined) => value?.toLocaleString() ?? "—";

function NodeNetwork({ nodes }: { nodes: Node[] }) {
  return <section className="wb-snapshot-columns">
    <h3>业务节点网络累计</h3>
    <p className="wb-muted">业务 P2P 成功收发的应用封包。条数和字节数按节点进程累计。</p>
    {nodes.length ? <div className="wb-table-wrap"><table className="wb-table" aria-label="业务节点网络累计">
      <thead><tr><th>节点</th><th>发送条数</th><th>发送字节</th><th>接收条数</th><th>接收字节</th></tr></thead>
      <tbody>{nodes.map((node) => <tr key={node.node_id}>
        <td><code>{node.node_id}</code></td><td>{count(node.network?.sent_messages)}</td><td>{count(node.network?.sent_bytes)}</td>
        <td>{count(node.network?.received_messages)}</td><td>{count(node.network?.received_bytes)}</td>
      </tr>)}</tbody>
    </table></div> : <p className="wb-empty">暂无业务节点记录。</p>}
    {nodes.length > 0 && nodes.every((node) => node.network == null) && <p className="wb-empty">当前尝试暂无业务节点网络计数。</p>}
  </section>;
}

function DrainTrend({ drain }: { drain?: DrainThroughput | null }) {
  return <section className="wb-snapshot-columns" aria-label="排空阶段终态速率">
    <h3>排空阶段终态速率</h3>
    {drain?.points.length ? <>
      <p className="wb-muted">诊断采样。每段速率按该采样区间内新增终态交易数计算，横轴从首个观测区间起算。</p>
      <div className="wb-snapshot-trends"><SnapshotTrend
        title="排空阶段终态速率"
        detail={drain.points.length + " 个实测区间"}
        tone="cpu"
        format={formatTps}
        points={drain.points.map(({ start_ms, end_ms, terminal_delta, terminal_tps }) => ({
          time: end_ms, start: start_ms, value: terminal_tps, label: terminal_delta + " 笔新增终态交易",
        }))}
      /></div>
    </> : <p className="wb-empty">当前尝试暂无连续的排空阶段终态采样。</p>}
  </section>;
}

function ResourceSample({ resource, domain }: { resource: Resource | null; domain: "业务" | "管理" }) {
  const latest = resource?.points[resource.points.length - 1];
  if (!resource || !latest) return <p className="wb-empty">暂无资源采样。</p>;
  return <>
    <p className="wb-muted">{resource.points.length} 条采样{resource.sample_interval_ms ? ` · 目标间隔 ${resource.sample_interval_ms} ms` : ""} · 横轴从本窗口首条采样起算 · {resource.source}</p>
    <div className="wb-snapshot-trends">
      <ResourceTrend resource={resource} metric="cluster_cpu_time_ms" title={domain + " CPU 累计耗时"} format={formatCpu} />
      <ResourceTrend resource={resource} metric="cluster_rss_bytes" title={domain + " 进程内存 RSS"} format={formatBytes} />
    </div>
    <dl className="wb-kv">
    <div><dt>CPU 累计耗时（ms）</dt><dd>{latest.cluster_cpu_time_ms ?? "—"}</dd></div>
    <div><dt>物理内存 RSS</dt><dd>{formatBytes(latest.cluster_rss_bytes)}</dd></div>
    <div><dt>采样进程 / 预期进程</dt><dd>{latest.sampled_process_count ?? "—"} / {latest.expected_process_count ?? "—"}</dd></div>
    <div><dt>失败采样</dt><dd>{latest.failed_process_count ?? "—"}</dd></div>
    </dl>
  </>;
}

const chartBounds = { left: 88, right: 480, top: 14, bottom: 124 };
type TrendPoint = { time: number; value: number | null; partial?: boolean; start?: number; label?: string };

function ResourceTrend({ resource, metric, title, format }: {
  resource: Resource; metric: ResourceMetric; title: string; format: (value: number) => string;
}) {
  const points = resource.points.map((point) => ({
    time: point.timestamp_ms,
    value: point[metric],
    partial: (point.failed_process_count ?? 0) > 0 ||
      (point.sampled_process_count != null && point.expected_process_count != null && point.sampled_process_count < point.expected_process_count),
  }));
  const missing = points.filter((point) => point.value == null).length;
  const incomplete = points.filter((point) => point.value != null && point.partial).length;
  return <SnapshotTrend points={points} title={title} detail={`缺测 ${missing} · 覆盖不足 ${incomplete}`} interval={resource.sample_interval_ms}
    tone={metric === "cluster_rss_bytes" ? "rss" : "cpu"} format={format} />;
}

function SnapshotTrend({ points: input, title, detail, interval, tone, format }: {
  points: TrendPoint[]; title: string; detail: string; interval?: number | null; tone: "cpu" | "rss"; format: (value: number) => string;
}) {
  const { left, right, top, bottom } = chartBounds;
  const points = [...input].sort((a, b) => a.time - b.time);
  const values = points.flatMap(({ value }) => value == null ? [] : [value]);
  if (!values.length) return <p className="wb-empty">{title}暂无有效采样。</p>;
  const origin = Math.min(...points.map((point) => point.start ?? point.time));
  const duration = points[points.length - 1].time - origin;
  const maximum = Math.max(...values);
  const toY = (value: number) => maximum ? bottom - (value / maximum) * (bottom - top) : bottom;
  const toX = (offset: number) => duration ? left + (offset / duration) * (right - left) : (left + right) / 2;
  const markers = points.map((point) => point.value == null ? null : {
    ...point, value: point.value, elapsed: point.time - origin, x: toX(point.time - origin), y: toY(point.value),
  });
  const path = markers.flatMap((marker, index) => {
    if (!marker || marker.partial || marker.start !== undefined) return [];
    const prior = markers[index - 1];
    const connected = prior && prior.start === undefined && !prior.partial && (!interval || marker.elapsed - prior.elapsed <= interval * 1.5);
    return [`${connected ? "L" : "M"} ${marker.x.toFixed(2)} ${marker.y.toFixed(2)}`];
  }).join(" ");
  const timeTicks = duration ? [0, duration] : [0];
  const valueTicks = maximum ? [0, maximum] : [0];

  return <figure className={`wb-resource-trend wb-resource-trend--${tone}`}>
    <figcaption><strong>{title}</strong><span>{detail}</span></figcaption>
    <svg role="img" aria-label={title + "趋势"} viewBox="0 0 500 158">
      {valueTicks.map((value) => <g key={value}>
        <line className="wb-resource-trend-grid" x1={left} y1={toY(value)} x2={right} y2={toY(value)} />
        <text x={left - 8} y={toY(value) + 4} textAnchor="end">{format(value)}</text>
      </g>)}
      {timeTicks.map((offset, index) => <text key={offset} x={toX(offset)} y={bottom + 20} textAnchor={duration ? (index ? "end" : "start") : "middle"}>{(offset / 1000).toLocaleString(undefined, { maximumFractionDigits: 3 })} s</text>)}
      {path && <path className="wb-resource-trend-line" d={path} />}
      {markers.map((marker, index) => marker && (marker.start !== undefined ? <line key={index} className="wb-resource-trend-line"
        x1={toX(marker.start - origin)} x2={marker.x} y1={marker.y} y2={marker.y}>
        <title>{`${marker.start - origin}–${marker.elapsed} ms · ${format(marker.value)} · ${marker.label}`}</title>
      </line> : <circle key={index} className={marker.partial ? "wb-resource-point-partial" : undefined} cx={marker.x} cy={marker.y} r={marker.partial ? 3.3 : 2.5}>
        <title>{`${marker.elapsed} ms · ${format(marker.value)}${marker.partial ? " · 覆盖不足" : ""}`}</title>
      </circle>))}
    </svg>
  </figure>;
}
