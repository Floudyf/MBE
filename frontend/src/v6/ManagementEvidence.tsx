import { v5RealClusterArtifactURL, type V5FormalChildRun } from "../api";
import type { ManagementEvent } from "./api";
import { useEventLog } from "./useEventLog";

const eventStatusLabels: Record<string, string> = {
  scheduled: "计划",
  triggered: "触发",
  accepted: "已受理",
  completed: "已完成",
  rejected: "已拒绝",
  failed: "失败",
  timed_out: "超时",
  cancelled: "取消",
};

function text(input: unknown): string {
  if (typeof input === "number" || typeof input === "string") return String(input);
  return "—";
}

function membersLabel(value: unknown): string {
  const list = memberIds(value);
  return list.length ? list.join(" · ") : "—";
}

function memberIds(value: unknown): string[] {
  return Array.isArray(value) ? value.filter((member): member is string => typeof member === "string") : [];
}

function elapsedMs(from: unknown, to: unknown): string {
  if (typeof from !== "number" || typeof to !== "number" || !Number.isFinite(from) || !Number.isFinite(to) || to < from) return "—";
  return ((to - from) / 1_000_000).toLocaleString(undefined, { maximumFractionDigits: 2 }) + " ms";
}

function eventTime(event: ManagementEvent): string {
  const ms = event.timestamp_ms ?? event.at_unix_ms;
  return typeof ms === "number" && Number.isFinite(ms) ? new Date(ms).toLocaleString() : text(event.timestamp);
}

function record(value: unknown): Record<string, unknown> | undefined {
  return value !== null && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : undefined;
}

function metric(value: unknown, unit: string): string {
  return typeof value === "number" && Number.isFinite(value)
    ? value.toLocaleString(undefined, { maximumFractionDigits: 2 }) + " " + unit
    : "—";
}

export default function ManagementEvidence({ groupId, child }: { groupId: string; child: V5FormalChildRun }) {
  const { events, available, error } = useEventLog(groupId, child);
  const summary = record(child.result?.summary?.management);
  const evidenceArtifact = child.result?.artifacts?.find(({ name }) => name === "management/evidence.json");
  const transitionsArtifact = child.result?.artifacts?.find(({ name }) => name === "management/events.jsonl");
  const availabilityArtifact = child.result?.artifacts?.find(({ name }) => name === "management/availability.jsonl");
  const sceneArtifact = child.result?.artifacts?.find(({ name }) => name === "management/scene_probes.json");
  const measurements = record(summary?.metrics);
  const availability = record(measurements?.availability);
  const traffic = Object.entries(record(measurements?.http_application_traffic) ?? {});
  const unavailableRuns = Array.isArray(availability?.unsuccessful_runs) ? availability.unsuccessful_runs : [];
  const consumer = record(summary?.consumer);
  const snapshot = record(consumer?.snapshot);
  const scene = record(summary?.scene_probes);
  const reasons = record(scene?.decision_reasons);
  const observed = record(scene?.observed_cases);
  const checks = [
    ["候选进程", summary?.candidate_count],
    ["初始委员会规模", summary?.committee_size],
    ...(child.v6?.effective_management?.method ? [] : [["每轮实际替换目标", summary?.replace_count]]),
    ["计划发布操作", summary?.planned_operations],
    ["计划轮换", summary?.planned_rotations],
    ["已验证证书", consumer?.certificates],
    ["已验证回执", consumer?.verified_receipts],
    ["最终纪元", snapshot?.epoch],
  ];
  const members = membersLabel(snapshot?.members);
  const transitions = events.filter((event) => event.type === "management_rotation" && event.status === "completed" && Array.isArray(event.members));
  const first = transitions[0];
  const initialMembers = first ? memberIds(first.before_members) :
    snapshot?.epoch === 0 ? memberIds(snapshot.members) : [];
  const epochs = [
    ...(initialMembers.length && !first ? [{ number: 0, members: initialMembers }] :
      initialMembers.length && typeof first?.epoch === "number" ? [{ number: first.epoch - 1, members: initialMembers }] : []),
    ...transitions.map((event) => ({ number: event.epoch, members: memberIds(event.members) })),
  ];
  const matrixMembers = [...new Set(epochs.flatMap((epoch) => epoch.members))].sort();
  return <section className="v6-evidence" data-testid="v6-management-evidence">
    <h3>管理委员会证据</h3>
    {(evidenceArtifact || transitionsArtifact || availabilityArtifact || sceneArtifact) && <div className="button-row">
      {evidenceArtifact && <a href={v5RealClusterArtifactURL(evidenceArtifact.download_url)} download>下载管理原始证据</a>}
      {transitionsArtifact && <a href={v5RealClusterArtifactURL(transitionsArtifact.download_url)} download>下载管理事件记录</a>}
      {availabilityArtifact && <a href={v5RealClusterArtifactURL(availabilityArtifact.download_url)} download>下载可用性探测证据</a>}
      {sceneArtifact && <a href={v5RealClusterArtifactURL(sceneArtifact.download_url)} download>下载业务入场证据</a>}
    </div>}
    {summary && <>
      <p>证据校验 {summary.correctness_passed === true ? "通过" : summary.correctness_passed === false ? "失败" : "未提供"} · 最终成员 {members}</p>
      <dl className="stage-flow-kpis">{checks.map(([label, value]) => <div key={String(label)}><dt>{String(label)}</dt><dd>{text(value)}</dd></div>)}</dl>
      {measurements && <>
        <h4>管理域发布性能</h4>
        <dl className="stage-flow-kpis">
          <div><dt>发布速率</dt><dd>{metric(measurements.publication_ops_per_second, "次/s")}</dd></div>
          <div><dt>发布延迟 P50</dt><dd>{metric(measurements.publication_latency_p50_ms, "ms")}</dd></div>
          <div><dt>发布延迟 P99</dt><dd>{metric(measurements.publication_latency_p99_ms, "ms")}</dd></div>
        </dl>
        {traffic.length > 0 && <div className="table-wrap"><table aria-label="管理协议 HTTP 消息体流量">
          <thead><tr><th>协议阶段</th><th>请求数</th><th>响应数</th><th>请求体字节</th><th>响应体字节</th></tr></thead>
          <tbody>{traffic.map(([stage, value]) => {
            const entry = record(value);
            return <tr key={stage}><th scope="row">{stage}</th><td>{text(entry?.requests)}</td><td>{text(entry?.responses)}</td><td>{text(entry?.request_body_bytes)}</td><td>{text(entry?.response_body_bytes)}</td></tr>;
          })}</tbody>
        </table></div>}
      </>}
      <h4>认证配置与业务入场</h4>
      {scene ? <dl className="stage-flow-kpis">
        {[
          ["实际消费业务节点", scene.business_nodes], ["认证配置步骤", scene.configuration_steps],
          ["通过入场", reasons?.admitted], ["无邀请拒绝", reasons?.invitation_required],
          ["旧配置拒绝", reasons?.stale_configuration], ["重放拒绝", reasons?.replayed_entry],
          ["伪造身份拒绝", reasons?.invalid_identity], ["无效证书拒绝", observed?.invalid_certificate],
        ].map(([label, value]) => <div key={String(label)}><dt>{String(label)}</dt><dd>{text(value)}</dd></div>)}
      </dl> : <p className="muted">本次尝试未提供逐节点业务入场证据。</p>}
      <h4>管理写入可用性观测</h4>
      {availability?.status === "sampled" ? <>
        <p>共 {text(availability.sample_count)} 次探测，{text(availability.unsuccessful_sample_count)} 次未取得可接受新请求的签名法定人数。探测间隔 {text(availability.configured_interval_ms)} ms，单次截止 {text(availability.configured_deadline_ms)} ms。</p>
        <p className="muted">窗口来自离散采样。正常在途操作、轮换围栏和网络超时均可能影响探测。</p>
        {unavailableRuns.length > 0 && <div className="table-wrap"><table aria-label="管理写入可用性采样窗口">
          <thead><tr><th>相关轮换纪元</th><th>未获法定人数的采样窗口</th><th>前后可用样本跨度</th><th>恢复观测</th></tr></thead>
          <tbody>{unavailableRuns.map((value, index) => {
            const window = record(value);
            const recovery = window?.recovery_observed_at_unix_nano;
            const duration = (value: unknown) => typeof value === "number" ? value.toFixed(2) + " ms" : "—";
            const epochs = window?.overlapping_rotation_epochs;
            return <tr key={index}>
              <td>{Array.isArray(epochs) && epochs.length ? epochs.join("、") : "—"}</td>
              <td>{duration(window?.failed_sample_span_ms)}</td>
              <td>{duration(window?.bracketing_sample_span_ms)}</td>
              <td>{typeof recovery === "number" ? new Date(recovery / 1_000_000).toLocaleString() : "未观测到"}</td>
            </tr>;
          })}</tbody>
        </table></div>}
      </> : <p className="muted">本次尝试未采集独立可用性探测。</p>}
      {typeof summary.failure === "string" && summary.failure && <p className="file-error" role="alert">{summary.failure}</p>}
      <details><summary>管理域运行摘要</summary><pre>{JSON.stringify(summary, null, 2)}</pre></details>
    </>}
    {error && <p className="file-error" role="alert">{error}</p>}
    {!error && !events.length && <p className="muted">{available ? "当前尝试尚无协议事件。" : "当前尝试未提供协议事件证据。"}</p>}
    {matrixMembers.length > 0 && <>
      <h4>认证纪元成员</h4>
      <div className="table-wrap"><table aria-label="认证纪元成员矩阵">
        <thead><tr><th scope="col">成员</th>{epochs.map((epoch) => <th key={epoch.number} scope="col">纪元 {text(epoch.number)}</th>)}</tr></thead>
        <tbody>{matrixMembers.map((member) => <tr key={member}><th scope="row">{member}</th>
          {epochs.map((epoch) => <td key={epoch.number}>{epoch.members.includes(member) ? "在任" : "—"}</td>)}
        </tr>)}</tbody>
      </table></div>
    </>}
    {transitions.length > 0 && <div className="table-wrap"><table aria-label="管理成员交接">
      <thead><tr><th>轮换</th><th>新纪元</th><th>原成员</th><th>新成员</th><th>旧届授权</th><th>新届就绪</th><th>应用完成</th></tr></thead>
      <tbody>{transitions.map((event, index) => <tr key={event.id ?? index}>
        <td>{text(event.id)}</td>
        <td>{text(event.epoch)}</td>
        <td>{membersLabel(event.before_members)}</td>
        <td>{membersLabel(event.members)}</td>
        <td>{elapsedMs(event.started_at_unix_nano, event.authorized_at_unix_nano)}</td>
        <td>{elapsedMs(event.authorized_at_unix_nano, event.ready_at_unix_nano)}</td>
        <td>{elapsedMs(event.ready_at_unix_nano, event.completed_at_unix_nano)}</td>
      </tr>)}</tbody>
    </table></div>}
    {events.length > 0 && <div className="table-wrap"><table aria-label="管理协议事件">
      <thead><tr><th>记录时间</th><th>事件</th><th>状态</th><th>纪元</th><th>已完成管理操作数</th><th>证据</th></tr></thead>
      <tbody>{events.map((event, index) => {
        const phase = event.status ?? event.stage ?? event.phase;
        return <tr key={`${event.event_id ?? event.id ?? "event"}-${index}`}>
          <td>{eventTime(event)}</td>
          <td>{event.type === "management_rotation" ? "委员会轮换 · " + text(event.id) : text(event.type ?? event.kind ?? event.event_id ?? event.id)}</td>
          <td>{phase ? eventStatusLabels[phase.toLowerCase()] ?? phase : "—"}</td>
          <td>{text(event.epoch)}</td>
          <td>{text(event.after_management_operations)}</td>
          <td><details><summary>{event.reason ?? event.error ?? text(event.failure === undefined ? "事件记录" : event.failure)}</summary><pre>{JSON.stringify(event, null, 2)}</pre></details></td>
        </tr>;
      })}</tbody>
    </table></div>}
  </section>;
}
