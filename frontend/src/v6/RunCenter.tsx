import { useEffect, useState } from "react";
import { listV5FormalRunGroupSummaries, type V5FormalChildRun, type V5FormalRunGroupSummary, type V5FormalRunGroupDetail } from "../api";
import FormalRunMonitor, { recentGroupKey, terminalRunGroupStatus } from "../components/v5/FormalRunMonitor";
import { statusLabel } from "../v5Labels";
import ManagementEvidence from "./ManagementEvidence";
import NetworkEvidence, { hasBusinessNetworkEvents } from "./NetworkEvidence";
import { Fact, PageHeading, Panel, WorkbenchError } from "./Workbench";
import { getWorkspaceOverview, type WorkspaceOverview } from "./workspaceApi";
import RuntimeSnapshot from "./RuntimeSnapshot";
import { useEventLog } from "./useEventLog";

export default function RunCenter({ initialGroupId, projectId, onOpenResults, onCompose }: {
  initialGroupId: string;
  projectId?: string;
  onOpenResults: (groupId: string) => void;
  onCompose: () => void;
}) {
  const [selectedId, setSelectedId] = useState(() => initialGroupId || (!projectId && window.localStorage.getItem(recentGroupKey)) || "");
  const [typedId, setTypedId] = useState("");
  const [groups, setGroups] = useState<V5FormalRunGroupSummary[]>([]);
  const [listError, setListError] = useState("");
  const [revision, setRevision] = useState(0);
  const [queue, setQueue] = useState<WorkspaceOverview["queue"]>();

  useEffect(() => {
    let active = true;
    let timer: number | undefined;
    async function load() {
      try {
        const snapshot = await getWorkspaceOverview(projectId, undefined, 20);
        if (!active) return;
        setGroups(snapshot.recent_groups);
        setQueue(snapshot.queue);
        setListError("");
      } catch (caught) {
        if (!active) return;
        setQueue(undefined);
        if (projectId) {
          setGroups([]);
          setListError(caught instanceof Error ? caught.message : String(caught));
        } else {
          try {
            const response = await listV5FormalRunGroupSummaries({ limit: 20 });
            if (active) { setGroups(response.items); setListError(""); }
          } catch (legacyError) {
            if (active) setListError(legacyError instanceof Error ? legacyError.message : String(legacyError));
          }
        }
      } finally {
        if (active) timer = window.setTimeout(() => void load(), 8000);
      }
    }
    void load();
    return () => { active = false; window.clearTimeout(timer); };
  }, [projectId, revision]);

  function selectGroup(id: string) {
    const clean = id.trim();
    if (!clean) return;
    setSelectedId(clean);
    window.localStorage.setItem(recentGroupKey, clean);
  }

  const ordered = [...groups].sort((a, b) => Number(terminalRunGroupStatus(a.status)) - Number(terminalRunGroupStatus(b.status)));

  return <section className="page-grid v6-workbench" data-testid="v6-run-center">
    <div className="wide">
      <PageHeading title="运行中心" description="查看当前队列、子实验状态与协议事件。" actions={<button type="button" className="wb-primary" onClick={onCompose}>编排新实验</button>} />
      <div className="wb-grid-four">
        <Fact label="排队中" value={queue?.queued} /><Fact label="启动中" value={queue?.starting} />
        <Fact label="运行中" value={queue?.running} /><Fact label="正在停止" value={queue?.cancelling} />
      </div>
    </div>
    <article className="final-card wide">
      <div className="section-heading"><h3>近期实验组</h3><button type="button" className="ghost-button" onClick={() => setRevision((value) => value + 1)}>刷新列表</button></div>
      <form className="v6-run-search" onSubmit={(event) => { event.preventDefault(); selectGroup(typedId); }}>
        <label><span>实验组 ID</span><input value={typedId} onChange={(event) => setTypedId(event.target.value)} /></label>
        <button type="submit" disabled={!typedId.trim()}>查询实验组</button>
      </form>
      {listError && <p className="file-error" role="alert">{listError}</p>}
      {!listError && !ordered.length && <p className="muted">暂无近期实验组。</p>}
      {ordered.length > 0 && <div className="table-wrap"><table aria-label="近期实验组">
        <thead><tr><th>实验组</th><th>研究对象</th><th>状态</th><th>已完成</th><th>失败</th></tr></thead>
        <tbody>{ordered.map((group) => <tr key={group.run_group_id}>
          <td><button type="button" className="ghost-button" aria-pressed={selectedId === group.run_group_id} onClick={() => selectGroup(group.run_group_id)}>{group.plan_name || group.run_group_id}</button></td>
          <td>{group.v6?.research_object === "management_committee" ? "管理委员会" : "交易处理"}</td>
          <td>{statusLabel(group.status)}</td>
          <td>{group.completed_child_runs} / {group.total_child_runs}</td>
          <td>{group.failed_child_runs}</td>
        </tr>)}</tbody>
      </table></div>}
    </article>
    {selectedId && <FormalRunMonitor key={selectedId} groupId={selectedId} onOpenResults={onOpenResults}
      renderEvidence={(detail) => <RunEvidenceForGroup groupId={selectedId} detail={detail} />} />}
  </section>;
}

function RunEvidenceForGroup({ groupId, detail }: { groupId: string; detail: V5FormalRunGroupDetail }) {
  const [selection, setSelection] = useState("");
  const [selectedAttempt, setSelectedAttempt] = useState<number>();
  const management = detail.group.v6?.research_object === "management_committee" || detail.children.some((child) => child.v6?.research_object === "management_committee");
  const child = detail.children.find(({ child_run_id }) => child_run_id === selection)
    ?? detail.children.find(({ status }) => ["running", "starting"].includes(status))
    ?? detail.children.find(({ attempt }) => attempt)
    ?? detail.children[0];
  if (!child) return null;
  const latestAttempt = child.attempt ?? 0;
  const attempt = selectedAttempt !== undefined && selectedAttempt <= latestAttempt ? selectedAttempt : latestAttempt;

  return <section className="v6-evidence" aria-label="动态场景运行证据">
    <div className="wb-filters">
      <label><span>运行证据子实验</span><select value={child.child_run_id} onChange={(event) => { setSelection(event.target.value); setSelectedAttempt(undefined); }}>
        {detail.children.map((item) => <option key={item.child_run_id} value={item.child_run_id}>{item.method.display_name} · {item.child_run_id} · {statusLabel(item.status)}</option>)}
      </select></label>
      {latestAttempt > 0 && <label><span>运行尝试</span><select value={selectedAttempt ?? ""} onChange={(event) => setSelectedAttempt(event.target.value ? Number(event.target.value) : undefined)}>
        <option value="">最新（第 {latestAttempt} 次）</option>
        {Array.from({ length: Math.max(0, latestAttempt - 1) }, (_, index) => index + 1).map((value) => <option key={value} value={value}>第 {value} 次</option>)}
      </select></label>}
    </div>
    {attempt > 0 ? <RuntimeSnapshot key={child.child_run_id + "/" + attempt} groupId={groupId} childId={child.child_run_id} attempt={attempt} showManagement={management} />
      : <p className="wb-empty">子实验尚无运行尝试。</p>}
    {attempt === latestAttempt && management && <ManagementEvidence key={"management/" + child.child_run_id + "/" + attempt} groupId={groupId} child={child} />}
    {attempt === latestAttempt && hasBusinessNetworkEvents(child) && <NetworkEvidence key={"network/" + child.child_run_id + "/" + attempt} groupId={groupId} child={child} />}
    {attempt > 0 && attempt < latestAttempt && (management || hasBusinessNetworkEvents(child)) && <ArchivedRunEvents key={child.child_run_id + "/" + attempt} groupId={groupId} child={{ ...child, attempt }} />}
  </section>;
}

function ArchivedRunEvents({ groupId, child }: { groupId: string; child: V5FormalChildRun }) {
  const { events, available, error } = useEventLog(groupId, child);
  return <Panel title="本次尝试的协议事件">
    <WorkbenchError message={error} />
    {!events.length && !error && <p className="wb-empty">{available === undefined ? "正在读取事件…" : "此尝试暂无协议事件。"}</p>}
    {events.length > 0 && <div className="wb-table-wrap"><table className="wb-table">
      <thead><tr><th>事件</th><th>类型</th><th>状态</th><th>时间</th><th>节点</th><th>纪元</th></tr></thead>
      <tbody>{events.map((event, index) => <tr key={index}><td>{event.event_id ?? event.id ?? "—"}</td><td>{event.type ?? event.kind ?? "—"}</td><td>{event.status ?? event.stage ?? event.phase ?? "—"}</td><td>{event.timestamp ?? event.at_unix_ms ?? event.timestamp_ms ?? "—"}</td><td>{event.node_id ?? "—"}</td><td>{event.epoch ?? "—"}</td></tr>)}</tbody>
    </table></div>}
  </Panel>;
}
