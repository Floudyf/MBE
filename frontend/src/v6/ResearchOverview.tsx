import { useEffect, useState } from "react";
import { statusLabel, suiteLabel } from "../v5Labels";
import type { V6Capabilities } from "./api";
import { Fact, formatBytes, messageText, PageHeading, Panel, Pill, WorkbenchError } from "./Workbench";
import { getWorkspaceOverview, type WorkspaceOverview, type WorkspaceProject } from "./workspaceApi";

export default function ResearchOverview({ capabilities, error, projectId, projects, onRetry, onCompose, onOpenResults, onOpenProjects, onOpenRunCenter, onOpenEnvironment }: {
  capabilities: V6Capabilities | null;
  error: string;
  projectId?: string;
  projects: WorkspaceProject[];
  onRetry: () => void;
  onCompose: (researchObject?: string) => void;
  onOpenResults: (groupId: string) => void;
  onOpenProjects: () => void;
  onOpenRunCenter: () => void;
  onOpenEnvironment: () => void;
}) {
  const [snapshot, setSnapshot] = useState<WorkspaceOverview>();
  const [snapshotError, setSnapshotError] = useState("");
  const [revision, setRevision] = useState(0);
  useEffect(() => {
    const controller = new AbortController();
    setSnapshot(undefined);
    setSnapshotError("");
    void getWorkspaceOverview(projectId, controller.signal).then(setSnapshot).catch((caught) => {
      if (!controller.signal.aborted) setSnapshotError(messageText(caught));
    });
    return () => controller.abort();
  }, [projectId, revision]);
  const queue = snapshot?.queue;
  const projectsInScope = projectId ? projects.filter(({ id }) => id === projectId) : projects;

  return <section className="wb-stack" data-testid="v6-research-overview">
    <PageHeading title="平台总览" description="选定研究对象，配置方法、负载、运行环境与对照条件。" actions={<>
      <button type="button" className="wb-secondary" onClick={() => { setRevision((value) => value + 1); onRetry(); }}>刷新总览</button>
      <button type="button" className="wb-primary" onClick={() => onCompose()}>新建实验</button>
    </>} />
    <WorkbenchError message={snapshotError || error} />
    <div className="wb-grid-four">
      <Fact label="已记录实验组" value={snapshot?.recorded_group_count} detail="当前项目范围" />
      <Fact label="等待运行" value={queue?.queued} detail="基于运行组记录" />
      <Fact label="活跃运行" value={queue ? (queue.starting ?? 0) + (queue.running ?? 0) + (queue.cancelling ?? 0) : undefined} detail="启动中、运行中、终止中" />
      <Fact label="数据盘可用空间" value={formatBytes(snapshot?.environment.disk?.free_bytes)} detail={snapshot?.environment.platform} />
    </div>
    <Panel title="研究对象">
      {!capabilities && !error && <p role="status">正在读取后端研究能力…</p>}
      <div className="wb-grid-three">
        {capabilities?.research_objects.map((object) => <article className="wb-option" key={object.id}>
          <div className="wb-option-title"><strong>{object.title}</strong><Pill tone={object.status === "runnable" ? "green" : "neutral"}>{object.status === "runnable" ? "可运行" : "规划中"}</Pill></div>
          <small>{object.description}</small>
          {object.suite_types.length > 0 && <small>{object.suite_types.map(suiteLabel).join(" · ")}</small>}
          {object.status === "runnable" && <div className="wb-actions"><button type="button" className="wb-secondary" onClick={() => onCompose(object.id)}>编排{object.title}实验</button></div>}
        </article>)}
      </div>
    </Panel>
    <div className="wb-grid-two">
      <Panel title="近期实验" actions={<button type="button" className="wb-secondary" onClick={onOpenRunCenter}>运行中心</button>}>
        {!snapshot && !snapshotError && <p role="status">正在读取实验组…</p>}
        {snapshot?.recent_groups.length === 0 && <p className="wb-empty">当前范围暂无实验组。</p>}
        {snapshot?.recent_groups.length ? <div className="wb-table-wrap"><table className="wb-table">
          <thead><tr><th>实验组</th><th>状态</th><th>子实验</th></tr></thead>
          <tbody>{snapshot.recent_groups.slice(0, 6).map((item) => <tr key={item.run_group_id}><td><button type="button" className="wb-secondary" onClick={() => onOpenResults(item.run_group_id)}>{item.plan_name || item.run_group_id}</button></td><td>{statusLabel(item.status)}</td><td>{item.completed_child_runs} / {item.total_child_runs}</td></tr>)}</tbody>
        </table></div> : null}
      </Panel>
      <div className="wb-stack">
        <Panel title="研究项目" actions={<button type="button" className="wb-secondary" onClick={onOpenProjects}>查看项目</button>}>
          {!projectsInScope.length && <p className="wb-empty">暂无在用项目。</p>}
          {projectsInScope.slice(0, 4).map((project) => <div className="wb-overview-project" key={project.id}><strong>{project.name}</strong><small>{project.description || project.id}</small></div>)}
        </Panel>
        <Panel title="运行环境" actions={<button type="button" className="wb-secondary" onClick={onOpenEnvironment}>环境详情</button>}>
          <dl className="wb-kv"><div><dt>操作系统</dt><dd>{snapshot?.environment.platform ?? "—"}</dd></div><div><dt>逻辑 CPU</dt><dd>{snapshot?.environment.logical_cpus ?? "—"}</dd></div></dl>
        </Panel>
      </div>
    </div>
  </section>;
}
