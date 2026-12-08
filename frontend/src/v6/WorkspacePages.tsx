import { useEffect, useRef, useState } from "react";
import { fetchV5FormalArtifactCatalog, fetchV5PluginCatalog, listV5FormalRunGroupSummaries, v5FormalBundleURL, type V5FormalArtifactCatalog, type V5PluginManifest } from "../api";
import WorkloadLibraryPage from "../pages/WorkloadLibraryPage";
import { backendLabel, statusLabel } from "../v5Labels";
import type { ManagementSelection, V6Capabilities, V6ExperimentRequest } from "./api";
import { canUseManagementMethod, ManagementMethodLibrary } from "./ManagementMethodCard";
import { managementMethodLabel } from "./ManagementResearchEvidence";
import { Fact, formatBytes, messageText, PageHeading, Panel, Pill, TabRow, WorkbenchError } from "./Workbench";
import { cloneWorkspaceTemplate, createWorkspaceTemplate, getArchivedExperiment, getLegacyWorkspaceScan, getWorkspaceEnvironment, listWorkspaceRuns, listWorkspaceTemplates, updateWorkspaceTemplate, validateWorkspaceTemplate, type WorkspaceEnvironment, type WorkspaceRun, type WorkspaceTemplate, type WorkspaceTemplateKind } from "./workspaceApi";

const resourceTabs = [
  { id: "workloads", label: "负载与数据集" }, { id: "plugins", label: "插件目录" },
  { id: "management_method", label: "方法库 · 控制平面" },
  { id: "draft", label: "实验方案" }, { id: "topology", label: "拓扑模板" }, { id: "scenario", label: "场景模板" },
] as const;

export function ResourcesPage({ projectId, capabilities, error, onApplyTemplate, onCompose, onSimulate }: {
  projectId?: string; capabilities: V6Capabilities | null; error: string; onApplyTemplate: (item: WorkspaceTemplate) => void; onCompose: (selection: ManagementSelection) => void; onSimulate: (modelId: string) => void;
}) {
  const [active, setActive] = useState<(typeof resourceTabs)[number]["id"]>("workloads");
  const [methodRevision, setMethodRevision] = useState(0);
  return <section className="wb-stack">
    <PageHeading title="资源管理" description="浏览数据集、插件和可复用的实验模板。" />
    <TabRow active={active} tabs={[...resourceTabs]} onSelect={setActive} label="资源类型" />
    {active === "management_method" && <ManagementMethodLibrary key={projectId ?? ""} capabilities={capabilities} error={error} projectId={projectId} onSimulate={onSimulate}
      onSaved={() => setMethodRevision((revision) => revision + 1)} onChoose={onCompose} />}
    {active === "workloads" ? <WorkloadLibraryPage /> : active === "plugins" ? <PluginCatalog />
      : <TemplateLibrary key={[active, projectId, methodRevision].join("/")} kind={active} projectId={projectId} onApply={onApplyTemplate} />}
  </section>;
}

function PluginCatalog() {
  const [items, setItems] = useState<V5PluginManifest[]>();
  const [q, setSearch] = useState("");
  const [category, setCategory] = useState("");
  const [selectedId, setSelectedId] = useState("");
  const [error, setError] = useState("");
  useEffect(() => {
    let active = true;
    void fetchV5PluginCatalog().then((result) => { if (active) setItems(result); }).catch((caught) => { if (active) setError(messageText(caught)); });
    return () => { active = false; };
  }, []);
  const categories = [...new Set(items?.map((item) => item.category))].sort();
  const filtered = items?.filter((item) => (!category || item.category === category) && `${item.plugin_id} ${item.display_name} ${item.display_name_zh ?? ""}`.toLowerCase().includes(q.trim().toLowerCase()));
  const selected = filtered?.find((item) => item.plugin_id === selectedId);
  return <Panel title="后端插件目录">
    <div className="wb-filters">
      <label><span>搜索插件</span><input type="search" value={q} onChange={(event) => setSearch(event.target.value)} /></label>
      <label><span>插件类别</span><select value={category} onChange={(event) => setCategory(event.target.value)}><option value="">所有类别</option>{categories.map((key) => <option key={key}>{key}</option>)}</select></label>
    </div>
    <WorkbenchError message={error} />
    {!items && !error && <p role="status">正在读取插件目录…</p>}
    {filtered?.length === 0 && <p className="wb-empty">当前筛选条件下没有插件。</p>}
    {filtered?.length ? <div className="wb-table-wrap"><table className="wb-table">
      <thead><tr><th>插件</th><th>类别</th><th>实现状态</th><th>执行后端</th><th>真实性边界</th></tr></thead>
      <tbody>{filtered.map((item) => <tr key={item.plugin_id}>
        <td><button type="button" className="wb-secondary" aria-pressed={selectedId === item.plugin_id} onClick={() => setSelectedId(item.plugin_id)}>{item.display_name_zh || item.display_name}</button><small className="wb-datum">{item.plugin_id} · {item.version}</small></td><td>{item.category}</td>
        <td>{item.implementation_status}</td><td>{item.supported_backends.map(backendLabel).join(" · ")}</td><td>{item.truth_boundary}</td>
      </tr>)}</tbody>
    </table></div> : null}
    {selected && <details open className="wb-plugin-detail">
      <summary>{selected.display_name_zh || selected.display_name} · 参数与兼容性</summary>
      <p>{selected.description_zh || selected.description}</p>
      <dl className="wb-kv"><div><dt>依赖</dt><dd>{selected.requirements.join(" · ") || "—"}</dd></div><div><dt>冲突</dt><dd>{selected.conflicts.join(" · ") || "—"}</dd></div><div><dt>真实边界</dt><dd>{selected.truth_boundary}</dd></div></dl>
      <pre className="wb-json">{JSON.stringify({ schema: selected.config_schema, defaults: selected.default_config }, null, 2)}</pre>
    </details>}
  </Panel>;
}

function TemplateLibrary({ kind, projectId, onApply }: { kind: WorkspaceTemplateKind; projectId?: string; onApply: (item: WorkspaceTemplate) => void }) {
  const [items, setItems] = useState<WorkspaceTemplate[]>();
  const [selection, setSelection] = useState("");
  const [revision, setRevision] = useState(0);
  const [busy, setBusy] = useState(false);
  const [archived, setArchived] = useState(false);
  const [error, setError] = useState("");
  const [notice, setNotice] = useState("");
  const [edit, setEdit] = useState<"create" | "update" | "clone">();
  const [name, setName] = useState("");
  const [description, setDescription] = useState("");
  const [payload, setPayload] = useState("");
  const item = items?.find(({ id }) => id === selection) ?? items?.[0];
  const title = resourceTabs.find((tab) => tab.id === kind)?.label ?? "模板";
  useEffect(() => {
    const controller = new AbortController();
    setItems(undefined);
    void listWorkspaceTemplates(kind, projectId, controller.signal, archived).then(setResult).catch((caught) => { if (!controller.signal.aborted) setError(messageText(caught)); });
    function setResult(result: { items: WorkspaceTemplate[] }) {
      if (!controller.signal.aborted) setItems(result.items);
    }
    return () => controller.abort();
  }, [archived, kind, projectId, revision]);

  function openEdit(action: "create" | "update" | "clone") {
    setEdit(action);
    setName(action === "create" ? "" : item?.name ?? "");
    setDescription(action === "create" ? "" : item?.description ?? "");
    setPayload(action === "create" ? "{}" : JSON.stringify(item?.payload ?? {}, null, 2));
    setError("");
    setNotice("");
  }

  async function commit(operation: () => Promise<WorkspaceTemplate>) {
    setBusy(true);
    setError("");
    setNotice("");
    try {
      const result = await operation();
      setSelection(result.id);
      if (edit === "create" || edit === "clone") setArchived(result.archived);
      setEdit(undefined);
      setRevision((value) => value + 1);
    } catch (caught) {
      setError(messageText(caught));
    } finally {
      setBusy(false);
    }
  }

  async function validate(value: WorkspaceTemplate) {
    setBusy(true);
    setError("");
    setNotice("");
    try {
      const result = await validateWorkspaceTemplate(value);
      setNotice(result.blockers?.length ? result.blockers.join(" · ") : `校验完成${result.preview_digest ? " · " + result.preview_digest : ""}`);
    } catch (caught) {
      setError(messageText(caught));
    } finally {
      setBusy(false);
    }
  }

  return <div className="wb-stack">
    <WorkbenchError message={error} />
    {notice && <p role="status" className="wb-notice">{notice}</p>}
    <div className="wb-grid-two wb-project-columns">
      <Panel title={title} actions={<button type="button" className="wb-primary" onClick={() => openEdit("create")}>新建模板</button>}>
        <label><span>归档状态</span><select value={String(archived)} onChange={(event) => { setArchived(event.target.value === "true"); setEdit(undefined); setError(""); setNotice(""); }}><option value="false">在用</option><option value="true">已归档</option></select></label>
        {!items && !error && <p role="status">正在读取模板…</p>}
        {items?.length === 0 && <p className="wb-empty">当前范围暂无模板。</p>}
        <div className="wb-stack">{items?.map((entry) => <button type="button" key={entry.id} className="wb-option" aria-pressed={item?.id === entry.id} disabled={busy} onClick={() => { setSelection(entry.id); setEdit(undefined); setNotice(""); }}>
          <strong>{entry.name}</strong><small>{entry.description || entry.id}</small>
        </button>)}</div>
      </Panel>
      {edit ? <Panel title={edit === "clone" ? "克隆模板" : edit === "update" ? "编辑模板" : "新建模板"}>
        <form className="wb-form" onSubmit={(event) => {
          event.preventDefault();
          void commit(async () => {
            if (edit === "clone" && item) return cloneWorkspaceTemplate(item, name);
            const data: unknown = JSON.parse(payload);
            if (!data || typeof data !== "object" || Array.isArray(data)) throw new Error("模板配置必须是 JSON 对象。");
            const fields = { name, description, payload: data as Record<string, unknown> };
            if (edit === "update" && item) return updateWorkspaceTemplate(item, fields);
            return createWorkspaceTemplate({ ...fields, kind, project_id: projectId });
          });
        }}>
          <label>名称<input required autoFocus maxLength={120} value={name} onChange={(event) => setName(event.target.value)} /></label>
          {edit !== "clone" && <><label>说明<textarea maxLength={2000} value={description} onChange={(event) => setDescription(event.target.value)} /></label>
            <label>模板配置（JSON）<textarea className="wb-template-json" rows={10} required value={payload} onChange={(event) => setPayload(event.target.value)} /></label></>}
          <div className="wb-actions"><button type="submit" className="wb-primary" disabled={busy || !name.trim()}>保存模板</button><button type="button" className="wb-secondary" disabled={busy} onClick={() => setEdit(undefined)}>取消</button></div>
        </form>
      </Panel> : item && <Panel title={item.name} actions={<>
        <button type="button" className="wb-secondary" disabled={busy} onClick={() => openEdit("update")}>编辑</button>
        <button type="button" className="wb-secondary" disabled={busy} onClick={() => openEdit("clone")}>克隆</button>
        <button type="button" className="wb-secondary" disabled={busy} onClick={() => void commit(() => updateWorkspaceTemplate(item, { archived: !item.archived }))}>{item.archived ? "恢复模板" : "归档模板"}</button>
      </>}>
        {item.description && <p>{item.description}</p>}
        <p className="wb-muted">{item.id} · 修订 {item.revision}</p>
        <pre className="wb-json">{JSON.stringify(item.payload, null, 2)}</pre>
        {!item.archived && <div className="wb-actions">
          <button type="button" className="wb-primary" onClick={() => onApply(item)}>在实验编排中使用</button>
          {kind === "draft" && <button type="button" className="wb-secondary" disabled={busy} onClick={() => void validate(item)}>校验方案</button>}
        </div>}
      </Panel>}
    </div>
  </div>;
}

export function EnvironmentPage({ legacyLinks }: { legacyLinks: [string, () => void][] }) {
  const [environment, setEnvironment] = useState<WorkspaceEnvironment>();
  const [scan, setScan] = useState<Record<string, unknown>>();
  const [environmentError, setEnvironmentError] = useState("");
  const [scanError, setScanError] = useState("");
  const [revision, setRevision] = useState(0);
  useEffect(() => {
    const controller = new AbortController();
    setEnvironmentError("");
    void getWorkspaceEnvironment(controller.signal).then(setEnvironment).catch((caught) => { if (!controller.signal.aborted) setEnvironmentError(messageText(caught)); });
    return () => controller.abort();
  }, [revision]);
  return <section className="wb-stack">
    <PageHeading title="运行环境 / 边界" description="查看后端实际环境、平台支持范围与历史入口。" actions={<button type="button" className="wb-secondary" onClick={() => setRevision((value) => value + 1)}>刷新环境</button>} />
    <WorkbenchError message={environmentError} />
    {!environment && !environmentError && <p role="status">正在读取后端运行环境…</p>}
    <div className="wb-grid-four">
      <Fact label="后端操作系统" value={environment?.platform} />
      <Fact label="逻辑 CPU" value={environment?.logical_cpus} />
      <Fact label="数据盘可用空间" value={formatBytes(environment?.disk?.free_bytes)} detail={environment?.disk?.total_bytes == null ? undefined : `总容量 ${formatBytes(environment.disk.total_bytes)}`} />
      <Fact label="后端进程 PID" value={environment?.backend_pid} />
    </div>
    <div className="wb-grid-two">
      <Panel title="工具链"><dl className="wb-kv">{["python", "go", "node"].map((tool) => <div key={tool}><dt>{tool}</dt><dd>{environment?.tools?.[tool] == null ? (environment ? "当前后端未检测到" : "—") : String(environment.tools[tool])}</dd></div>)}</dl></Panel>
      <Panel title="真实性边界"><dl className="wb-kv">
        <div><dt>运行方式</dt><dd>{environment?.support?.runtime === "local_multi_process" ? "本地多进程" : String(environment?.support?.runtime ?? "—")}</dd></div>
        <div><dt>生产级 BFT</dt><dd>{supportLabel(environment?.support?.production_bft)}</dd></div>
        <div><dt>多主机运行验证</dt><dd>{supportLabel(environment?.support?.multi_host_verified)}</dd></div>
      </dl></Panel>
    </div>
    <Panel title="历史工具">
      <div className="wb-legacy-links">{legacyLinks.map(([label, navigate]) => <button type="button" className="wb-secondary" key={label} onClick={navigate}>{label}</button>)}
        <a className="wb-secondary" href="?workspace=legacy">打开 V5 工作区</a>
      </div>
    </Panel>
    <Panel title="历史配置检查" actions={<button type="button" className="wb-secondary" onClick={() => { setScanError(""); void getLegacyWorkspaceScan().then(setScan).catch((caught) => setScanError(messageText(caught))); }}>扫描已保存配置</button>}>
      <WorkbenchError message={scanError} />
      {scan ? <><p className="wb-muted">候选配置 {String(scan.candidate_count ?? "—")} 个</p><pre className="wb-json">{JSON.stringify(scan, null, 2)}</pre></> : <p className="wb-empty">扫描结果来自本地已保存配置，仅供检查。</p>}
    </Panel>
  </section>;
}

function supportLabel(value: unknown) {
  return typeof value === "boolean" ? (value ? "已验证" : "无验证证据") : "—";
}

export function ControlPlanePage({ capabilities, error, onBack, onCompose, projectId, onSimulate, embedded = false }: {
  capabilities: V6Capabilities | null; error: string; onBack: () => void; onCompose: (selection: ManagementSelection) => void; projectId?: string; onSimulate: (modelId: string) => void; embedded?: boolean;
}) {
  const [policyId, setPolicyId] = useState("");
  const [name, setName] = useState("");
  const [saving, setSaving] = useState(false);
  const [saved, setSaved] = useState<WorkspaceTemplate[]>();
  const [saveError, setSaveError] = useState("");
  const policies = capabilities?.management_policies ?? [];
  const selected = policies.find(({ id }) => id === policyId) ?? policies[0];
  const settings = Object.entries(capabilities?.management_settings_schema?.properties ?? {});
  useEffect(() => {
    const controller = new AbortController();
    setSaved(undefined);
    setSaveError("");
    void listWorkspaceTemplates("management_method", projectId, controller.signal).then(({ items }) => {
      if (!controller.signal.aborted) setSaved(items);
    }).catch((caught) => { if (!controller.signal.aborted) setSaveError(messageText(caught)); });
    return () => controller.abort();
  }, [projectId]);

  async function saveMethod() {
    if (!selected || !name.trim()) return;
    setSaving(true);
    setSaveError("");
    try {
      const item = await createWorkspaceTemplate({ kind: "management_method", name, description: selected.description, project_id: projectId, payload: { member_selection_policy: selected.id } });
      setSaved((previous) => [item, ...(previous ?? [])]);
      setName("");
    } catch (caught) {
      setSaveError(messageText(caught));
    } finally {
      setSaving(false);
    }
  }
  return <section className="wb-stack">
    {!embedded && <PageHeading title="控制平面方法" description="选择委员会方法或成员排序策略，在实验编排中配置运行条件。" actions={<button type="button" className="wb-secondary" onClick={onBack}>返回方法设计</button>} />}
    <ManagementMethodLibrary capabilities={capabilities} error={error} projectId={projectId} onSimulate={onSimulate}
      onSaved={(item) => setSaved((previous) => [item, ...(previous ?? [])])} onChoose={onCompose} />
    <div className="wb-grid-two wb-project-columns">
      <Panel title="成员选择策略（方法内部配置）">
        <div className="wb-stack">{policies.map((policy) => <button type="button" className="wb-option" key={policy.id} aria-pressed={selected?.id === policy.id} onClick={() => setPolicyId(policy.id)}><strong>{policy.title}</strong><small>{policy.id}</small></button>)}</div>
        {capabilities && !policies.length && <p className="wb-empty">当前后端没有注册成员选择策略。</p>}
      </Panel>
      {selected && <Panel title={selected.title} actions={<button type="button" className="wb-primary" onClick={() => onCompose({ policy: selected.id })}>用于管理委员会实验</button>}>
        <p>{selected.description}</p><dl className="wb-kv"><div><dt>策略 ID</dt><dd><code>{selected.id}</code></dd></div></dl>
        <form className="wb-filters" onSubmit={(event) => { event.preventDefault(); void saveMethod(); }}>
          <label><span>方法名称</span><input maxLength={120} required value={name} onChange={(event) => setName(event.target.value)} /></label>
          <button type="submit" className="wb-secondary" disabled={saving || !name.trim()}>保存控制平面方法</button>
        </form>
        {settings.length > 0 && <><h3>后端参数约束</h3><dl className="wb-kv">{settings.filter(([, bounds]) => bounds.minimum !== undefined || bounds.maximum !== undefined).map(([id, bounds]) => <div key={id}><dt>{id}</dt><dd>{bounds.minimum ?? "—"} 至 {bounds.maximum ?? "—"}</dd></div>)}</dl></>}
      </Panel>}
    </div>
    <Panel title="已保存的控制平面方法">
      <WorkbenchError message={saveError} />
      {!saved && !saveError && <p role="status">正在读取保存的方法…</p>}
      {saved?.length === 0 && <p className="wb-empty">当前范围暂无保存的方法。</p>}
      <div className="wb-grid-three">{saved?.map((item) => {
        const policy = policies.find(({ id }) => id === item.payload.member_selection_policy);
        const method = item.payload.method as Extract<ManagementSelection, { method: object }>["method"] | undefined;
        const definition = capabilities?.management_methods?.find(({ id }) => id === method?.id);
        const configuration = method && definition ? { method } : policy ? { policy: policy.id } : null;
        return <article className="wb-option" key={item.id}><strong>{item.name}</strong><small>{definition?.title ?? policy?.title ?? method?.id ?? String(item.payload.member_selection_policy ?? "—")}</small>
          {definition && method && <small>{method.parameters.mode} · {method.parameters.distribution}</small>}
          {configuration && <div className="wb-actions"><button type="button" className="wb-secondary"
            disabled={definition !== undefined && !canUseManagementMethod(definition)} onClick={() => onCompose(configuration)}>用于委员会实验</button></div>}
        </article>;
      })}</div>
    </Panel>
  </section>;
}

export function ArchivePage({ projectId, capabilities, onOpenResults, onOpenConfiguration }: {
  projectId?: string; capabilities: V6Capabilities | null; onOpenResults: (id: string) => void; onOpenConfiguration: (id: string, experiment: V6ExperimentRequest) => void;
}) {
  const [groups, setGroups] = useState<WorkspaceRun[]>();
  const [total, setTotal] = useState<number>();
  const [catalog, setCatalog] = useState<V5FormalArtifactCatalog>();
  const [listError, setListError] = useState("");
  const [catalogError, setCatalogError] = useState("");
  const [q, setSearch] = useState("");
  const [managementMethod, setManagementMethod] = useState("");
  const [offset, setOffset] = useState(0);
  const [includeTests, setIncludeTests] = useState(false);
  const [selectedId, setSelectedId] = useState("");
  const [configLoading, setConfigLoading] = useState(false);
  const [configError, setConfigError] = useState("");
  const configRequest = useRef<AbortController>();
  const selected = groups?.find((item) => item.run_group_id === selectedId) ?? groups?.[0];
  const id = selected?.run_group_id;
  async function reuseConfiguration(groupId: string) {
    configRequest.current?.abort();
    const controller = new AbortController();
    configRequest.current = controller;
    setConfigLoading(true);
    setConfigError("");
    try {
      const experiment = await getArchivedExperiment(groupId, controller.signal);
      if (!controller.signal.aborted) onOpenConfiguration(groupId, experiment);
    } catch (caught) {
      if (!controller.signal.aborted) setConfigError(`无法加载可复用配置。 ${messageText(caught)}`);
    } finally {
      if (!controller.signal.aborted) setConfigLoading(false);
    }
  }
  useEffect(() => {
    const controller = new AbortController();
    setGroups(undefined);
    setListError("");
    const timer = window.setTimeout(() => {
      const filters = { search: q.trim(), offset, limit: 25, include_tests: includeTests };
      const response = projectId || managementMethod ? listWorkspaceRuns({ ...filters, project_id: projectId, management_method_id: managementMethod || undefined }, controller.signal)
        : listV5FormalRunGroupSummaries(filters);
      void response.then(({ items, total: count }) => { if (!controller.signal.aborted) { setGroups(items); setTotal(count); } })
        .catch((caught) => { if (!controller.signal.aborted) setListError(messageText(caught)); });
    }, 140);
    return () => { controller.abort(); window.clearTimeout(timer); };
  }, [projectId, q, offset, includeTests, managementMethod]);
  useEffect(() => {
    let active = true;
    setConfigLoading(false);
    setConfigError("");
    setCatalog(undefined);
    setCatalogError("");
    if (id) void fetchV5FormalArtifactCatalog(id).then((item) => { if (active) setCatalog(item); }).catch((caught) => { if (active) setCatalogError(messageText(caught)); });
    return () => { active = false; configRequest.current?.abort(); };
  }, [id]);

  return <section className="wb-stack">
    <PageHeading title="实验档案" description="查看正式实验组保存的证据目录，并下载已生成的产物包。" />
    <WorkbenchError message={listError} />
    <div className="wb-grid-two">
      <Panel title="实验组档案" actions={<Pill>{total === undefined ? "记录数读取中" : `${total} 条记录`}</Pill>}>
        <label><span>查询实验组</span><input type="search" value={q} onChange={(event) => { setSearch(event.target.value); setOffset(0); }} /></label>
        {Boolean((capabilities?.committee_method_catalog ?? capabilities?.management_methods)?.length) && <label><span>管理委员会方法</span><select value={managementMethod}
          onChange={(event) => { setManagementMethod(event.target.value); setOffset(0); }}>
          <option value="">全部</option>{(capabilities?.committee_method_catalog?.filter(({ category }) => category !== "offline_paper") ?? capabilities?.management_methods)?.map(({ id, title }) => <option key={id} value={id}>{title}</option>)}
        </select></label>}
        <label className="wb-inline-checkbox"><input type="checkbox" checked={includeTests} onChange={(event) => { setIncludeTests(event.target.checked); setOffset(0); }} /> 显示测试记录</label>
        {!groups && !listError && <p role="status">正在读取档案…</p>}
        {groups?.length === 0 && <p className="wb-empty">当前筛选条件下没有实验档案。</p>}
        {groups?.length ? <div className="wb-table-wrap"><table className="wb-table"><thead><tr><th>实验组</th><th>运行状态</th><th>子实验</th></tr></thead>
          <tbody>{groups.map((group) => <tr key={group.run_group_id}><td><button type="button" className="wb-secondary" aria-pressed={id === group.run_group_id} onClick={() => setSelectedId(group.run_group_id)}>{group.plan_name || group.run_group_id}</button>
            {Boolean(group.management_method_ids?.length) && <small className="wb-datum">{group.management_method_ids?.map(managementMethodLabel).join(" · ")}</small>}
          </td><td>{statusLabel(group.status)}</td><td>{group.completed_child_runs}/{group.total_child_runs}</td></tr>)}</tbody>
        </table></div> : null}
        {(offset > 0 || (total ?? 0) > 25) && <div className="wb-actions">
          <button type="button" className="wb-secondary" disabled={!offset} onClick={() => setOffset((value) => Math.max(0, value - 25))}>上一页</button>
          <button type="button" className="wb-secondary" disabled={offset + 25 >= (total ?? 0)} onClick={() => setOffset((value) => value + 25)}>下一页</button>
        </div>}
      </Panel>
      {selected && <Panel title="产物目录" actions={<>
        <button type="button" className="wb-secondary" onClick={() => onOpenResults(selected.run_group_id)}>打开结果与存储管理</button>
        {selected.execution_backend === "real_cluster" && <button type="button" className="wb-secondary" disabled={configLoading} onClick={() => void reuseConfiguration(selected.run_group_id)}>复用实验配置</button>}
        {catalog?.bundle_ready && <a className="wb-primary" href={v5FormalBundleURL(selected.run_group_id)}>下载产物包</a>}
      </>}>
        <p>{selected.plan_name || selected.run_group_id}</p>
        <p className="wb-muted">{selected.run_group_id} · {selected.runtime_truth}</p>
        <WorkbenchError message={configError || catalogError} />
        {!catalog && !catalogError && <p role="status">正在读取产物目录…</p>}
        {catalog && <p className="wb-muted">{catalog.file_count} 个文件 · {catalog.bundle_ready ? formatBytes(catalog.bundle_size_bytes) : "打包尚未就绪"}</p>}
        {catalog && <ul className="wb-artifact-files">{catalog.files.map((file, index) => <li key={file.name + index}>{file.download_url ? <a href={file.download_url}>{file.name}</a> : file.name}</li>)}</ul>}
      </Panel>}
    </div>
  </section>;
}

