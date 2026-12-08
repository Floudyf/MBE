import { useEffect, useState } from "react";
import { listV3SavedConfigs, listV5FormalRunGroupSummaries } from "../api";
import { getV6Capabilities } from "./api";
import { Fact, messageText, PageHeading, Panel, Pill, WorkbenchError } from "./Workbench";
import { associateWorkspaceProject, createWorkspaceProject, getWorkspaceTemplate, listWorkspaceProjects, listWorkspaceTemplates, updateWorkspaceProject, type WorkspaceProject, type WorkspaceTemplate } from "./workspaceApi";

type Association = "method" | "plan" | "run_group";
type AssociationChoice = { id: string; name: string };
const collections: Array<{ kind: Association; key: "method_ids" | "plan_ids" | "run_group_ids"; label: string }> = [
  { kind: "method", key: "method_ids", label: "方法" },
  { kind: "plan", key: "plan_ids", label: "编排方案" },
  { kind: "run_group", key: "run_group_ids", label: "运行组" },
];

export default function WorkspaceProjects({ projectId, onSelectProject, onChange, onOpenResults, onOpenTemplate }: {
  projectId?: string;
  onSelectProject: (projectId: string) => void;
  onChange: () => void;
  onOpenResults: (groupId: string) => void;
  onOpenTemplate: (template: WorkspaceTemplate) => void;
}) {
  const [items, setItems] = useState<WorkspaceProject[]>([]);
  const [unclassified, setUnclassified] = useState<number>();
  const [selectedId, setSelectedId] = useState(projectId ?? "");
  const [q, setSearch] = useState("");
  const [archived, setArchived] = useState(false);
  const [refresh, setRefresh] = useState(0);
  const [loading, setLoading] = useState(true);
  const [listError, setListError] = useState("");
  const [error, setError] = useState("");
  const [busy, setBusy] = useState(false);
  const [edit, setEdit] = useState<"create" | "update">();
  const [name, setName] = useState("");
  const [description, setDescription] = useState("");
  const [kind, setKind] = useState<Association>("method");
  const [objectId, setObjectId] = useState("");
  const [choices, setChoices] = useState<AssociationChoice[]>([]);
  const selected = items.find(({ id }) => id === selectedId) ?? items[0];

  useEffect(() => {
    const controller = new AbortController();
    setLoading(true);
    setListError("");
    const timer = window.setTimeout(() => {
      void listWorkspaceProjects({ archived, q }, controller.signal).then((result) => {
        if (controller.signal.aborted) return;
        setItems(result.items);
        setUnclassified(result.unclassified_group_count);
      }).catch((caught) => {
        if (!controller.signal.aborted) setListError(messageText(caught));
      }).finally(() => {
        if (!controller.signal.aborted) setLoading(false);
      });
    }, 160);
    return () => { controller.abort(); window.clearTimeout(timer); };
  }, [archived, q, refresh]);

  useEffect(() => {
    if (!selected || selected.archived) return;
    let active = true;
    setChoices([]);
    void listAssociationChoices(kind).then((entries) => { if (active) setChoices(entries); }).catch(() => {
      // Explicit IDs remain available if an auxiliary catalog request fails.
    });
    return () => { active = false; };
  }, [kind, selected?.id, selected?.archived]);

  function beginEdit(mode: "create" | "update") {
    setError("");
    setName(mode === "update" ? selected?.name ?? "" : "");
    setDescription(mode === "update" ? selected?.description ?? "" : "");
    setEdit(mode);
  }

  async function mutate(operation: () => Promise<WorkspaceProject>, keepSelection = true) {
    setBusy(true);
    setError("");
    try {
      const item = await operation();
      if (keepSelection) setSelectedId(item.id);
      if (item.archived && item.id === projectId) onSelectProject("");
      setEdit(undefined);
      if (edit === "create") setArchived(false);
      setObjectId("");
      setRefresh((value) => value + 1);
      onChange();
    } catch (caught) {
      setError(messageText(caught));
      setRefresh((value) => value + 1);
    } finally {
      setBusy(false);
    }
  }

  return <section className="wb-stack">
    <PageHeading title="研究项目" description="管理项目及其共享方法、编排方案和正式运行组。" actions={<button type="button" className="wb-primary" onClick={() => beginEdit("create")}>新建项目</button>} />
    <WorkbenchError message={error || listError} />
    <div className="wb-grid-two wb-project-columns">
      <Panel title="项目列表" actions={<Pill>{unclassified === undefined ? "未分类运行" : `${unclassified} 个未分类运行`}</Pill>}>
        <div className="wb-filters"><label><span>搜索项目</span><input type="search" value={q} onChange={(event) => { setSearch(event.target.value); setEdit(undefined); }} /></label>
          <label><span>归档状态</span><select value={String(archived)} onChange={(event) => { setArchived(event.target.value === "true"); setEdit(undefined); }}><option value="false">在用</option><option value="true">已归档</option></select></label></div>
        {loading && <p role="status">正在读取项目…</p>}
        {!loading && !listError && !items.length && <p className="wb-empty">当前筛选条件下没有项目。</p>}
        <div className="wb-stack">{items.map((item) => <button type="button" className="wb-option" key={item.id} disabled={busy} aria-pressed={selected?.id === item.id} onClick={() => { setSelectedId(item.id); setEdit(undefined); setObjectId(""); }}>
          <span className="wb-option-title"><strong>{item.name}</strong>{item.id === projectId && <Pill tone="blue">当前项目</Pill>}</span>
          {item.description && <small>{item.description}</small>}<small>{item.run_group_ids.length} 个运行组</small>
        </button>)}</div>
      </Panel>
      <div className="wb-stack">
        {edit && <Panel title={edit === "create" ? "新建项目" : "编辑项目"}>
          <form className="wb-form" onSubmit={(event) => {
            event.preventDefault();
            if (!name.trim()) return;
            if (edit === "create") void mutate(() => createWorkspaceProject(name, description));
            else if (selected) void mutate(() => updateWorkspaceProject(selected, { name, description }));
          }}>
            <label>项目名称<input autoFocus required maxLength={120} value={name} onChange={(event) => setName(event.target.value)} /></label>
            <label>项目说明<textarea maxLength={2000} value={description} onChange={(event) => setDescription(event.target.value)} /></label>
            <div className="wb-actions"><button type="submit" className="wb-primary" disabled={busy || !name.trim()}>保存项目</button><button type="button" className="wb-secondary" disabled={busy} onClick={() => setEdit(undefined)}>取消</button></div>
          </form>
        </Panel>}
        {selected && <Panel title={selected.name} actions={<>
          {!selected.archived && <button type="button" className="wb-primary" disabled={busy || selected.id === projectId} onClick={() => onSelectProject(selected.id)}>设为当前项目</button>}
          <button type="button" className="wb-secondary" disabled={busy} onClick={() => beginEdit("update")}>编辑</button>
          <button type="button" className="wb-secondary" disabled={busy} onClick={() => void mutate(() => updateWorkspaceProject(selected, { archived: !selected.archived }), false)}>{selected.archived ? "恢复项目" : "归档项目"}</button>
        </>}>
          {selected.description && <p>{selected.description}</p>}
          <div className="wb-grid-three">{collections.map(({ key, label }) => <Fact key={key} label={label} value={selected[key].length} />)}</div>
          {collections.map(({ kind: collectionKind, key, label }) => <div key={key}><h3>{label}</h3>
            {!selected[key].length && <p className="wb-empty">暂无关联。</p>}
            {selected[key].map((id) => <div className="wb-association-row" key={id}>
              {collectionKind === "run_group" ? <button type="button" className="wb-secondary" onClick={() => onOpenResults(id)}>{id}</button> : <code>{id}</code>}
              {collectionKind === "plan" && id.startsWith("v6template_") && <button type="button" className="wb-secondary" disabled={busy} onClick={() => { setError(""); void getWorkspaceTemplate(id).then(onOpenTemplate).catch((caught) => setError(messageText(caught))); }}>快速预检</button>}
              {!selected.archived && <button type="button" className="wb-secondary" disabled={busy} onClick={() => void mutate(() => associateWorkspaceProject(selected, collectionKind, id, false))}>解除关联</button>}
            </div>)}
          </div>)}
          {!selected.archived && <form className="wb-filters" onSubmit={(event) => {
            event.preventDefault();
            if (objectId.trim()) void mutate(() => associateWorkspaceProject(selected, kind, objectId.trim(), true));
          }}>
            <label><span>类型</span><select aria-label="类型" value={kind} onChange={(event) => setKind(event.target.value as Association)}>{collections.map(({ kind: value, label }) => <option key={value} value={value}>{label}</option>)}</select></label>
            <label><span>关联对象 ID</span><input list="workspace-association-objects" value={objectId} pattern="[A-Za-z0-9_-]+" maxLength={120} required onChange={(event) => setObjectId(event.target.value)} /></label>
            <datalist id="workspace-association-objects">{choices.map(({ id, name }) => <option key={id} value={id}>{name}</option>)}</datalist>
            <button type="submit" className="wb-secondary" disabled={busy || !objectId.trim()}>添加关联</button>
          </form>}
        </Panel>}
      </div>
    </div>
  </section>;
}

async function listAssociationChoices(kind: Association): Promise<AssociationChoice[]> {
  if (kind === "run_group") {
    const { items } = await listV5FormalRunGroupSummaries({ limit: 40 });
    return items.map((item) => ({ id: item.run_group_id, name: item.plan_name || item.run_group_id }));
  }
  if (kind === "plan") {
    const [{ items }, savedPlans] = await Promise.all([listWorkspaceTemplates("draft"), listV3SavedConfigs("formal_plan")]);
    return [...items.map(({ id, name }) => ({ id, name })), ...savedPlans.map(({ config_id, name }) => ({ id: config_id, name }))];
  }
  const [capabilities, profiles] = await Promise.all([getV6Capabilities(), listV3SavedConfigs("method")]);
  return [...new Map([
    ...capabilities.methods.map(({ method_id, display_name }) => [method_id, { id: method_id, name: display_name }] as const),
    ...profiles.map(({ config_id, name }) => [config_id, { id: config_id, name }] as const),
  ]).values()];
}
