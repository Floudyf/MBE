import { useRef, useState } from "react";
import type { V6ExperimentRequest } from "./api";
import { createWorkspaceTemplate, listWorkspaceTemplates, validateWorkspaceTemplate, type WorkspaceTemplate, type WorkspaceTemplateKind } from "./workspaceApi";

export async function checkTemplate(template: WorkspaceTemplate, context: V6ExperimentRequest) {
  const result = await validateWorkspaceTemplate(template, context);
  if (!result.rows?.length || result.blockers.length || result.rows.some(({ runnable, blockers }) => !runnable || blockers.length > 0)) {
    throw new Error(result.blockers.concat(result.rows?.flatMap(({ blockers }) => blockers) ?? []).join(" / ") || "模板与当前计划的校验未通过。");
  }
}

export default function ComposerTemplates({ kind, projectId, defaultName, getPayload, getContext, onApply }: {
  kind: Extract<WorkspaceTemplateKind, "draft" | "topology" | "scenario">;
  projectId?: string;
  defaultName: string;
  getPayload: () => object | null;
  getContext: () => V6ExperimentRequest | null;
  onApply: (template: WorkspaceTemplate) => void;
}) {
  const [open, setOpen] = useState(false);
  const [name, setName] = useState("");
  const [items, setItems] = useState<WorkspaceTemplate[]>([]);
  const [pending, setPending] = useState(false);
  const [notice, setNotice] = useState("");
  const [error, setError] = useState("");
  const currentContext = useRef(getContext);
  currentContext.current = getContext;
  const label = kind === "draft" ? "计划草稿" : kind === "topology" ? "拓扑模板" : "场景模板";

  async function act(operation: () => Promise<void>) {
    setPending(true);
    setNotice("");
    setError("");
    try {
      await operation();
    } catch (caught) {
      setError(caught instanceof Error ? caught.message : String(caught));
    } finally {
      setPending(false);
    }
  }

  function refresh() {
    return act(async () => {
      // Fragment templates can be reused across projects.
      const result = await listWorkspaceTemplates(kind, kind === "draft" ? projectId : undefined);
      setItems(result.items.filter(({ archived }) => !archived));
    });
  }

  function save() {
    return act(async () => {
      const payload = getPayload();
      if (!payload) throw new Error("请先补全方法、负载和基础参数。");
      const template = await createWorkspaceTemplate({ kind, name: (name || defaultName).trim(), description: "", project_id: projectId, payload: { ...payload } });
      setItems((current) => [template, ...current]);
      setName("");
      setNotice("已保存「" + template.name + "」。");
    });
  }

  function apply(template: WorkspaceTemplate) {
    return act(async () => {
      if (kind !== "draft") {
        const context = getContext();
        if (!context) throw new Error("请先为当前实验选择方法和负载，再校验模板。");
        await checkTemplate(template, context);
        if (JSON.stringify(currentContext.current()) !== JSON.stringify(context)) throw new Error("实验条件已改变，请重新校验模板。");
      }
      onApply(template);
      setNotice("已载入「" + template.name + "」。");
    });
  }

  return <div className="mbe-composer-templates" data-testid={`v6-composer-templates-${kind}`}>
    <button type="button" className="ghost-button" aria-expanded={open} onClick={() => {
      setOpen(!open);
      if (!open) void refresh();
    }}>{label}</button>
    {open && <div className="mbe-composer-template-panel">
      <div className="button-row">
        <label><span>{label}名称</span><input value={name} placeholder={defaultName} maxLength={160} onChange={(event) => setName(event.target.value)} /></label>
        <button type="button" disabled={pending} onClick={() => void save()}>另存副本</button>
        <button type="button" className="ghost-button" disabled={pending} onClick={() => void refresh()}>刷新</button>
      </div>
      {notice && <p role="status" className="notice">{notice}</p>}
      {error && <p role="alert" className="file-error">{error}</p>}
      {items.length > 0 && <ul>{items.map((template) => <li key={template.id}>
        <span>{template.name} <small>r{template.revision}</small></span>
        <button type="button" className="ghost-button" disabled={pending} onClick={() => void apply(template)}>载入</button>
      </li>)}</ul>}
      {!pending && !items.length && !error && <p className="muted">暂无已保存的{label}。</p>}
    </div>}
  </div>;
}
