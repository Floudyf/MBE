import { Fragment, useState } from "react";
import type { CommitteeCatalogEntry, ManagementMethodConfiguration, ManagementMethodDefinition, ManagementMethodParameters, ManagementMethodSchemaField, ManagementSelection, V6Capabilities } from "./api";
import { messageText, Panel, Pill, WorkbenchError } from "./Workbench";
import { createWorkspaceTemplate, type WorkspaceTemplate } from "./workspaceApi";

const optionLabels: Record<string, string> = {
  paper: "论文规则",
  author_code: "作者代码规则",
  exponential: "指数",
  triangular: "三角",
  zero: "零初始信誉",
  normal: "截断正态",
  terminal_v1: "终态分布",
  mbe_interpolated_v1: "小规模预热",
};

export function canUseManagementMethod(method: ManagementMethodDefinition) {
  return method.status === "runnable" || method.acceptance_execution_enabled === true;
}

function visible(field: ManagementMethodSchemaField, values: ManagementMethodParameters) {
  return !field.visible_when || Object.entries(field.visible_when).every(([key, value]) => values[key as keyof ManagementMethodParameters] === value);
}

export function invalidMethodParameters(method: ManagementMethodDefinition, parameters: ManagementMethodParameters) {
  return method.method_schema.find((field) => {
    const value = parameters[field.id];
    if (!visible(field, parameters)) return field.inactive_value !== undefined && value !== field.inactive_value;
    if (field.kind === "enum") return typeof value !== "string" || !field.values?.includes(value);
    return typeof value !== "number" || !Number.isFinite(value) || (field.kind === "integer" && !Number.isInteger(value))
      || value < (field.minimum ?? -Infinity) || value > (field.maximum ?? Infinity);
  });
}

export function ManagementParameterFields({ method, value, onChange }: {
  method: ManagementMethodDefinition;
  value: ManagementMethodConfiguration;
  onChange: (value: ManagementMethodConfiguration) => void;
}) {
  function update(field: ManagementMethodSchemaField, next: string | number) {
    const parameters = { ...value.parameters, [field.id]: next };
    for (const dependent of method.method_schema) {
      const active = visible(dependent, parameters);
      const replacement = active && !visible(dependent, value.parameters) ? dependent.active_default : !active ? dependent.inactive_value : undefined;
      if (replacement !== undefined && typeof parameters[dependent.id] === "number") {
        Object.assign(parameters, { [dependent.id]: replacement });
      }
    }
    onChange({ id: value.id, parameters });
  }
  return <div className="v6-field-grid" aria-label="管理方法参数">
    {method.method_schema.filter((field) => visible(field, value.parameters)).map((field) =>
      <label key={field.id}><span>{field.title}</span>
        {field.kind === "enum"
          ? <select value={String(value.parameters[field.id])} onChange={(event) => update(field, event.target.value)}>
            {field.values?.map((option) => <option key={option} value={option}>{optionLabels[option] ?? option}</option>)}
          </select>
          : <input type="number" min={field.minimum} max={field.maximum} step={field.kind === "integer" ? 1 : "any"}
            value={Number.isFinite(value.parameters[field.id]) ? String(value.parameters[field.id]) : ""}
            onChange={(event) => update(field, event.target.valueAsNumber)} />}
      </label>)}
  </div>;
}

export function ManagementMethodCard({ method, selected, onDetails, onConfigure, onChoose, onSimulate }: {
  method: ManagementMethodDefinition;
  selected?: boolean;
  onDetails: () => void;
  onConfigure?: () => void;
  onChoose: () => void;
  onSimulate?: () => void;
}) {
  const runnable = canUseManagementMethod(method);
  return <article className="wb-panel wb-management-card" data-testid={"management-method-card-" + method.id}>
    <header className="wb-panel-heading">
      <h3>{method.title}</h3><Pill tone="blue">论文基线</Pill>
    </header>
    <p>{method.paper.title}</p>
    <p className="wb-muted">{method.paper.venue} · {method.paper.year}</p>
    {Boolean(method.mechanism_steps?.length) && <ol className="wb-method-flow">{method.mechanism_steps?.map((step, index) => <Fragment key={step}>
      {index > 0 && <li aria-hidden="true" className="wb-method-arrow">→</li>}
      <li>{step}</li>
    </Fragment>)}</ol>}
    <p>{method.description}</p>
    <div className="wb-actions">
      <Pill tone={method.status === "runnable" ? "green" : "orange"}>{method.status === "runnable" ? "可运行" : "待验收"}</Pill>
      <span className="wb-muted">控制平面 · 委员会轮换 · v{method.version}</span>
    </div>
    {!runnable && method.unavailable_reason && <p className="wb-muted">{method.unavailable_reason}</p>}
    <div className="wb-actions">
      <button type="button" className="wb-secondary" onClick={onDetails}>查看详情</button>
      {onConfigure && <button type="button" className="wb-secondary" onClick={onConfigure}>配置并保存</button>}
      {onSimulate && method.offline_models.length > 0 && <button type="button" className="wb-secondary" onClick={onSimulate}>委员会仿真</button>}
      <button type="button" className="wb-primary" disabled={!runnable || selected} onClick={onChoose}>{selected ? "已选用" : onSimulate ? "真实联合实验" : "用于实验"}</button>
    </div>
  </article>;
}

export function ManagementMethodDetails({ method }: { method: ManagementMethodDefinition }) {
  return <div className="wb-stack">
    <dl className="wb-kv">
      <div><dt>方法 ID</dt><dd><code>{method.id}</code></dd></div>
      <div><dt>运行方式</dt><dd>本机真实管理委员会适配</dd></div>
      <div><dt>作者</dt><dd>{method.paper.authors.join("、")}</dd></div>
      <div><dt>DOI</dt><dd>{method.paper.doi}</dd></div>
      <div><dt>源提交</dt><dd><code>{method.paper.source_commit}</code></dd></div>
      <div><dt>复现档案</dt><dd><code>{method.reproduction}</code></dd></div>
    </dl>
    {method.mechanism_boundary && <p className="wb-muted">{method.mechanism_boundary}</p>}
    {method.unavailable_reason && method.status !== "runnable" && <p className="wb-muted">{method.unavailable_reason}</p>}
    <div className="wb-actions">
      <a href={method.paper.url} target="_blank" rel="noreferrer">论文原文</a>
      <a href={method.paper.source_url} target="_blank" rel="noreferrer">作者源码（固定版本）</a>
    </div>
    {method.offline_models.length > 0 && <div>
      <h4>离线参考模型</h4>
      <ul>{method.offline_models.map((model) => <li key={model.id}>{model.title} · <code>{model.id}</code>{model.command && <> · <code>{model.command}</code></>}</li>)}</ul>
    </div>}
  </div>;
}

export function CommitteeBaselineCard({ entry, selected, onChoose, onSimulate }: {
  entry: Extract<CommitteeCatalogEntry, { category: "baseline" }>;
  selected?: boolean;
  onChoose: () => void;
  onSimulate?: () => void;
}) {
  return <article className="wb-panel wb-management-card" data-testid={"management-method-card-" + entry.id}>
    <header className="wb-panel-heading"><h3>{entry.title}</h3><Pill tone="blue">基础对照</Pill></header>
    <p>{entry.subtitle}</p>
    <ol className="wb-method-flow">{entry.mechanism_steps.map((step, index) => <Fragment key={step}>
      {index > 0 && <li aria-hidden="true" className="wb-method-arrow">→</li>}<li>{step}</li>
    </Fragment>)}</ol>
    <p>{entry.description}</p>
    <details><summary>查看详情</summary><p>离线模型：<code>{entry.default_offline_model_id}</code></p>
      <p>{entry.real.kind === "fixed" ? "没有轮换参数。" : "离线设置轮换间隔和替换人数。真实联合实验在动态事件中配置轮换。"}</p></details>
    <div className="wb-actions">
      {onSimulate && <button type="button" className="wb-secondary" onClick={onSimulate}>委员会仿真</button>}
      <button type="button" className="wb-primary" disabled={!entry.real.supported || selected} onClick={onChoose}>{selected ? "已选用" : "真实联合实验"}</button>
    </div>
  </article>;
}

export function ManagementMethodLibrary({ capabilities, error, projectId, onChoose, onSaved, onSimulate }: {
  capabilities: V6Capabilities | null;
  error: string;
  projectId?: string;
  onChoose: (selection: ManagementSelection) => void;
  onSaved?: (template: WorkspaceTemplate) => void;
  onSimulate?: (modelId: string) => void;
}) {
  const [search, setSearch] = useState("");
  const [panel, setPanel] = useState<{ config: ManagementMethodConfiguration; edit: boolean }>();
  const [name, setName] = useState("");
  const [saving, setSaving] = useState(false);
  const [failure, setFailure] = useState("");
  const [saved, setSaved] = useState("");
  const methods = capabilities?.management_methods ?? [];
  const query = search.trim().toLocaleLowerCase();
  const matches = (values: string[]) => values.some((value) => value.toLocaleLowerCase().includes(query));
  const catalog = capabilities?.committee_method_catalog ?? [];
  const baselines = catalog.filter((entry) => entry.category === "baseline" && matches([entry.title, entry.subtitle, entry.description, entry.id, ...entry.offline_model_ids]));
  const offlinePapers = catalog.filter((entry) => entry.category === "offline_paper" && matches([entry.title, entry.paper.title, entry.description, entry.id]));
  const visibleMethods = methods.filter((method) => [method.title, method.id, method.paper.title, method.description, ...method.paper.authors]
    .some((value) => value.toLocaleLowerCase().includes(query)));
  const selected = methods.find(({ id }) => id === panel?.config.id);

  function open(method: ManagementMethodDefinition, edit: boolean) {
    setFailure("");
    setSaved("");
    setName(method.title);
    setPanel((previous) => ({ edit, config: previous?.config.id === method.id ? previous.config : { id: method.id, parameters: { ...method.default_parameters } } }));
  }

  async function save() {
    if (!selected || !panel || !name.trim() || invalidMethodParameters(selected, panel.config.parameters)) return;
    setFailure("");
    setSaved("");
    setSaving(true);
    try {
      const item = await createWorkspaceTemplate({ kind: "management_method", project_id: projectId, name: name.trim(), description: selected.description, payload: { method: panel.config } });
      onSaved?.(item);
      setSaved(`已保存「${item.name}」。`);
    } catch (caught) {
      setFailure(messageText(caught));
    } finally {
      setSaving(false);
    }
  }

  return <div className="wb-stack">
    <Panel title="内置委员会方法">
      <div className="wb-filters"><label><span>搜索委员会方法</span><input type="search" value={search} onChange={(event) => setSearch(event.target.value)} /></label></div>
      <WorkbenchError message={error} />
      {!capabilities && !error && <p role="status">正在读取控制平面能力…</p>}
      {capabilities && !visibleMethods.length && !baselines.length && !offlinePapers.length && <p className="wb-empty">{query ? "没有匹配的委员会方法。" : "当前后端没有内置委员会方法。"}</p>}
      {!!baselines.length && <><h3>基础对照</h3><div className="wb-committee-baselines">{baselines.map((entry) => entry.category === "baseline" &&
        <CommitteeBaselineCard key={entry.id} entry={entry} onChoose={() => onChoose({ baseline: entry.id })}
          onSimulate={onSimulate && (() => onSimulate(entry.default_offline_model_id))} />)}</div></>}
      {!!(visibleMethods.length || offlinePapers.length) && <><h3>论文方法</h3><div className="wb-management-grid">{visibleMethods.map((method) => {
        const modelId = catalog.find(({ id }) => id === method.id)?.default_offline_model_id ?? method.offline_models[0]?.id;
        return <ManagementMethodCard method={method} key={method.id}
          onDetails={() => open(method, false)} onConfigure={() => open(method, true)} onSimulate={onSimulate && modelId ? () => onSimulate(modelId) : undefined}
          onChoose={() => onChoose({ method: { id: method.id, parameters: { ...method.default_parameters } } })} />;
      })}{offlinePapers.map((entry) => entry.category === "offline_paper" && <article className="wb-panel wb-management-card" data-testid={"management-method-card-" + entry.id} key={entry.id}>
        <header className="wb-panel-heading"><h3>{entry.title}</h3><Pill tone={entry.status === "runnable" ? "blue" : "orange"}>{entry.status === "runnable" ? "多委员会仿真" : "文献阻塞"}</Pill></header>
        <p>{entry.subtitle}</p><p>{entry.description}</p>
        <ol className="wb-method-flow">{entry.mechanism_steps.map((step) => <li key={step}>{step}</li>)}</ol>
        <a href={entry.paper.url} target="_blank" rel="noreferrer">{entry.paper.title} · {entry.paper.year}</a>
        <p className="wb-muted">{entry.unavailable_reason ?? "范围为离线成员重配置，尚无真实联合适配。"}</p>
        <button type="button" className="wb-primary" disabled={entry.status !== "runnable" || !onSimulate}
          onClick={() => onSimulate?.(entry.default_offline_model_id)}>委员会仿真</button>
      </article>)}</div></>}
    </Panel>
    {selected && panel && <Panel title={selected.title + (panel.edit ? " · 配置并保存" : " · 方法详情")}
      actions={<button type="button" className="wb-secondary" onClick={() => setPanel(undefined)}>关闭详情</button>}>
      <ManagementMethodDetails method={selected} />
      {panel.edit && <form className="wb-form" onSubmit={(event) => { event.preventDefault(); void save(); }}>
        <ManagementParameterFields method={selected} value={panel.config} onChange={(config) => setPanel({ ...panel, config })} />
        <label>模板名称<input maxLength={120} required value={name} onChange={(event) => setName(event.target.value)} /></label>
        <div className="wb-actions">
          <button type="submit" className="wb-primary" disabled={saving || !name.trim() || Boolean(invalidMethodParameters(selected, panel.config.parameters))}>保存管理方法模板</button>
          <button type="button" className="wb-secondary" disabled={!canUseManagementMethod(selected) || Boolean(invalidMethodParameters(selected, panel.config.parameters))} onClick={() => onChoose({ method: panel.config })}>用当前配置编排</button>
        </div>
        <WorkbenchError message={failure} />
        {saved && <p className="wb-notice" role="status">{saved}</p>}
      </form>}
    </Panel>}
  </div>;
}
