import type { V5FormalSuite } from "../api";
import { useState } from "react";
import type { ManagementSettings, V6Capabilities } from "./api";
import { activeScenarioEvents, addManagementComparison, currentCommitteeMethod, managementMethodAxis, selectManagementMethod, type ExperimentDraft } from "./experimentDraft";
import { CommitteeBaselineCard, ManagementMethodCard, ManagementMethodDetails, ManagementParameterFields } from "./ManagementMethodCard";
import ManagementResearchEditor from "./ManagementResearchEditor";
import ScenarioEventsEditor from "./ScenarioEventsEditor";

type Props = {
  section: "object" | "policy" | "topology" | "scenario" | "scan";
  draft: ExperimentDraft;
  capabilities: V6Capabilities | null;
  capabilityError: string;
  suite: V5FormalSuite;
  onChange: (draft: ExperimentDraft) => void;
  onResearchObjectChange?: (object: string) => void;
};

const managementFields = {
  candidate_count: "管理候选进程数",
  committee_size: "活跃管理成员数",
  replace_count: "每次替换成员数",
  operations: "管理请求总数",
} satisfies Partial<Record<keyof ManagementSettings, string>>;

export default function ExperimentControls({ section, draft, capabilities, capabilityError, suite, onChange, onResearchObjectChange }: Props) {
  const [details, setDetails] = useState("");
  const objects = capabilities?.research_objects ?? [];
  const selected = objects.find(({ id }) => id === draft.researchObject);
  const scenario = draft.scenario;
  const { management } = scenario;
  const methods = capabilities?.management_methods ?? [];
  const method = methods.find(({ id }) => id === management.method?.id);
  const compare = draft.axes.some(({ parameter }) => parameter === managementMethodAxis);
  const scanParameters = (capabilities?.scan_parameters ?? []).filter(({ id }) => {
    if (!id.startsWith("management.")) return true;
    if (draft.researchObject !== "management_committee") return false;
    if (id === managementMethodAxis) return Boolean(management.method && management.research);
    if (id.startsWith("management.method.")) return Boolean(management.method && !compare);
    return !management.method;
  });
  const managementRange = capabilities?.management_settings_schema?.properties;
  const availableAxis = scanParameters.find(({ id }) => !draft.axes.some(({ parameter }) => parameter === id));
  const events = activeScenarioEvents(draft);

  function updateManagement<K extends keyof ManagementSettings>(field: K, value: ManagementSettings[K]) {
    onChange({ ...draft, scenario: { ...scenario, management: { ...scenario.management, [field]: value } } });
  }

  return <article className="final-card wide v6-experiment-controls" data-testid={`v6-experiment-controls-${section}`}>
    {section === "object" && <>
    {capabilityError && <p className="file-error" role="alert">{capabilityError}</p>}
    {!capabilities && !capabilityError && <p role="status">正在获取研究能力…</p>}
    <div className="v6-field-grid">
      <label><span>实验名称</span><input value={draft.name} maxLength={160} onChange={(event) => onChange({ ...draft, name: event.target.value })} /></label>
    </div>
    <div className="mbe-composer-object-grid" role="group" aria-label="研究对象">
      {objects.map((object) => <button
        type="button" className="mbe-composer-object" key={object.id}
        aria-pressed={draft.researchObject === object.id} disabled={object.status !== "runnable"}
        onClick={() => onResearchObjectChange ? onResearchObjectChange(object.id) : onChange({ ...draft, researchObject: object.id,
          axes: draft.axes.filter(({ parameter }) => object.id === "management_committee" || !parameter.startsWith("management.")) })}
      ><div className="mbe-composer-object-title"><strong>{object.title}</strong><span className={`mbe-composer-badge ${object.status === "runnable" ? "is-runnable" : ""}`}>{object.status === "runnable" ? "可运行" : "规划中"}</span></div><small>{object.description}</small></button>)}
    </div>
    {events.length < scenario.events.length && <p className="muted">保存的管理轮换事件仅在管理委员会研究中参与预检和运行。</p>}
    {selected?.status === "runnable" && !selected.suite_types.includes(suite) && <p className="file-error" role="alert">当前研究对象未开放所选实验类型。可在「对照与变量」切换。</p>}
    </>}
    {section === "policy" && draft.researchObject === "management_committee" && <>
      {methods.length > 0 && <>
        <h4>内置委员会方法</h4>
        <div className="wb-committee-baselines">{capabilities?.committee_method_catalog?.map((entry) => entry.category === "baseline" &&
          <CommitteeBaselineCard key={entry.id} entry={entry} selected={entry.id === currentCommitteeMethod(draft)}
            onChoose={() => onChange(selectManagementMethod(draft, { baseline: entry.id }))} />)}</div>
        <div className="wb-management-grid">{methods.map((item) => <ManagementMethodCard key={item.id} method={item}
          selected={item.id === method?.id} onDetails={() => setDetails(details === item.id ? "" : item.id)}
          onChoose={() => onChange(selectManagementMethod(draft, { method: { id: item.id, parameters: { ...item.default_parameters } } }, capabilities?.default_management_research))} />)}</div>
        {methods.find(({ id }) => id === details) && <ManagementMethodDetails method={methods.find(({ id }) => id === details)!} />}
      </>}
      {method && management.method && <>
        <h4>{method.title} 参数</h4>
        <ManagementParameterFields method={method} value={management.method} onChange={(value) => updateManagement("method", value)} />
        {capabilities?.scan_parameters.some(({ id }) => id === managementMethodAxis) && <div className="button-row">
          <button type="button" className="ghost-button" disabled={compare || management.candidate_count <= management.committee_size || management.operations < 3}
            onClick={() => onChange(addManagementComparison(draft))}>{compare ? "已加入三组同条件对照" : "加入固定与周期部分轮换对照"}</button>
        </div>}
        {compare && <p className="muted">三组共用业务条件和到达轨迹。周期组在「动态事件」配置静态轮换。</p>}
      </>}
      {Boolean(capabilities?.management_policies?.length) && <>
        <h4>成员选择策略（方法内部配置）</h4>
        <label><span>选择策略</span><select value={management.method ? "" : management.member_selection_policy ?? "sha256_seeded_v1"}
          onChange={(event) => onChange(selectManagementMethod(draft, { policy: event.target.value }))}>
          {management.method && <option value="" disabled>已选用内置委员会方法</option>}
          {capabilities?.management_policies?.map((policy) => <option key={policy.id} value={policy.id}>{policy.title}</option>)}
        </select></label>
        {!management.method && <p className="muted">{capabilities?.management_policies?.find(({ id }) => id === (management.member_selection_policy ?? "sha256_seeded_v1"))?.description}</p>}
      </>}
    </>}
    {section === "topology" && draft.researchObject === "management_committee" && selected?.status === "runnable" && <>
      <h4>管理域</h4>
      <div className="v6-field-grid">
        {(Object.keys(managementFields) as Array<keyof typeof managementFields>).filter((field) => field !== "replace_count" || !management.method || compare).map((field) =>
          <label key={field}><span>{managementFields[field]}</span><input type="number" min={managementRange?.[field]?.minimum} max={managementRange?.[field]?.maximum} step={1} value={scenario.management[field]} onChange={(event) => updateManagement(field, Number(event.target.value))} /></label>)}
      </div>
      {management.method
        ? <p className="muted">{method?.title ?? management.method.id} 使用概率重选整届委员会，允许成员重叠。{compare && "每次替换成员数仅适用于周期部分轮换组。"}</p>
        : <p className="muted">每次替换 {scenario.management.replace_count} / {scenario.management.committee_size} 位活跃成员
          {scenario.management.committee_size > 0 && `（${new Intl.NumberFormat("zh-CN", { style: "percent", maximumFractionDigits: 1 }).format(scenario.management.replace_count / scenario.management.committee_size)}）`}。替换数为 0 时使用固定委员会。</p>}
    </>}
    {section === "scenario" && selected?.status === "runnable" && <>
    {draft.researchObject === "management_committee" && currentCommitteeMethod(draft) === "periodic_partial_v1" &&
      <p className="muted">{events.filter(({ type }) => type === "management_rotation").length === 1 ? "当前为单次部分轮换。" : "按配置的事件轮换。"} 可在动态事件中设置各次轮换的触发条件。</p>}
    {draft.researchObject === "management_committee" && <ManagementResearchEditor
      value={management.research} defaults={capabilities?.default_management_research} schema={capabilities?.management_research_schema}
      operations={management.operations} candidateCount={management.candidate_count} required={Boolean(management.method)}
      onChange={(value) => updateManagement("research", value)}
    />}
    <ScenarioEventsEditor
      definitions={capabilities?.event_types ?? []}
      allowRotation={draft.researchObject === "management_committee" && (!management.method || compare)}
      events={events}
      onChange={(next) => onChange({ ...draft, scenario: { ...scenario, events: [
        ...scenario.events.filter((event) => !events.includes(event)), ...next,
      ] } })}
    />
    </>}
    {section === "scan" && scanParameters.length > 0 && <div className="v6-scan">
      <h4>参数扫描与配对</h4>
      <div className="v6-field-grid">
        <label><span>变量组合</span><select value={draft.scanMode} onChange={(event) => onChange({ ...draft, scanMode: event.target.value as ExperimentDraft["scanMode"] })}><option value="cartesian">笛卡尔积</option><option value="joint">按位置配对</option></select></label>
        <label><span>执行顺序</span><select value={draft.scanOrder} onChange={(event) => onChange({ ...draft, scanOrder: event.target.value as ExperimentDraft["scanOrder"] })}><option value="sequential">顺序执行</option><option value="abba">ABBA 配对</option></select></label>
      </div>
      {draft.scanOrder === "abba" && <p className="muted">ABBA 配对要求两个扫描点，并在同一组种子与共享条件下按偶数次重复排列。</p>}
      {draft.axes.map((axis, index) => {
        const field = scanParameters.find(({ id }) => id === axis.parameter);
        const changeAxis = (value: typeof axis) => onChange({ ...draft, axes: draft.axes.map((item, row) => row === index ? value : item) });
        const hint = field?.values?.map(String).join("、") ?? (field?.minimum === undefined ? "" : `${field.minimum}–${field.maximum}`);
        return <div className="mbe-composer-axis" key={index}>
          <div className="v6-scan-axis">
            <label><span>变量</span><select aria-label="扫描变量" value={axis.parameter} onChange={(event) => changeAxis({ parameter: event.target.value, text: "" })}>
              {!field && <option value={axis.parameter}>{axis.parameter}（当前未注册）</option>}
              {scanParameters.map(({ id, title }) => <option key={id} value={id} disabled={id !== axis.parameter && draft.axes.some(({ parameter }) => parameter === id)}>{title}</option>)}
            </select></label>
            <label><span>取值（逗号分隔）</span><input value={axis.text} placeholder={field?.kind === "enum" || field?.kind === "boolean" ? "从下方追加" : hint} onChange={(event) => changeAxis({ ...axis, text: event.target.value })} /></label>
            <button type="button" className="ghost-button" aria-label={"移除扫描变量 " + (field?.title ?? axis.parameter)} onClick={() => onChange({ ...draft, axes: draft.axes.filter((_, row) => row !== index) })}>移除</button>
          </div>
          {field?.values && field.values.length > 0 && <div className="button-row" role="group" aria-label={field.title + "可用取值"}>
            {field.values.map((value) => <button type="button" className="ghost-button" key={String(value)} onClick={() => changeAxis({
              ...axis, text: axis.text.trim() ? axis.text.trim() + ", " + value : String(value),
            })}>{capabilities?.management_policies?.find(({ id }) => id === value)?.title ?? (typeof value === "boolean" ? value ? "启用" : "关闭" : value)}</button>)}
          </div>}
          {hint && !field?.values && <small className="muted">{field?.kind === "number" ? "数值范围 " : "整数范围 "}{hint}</small>}
          {field?.base_window_policy && <p className="muted">相同数据源、种子、规模和偏斜轴的连续窗口 α 对照共用基础记录和随机抽样序列。</p>}
        </div>;
      })}
      <button type="button" className="ghost-button" disabled={!availableAxis || draft.axes.length >= 5} onClick={() => availableAxis && onChange({ ...draft, axes: [...draft.axes, { parameter: availableAxis.id, text: "" }] })}>添加扫描变量</button>
    </div>}
  </article>;
}
