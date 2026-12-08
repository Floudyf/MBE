import { useEffect, useRef, useState } from "react";
import { createWorkspaceTemplate, listWorkspaceTemplates, type WorkspaceTemplate } from "./workspaceApi";
import { Fact, PageHeading, Panel, WorkbenchError } from "./Workbench";

const base = "/api/v6/committee-simulations";
const labels: Record<string, string> = {
  distribution: "秩抽样分布", initial_reputation: "初始信誉", nodes: "候选节点数", committee_size: "委员会规模",
  rounds: "仿真轮次", steps: "公共步数", alpha0: "初始恶意概率 α", risk: "外生风险轨迹", periodic_interval: "周期轮换间隔",
  periodic_replacements: "每次替换人数",
  shards: "分片数", epochs: "重配置纪元数", joins_per_epoch: "每纪元全网新加入数",
  leaves_per_epoch: "每纪元全网离开数", cuckoo_draw: "每个新入触发的每片抽调人数",
  observations_per_epoch: "每纪元观察数 O", rho: "历史衰减系数 ρ", expulsion_threshold: "驱逐阈值 T",
  extraction_fraction: "可信片抽取比例 q", leader_weight: "领导奖惩倍率", supervisor_weight: "监督奖惩倍率",
  initial_score: "初始展示信誉", initial_layout_mode: "初始布局",
};
const choiceLabels: Record<string, string> = {
  exponential: "指数", triangular: "三角", normal: "截断正态", zero: "零信誉", fixed: "固定", progressive: "三阶段递增",
  shared: "共享初始布局", native_seniority: "原生资深监督片",
};
const states: Record<string, string> = {
  queued: "排队", running: "运行中", completed: "已完成", cancelling: "正在取消", cancelled: "已取消",
  failed: "失败", not_started: "未启动", interrupted: "已中断",
};
const automaticExperimentNames: Record<string, string> = {
  fixed: "Fixed 委员会仿真", periodic_partial: "Periodic 委员会仿真", paper: "ReCon 委员会仿真", author_code: "ReCon 委员会仿真",
};
const metrics: Record<string, string> = {
  normal_success_rate: "正常成功率", failure_rate: "未达成比例", simulated_forgery_rate: "模拟伪造比例",
  last_window_success_rate: "末 100 轮正常成功率", above_fault_budget_rate: "超过 f 的轮次比例",
  final_risky_population_rate: "末轮风险候选比例", committee_changes: "委员会变更次数",
  total_replacements: "累计替换人数", distinct_members: "曾任委员数",
};

interface Parameter {
  type: string;
  minimum?: number;
  maximum?: number;
  enum?: string[];
}
type ParameterValues = Record<string, number | string>;
interface SimulationSettings {
  execution_kind: "committee_simulation";
  name: string;
  project_id: string | null;
  methods: string[];
  seed: string;
  replicates: number;
  workers: number;
  trace: boolean;
  scan: { parameter: string; values: Array<number | string> } | null;
}
type NativeConfig = SimulationSettings & {
  schema_version: "mbe_committee_simulation_v1" | "mbe_committee_multishard_v1" | "mbe_committee_multishard_v2";
  parameters: ParameterValues;
};
type CrossConfig = SimulationSettings & {
  schema_version: "mbe_committee_cross_topology_v1";
  parameters: { nodes: number; shards: number; steps: number; alpha0: number; single: ParameterValues; multi: ParameterValues };
};
export type SimulationConfig = NativeConfig | CrossConfig;
export type SimulationEntry = { kind: "draft" } | { kind: "method"; modelId: string } | { kind: "restore"; config: SimulationConfig };
interface SimulationCapabilities<T extends SimulationConfig = SimulationConfig> {
  default: T;
  methods: { id: string; title: string; mode: string; version: string }[];
  parameter_schema: Record<string, Parameter>;
  limits: { workers: number; children: number };
  scan_fields: string[];
}
interface AvailableSimulations extends SimulationCapabilities<NativeConfig> {
  multishard?: SimulationCapabilities<NativeConfig>;
  multishard_v2?: SimulationCapabilities<NativeConfig>;
  cross_topology?: SimulationCapabilities<CrossConfig> & {
    single_parameter_schema: Record<string, Parameter>;
    multi_parameter_schema: Record<string, Parameter>;
  };
}
type Topology = "single" | "multi";
interface Row {
  row_id: string;
  model_id: string;
  parameters: Record<string, number | string>;
  scan_value: string | number | null;
  seeds: string[];
  topology?: Topology;
}
interface Plan {
  configuration: SimulationConfig;
  rows: Row[];
  estimated_work?: number;
  topologies?: Record<Topology, { configuration: NativeConfig; estimated_work: number; row_count: number; preview_digest: string }>;
  effective_workers: number;
  total_replicates: number;
  preview_digest: string;
}
interface Run {
  name: string;
  run_id: string;
  status: string;
  created_at: string;
  project_id: string | null;
  error?: string;
  finished_at?: string;
  result_available?: boolean;
  children?: { row_id: string; model_id: string; status: string; error?: string; completed_samples?: number; failed_samples?: number }[];
}
interface Result {
  metric_schema?: Record<string, { title: string; unit: "fraction" | "count" | "ns"; denominator: string | null; threshold: string | null; models?: string[] }>;
  paired_inputs: { scan_value: string | number | null; matched: boolean; complete?: boolean; external_match?: boolean }[];
  comparison_mode?: "nominal_conditions_v1";
  within_topology_pairs?: Array<Result["paired_inputs"][number] & { topology: Topology }>;
  counts?: SampleCounts;
  rows: {
    row_id: string;
    model_id: string;
    scan_value: string | number | null;
    topology?: Topology;
    status?: string;
    error?: string;
    counts?: SampleCounts;
    observations?: Array<{ seed: string; status: string; numerator?: number; denominator?: number;
      observed_steps?: number; completed_steps?: number; risk_rate?: number | null }>;
    metrics: Record<string, { n: number; mean: number | null; sample_stddev: number | null }>;
    replicates: Array<{ seed: string; normal_success?: number; failure?: number; simulated_forgery?: number;
      size_histogram?: Record<string, number>; joined?: number; left?: number; empty_shard_epochs?: number;
      status?: string; termination?: string; expelled?: number; honest_expelled?: number; role_unavailable_epochs?: number; active_nodes?: number }>;
  }[];
}
type SampleCounts = Record<"planned" | "completed" | "failed" | "missing" | "cancelled" | "not_started", number>;

async function request<T>(path: string, payload?: unknown): Promise<T> {
  const response = await fetch(base + path, payload === undefined ? undefined : {
    method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify(payload),
  });
  if (!response.ok) {
    const data = await response.json().catch(() => ({}));
    const problem = data.detail;
    throw new Error(Array.isArray(problem) ? problem.map((row) => row.msg).join("；") : problem || "请求失败 " + response.status);
  }
  return response.json();
}

function savedValue(key: string) {
  try { return localStorage.getItem(key); }
  catch { return null; }
}

function localDraft(key: string, schema: SimulationConfig["schema_version"]): SimulationConfig | undefined {
  try {
    const value = JSON.parse(savedValue(key) || "null");
    return value?.schema_version === schema && Array.isArray(value.methods)
      && value.parameters && (schema !== crossVersion || (value.parameters.single && value.parameters.multi))
      && typeof value.seed === "string" && (!value.scan || Array.isArray(value.scan.values)) ? value : undefined;
  } catch {
    return undefined;
  }
}

const multiVersion = "mbe_committee_multishard_v1";
const mixedVersion = "mbe_committee_multishard_v2";
const crossVersion = "mbe_committee_cross_topology_v1";
const rapidchainId = "rapidchain_bounded_cuckoo_v1";
const zhangId = "zhang2024_reorganization_assumed_v1";
const comparisonNotice = "同名义条件，原生风险模型不同；非严格配对。";

function hasMultiMethod(methods: string[]) {
  return methods.some((id) => id === rapidchainId || id === zhangId);
}

function hasSingleMethod(methods: string[]) {
  return methods.some((id) => id !== rapidchainId && id !== zhangId);
}

function sectionValues(defaults: ParameterValues, parameters: ParameterValues) {
  return Object.fromEntries(Object.keys(defaults).map((id) => [id, parameters[id] ?? defaults[id]]));
}

const committeeCards: Record<string, { title: string; description: string }> = {
  offline_fixed_v1: { title: "Fixed", description: "初始化委员会后保持成员不变。" },
  offline_periodic_partial_v1: { title: "Periodic", description: "按固定间隔替换部分委员会成员。" },
  recon_paper_model_v1: { title: "ReCon · 论文模型", description: "按论文规则更新信誉，并根据信誉抽样重选。" },
  recon_author_model_v1: { title: "ReCon · 作者模型", description: "按作者发布的仿真机制更新信誉与重选成员。" },
  [rapidchainId]: { title: "RapidChain", description: "新节点加入时触发有界抽调，将部分旧成员迁往其他分片。" },
  [zhangId]: { title: "Zhang 2024", description: "按信誉进行部分分片重组。奖惩、观测与边界使用 assumption_profile_v1 仿真假设。" },
};

function draftKey(base: string, schema: SimulationConfig["schema_version"]) {
  return schema === crossVersion ? base + "/cross-topology"
    : schema === multiVersion ? base + "/multishard" : schema === mixedVersion ? base + "/multishard-v2" : base;
}

function draftTime(base: string, schema: SimulationConfig["schema_version"]) {
  return Number(savedValue(draftKey(base, schema) + "/updated-at") ?? 0);
}

function capabilitiesFor(cap: AvailableSimulations, schema: SimulationConfig["schema_version"]) {
  return schema === crossVersion ? cap.cross_topology : schema === mixedVersion ? cap.multishard_v2 : schema === multiVersion ? cap.multishard : cap;
}

function nativeDraft(key: string, scope: SimulationCapabilities<NativeConfig>): NativeConfig {
  const schema = scope.default.schema_version;
  const saved = localDraft(draftKey(key, schema), schema);
  return saved && saved.schema_version !== crossVersion ? saved : scope.default;
}

function scanFields(cap: SimulationCapabilities, methods: string[]) {
  if (cap.default.schema_version === mixedVersion) return cap.scan_fields.filter((field) => field === "alpha0" || field === "joins_per_epoch"
    || methods.length === 1 && (field === "cuckoo_draw" ? methods[0] === rapidchainId : methods[0] === zhangId));
  const modes = methods.map((id) => cap.methods.find((method) => method.id === id)?.mode);
  return cap.scan_fields.filter((id) => {
    if (id.startsWith("periodic_")) return modes.length === 1 && modes[0] === "periodic_partial";
    if (id === "distribution") return modes.length > 0 && modes.every((mode) => mode === "paper" || mode === "author_code");
    return true;
  });
}

export function CommitteeSimulationPage({ projectId, entry, onStart, onBack }: {
  projectId?: string;
  entry: SimulationEntry;
  onStart: (id: string) => void;
  onBack?: () => void;
}) {
  const key = "mbe.v6.committeeSimulation/" + (projectId || "default");
  const [cap, setCap] = useState<AvailableSimulations>();
  const [draft, setDraft] = useState<SimulationConfig>();
  const [templates, setTemplates] = useState<WorkspaceTemplate[]>([]);
  const [plan, setPlan] = useState<Plan>();
  const [error, setError] = useState("");
  const [notice, setNotice] = useState("");
  const [busy, setBusy] = useState(false);
  const [scanText, setScanText] = useState("");
  const [scanField, setScanField] = useState("");
  const [templateId, setTemplateId] = useState("");
  const mounted = useRef(false);

  async function refreshTemplates() {
    const result = await listWorkspaceTemplates("committee_simulation", projectId);
    if (mounted.current) setTemplates(result.items);
  }
  useEffect(() => {
    mounted.current = true;
    let disposed = false;
    void request<AvailableSimulations>("/capabilities").then((data) => {
      if (disposed) return;
      const scoped = entry.kind === "restore" ? capabilitiesFor(data, entry.config.schema_version)
        : entry.kind === "method" && entry.modelId === zhangId ? data.multishard_v2
        : entry.kind === "method" && entry.modelId === rapidchainId ? data.multishard
        : entry.kind === "draft" && savedValue(key + "/active-cross") === "1" ? data.cross_topology ?? data : data;
      if (!scoped) throw new Error("当前后端不支持多委员会配置。");
      let initial = entry.kind === "restore" ? entry.config
        : localDraft(draftKey(key, scoped.default.schema_version), scoped.default.schema_version) ?? scoped.default;
      if (entry.kind === "method") {
        const model = scoped.methods.find(({ id }) => id === entry.modelId);
        if (!model) throw new Error("当前仿真执行器不支持此模型。");
        const automatic = initial.name === data.default.name || Object.values(automaticExperimentNames).includes(initial.name);
        initial = { ...initial, methods: [model.id], name: automatic ? automaticExperimentNames[model.mode] ?? initial.name : initial.name };
      }
      if (entry.kind !== "restore" && initial.scan && !scanFields(scoped, initial.methods).includes(initial.scan.parameter)) {
        initial = { ...initial, scan: null };
        setNotice("已清除与所选方案不兼容的扫描变量。");
      }
      setScanField(initial.scan?.parameter ?? "");
      setScanText(initial.scan?.values.join(", ") ?? "");
      setCap(data);
      setDraft({ ...initial, project_id: projectId ?? null });
    }).catch((problem) => { if (!disposed) setError(problem.message); });
    void listWorkspaceTemplates("committee_simulation", projectId).then(({ items }) => { if (!disposed) setTemplates(items); })
      .catch((problem) => { if (!disposed) setError(problem.message); });
    return () => { disposed = true; mounted.current = false; };
  }, [entry, key, projectId]);
  useEffect(() => {
    if (draft) {
      try {
        const storageKey = draftKey(key, draft.schema_version);
        localStorage.setItem(storageKey, JSON.stringify(draft));
        localStorage.setItem(storageKey + "/updated-at", String(Date.now()));
        if (draft.schema_version === crossVersion) localStorage.setItem(key + "/active-cross", "1");
        else localStorage.removeItem(key + "/active-cross");
      }
      catch { setNotice("本地草稿无法保存，可改用后端模板。"); }
    }
  }, [key, draft]);
  if (!draft || !cap) return <Panel title="委员会仿真"><WorkbenchError message={error} /><p>正在读取仿真能力。</p></Panel>;
  const current = draft;
  const isCross = current.schema_version === crossVersion;
  const isMulti = current.schema_version === multiVersion || current.schema_version === mixedVersion;
  const isMixed = current.schema_version === mixedVersion;
  const definitions = capabilitiesFor(cap, current.schema_version) ?? cap;
  const multiDefault = (isMixed ? cap.multishard_v2 : cap.multishard)?.default;
  const zhang = current.methods.includes(zhangId);
  const rapidchain = current.methods.includes(rapidchainId);
  const periodic = current.methods.includes("offline_periodic_partial_v1");
  const recon = current.methods.some((method) => definitions.methods.find(({ id }) => id === method)?.mode === "paper"
    || definitions.methods.find(({ id }) => id === method)?.mode === "author_code");
  const scanChoices = scanFields(definitions, current.methods);

  function changed(next: SimulationConfig) {
    setPlan(undefined);
    setError("");
    setDraft(next);
  }
  function selectModel(id: string, checked: boolean) {
    const methods = checked ? [...current.methods, id] : current.methods.filter((method) => method !== id);
    setNotice("");
    if (current.schema_version === crossVersion && (!hasSingleMethod(methods) || !hasMultiMethod(methods))) {
      leaveCross(current, methods);
      return;
    }
    if (current.schema_version !== crossVersion && hasSingleMethod(methods) && hasMultiMethod(methods)) {
      enterCross(current, methods);
      return;
    }
    if (!current.methods.length && hasMultiMethod(methods) !== isMulti) {
      switchTopology(hasMultiMethod(methods), id);
      return;
    }
    let next = { ...current, methods };
    if (current.schema_version === mixedVersion && methods.includes(rapidchainId) && current.parameters.initial_layout_mode !== "shared") {
      next = { ...current, methods, parameters: { ...current.parameters, initial_layout_mode: "shared" } };
      setNotice("RapidChain 对照使用共享初始布局。旧原生设置可由其模板恢复。");
    }
    if (scanField && !scanFields(definitions, methods).includes(scanField)) {
      setScanField("");
      setScanText("");
      setNotice("已清除与所选方案不兼容的扫描变量。");
      next = { ...next, scan: null };
    }
    changed(next);
  }
  function payload(): SimulationConfig {
    if (!current.methods.length || current.methods.some((id) => !definitions.methods.some((method) => method.id === id))) {
      throw new Error("请选择同一研究拓扑下的仿真方法。");
    }
    if (scanField && (!scanChoices.includes(scanField) || !scanText.trim())) throw new Error("请输入此方法支持的扫描值");
    const fields = scanText.trim().split(/[,，]/).map((value) => value.trim());
    if (scanField && fields.some((value) => !value || (!definitions.parameter_schema[scanField].enum && !Number.isFinite(Number(value))))) {
      throw new Error("扫描值格式不正确");
    }
    return {
      ...current, project_id: projectId ?? null,
      scan: scanField ? { parameter: scanField, values: fields.map((value) => definitions.parameter_schema[scanField].enum ? value : Number(value)) } : null,
    };
  }
  async function action(operation: () => Promise<void>) {
    setBusy(true);
    setError("");
    try { await operation(); }
    catch (problem) { setError(problem instanceof Error ? problem.message : String(problem)); }
    finally { setBusy(false); }
  }
  function restoreTemplate() {
    const saved = templates.find(({ id }) => id === templateId);
    if (!saved) return;
    const settings = saved.payload as unknown as SimulationConfig;
    if (!cap || !capabilitiesFor(cap, settings.schema_version)) { setError("当前后端不支持多委员会配置。"); return; }
    restore(settings);
  }

  function restore(settings: SimulationConfig) {
    setScanField(settings.scan?.parameter ?? "");
    setScanText(settings.scan?.values.join(", ") ?? "");
    setNotice("");
    changed({ ...settings, project_id: projectId ?? null });
  }

  function switchTopology(multi: boolean, id: string) {
    const topology = multi ? (id === zhangId ? cap?.multishard_v2 : cap?.multishard) : cap;
    if (!topology) return;
    const schema = topology.default.schema_version;
    const next = localDraft(draftKey(key, schema), schema) ?? topology.default;
    const methods = [id];
    const scan = next.scan && scanFields(topology, methods).includes(next.scan.parameter) ? next.scan : null;
    restore({ ...next, methods, scan });
    setNotice(`已切换到${multi ? "多委员会" : "单委员会"}，仅保留本次点击的方法。${next.scan && !scan ? "已清除与所选方法不兼容的扫描变量。" : ""}`);
  }

  function switchVersion(mixed: boolean, requestedModel?: string) {
    const topology = mixed ? cap?.multishard_v2 : cap?.multishard;
    if (!topology) return;
    const saved = localDraft(draftKey(key, topology.default.schema_version), topology.default.schema_version);
    const next = saved ?? (mixed ? { ...topology.default, methods: [rapidchainId, zhangId] } : topology.default);
    if (!requestedModel || next.schema_version === crossVersion) {
      restore(next);
      return;
    }
    const methods = [...new Set([...current.methods, requestedModel])];
    const source = current.schema_version === multiVersion ? current : next;
    const scan = source.scan && scanFields(topology, methods).includes(source.scan.parameter) ? source.scan : null;
    const { observations_per_epoch: _legacy, ...rapidParameters } = source.parameters;
    restore({ ...source, schema_version: next.schema_version, methods, scan,
      parameters: { ...next.parameters, ...rapidParameters, initial_layout_mode: "shared" } });
    if (source.scan && !scan) setNotice("已清除与所选方案不兼容的扫描变量。");
  }

  function enterCross(native: NativeConfig, methods: string[]) {
    if (!cap?.cross_topology) return;
    const single = isMulti ? nativeDraft(key, cap) : native;
    const mixed = cap.multishard_v2;
    const legacy = cap.multishard;
    const prior = localDraft(draftKey(key, crossVersion), crossVersion);
    const defaults = prior?.schema_version === crossVersion ? prior.parameters : cap.cross_topology.default.parameters;
    const oldMixed = mixed && nativeDraft(key, mixed);
    const oldRapid = legacy && localDraft(draftKey(key, multiVersion), multiVersion);
    const mixedTime = draftTime(key, mixedVersion);
    const rapidTime = draftTime(key, multiVersion);
    const crossTime = draftTime(key, crossVersion);
    const useRapid = oldRapid?.schema_version === multiVersion
      && (rapidTime > mixedTime || !localDraft(draftKey(key, mixedVersion), mixedVersion));
    const otherMulti = { ...oldMixed?.parameters, ...(useRapid ? oldRapid.parameters : {}) };
    const rememberedMulti = prior?.schema_version === crossVersion && crossTime >= Math.max(mixedTime, rapidTime);
    const rememberedSingle = prior?.schema_version === crossVersion && crossTime >= draftTime(key, cap.default.schema_version);
    const multi: ParameterValues = {
      ...otherMulti,
      ...(rememberedMulti ? { ...defaults.multi, shards: defaults.shards } : {}),
      ...(isMulti ? native.parameters : {}),
    };
    // RapidChain v1 records zero observations. Zhang always uses its own observation setting.
    if (multi.observations_per_epoch === 0) {
      multi.observations_per_epoch = (rememberedMulti ? defaults.multi.observations_per_epoch : oldMixed?.parameters.observations_per_epoch)
        ?? defaults.multi.observations_per_epoch;
    }
    const p = native.parameters;
    const droppedScan = Boolean(scanField && scanField !== "alpha0");
    const next: CrossConfig = {
      ...native, schema_version: crossVersion, methods, workers: 1, scan: droppedScan ? null : native.scan,
      parameters: {
        nodes: Number(p.nodes), alpha0: Number(p.alpha0), steps: Number(p[isMulti ? "epochs" : "rounds"]),
        shards: Number(multi.shards ?? defaults.shards),
        single: isMulti && rememberedSingle ? defaults.single : sectionValues(defaults.single, single.parameters),
        multi: sectionValues(defaults.multi, multi),
      },
    };
    restore(next);
    setNotice("已进入跨拓扑编排。单委员会使用固定风险、零初始信誉和 N ÷ K 的委员规模，多委员会使用共享初始布局。"
      + (!isMulti && p.committee_size !== next.parameters.nodes / next.parameters.shards ? " 原单委员会规模为 " + p.committee_size + "。" : "")
      + (droppedScan ? "已清除跨拓扑不支持的扫描变量。" : ""));
  }

  function leaveCross(cross: CrossConfig, methods: string[]) {
    if (!cap) return;
    const multi = hasMultiMethod(methods);
    const scope = multi ? (methods.includes(zhangId) ? cap.multishard_v2 : cap.multishard) : cap;
    if (!scope) return;
    const native = nativeDraft(key, scope);
    const p = cross.parameters;
    const retainSingleSize = p.nodes % p.shards !== 0;
    const parameters = multi ? {
      ...sectionValues(native.parameters, p.multi), ...(native.schema_version === multiVersion ? { observations_per_epoch: 0 } : {}),
      nodes: p.nodes, shards: p.shards, epochs: p.steps, alpha0: p.alpha0,
    } : {
      ...native.parameters, ...p.single, nodes: p.nodes, rounds: p.steps, alpha0: p.alpha0,
      committee_size: retainSingleSize ? native.parameters.committee_size : p.nodes / p.shards,
    };
    restore({ ...native, name: cross.name, methods, seed: cross.seed, replicates: cross.replicates, trace: cross.trace, scan: cross.scan,
      parameters });
    setNotice((multi ? "已恢复多委员会原有布局设置。" : "已恢复单委员会原有风险轨迹和初始信誉设置。")
      + (retainSingleSize && !multi ? "当前 N 无法整除 K，沿用原有委员规模。" : "") + "跨拓扑草稿已单独保留。");
  }

  function methodCard({ id, title }: SimulationCapabilities["methods"][number], multi: boolean) {
    const copy = committeeCards[id];
    const selected = current.methods.includes(id);
    const fixedV1 = isMulti && !isMixed && id === rapidchainId && !cap?.cross_topology;
    return <button key={id} type="button" data-testid={`committee-choice-${id}`} aria-pressed={selected}
      className={`method-choice-card${selected ? " selected" : ""}`} disabled={fixedV1}
      onClick={() => {
        if (!cap?.cross_topology && multi !== isMulti) switchTopology(multi, id);
        else if (isMulti && !isMixed && id === zhangId) {
          if (current.methods.length) switchVersion(true, id);
          else switchTopology(true, id);
        }
        else selectModel(id, !selected);
      }}>
      <span className="choice-check" aria-hidden="true">{selected ? "✓" : ""}</span>
      <strong>{copy?.title ?? title}</strong><small>{copy?.description}</small>
    </button>;
  }

  function parameterFields(ids: string[], section?: Topology) {
    const schemaById = section && cap?.cross_topology ? (section === "single"
      ? cap.cross_topology.single_parameter_schema : cap.cross_topology.multi_parameter_schema) : definitions.parameter_schema;
    const values = current.schema_version === crossVersion && section ? current.parameters[section] : current.parameters as ParameterValues;
    function updateParameter(id: string, value: number | string) {
      if (current.schema_version !== crossVersion) {
        changed({ ...current, parameters: { ...current.parameters, [id]: value } });
      } else {
        changed({ ...current, parameters: section
          ? { ...current.parameters, [section]: { ...current.parameters[section], [id]: value } }
          : { ...current.parameters, [id]: value } });
      }
    }
    return <div className="v6-field-grid">{ids.map((id) => {
      const schema = schemaById[id];
      if (!schema) return null;
      return <label key={id}><span>{labels[id]}</span>{schema.enum ? <select value={values[id]}
        onChange={(event) => updateParameter(id, event.target.value)}>
        {schema.enum.map((value) => <option key={value} value={value}>{choiceLabels[value] || value}</option>)}
      </select> : <input type="number" step={["alpha0", "rho", "expulsion_threshold", "extraction_fraction", "leader_weight", "supervisor_weight", "initial_score"].includes(id) ? "any" : 1} min={schema.minimum}
        max={id === "periodic_interval" ? 100000 : schema.maximum} value={values[id]}
        onChange={(event) => updateParameter(id, Number(event.target.value))} />}</label>;
    })}</div>;
  }

  return <section className="wb-stack">
    <PageHeading title="实验编排 · 委员会仿真" description="独立的 Go 离线模型。各轮次输出模拟结果，运行不需要业务配置。"
      actions={onBack && <button type="button" className="wb-secondary" onClick={onBack}>返回控制平面方法</button>} />
    <WorkbenchError message={error} />
    {notice && <p className="wb-notice" role="status">{notice}</p>}
    <div className="wb-committee-composer">
      <fieldset disabled={busy} className="wb-stack wb-committee-fields">
      <Panel title="方案选择">
        <label><span>仿真实验名称</span><input value={current.name} onChange={(event) => changed({ ...current, name: event.target.value })} /></label>
        {cap.multishard && <p className="wb-muted">{cap.cross_topology
          ? "可跨组勾选，一次编排。两类方法分别使用各自的仿真模型。"
          : "当前后端不支持跨组对比。选中另一组的方法会切换研究拓扑。"}</p>}
        <div className="wb-stack">
          <section className="method-family wb-committee-method-family" aria-labelledby="committee-single-methods">
            <h4 id="committee-single-methods">单委员会方法</h4>
            <div className="selectable-card-grid wb-committee-method-choices">
              {["fixed", "periodic_partial", "paper", "author_code"]
                .flatMap((mode) => cap.methods.filter((model) => model.mode === mode)).map((model) => methodCard(model, false))}
            </div>
          </section>
          {cap.multishard && <section className="method-family wb-committee-method-family" aria-labelledby="committee-multi-methods">
            <h4 id="committee-multi-methods">多委员会方法</h4>
            <div className="selectable-card-grid wb-committee-method-choices">
              {(cap.multishard_v2?.methods ?? cap.multishard.methods).map((model) => methodCard(model, true))}
            </div>
          </section>}
        </div>
        {isMulti && multiDefault && (
          <div className="wb-actions">
            {cap.multishard_v2 && <button type="button" className="wb-secondary" onClick={() => switchVersion(!isMixed)}>{isMixed ? "打开 RapidChain v1" : "选择多方法对照"}</button>}
            <button type="button" className="wb-secondary" onClick={() => restore(isMixed ? { ...multiDefault, methods: [rapidchainId, zhangId], trace: true,
              parameters: { ...multiDefault.parameters, epochs: 4, expulsion_threshold: 0 } } : multiDefault)}>小规模试跑</button>
            {isMixed ? <button type="button" className="wb-secondary" onClick={() => restore({ ...multiDefault, name: "Zhang Fig.7 参考条件", replicates: 100,
              parameters: { ...multiDefault.parameters, nodes: 800, epochs: 10, alpha0: .32, initial_layout_mode: "native_seniority" },
              scan: { parameter: "alpha0", values: [.32, .4] } })}>论文条件参考（Fig.7，含仿真假设）</button>
              : <button type="button" className="wb-secondary" onClick={() => restore({ ...multiDefault, name: "RapidChain 迁移机制代表点",
              parameters: { ...multiDefault.parameters, nodes: 128, epochs: 1, leaves_per_epoch: 0 },
              scan: { parameter: "joins_per_epoch", values: [1, 5, 10] } })}>迁移机制代表点</button>}
          </div>
        )}
      </Panel>
      <Panel title="公共实验条件">
        {isCross ? <>
          {parameterFields(["nodes", "shards", "steps", "alpha0"])}
          <p>单委员会规模 N ÷ K：{current.parameters.shards > 0 && current.parameters.nodes % current.parameters.shards === 0
            ? current.parameters.nodes / current.parameters.shards : "请调整节点数与分片数，使 N 可整除 K"}。</p>
          <p className="wb-muted">分片数须为偶数。步数分别映射为单委员会轮次和多委员会纪元。单委员会采用固定风险、零初始信誉，多委员会采用共享初始布局。{comparisonNotice}</p>
        </> : <>
          {parameterFields(isMulti ? ["nodes", "shards", "epochs", "alpha0", "joins_per_epoch", "leaves_per_epoch"] : ["nodes", "committee_size", "rounds", "alpha0", "risk", "initial_reputation"])}
          <p className="wb-muted">{isMulti ? "初始规模在分片间均分。纪元是重配置步长，不执行交易验证。加入、退出分别计数，跨片迁移由机制产生。" : "初始信誉和风险轨迹是所有模型的公共输入。"}</p>
        </>}
        {scanField === "alpha0" && <p className="wb-muted">α 扫描值覆盖单值。</p>}
      </Panel>
      <Panel title="方法专属参数">
        {isCross && <h4>单委员会参数</h4>}
        {current.methods.includes("offline_fixed_v1") && <p className="wb-muted">Fixed 没有专属参数。</p>}
        {periodic && <><h4>Periodic</h4>{parameterFields(["periodic_interval", "periodic_replacements"], isCross ? "single" : undefined)}</>}
        {recon && <><h4>ReCon</h4>{parameterFields(["distribution"], isCross ? "single" : undefined)}
          <p className="wb-muted">论文模型与作者模型共用所选抽样分布。</p></>}
        {isCross && <><h4>多委员会参数</h4>{parameterFields(["joins_per_epoch", "leaves_per_epoch"], "multi")}
          <p className="wb-muted">加入、退出仅应用于多委员会。RapidChain 由新节点加入触发重配置，无加入时可能无迁移。</p></>}
        {rapidchain && <><h4>RapidChain</h4>{parameterFields(["cuckoo_draw"], isCross ? "multi" : undefined)}<p className="wb-muted">原生诚实多数与共同 PBFT 人数口径分别报告。</p></>}
        {zhang && <><h4>Zhang 2024 · assumption_profile_v1</h4>{parameterFields([
          "observations_per_epoch", "rho", "expulsion_threshold", "extraction_fraction", "leader_weight", "supervisor_weight", "initial_score",
          ...(rapidchain || isCross ? [] : ["initial_layout_mode"]),
        ], isCross ? "multi" : undefined)}<p className="wb-muted">q 为可信片抽取比例，α 为风险输入。C=1、2、3 的效率分别为 1/3、1/2、1。排名、角色奖惩和观测为独立仿真假设。</p></>}
        {!current.methods.length && <p className="wb-muted">先选择要比较的方案。</p>}
      </Panel>
      <Panel title="实验变量与重复次数">
        <div className="v6-field-grid">
          <label><span>起始种子</span><input inputMode="numeric" value={current.seed} onChange={(event) => changed({ ...current, seed: event.target.value })} /></label>
          <label><span>重复次数</span><input type="number" min={1} max={isMulti || isCross ? 100 : 1000} value={current.replicates} onChange={(event) => changed({ ...current, replicates: Number(event.target.value) })} /></label>
          <label><span>离线并行数</span><input type="number" min={1} max={definitions.limits.workers} value={current.workers} onChange={(event) => changed({ ...current, workers: Number(event.target.value) })} /></label>
          <label className="wb-committee-trace"><input type="checkbox" checked={current.trace} onChange={(event) => changed({ ...current, trace: event.target.checked })} />保存全量逐轮轨迹</label>
        </div>
        <p className="wb-muted">全量轨迹仅用于小规模单次重复。</p>
        <div className="v6-field-grid">
          <label><span>单轴扫描</span><select value={scanField} onChange={(event) => {
            setScanField(event.target.value);
            setScanText("");
            changed({ ...current, scan: null });
          }}><option value="">无扫描</option>{scanChoices.map((id) => <option value={id} key={id}>{labels[id]}</option>)}</select></label>
          {scanField && <label><span>扫描取值（逗号分隔）</span><input value={scanText} onChange={(event) => {
            setScanText(event.target.value);
            const text = event.target.value.split(/[,，]/).map((item) => item.trim());
            const values = definitions.parameter_schema[scanField].enum ? text : text.map(Number);
            changed({ ...current, scan: { parameter: scanField, values } });
          }} /></label>}
        </div>
      </Panel>
      <Panel title="仿真模板">
      <div className="wb-actions">
        <button type="button" className="wb-secondary" disabled={busy || !current.methods.length} onClick={() => void action(async () => {
          const settings = payload();
          await createWorkspaceTemplate({ kind: "committee_simulation", name: settings.name, description: "", project_id: projectId ?? null,
            payload: settings as unknown as Record<string, unknown> });
          await refreshTemplates();
          setNotice("仿真模板已保存。");
        })}>保存仿真模板</button>
        <label><span>已保存仿真模板</span><select value={templateId} onChange={(event) => setTemplateId(event.target.value)}>
          <option value="">选择模板</option>{templates.map((item) => <option key={item.id} value={item.id}>{item.name}</option>)}
        </select></label>
        <button type="button" className="wb-secondary" onClick={restoreTemplate} disabled={!templateId || busy}>恢复模板</button>
      </div>
      </Panel>
      </fieldset>
    <Panel title="预检与运行">
      <div className="wb-actions">
        <button type="button" className="wb-secondary" disabled={busy || !current.methods.length} onClick={() => void action(async () => {
          const settings = payload();
          const frozen = await request<Plan>("/preview", settings);
          setDraft(settings);
          setPlan(frozen);
        })}>预检委员会仿真</button>
        <button type="button" className="wb-primary" disabled={busy || !plan} onClick={() => void action(async () => {
          const job = await request<Run>("/runs", { request: payload(), preview_digest: plan?.preview_digest });
          if (mounted.current) onStart(job.run_id);
        })}>启动委员会仿真</button>
      </div>
      {plan && <div data-testid="committee-preview">
        <div className="wb-facts"><Fact label="子实验" value={plan.rows.length} /><Fact label="独立重复" value={plan.total_replicates} />
          {plan.topologies ? <>
            <Fact label="单委员会子实验 / 预估工作量" value={plan.topologies.single.row_count + " / " + plan.topologies.single.estimated_work.toLocaleString()} />
            <Fact label="多委员会子实验 / 预估工作量" value={plan.topologies.multi.row_count + " / " + plan.topologies.multi.estimated_work.toLocaleString()} />
          </> : <Fact label="候选 × 轮次 × 重复" value={plan.estimated_work?.toLocaleString() ?? "—"} />}
          <Fact label="每行并行" value={plan.effective_workers} /></div>
        {plan.topologies && <p className="wb-muted">{comparisonNotice} 两组工作量按各自原生单位估算。</p>}
        <p><code>{plan.preview_digest}</code></p>
        <div className="wb-table-wrap"><table className="wb-table"><thead><tr>{plan.topologies && <th>研究拓扑</th>}<th>模型</th><th>扫描点</th><th>种子</th><th>生效参数</th></tr></thead><tbody>
          {plan.rows.map((row) => <tr key={row.row_id}>{row.topology && <td>{topologyLabel(row.topology)}</td>}<td>{row.model_id}</td><td>{row.scan_value ?? "—"}</td>
            <td>{row.seeds.length === 1 ? row.seeds[0] : row.seeds[0] + " – " + row.seeds[row.seeds.length - 1]}</td>
            <td><details><summary>冻结配置</summary><code>{JSON.stringify(row.parameters)}</code></details></td></tr>)}
        </tbody></table></div>
      </div>}
    </Panel>
    </div>
  </section>;
}

const active = new Set(["queued", "running", "cancelling"]);
const topologyLabel = (topology: Topology) => topology === "single" ? "单委员会" : "多委员会";
const sampleCounts = (counts: SampleCounts) =>
  "完成 " + counts.completed + " / " + counts.planned + " · 算法失败 " + counts.failed
  + " · 进程失败或缺失 " + counts.missing + " · 取消 " + counts.cancelled + " · 未启动 " + counts.not_started;
const display = (metric: string, value: number | null) => value == null ? "不可计算"
  : metric.endsWith("_rate") ? new Intl.NumberFormat("zh-CN", { style: "percent", maximumFractionDigits: 2 }).format(value)
    : value.toFixed(2);

const modelLabels: Record<string, string> = {
  offline_fixed_v1: "Fixed", offline_periodic_partial_v1: "Periodic",
  recon_paper_model_v1: "ReCon · 论文模型", recon_author_model_v1: "ReCon · 作者模型",
  rapidchain_bounded_cuckoo_v1: "RapidChain · Bounded Cuckoo",
  zhang2024_reorganization_assumed_v1: "Zhang 2024 · 假设版",
};

function metricDisplay(result: Result, metric: string, value: number | null) {
  const unit = result.metric_schema?.[metric]?.unit;
  return unit === "fraction" ? display("sample_rate", value) : unit === "ns" && value != null ? `${(value / 1000).toFixed(2)} µs` : display(metric, value);
}

function metricTitle(result: Result, metric: string) { return result.metric_schema?.[metric]?.title ?? metrics[metric] ?? metric; }

function CommitteeResultChart({ plan, result }: { plan: Plan; result: Result }) {
  const [metric, setMetric] = useState(() => plan.configuration.schema_version === crossVersion ? "common_budget_exceed_rate"
    : plan.configuration.schema_version === mixedVersion ? "pbft_unsafe_shard_epoch_rate" : Object.keys(result.metric_schema ?? metrics)[0]);
  const scan = plan.configuration.scan;
  const numeric = Boolean(scan?.values.every((value) => typeof value === "number"));
  const points: (string | number | null)[] = scan ? [...scan.values] : [null];
  if (numeric) points.sort((a, b) => Number(a) - Number(b));
  const allModels = [...new Set(plan.rows.map(({ model_id }) => model_id))];
  const applies = (id: string, model: string) => result.metric_schema?.[id]?.models?.includes(model) ?? true;
  const models = allModels.filter((model) => applies(metric, model));
  const rows = new Map(result.rows.map((row) => {
    const stats = row.metrics[metric];
    return [row.row_id, stats?.mean == null ? undefined : { ...stats, mean: stats.mean }] as const;
  }));
  const samples = plan.rows.filter((row) => applies(metric, row.model_id)).map((row) => ({ ...row, stats: rows.get(row.row_id) }));
  const values = samples.flatMap(({ stats }) => stats ? [stats.mean - (stats.sample_stddev ?? 0), stats.mean + (stats.sample_stddev ?? 0)] : []);
  const rate = result.metric_schema?.[metric]?.unit === "fraction" || metric.endsWith("_rate");
  const minimum = 0;
  const maximum = rate ? 1 : Math.max(1, ...values);
  const left = 78, right = 690, top = 24, bottom = 236;
  const span = (right - left) / points.length;
  const groupWidth = Math.min(100, span * 0.72);
  const width = groupWidth / Math.max(1, models.length);
  const colors = ["#527eb0", "#b07635", "#277e72", "#775aa3", "#b74162", "#657428"];
  const modelColor = (model: string) => colors[allModels.indexOf(model) % colors.length];
  const y = (value: number) => bottom - (bottom - top) * (Math.min(maximum, Math.max(minimum, value)) - minimum) / (maximum - minimum);
  function x(index: number) {
    if (!numeric) return left + span * (index + 0.5);
    const low = Number(points[0]);
    const high = Number(points[points.length - 1]);
    return left + 18 + (right - left - 36) * (Number(points[index]) - low) / ((high - low) || 1);
  }
  const ticks = Array.from({ length: 5 }, (_, i) => minimum + (maximum - minimum) * i / 4);
  return <div className="wb-stack" data-testid="committee-result-chart" data-chart={numeric ? "line" : "bar"}>
    <div className="wb-filters"><label><span>比较指标</span><select value={metric} onChange={(event) => setMetric(event.target.value)}>
      {Object.keys(result.metric_schema ?? metrics).filter((id) => allModels.some((model) => applies(id, model))).map((id) => <option key={id} value={id}>{metricTitle(result, id)}</option>)}
    </select></label></div>
    {result.metric_schema?.[metric] && <p className="wb-muted">{[result.metric_schema[metric].denominator, result.metric_schema[metric].threshold].filter(Boolean).join(" · ")}</p>}
    <div className="wb-committee-chart-scroll"><svg viewBox="0 0 720 288" role="img" aria-label={`${metricTitle(result, metric)} · ${scan ? labels[scan.parameter] ?? scan.parameter : "共同条件"}`}>
      {ticks.map((value) => <g key={value} className="wb-committee-chart-axis">
        <line x1={left} x2={right} y1={y(value)} y2={y(value)} /><text x={left - 8} y={y(value) + 4} textAnchor="end">{metricDisplay(result, metric, value)}</text>
      </g>)}
      {points.map((point, index) => <text className="wb-committee-chart-axis" x={x(index)} y={bottom + 16 + (index % 2) * 12} textAnchor="middle" key={String(point)}>
        {point === null ? "共同条件" : choiceLabels[String(point)] ?? point}
      </text>)}
      {models.map((model, series) => {
        const color = modelColor(model);
        const samplesByPoint = points.map((point) => samples.find((row) => row.model_id === model && row.scan_value === point)?.stats);
        return <g key={model} data-model={model}>{samplesByPoint.map((stats, index) => {
          if (!stats) return null;
          const px = numeric ? x(index) : x(index) - groupWidth / 2 + width * (series + 0.5);
          const py = y(stats.mean);
          const prior = samplesByPoint[index - 1];
          const error = stats.n > 1 ? stats.sample_stddev : null;
          return <g key={String(points[index])} data-scan-value={points[index] ?? ""}>
            <title>{`${modelLabels[model] ?? model} · ${metricTitle(result, metric)} ${metricDisplay(result, metric, stats.mean)} · n=${stats.n}`}</title>
            {numeric ? <>{prior && <line x1={x(index - 1)} y1={y(prior.mean)} x2={px} y2={py} stroke={color} strokeWidth="2" />}
              <circle cx={px} cy={py} r="4" fill={color} /></>
              : stats.mean === 0 && result.comparison_mode ? <line x1={px - width * 0.39} x2={px + width * 0.39} y1={py} y2={py} stroke={color} strokeWidth="2" />
                : <rect x={px - width * 0.39} y={py} width={width * 0.78} height={y(0) - py} fill={color} />}
            {error != null && <path data-testid="committee-error-bar" d={`M ${px - 4} ${y(stats.mean + error)} h 8 M ${px} ${y(stats.mean + error)} V ${y(stats.mean - error)} m -4 0 h 8`} fill="none" stroke={color} />}
          </g>;
        })}</g>;
      })}
    </svg></div>
    <div className="wb-actions" aria-label="图例">{models.map((model) => <span key={model}>
      <span className="wb-committee-swatch" style={{ backgroundColor: modelColor(model) }} />{modelLabels[model] ?? model}
    </span>)}</div>
    <p className="wb-muted">误差棒表示独立种子的样本标准差。{values.some((value) => value < minimum || value > maximum) && "超出坐标范围的部分在边界截断，完整数值见下表。"}
      {samples.some(({ stats }) => !stats) && "存在缺失点，图中保留空缺。"}</p>
  </div>;
}

export function CommitteeRunPanel({ initialRun, projectId, archive = false, analysis = false, onRestore, onOpenResults, onSelectRun }: {
  initialRun?: string;
  projectId?: string;
  archive?: boolean;
  analysis?: boolean;
  onRestore: (config: SimulationConfig) => void;
  onOpenResults?: (id: string) => void;
  onSelectRun?: (id: string) => void;
}) {
  const [selected, setSelected] = useState(initialRun || "");
  const [runs, setRuns] = useState<Run[]>([]);
  const [current, setCurrent] = useState<Run>();
  const [loaded, setLoaded] = useState<{ runId: string; result: Result; plan?: Plan }>();
  const [error, setError] = useState("");
  const selection = useRef({ id: selected, mounted: false });
  const result = loaded?.runId === selected ? loaded.result : undefined;
  const currentRun = current?.run_id === selected ? current : undefined;
  function choose(id: string) {
    selection.current.id = id;
    setError("");
    setSelected(id);
    onSelectRun?.(id);
  }
  useEffect(() => {
    selection.current.id = initialRun || "";
    setSelected(initialRun || "");
  }, [initialRun]);
  useEffect(() => {
    selection.current.mounted = true;
    return () => { selection.current.mounted = false; };
  }, []);
  useEffect(() => {
    let disposed = false;
    let timer: number | undefined;
    setCurrent(undefined);
    setLoaded(undefined);
    setError("");
    async function poll() {
      try {
        const query = projectId ? "?project_id=" + encodeURIComponent(projectId) : "";
        const history = await request<{ items: Run[] }>("/runs" + query);
        if (disposed) return;
        setRuns(history.items);
        if (!selected) return;
        const latest = await request<Run>("/runs/" + selected);
        if (disposed) return;
        if (projectId && latest.project_id !== projectId) throw new Error("此仿真记录不属于当前项目。");
        setCurrent(latest);
        if (active.has(latest.status)) {
          timer = window.setTimeout(() => void poll(), 700);
        } else if (latest.result_available || latest.children?.some(({ status }) => status === "completed")) {
          const path = "/runs/" + selected;
          const [data, plan] = await Promise.all([
            request<Result>(path + "/result"),
            analysis ? request<Plan>(path + "/artifacts/plan.json") : undefined,
          ]);
          if (!disposed) setLoaded({ runId: selected, result: data, plan });
        }
      } catch (problem) { if (!disposed) setError(problem instanceof Error ? problem.message : String(problem)); }
    }
    void poll();
    return () => { disposed = true; window.clearTimeout(timer); };
  }, [analysis, projectId, selected]);
  async function change(operation: () => Promise<void>) {
    setError("");
    try { await operation(); } catch (problem) {
      if (stillSelected()) setError(problem instanceof Error ? problem.message : String(problem));
    }
  }
  function stillSelected() { return selection.current.mounted && selection.current.id === selected; }
  const path = "/runs/" + selected;
  const children = <ul>{currentRun?.children?.map(({ row_id, model_id, status, error, completed_samples, failed_samples }) => <li key={row_id}>{modelLabels[model_id] ?? model_id} · {states[status] || status}
    {completed_samples !== undefined && ` · ${completed_samples} 个种子完成 / ${failed_samples ?? 0} 个失败`}{error && ` · ${error}`}
    {["completed", "failed", "cancelled"].includes(status) && <> · <a href={base + path + "/children/" + row_id + "/artifacts/stderr.log"}>进程日志</a></>}
  </li>)}</ul>;
  return <section className="wb-stack">
    {!analysis && <PageHeading title={archive ? "实验档案 · 委员会仿真" : "运行中心 · 委员会仿真"} />}
    <WorkbenchError message={error} />
    <Panel title="离线实验记录">
      {analysis ? <div className="wb-filters"><label><span>选择委员会仿真</span><select value={selected} onChange={(event) => choose(event.target.value)}>
        <option value="">选择记录</option>
        {currentRun && !runs.some(({ run_id }) => run_id === currentRun.run_id) && <option value={currentRun.run_id}>{currentRun.name} · {currentRun.run_id.slice(-6)}</option>}
        {runs.map((item) => <option key={item.run_id} value={item.run_id}>{item.name} · {states[item.status]} · {item.run_id.slice(-6)}</option>)}
      </select></label></div> : <div className="wb-actions">{runs.map((item) => <button type="button" className="wb-secondary" key={item.run_id}
        aria-pressed={selected === item.run_id} onClick={() => choose(item.run_id)}>{item.name} · {states[item.status]} · {item.run_id.slice(-6)}</button>)}</div>}
      {!runs.length && <p>当前项目暂无委员会仿真。</p>}
    </Panel>
    {currentRun && <Panel title={currentRun.name}>
      <p role="status" data-testid="committee-run-status">{states[currentRun.status] || currentRun.status} · 实际离线 Go 仿真 · {currentRun.run_id}</p>
      {currentRun.error && <WorkbenchError message={currentRun.error} />}
      {result && currentRun.children?.some(({ status }) => status !== "completed") && <p role="status">{currentRun.result_available ? "部分种子未完成。统计使用完成种子，失败原因保留在独立重复和日志。" : "仅展示已完成的子实验。"}</p>}
      <div className="wb-actions">
        {!analysis && !archive && active.has(currentRun.status) && <button type="button" className="wb-secondary" disabled={currentRun.status === "cancelling"}
          onClick={() => void change(async () => {
            const run = await request<Run>(path + "/cancel", {});
            if (stillSelected()) setCurrent(run);
          })}>取消仿真</button>}
        {!analysis && !archive && !active.has(currentRun.status) && <button type="button" className="wb-secondary"
          onClick={() => void change(async () => {
            const run = await request<Run>(path + "/retry", {});
            if (stillSelected()) choose(run.run_id);
          })}>按冻结配置重试</button>}
        {result && onOpenResults && <button type="button" className="wb-primary" onClick={() => onOpenResults(selected)}>查看结果</button>}
        <button type="button" className="wb-secondary" onClick={() => void change(async () => {
          const config = await request<SimulationConfig>(path + "/configuration");
          if (stillSelected()) onRestore(config);
        })}>恢复历史仿真配置</button>
        <a href={base + path + "/artifacts/plan.json"} download>下载冻结配置</a>
        {result && <><a href={base + path + "/artifacts/result.json"} download>下载 JSON</a>
          <a href={base + path + "/artifacts/results.csv"} download>下载 CSV</a></>}
      </div>
      {analysis && result ? <details><summary>子实验与日志</summary>{children}</details> : children}
    </Panel>}
    {result && <Panel title="实际仿真结果" className={analysis ? "wb-committee-analysis" : ""}>
      {analysis && loaded?.plan && <div className="wb-facts">
        <Fact label="比较模型" value={new Set(loaded.plan.rows.map(({ model_id }) => model_id)).size} />
        <Fact label="已完成子实验 / 计划" value={`${currentRun?.children?.filter(({ status }) => status === "completed").length ?? result.rows.length} / ${loaded.plan.rows.length}`} />
        <Fact label="已完成独立重复" value={result.rows.reduce((sum, row) => sum + row.replicates.filter((item) => !item.status || item.status === "completed").length, 0)} />
      </div>}
      {result.comparison_mode && <p className="wb-notice">{comparisonNotice} 共同人数风险仅作描述性比较，不能作为实际共识成功率或安全保证。</p>}
      {result.counts && <p data-testid="committee-seed-counts">独立种子 · {sampleCounts(result.counts)}</p>}
      {analysis && loaded?.plan && <CommitteeResultChart key={selected} plan={loaded.plan} result={result} />}
      <p className="wb-muted">{result.comparison_mode ? "共同风险统计按完成且风险分母有效的种子等权计算。不同组的步数与原生观测单位各自解释。"
        : result.metric_schema ? "按重组完成后的布局抽样。空分片不计入有定义的风险分母。耗时只计本地算法决策。"
        : "均值与样本标准差按独立种子计算。末窗口取 min(100, 轮次)。超出故障预算与模拟伪造按各模型轮次统计。"}</p>
      {result.within_topology_pairs?.map(({ topology, scan_value, matched, external_match, complete }) =>
        <p key={topology + String(scan_value)}>{topologyLabel(topology)}组内 · {scan_value ?? "共同条件"} · {
          matched ? "计划种子已完成且需要核对的输入摘要一致"
            : complete ? "输入摘要存在差异" : external_match ? "输入摘要一致，部分种子未完成" : "计划结果缺失或输入摘要无法核对"
        }</p>)}
      {result.paired_inputs.map(({ scan_value, matched, external_match, complete }) => <p key={String(scan_value)}>
        {scan_value ?? "共同条件"} · {matched ? "配对种子外生输入摘要一致" : complete === false
          ? external_match ? "外生摘要一致，部分种子未完成，不能作完整配对" : "结果缺失或外生摘要无法完整核对"
          : "部分模型外生输入摘要有差异，分开解释"}
      </p>)}
      <div className="wb-table-wrap"><table className="wb-table" data-testid="committee-result-table">
        <thead><tr><th>模型</th><th>扫描点</th><th>指标</th><th>样本数</th><th>均值</th><th>样本标准差</th></tr></thead>
        <tbody>{result.rows.flatMap((row) => Object.entries(row.metrics).map(([metric, { n, mean, sample_stddev }]) =>
          <tr key={row.row_id + metric}><td>{row.model_id}</td><td>{row.scan_value ?? "—"}</td><td>{metricTitle(result, metric)}</td>
            <td>{n}</td><td>{metricDisplay(result, metric, mean)}</td><td>{metricDisplay(result, metric, sample_stddev)}</td></tr>))}</tbody>
      </table></div>
      {result.rows.map((row) => <details key={row.row_id}><summary>{row.model_id} · {row.scan_value ?? "原条件"} · 独立重复</summary>
        {row.counts && <p>{topologyLabel(row.topology!)} · {states[row.status ?? ""]} · {sampleCounts(row.counts)}{row.error && " · " + row.error}</p>}
        {(!row.status || row.replicates.length > 0) && <a href={base + path + "/children/" + row.row_id + "/artifacts/stdout.json"} download>Go 原始 JSON</a>}
        {row.observations && <ul>{row.observations.map((item) => <li key={item.seed}>种子 {item.seed} · {
          item.status === "missing" ? "缺失，无有效输出" : states[item.status]
        }{item.denominator !== undefined && " · 风险观测 " + item.numerator + " / " + item.denominator
          + " · 完成 / 观察步数 " + item.completed_steps + " / " + item.observed_steps}</li>)}</ul>}
        <ul>{row.replicates.map((item) => <li key={item.seed}>种子 {item.seed} · {(row.topology ? row.topology === "multi" : result.metric_schema)
          ? <>新入 {item.joined} · 离开 {item.left} · 空分片纪元 {item.empty_shard_epochs} · 规模分布 {Object.entries(item.size_histogram ?? {}).map(([size, epochs]) => `${size} 人×${epochs}`).join("、")}
            {item.expelled !== undefined && ` · 驱逐 ${item.expelled}（诚实 ${item.honest_expelled}） · 活跃 ${item.active_nodes} · 角色不可用 ${item.role_unavailable_epochs}`}
            {item.termination && ` · 未完成：${item.termination}`}</>
          : <>正常成功 {item.normal_success} · 未达成 {item.failure} · 模拟伪造 {item.simulated_forgery}</>}</li>)}</ul>
      </details>)}
    </Panel>}
  </section>;
}
