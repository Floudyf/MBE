import type { ManagementResearch, ManagementSelection, ManagementSettings, ScenarioEvent, V6Capabilities, V6ExperimentRequest, V6Scan, V6ScanParameter, V6ScanValue } from "./api";
import type { V5FormalRunRequest } from "../api";

export type ExperimentDraft = {
  name: string;
  researchObject: string;
  scenario: { management: ManagementSettings; events: ScenarioEvent[] };
  scanMode: V6Scan["mode"];
  scanOrder: V6Scan["order"];
  axes: Array<{ parameter: string; text: string }>;
};

export const v6DraftKey = "mbe.v6ScenarioDraft.v1";
export const defaultExperimentDraft: ExperimentDraft = {
  name: "V6 正式实验",
  researchObject: "transaction_processing",
  scenario: { management: { candidate_count: 8, committee_size: 4, replace_count: 0, operations: 12 }, events: [] },
  scanMode: "cartesian",
  scanOrder: "sequential",
  axes: [],
};

export function readStoredExperimentDraft(storageKey: string): ExperimentDraft | undefined {
  try {
    const saved = JSON.parse(window.localStorage.getItem(storageKey) ?? "null") as Partial<ExperimentDraft> | null;
    if (saved && typeof saved.researchObject === "string" && Array.isArray(saved.axes) && saved.scenario?.management && Array.isArray(saved.scenario.events)) {
      return { ...defaultExperimentDraft, ...saved };
    }
  } catch {
    // An unreadable device-local draft is replaced by defaults.
  }
}

export function legacyResearchObject(projectId?: string): string {
  return readStoredExperimentDraft(v6DraftKey + (projectId ? "." + projectId : ""))?.researchObject ?? defaultExperimentDraft.researchObject;
}

export function composerKindKey(projectId?: string): string {
  return "mbe.v6ComposerKind/" + (projectId || "default");
}

export function recentResearchObject(projectId?: string): string {
  try {
    const kind = window.localStorage.getItem(composerKindKey(projectId));
    if (kind === "management_committee" || kind === "transaction_processing") return kind;
  } catch {
    // The composer still opens when browser storage is disabled.
  }
  return legacyResearchObject(projectId);
}

export function activeScenarioEvents(draft: ExperimentDraft): ScenarioEvent[] {
  return draft.scenario.events.filter(({ type }) => type !== "management_rotation" || draft.researchObject === "management_committee");
}

export const managementMethodAxis = "management.method_id";

export function currentCommitteeMethod(draft: ExperimentDraft) {
  if (draft.scenario.management.method) return draft.scenario.management.method.id;
  return draft.scenario.management.replace_count > 0 || draft.scenario.events.some(({ type }) => type === "management_rotation")
    ? "periodic_partial_v1" : "fixed_v1";
}

export function selectManagementMethod(draft: ExperimentDraft, selection: ManagementSelection, defaults?: ManagementResearch): ExperimentDraft {
  const { management, events } = draft.scenario;
  if ("baseline" in selection) {
    const fixed = selection.baseline === "fixed_v1";
    const hasRotations = events.some(({ type }) => type === "management_rotation");
    const otherEvents = events.filter(({ type }) => type !== "management_rotation");
    const capacity = Math.min(management.committee_size, management.candidate_count - management.committee_size);
    // Keep an invalid Periodic draft visibly blocked if there are no spare candidates or requests.
    const replaceCount = Math.max(1, Math.min(management.replace_count || 2, capacity));
    const nextEvents = fixed ? otherEvents : [...events];
    if (!fixed && !hasRotations) {
      const id = Array.from({ length: events.length + 1 }, (_, index) => `rotation-${index + 1}`)
        .find((candidate) => !events.some((event) => event.id === candidate))!;
      nextEvents.push({ id, type: "management_rotation", trigger: { kind: "management_operations", value: management.operations > 2 ? 2 : 1 }, timeout_ms: 10000 });
    }
    return {
      ...draft,
      axes: draft.axes.filter(({ parameter }) => !parameter.startsWith("management.method") && (!fixed || !(
        parameter.startsWith("management.rotation_") || ["management.replacements_per_rotation", "management.member_selection_policy"].includes(parameter)
      ))),
      scenario: {
        events: nextEvents,
        management: { ...management, method: undefined, replace_count: fixed ? 0 : replaceCount,
          member_selection_policy: fixed ? undefined : management.member_selection_policy },
      },
    };
  }
  if ("policy" in selection) {
    return {
      ...draft,
      axes: draft.axes.filter(({ parameter }) => !parameter.startsWith("management.method")),
      scenario: { events, management: {
        ...management,
        method: undefined,
        member_selection_policy: selection.policy === "sha256_seeded_v1" ? undefined : selection.policy,
      } },
    };
  }
  return {
    ...draft,
    axes: draft.axes.filter(({ parameter }) => ![managementMethodAxis, "management.replacements_per_rotation", "management.rotation_fraction", "management.member_selection_policy", "management.rotation_interval_operations"].includes(parameter)),
    scenario: { events: events.filter(({ type }) => type !== "management_rotation"), management: {
      ...management,
      method: selection.method,
      research: management.research ?? defaults,
      replace_count: 0,
      member_selection_policy: undefined,
    } },
  };
}

export function addManagementComparison(draft: ExperimentDraft): ExperimentDraft {
  const { management, events } = draft.scenario;
  if (!management.method || !management.research) return draft;
  const rotationId = Array.from({ length: events.length + 1 }, (_, index) => "rotation-" + (index + 1)).find((id) => !events.some((event) => event.id === id));
  const replaceCount = Math.min(2, management.committee_size, management.candidate_count - management.committee_size);
  if (!rotationId || replaceCount < 1) return draft;
  return {
    ...draft,
    scanMode: "cartesian",
    scanOrder: "sequential",
    axes: [
      ...draft.axes.filter(({ parameter }) => !parameter.startsWith("management.method") && !parameter.startsWith("management.rotation_")
        && parameter !== "management.replacements_per_rotation" && parameter !== "management.member_selection_policy"),
      { parameter: managementMethodAxis, text: `fixed_v1, periodic_partial_v1, ${management.method.id}` },
    ],
    scenario: { management: { ...management, replace_count: replaceCount },
      events: [...events.filter(({ type }) => type !== "management_rotation"),
        { id: rotationId, type: "management_rotation", trigger: { kind: "management_operations", value: 2 }, timeout_ms: 10000 }],
    },
  };
}

export function parseScanValues(text: string, field: V6ScanParameter | undefined): V6ScanValue[] | null {
  const tokens = text.split(/[,，]/).map((value) => value.trim());
  if (!field || tokens.length < 2 || tokens.length > 64) return null;
  const values: V6ScanValue[] = [];
  for (const token of tokens) {
    if (!token) return null;
    if (field.kind === "enum" || field.kind === "boolean") {
      const match = field.values?.find((value) => String(value) === token);
      if (match === undefined) return null;
      values.push(match);
    } else {
      const value = Number(token);
      if (!Number.isFinite(value) || ((field.kind ?? "integer") === "integer" && !Number.isInteger(value))
        || value < (field.minimum ?? -Infinity) || value > (field.maximum ?? Infinity)
        || (field.values && !field.values.includes(value))) return null;
      values.push(value);
    }
  }
  return values;
}

export function scanPointCount(draft: ExperimentDraft, capabilities: V6Capabilities | null): number | null {
  if (!draft.axes.length) return 1;
  const axes = draft.axes.map(({ parameter, text }) => parseScanValues(text, capabilities?.scan_parameters.find(({ id }) => id === parameter)));
  if (axes.some((axis) => !axis)) return null;
  const lengths = axes.map((axis) => axis!.length);
  if (draft.scanMode === "joint") return lengths.every((length) => length === lengths[0]) ? lengths[0] : null;
  return lengths.reduce((total, length) => total * length, 1);
}

export function buildV6Experiment(
  experiment: V5FormalRunRequest,
  draft: ExperimentDraft,
  capabilities: V6Capabilities | null,
  projectId?: string,
): V6ExperimentRequest {
  const events = activeScenarioEvents(draft);
  const management = draft.researchObject === "management_committee" ? draft.scenario.management : undefined;
  return {
    schema_version: "mbe_experiment_v6",
    research_object: draft.researchObject,
    ...(projectId ? { project_id: projectId } : {}),
    experiment: { ...experiment, plan: { ...experiment.plan, name: draft.name.trim() } },
    ...(events.length || management ? { scenario: { events, ...(management ? { management } : {}) } } : {}),
    ...(draft.axes.length ? {
      scan: {
        mode: draft.scanMode,
        order: draft.scanOrder,
        axes: draft.axes.map(({ parameter, text }) => {
          const values = parseScanValues(text, capabilities?.scan_parameters.find(({ id }) => id === parameter));
          if (!values) throw new Error("扫描变量取值有误，请检查实验设计。");
          return { parameter, values };
        }),
      },
    } : {}),
  };
}

export function draftBlocker(draft: ExperimentDraft, capabilities: V6Capabilities | null, repeats: number): string | null {
  if (!capabilities) return "正在获取后端研究能力。";
  if (!draft.name.trim() || draft.name.trim().length > 160) return "请输入 1 至 160 个字符的实验名称。";
  if (capabilities.research_objects.find(({ id }) => id === draft.researchObject)?.status !== "runnable") {
    return "此研究对象没有已开放的正式运行能力。";
  }
  if (draft.researchObject === "management_committee" && draft.scenario.management.method) {
    const id = draft.scenario.management.method.id;
    const definition = capabilities.management_methods?.find((method) => method.id === id);
    if (!definition) return `当前后端未注册控制平面方法 ${id}。`;
    if (definition.status !== "runnable" && !definition.acceptance_execution_enabled) return definition.unavailable_reason ?? "此控制平面方法尚未通过运行验收。";
    if (!draft.scenario.management.research) return "请先配置管理请求到达与观测。";
  }
  if (draft.researchObject === "management_committee" && !draft.scenario.management.method) {
    const { management, events } = draft.scenario;
    if (management.replace_count > Math.min(management.committee_size, management.candidate_count - management.committee_size)) {
      return "轮换需要足够的备用候选成员，请调整管理域规模或替换人数。";
    }
    const rotations = events.filter(({ type }) => type === "management_rotation");
    let published = rotations.length ? 1 : 0;
    for (const { trigger } of rotations) {
      if (trigger.kind === "management_operations") published = Math.max(published, trigger.value);
      published += 1;
    }
    if (published > management.operations) return "轮换后必须至少保留一条管理请求，请调整请求数或触发阈值。";
  }
  for (const event of activeScenarioEvents(draft)) {
    const definition = capabilities.event_types.find(({ id }) => id === event.type);
    const trigger = definition?.trigger_definitions?.find(({ kind }) => kind === event.trigger.kind);
    if (!definition?.trigger_types.includes(event.trigger.kind)) return "当前后端不支持动态事件 " + event.id + " 的触发条件。";
    if (!Number.isInteger(event.trigger.value) || event.trigger.value < (trigger?.minimum ?? 1) || event.trigger.value > (trigger?.maximum ?? Infinity)) return "请检查 " + event.id + " 的触发阈值。";
    if (trigger?.requires_domain && (event.type !== "management_rotation" || !event.trigger.domain?.trim())) return "请为 " + event.id + " 指定业务共识域。";
  }
  for (const { parameter, text } of draft.axes) {
    const field = capabilities.scan_parameters.find(({ id }) => id === parameter);
    const values = parseScanValues(text, field);
    if (!values) {
      return `请为扫描变量 ${field?.title ?? parameter} 输入两个以上允许的取值。`;
    }
    if (new Set(values).size < 2 || (draft.scanMode === "cartesian" && new Set(values).size !== values.length)) return `请为扫描变量 ${field?.title ?? parameter} 输入不同的取值。`;
  }
  if (new Set(draft.axes.map(({ parameter }) => parameter)).size !== draft.axes.length) return "每个扫描变量只能添加一次。";
  if (draft.axes.length) {
    const points = scanPointCount(draft, capabilities);
    if (!points) return "按位置配对的扫描变量必须具有相同数量的取值。";
    if (draft.scanOrder === "abba" && (points !== 2 || repeats % 2 !== 0)) return "ABBA 配对要求恰好两个扫描点，且重复次数为偶数。";
  }
  return null;
}
