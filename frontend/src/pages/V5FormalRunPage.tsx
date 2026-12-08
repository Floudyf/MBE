import { useEffect, useMemo, useRef, useState, type ReactNode, type ComponentProps } from "react";

import {
  createV5FormalRunGroup,
  fetchV5PluginCatalog,
  fetchV5WorkloadDatasets,
  listV3SavedConfigs,
  previewV5FormalRun,
  previewV5Workload,
  validateV5ExperimentSpec,
  type V5CompatibilityResult,
  type V5ExperimentSpec,
  type V5FormalMethod,
  type V5FormalPreviewResponse,
  type V5FormalRunRequest,
  type V5FormalSuite,
  type V5PluginManifest,
  type V5PluginSelection,
  type V5WorkloadDatasetSummary,
  type V5WorkloadPreview,
  type V5WorkloadSourceSpec,
} from "../api";
import FormalRunMonitor, { recentGroupKey } from "../components/v5/FormalRunMonitor";
import WorkloadPreviewPanel from "../components/v5/WorkloadPreviewPanel";
import WorkloadSourceEditor, { publishedWorkloadDatasets, canonicalFormalDatasetId, validDatasetCounts, chooseDatasetCount, type WorkloadEditorState } from "../components/v5/WorkloadSourceEditor";
import { blockerLabel, faultModeLabel, suiteLabel } from "../v5Labels";
import { MT_FROZEN_ABLATION_METHOD_IDS, MT_FROZEN_METHOD_ID_SET, BATCH_SI_ABLATION_METHOD_IDS, METATRACK_ABLATION_METHOD_IDS, BATCH_SI_WORKER_SCALING_METHOD_IDS, FORMAL_METHOD_DEFINITIONS, FORMAL_SUITE_DEFINITIONS, PARALLEL_WORKER_OPTIONS, WORKER_SCALING_OPTIONS, methodDefinition } from "../v5FormalExperimentCatalog";
import { V5_BUILTIN_METHODS, V5_DEFAULT_METHOD_IDS, applyV5MethodSelections, defaultV5PluginSelections, parseSavedV5Method } from "../v5MethodProfile";
import { buildThetaSweepPoints, compactCount, thetaOptionsForDataset, type SkewExperimentPreset } from "../v5SkewExperiment"; // V5_SKEW_MAIN_PRESET_V1
import ComposerShell, { type ComposerStep } from "../v6/ComposerShell";
import ComposerTemplates, { checkTemplate } from "../v6/ComposerTemplates";
import CompiledTopology from "../v6/CompiledTopology";
import ExperimentControls from "../v6/ExperimentControls";
import { createV6Experiment, downloadV6Experiment, downloadV6Preview, previewV6Experiment, type ManagementMethodConfiguration, type ManagementSelection, type V6Capabilities, type V6ExperimentPreview, type V6ExperimentRequest, type V6Scenario } from "../v6/api";
import type { WorkspaceTemplate } from "../v6/workspaceApi";
import { activeScenarioEvents, buildV6Experiment, defaultExperimentDraft, draftBlocker, legacyResearchObject, readStoredExperimentDraft, scanPointCount, selectManagementMethod, v6DraftKey, type ExperimentDraft } from "../v6/experimentDraft";
import "../v5UiPolish.css";

const formalRunDraftKey = "mbe.v5FormalRunDraft.v1";
const groundhogMethodId = "hash_groundhog";
const alphaScanParameter = "workload.target_alpha";
const alphaValues = [0, 0.2, 0.4, 0.6, 0.8, 1, 1.2, 1.4];
const MAX_FORMAL_CHILD_RUNS = 1024;
// MTBRIDGE_FROZEN10K_V1: scoped experiment selection, old drafts and IDs untouched.
const frozenSelected = (ids: readonly string[]) => ids.some((id) => MT_FROZEN_METHOD_ID_SET.has(id));


// MBE_MT_METHODSEL_V1: the visible/allowed list is the single source of truth
// for ordinary method suites; hidden registered methods remain available for
// old RunGroups and dedicated ablation plans, not ordinary comparisons.
function effectiveRunMethodIdsV1(suite: V5FormalSuite, methodIds: readonly string[]): string[] {
  const ids = Array.from(new Set(methodIds));
  if (suite === "ablation_experiment") return ids;
  return ids.filter((id) => {
    const definition = methodDefinition(id);
    return Boolean(definition && (suite === "main_experiment" ? definition.mainVisible : definition.comparisonVisible));
  });
}

type Topology = { nodes: number; shards: number; validators_per_shard: number };
type TopologyPoint = Topology & { worker_count?: number };
type BlockProduction = { block_size: number; block_interval_ms: number };

function deriveValidatorsPerShard(nodes: number, shards: number, fallback: number): number {
  return nodes > 0 && shards > 0 && nodes % shards === 0 ? nodes / shards : fallback;
}

function topologyWithNodes(current: Topology, nodes: number): Topology {
  return { ...current, nodes, validators_per_shard: deriveValidatorsPerShard(nodes, current.shards, current.validators_per_shard) };
}

function topologyWithShards(current: Topology, shards: number): Topology {
  return { ...current, shards, validators_per_shard: deriveValidatorsPerShard(current.nodes, shards, current.validators_per_shard) };
}

function workerScalingTopologyPoints(current: Topology): TopologyPoint[] {
  return WORKER_SCALING_OPTIONS.map((worker_count) => ({ ...current, worker_count }));
}
type WorkloadPoint = { tx_count: number; cross_shard_ratio?: number; timeout_every?: number; target_alpha?: number; target_theta?: number };
type FaultMode = "disabled" | "delay_only" | "network_drop";
type FaultPoint = { mode: FaultMode; delay_ms?: number; drop_rate?: number; drop_message_types?: string[] };
type V6WorkspaceProps = {
  initialResearchObject?: string;
  onResearchObjectChange?: (object: string) => void;
  initialManagementMethod?: ManagementSelection;
  projectId?: string;
  onExit?: () => void;
  onStorageError?: (error: string) => void;
  initialStep?: ComposerStep;
  initialTemplate?: WorkspaceTemplate;
  initialExperiment?: V6ExperimentRequest;
  capabilities: V6Capabilities | null;
  capabilityError: string;
  onStart: (groupId: string) => void;
};

type Props = { v6?: V6WorkspaceProps; onOpenResults?: (groupId: string) => void; onPreferredMethodConsumed?: () => void; onPreferredMethodUnavailable?: (methodId: string) => void; preferredMethodId?: string };

const defaultWorkload: WorkloadEditorState = {
  mode: "synthetic",
  datasetId: "",
  variantMode: "",
  variantParameters: {},
  txCount: 10_000,
  useFullDataset: false,
  seedText: "11",
  replayMode: "max_throughput",
  targetSubmissionTPS: 500,
  targetAlpha: 1,
  crossShardRatio: 0,
  timeoutEvery: 0,
  timeoutEnabled: false,
  skewAxis: "contract",
};

const defaultTopology: Topology = { nodes: 8, shards: 2, validators_per_shard: 4 };
const defaultBlockProduction: BlockProduction = { block_size: 100, block_interval_ms: 75 };

type FormalRunDraftV1 = {
  schema_version: "mbe_v5_formal_run_draft_v1";
  saved_at: string;
  selectedMethods: string[];
  selectedSuite: V5FormalSuite;
  workerCount: number;
  topology: Topology;
  blockProduction: BlockProduction;
  workload: WorkloadEditorState;
  skewPreset: SkewExperimentPreset;
  repeats: number;
  workloadPoints: WorkloadPoint[];
  topologyPoints: TopologyPoint[];
  faultPoints: FaultPoint[];
  windowReadyWakeup: boolean;
  homePrefetchFast: boolean;
  sourcePlan?: V5FormalRunRequest["plan"];
};

function cloneDefaultWorkload(): WorkloadEditorState {
  return { ...defaultWorkload, variantParameters: {} };
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return Boolean(value) && typeof value === "object" && !Array.isArray(value);
}

function finiteNumber(value: unknown, fallback: number): number {
  return typeof value === "number" && Number.isFinite(value) ? value : fallback;
}

function positiveInteger(value: unknown, fallback: number, maximum = Number.MAX_SAFE_INTEGER): number {
  const number = finiteNumber(value, fallback);
  return Number.isInteger(number) && number > 0 ? Math.min(number, maximum) : fallback;
}

function optionalFiniteNumber(value: unknown): number | undefined {
  return typeof value === "number" && Number.isFinite(value) ? value : undefined;
}

function readWorkloadPoints(value: unknown): WorkloadPoint[] {
  if (!Array.isArray(value)) return [];
  const out: WorkloadPoint[] = [];
  for (const item of value) {
    if (!isRecord(item) || typeof item.tx_count !== "number" || !Number.isInteger(item.tx_count) || item.tx_count < 1) continue;
    const point: WorkloadPoint = { tx_count: item.tx_count };
    const crossShard = optionalFiniteNumber(item.cross_shard_ratio); if (crossShard !== undefined) point.cross_shard_ratio = crossShard;
    const timeout = optionalFiniteNumber(item.timeout_every); if (timeout !== undefined) point.timeout_every = Math.max(0, Math.trunc(timeout));
    const alpha = optionalFiniteNumber(item.target_alpha); if (alpha !== undefined) point.target_alpha = alpha;
    const theta = optionalFiniteNumber(item.target_theta); if (theta !== undefined) point.target_theta = theta;
    out.push(point);
  }
  return out;
}

function readTopologyPoints(value: unknown): TopologyPoint[] {
  if (!Array.isArray(value)) return [];
  const out: TopologyPoint[] = [];
  for (const item of value) {
    if (!isRecord(item)) continue;
    if (![item.nodes, item.shards, item.validators_per_shard].every((entry) => typeof entry === "number" && Number.isInteger(entry) && entry > 0)) continue;
    const point: TopologyPoint = { nodes: item.nodes as number, shards: item.shards as number, validators_per_shard: item.validators_per_shard as number };
    if (typeof item.worker_count === "number" && Number.isInteger(item.worker_count) && item.worker_count > 0) point.worker_count = item.worker_count;
    out.push(point);
  }
  return out;
}

function readFaultPoints(value: unknown): FaultPoint[] {
  if (!Array.isArray(value)) return [];
  const out: FaultPoint[] = [];
  for (const item of value) {
    if (!isRecord(item) || !["disabled", "delay_only", "network_drop"].includes(String(item.mode))) continue;
    const point: FaultPoint = { mode: item.mode as FaultMode };
    const delay = optionalFiniteNumber(item.delay_ms); if (delay !== undefined) point.delay_ms = delay;
    const drop = optionalFiniteNumber(item.drop_rate); if (drop !== undefined) point.drop_rate = drop;
    if (Array.isArray(item.drop_message_types)) point.drop_message_types = item.drop_message_types.filter((entry): entry is string => typeof entry === "string");
    out.push(point);
  }
  return out;
}

function readFormalRunDraft(storageKey: string, preserveRegisteredMethods = false): FormalRunDraftV1 | null {
  if (typeof window === "undefined") return null;
  try {
    const raw = window.localStorage.getItem(storageKey);
    if (!raw) return null;
    const parsed: unknown = JSON.parse(raw);
    if (!isRecord(parsed) || parsed.schema_version !== "mbe_v5_formal_run_draft_v1") return null;
    const suite = FORMAL_SUITE_DEFINITIONS.some((item) => item.id === parsed.selectedSuite) ? parsed.selectedSuite as V5FormalSuite : "comparison_experiment";
    const methods = Array.isArray(parsed.selectedMethods) ? Array.from(new Set(parsed.selectedMethods.filter((item): item is string => typeof item === "string" && item.length > 0).map((item) => ["metatrack_exp", "metatrack_exp50", "metatrack_exp200", "metatrack_block_stm", "metatrack_serial", "metatrack_full_locality"].includes(item) ? "metatrack_latest" : item))) : [];
    // MBE_METATRACK_MECHPACK_V25_UI_MIGRATION
    const metaTrackDraft = methods.some((item) => item === "metatrack_latest" || item === "metatrack_sh_noco" || item.startsWith("metatrack_ab_"));
    const migratedMethods = suite === "ablation_experiment" && metaTrackDraft ? [...METATRACK_ABLATION_METHOD_IDS] : methods;
    // MBE_METATRACK_DIAG_V28_UI_MIGRATION
    const migratedDiagnosticMethods = Array.from(new Set(migratedMethods.map((item) => item === "metatrack_diag_parallel" ? "metatrack_diag_ready8" : item === "metatrack_diag_serial" ? "metatrack_diag_dual1" : item).map((item) => ["metatrack_diag_dual1", "metatrack_diag_fifo1", "metatrack_sh_hash", "metatrack_sh_coacc"].includes(item) ? "metatrack_latest" : item)));
    const topologyRaw = isRecord(parsed.topology) ? parsed.topology : {};
    const blockRaw = isRecord(parsed.blockProduction) ? parsed.blockProduction : {};
    const workloadRaw = isRecord(parsed.workload) ? parsed.workload : {};
    const variantParameters = isRecord(workloadRaw.variantParameters)
      ? Object.fromEntries(Object.entries(workloadRaw.variantParameters).filter(([, value]) => ["string", "number", "boolean"].includes(typeof value))) as Record<string, string | number | boolean>
      : {};
    const mode = ["synthetic", "dataset_original", "dataset_derived"].includes(String(workloadRaw.mode)) ? workloadRaw.mode as WorkloadEditorState["mode"] : defaultWorkload.mode;
    const skewPreset = parsed.skewPreset === "theta_main" ? "theta_main" : "single_theta";
    const draft: FormalRunDraftV1 = {
      schema_version: "mbe_v5_formal_run_draft_v1",
      saved_at: typeof parsed.saved_at === "string" ? parsed.saved_at : "",
      selectedMethods: effectiveRunMethodIdsV1(suite, migratedDiagnosticMethods).length
        ? effectiveRunMethodIdsV1(suite, migratedDiagnosticMethods)
        : effectiveRunMethodIdsV1(suite, V5_DEFAULT_METHOD_IDS),
      selectedSuite: suite,
      windowReadyWakeup: parsed.windowReadyWakeup !== false,
      homePrefetchFast: parsed.homePrefetchFast === true,
      workerCount: positiveInteger(parsed.workerCount, 4, 8),
      topology: {
        nodes: positiveInteger(topologyRaw.nodes, defaultTopology.nodes, 128),
        shards: positiveInteger(topologyRaw.shards, defaultTopology.shards, 64),
        validators_per_shard: positiveInteger(topologyRaw.validators_per_shard, defaultTopology.validators_per_shard, 128),
      },
      blockProduction: {
        block_size: positiveInteger(blockRaw.block_size, defaultBlockProduction.block_size, 5000),
        block_interval_ms: positiveInteger(blockRaw.block_interval_ms, defaultBlockProduction.block_interval_ms, 5000),
      },
      workload: {
        mode,
        datasetId: typeof workloadRaw.datasetId === "string" ? workloadRaw.datasetId : "",
        variantMode: typeof workloadRaw.variantMode === "string" ? workloadRaw.variantMode : "",
        variantParameters,
        txCount: positiveInteger(workloadRaw.txCount, defaultWorkload.txCount, 10_000_000),
        useFullDataset: workloadRaw.useFullDataset === true,
        seedText: typeof workloadRaw.seedText === "string" ? workloadRaw.seedText : defaultWorkload.seedText,
        replayMode: workloadRaw.replayMode === "fixed_rate" ? "fixed_rate" : "max_throughput",
        targetSubmissionTPS: positiveInteger(workloadRaw.targetSubmissionTPS, defaultWorkload.targetSubmissionTPS, 1_000_000),
        targetAlpha: finiteNumber(workloadRaw.targetAlpha, defaultWorkload.targetAlpha),
        crossShardRatio: finiteNumber(workloadRaw.crossShardRatio, defaultWorkload.crossShardRatio),
        timeoutEvery: Math.max(0, Math.trunc(finiteNumber(workloadRaw.timeoutEvery, defaultWorkload.timeoutEvery))),
        timeoutEnabled: workloadRaw.timeoutEnabled === true,
        skewAxis: typeof workloadRaw.skewAxis === "string" ? workloadRaw.skewAxis : defaultWorkload.skewAxis,
      },
      skewPreset,
      repeats: positiveInteger(parsed.repeats, 1, 20),
      workloadPoints: readWorkloadPoints(parsed.workloadPoints),
      topologyPoints: readTopologyPoints(parsed.topologyPoints),
      faultPoints: readFaultPoints(parsed.faultPoints),
      sourcePlan: preserveRegisteredMethods && isRecord(parsed.sourcePlan) && isRecord(parsed.sourcePlan.base_spec)
        && Array.isArray(parsed.sourcePlan.methods) ? parsed.sourcePlan as V5FormalRunRequest["plan"] : undefined,
    };
    return preserveRegisteredMethods ? { ...draft, selectedMethods: migratedDiagnosticMethods } : draft;
  } catch {
    return null;
  }
}

export default function V5FormalRunPage({ onOpenResults, onPreferredMethodConsumed, onPreferredMethodUnavailable, preferredMethodId = "", v6 }: Props) {
  const projectSuffix = v6?.projectId ? "." + v6.projectId : "";
  const legacyScenarioKey = v6DraftKey + projectSuffix;
  const legacyFormalKey = "mbe.v6FormalRunDraft.v1" + projectSuffix;
  const previousObject = v6 ? legacyResearchObject(v6.projectId) : defaultExperimentDraft.researchObject;
  const object = v6?.initialResearchObject ?? previousObject;
  const objectKey = "/" + object;
  const storageKey = v6 ? legacyFormalKey + objectKey : formalRunDraftKey;
  const scenarioStorageKey = legacyScenarioKey + objectKey;
  const restoredDraft = useMemo(() => readFormalRunDraft(storageKey, Boolean(v6))
    ?? (v6 && object === previousObject ? readFormalRunDraft(legacyFormalKey, true) : null)
    ?? (v6 && !v6.projectId && object === "transaction_processing" ? readFormalRunDraft(formalRunDraftKey) : null),
  [storageKey, v6?.projectId, object, previousObject, legacyFormalKey]);
  const [scenarioDraft, setScenarioDraft] = useState(() => {
    const draft = v6 ? readStoredExperimentDraft(scenarioStorageKey)
      ?? (object === previousObject ? readStoredExperimentDraft(legacyScenarioKey) : undefined) : undefined;
    const restored = { ...(draft ?? defaultExperimentDraft), researchObject: object };
    return v6?.initialManagementMethod ? selectManagementMethod(restored, v6.initialManagementMethod, v6.capabilities?.default_management_research) : restored;
  });
  const [v6Preview, setV6Preview] = useState<{ request: V6ExperimentRequest; response: V6ExperimentPreview } | null>(null);
  const [savedMethods, setSavedMethods] = useState<V5FormalMethod[]>([]);
  const [savedMethodError, setSavedMethodError] = useState("");
  const [catalog, setCatalog] = useState<V5PluginManifest[]>([]);
  const [datasets, setDatasets] = useState<V5WorkloadDatasetSummary[]>([]);
  const [selectedMethods, setSelectedMethods] = useState<string[]>(() => restoredDraft?.selectedMethods ?? [...V5_DEFAULT_METHOD_IDS]);
  const [selectedSuite, setSelectedSuite] = useState<V5FormalSuite>(() => restoredDraft?.selectedSuite ?? "comparison_experiment");
  const [workerCount, setWorkerCount] = useState(() => restoredDraft?.workerCount ?? 4);
  const [topology, setTopology] = useState<Topology>(() => restoredDraft?.topology ?? { ...defaultTopology });
  const [blockProduction, setBlockProduction] = useState<BlockProduction>(() => restoredDraft?.blockProduction ?? { ...defaultBlockProduction });
  const [workload, setWorkload] = useState<WorkloadEditorState>(() => restoredDraft?.workload ?? cloneDefaultWorkload());
  const [windowReadyWakeup, setWindowReadyWakeup] = useState(() => restoredDraft?.windowReadyWakeup ?? true);
  const [homePrefetchFast, setHomePrefetchFast] = useState(() => restoredDraft?.homePrefetchFast ?? false);
  const [skewPreset, setSkewPreset] = useState<SkewExperimentPreset>(() => restoredDraft?.skewPreset ?? "single_theta");
  const [repeats, setRepeats] = useState(() => restoredDraft?.repeats ?? 1);
  const [workloadPoints, setWorkloadPoints] = useState<WorkloadPoint[]>(() => restoredDraft?.workloadPoints ?? []);
  const [topologyPoints, setTopologyPoints] = useState<TopologyPoint[]>(() => restoredDraft?.topologyPoints ?? []);
  const [faultPoints, setFaultPoints] = useState<FaultPoint[]>(() => restoredDraft?.faultPoints ?? []);
  const [workloadPreview, setWorkloadPreview] = useState<V5WorkloadPreview | null>(null);
  const [workloadPreviewDirty, setWorkloadPreviewDirty] = useState(true);
  const [workloadPreviewError, setWorkloadPreviewError] = useState("");
  const [previewStatus, setPreviewStatus] = useState("");
  const [preview, setPreview] = useState<V5FormalPreviewResponse | null>(null);
  const [previewRequest, setPreviewRequest] = useState<V5FormalRunRequest | null>(null);
  const [methodCompatibility, setMethodCompatibility] = useState<Record<string, V5CompatibilityResult>>({});
  const [groupId, setGroupId] = useState(() => window.localStorage.getItem(recentGroupKey) ?? "");
  const [message, setMessage] = useState("");
  const [error, setError] = useState("");
  const [catalogError, setCatalogError] = useState("");
  const [busy, setBusy] = useState(false);
  const [draftStatus, setDraftStatus] = useState(restoredDraft ? `已恢复上次实验配置${restoredDraft.saved_at ? `（${restoredDraft.saved_at.replace("T", " ").slice(0, 19)}）` : ""}。` : "实验配置会自动保存在本机浏览器。");
  const [methodQuery, setMethodQuery] = useState("");
  const [methodView, setMethodView] = useState<"cards" | "table">("cards");
  const [storageError, setStorageError] = useState("");
  const storageErrorListener = v6?.onStorageError;
  const formRevision = useRef(0);
  const preferredConsumed = useRef(false);
  const loadedTemplate = useRef<WorkspaceTemplate>();
  const loadedExperiment = useRef<V6ExperimentRequest>();
  const sourcePlan = useRef<V5FormalRunRequest["plan"] | undefined>(restoredDraft?.sourcePlan);

  const methods = v6 ? Array.from(new Map([
    ...(sourcePlan.current?.methods ?? []),
    ...(v6.capabilities?.methods ?? V5_BUILTIN_METHODS),
    ...savedMethods,
  ].map((method) => [method.method_id, method])).values()) : V5_BUILTIN_METHODS;
  const additionalMethods = v6 ? methods.filter(({ method_id }) => !methodDefinition(method_id)) : [];
  const queryMethod = ({ method_id, display_name }: V5FormalMethod) => {
    const query = methodQuery.trim().toLocaleLowerCase();
    const definition = methodDefinition(method_id);
    return !query || [method_id, display_name, definition?.title, definition?.family, definition?.description]
      .some((value) => value?.toLocaleLowerCase().includes(query));
  };
  const seeds = useMemo(() => parseSeeds(workload.seedText), [workload.seedText]);
  const thetaOptions = useMemo(() => thetaOptionsForDataset(datasets, workload.datasetId, workload.variantMode), [datasets, workload.datasetId, workload.variantMode]);
  const thetaMainActive = skewPreset === "theta_main" && workload.mode === "dataset_derived" && thetaOptions.length > 1;
  const thetaMainTransactionsPerMethod = thetaOptions.length * workload.txCount;
  const catalogReady = useMemo(() => {
    const categories = new Set(catalog.map((item) => item.category));
    return catalog.length > 0 && defaultV5PluginSelections(catalog).length === categories.size;
  }, [catalog]);
  const effectiveSelectedMethodIds = selectedSuite === "ablation_experiment" && selectedMethods.some((item) => item === "metatrack_latest" || item.startsWith("metatrack_ab_"))
    ? [...METATRACK_ABLATION_METHOD_IDS]
    : [
      ...effectiveRunMethodIdsV1(selectedSuite, selectedMethods),
      ...additionalMethods.filter(({ method_id }) => selectedMethods.includes(method_id)).map(({ method_id }) => method_id),
    ];
  const diagnosticMigratedSelectedMethodIds = Array.from(new Set(effectiveSelectedMethodIds.map((item) => item === "metatrack_diag_parallel" ? "metatrack_diag_ready8" : item === "metatrack_diag_serial" ? "metatrack_diag_dual1" : item).map((item) => ["metatrack_diag_dual1", "metatrack_diag_fifo1", "metatrack_sh_hash", "metatrack_sh_coacc"].includes(item) ? "metatrack_latest" : item)));
  const selectedRaw = methods.filter((method) => diagnosticMigratedSelectedMethodIds.includes(method.method_id));
  const selected = selectedRaw;
  const frozenRuntime = selected.length > 0 && selected.every(({ method_id }) => MT_FROZEN_METHOD_ID_SET.has(method_id));
  const groundhogSelected = diagnosticMigratedSelectedMethodIds.includes(groundhogMethodId);
  const previewRunnable = Boolean(preview?.rows.length && preview.rows.every((row) => row.runnable && !row.blockers.length) && (!v6 || (v6Preview && !v6Preview.response.blockers.length)));
  const v6ScanPoints = v6 ? scanPointCount(scenarioDraft, v6.capabilities) : 1;
  const scansAlpha = scenarioDraft.axes.some(({ parameter }) => parameter === alphaScanParameter);
  const scenarioBlocker = v6 ? (v6.capabilityError || draftBlocker(scenarioDraft, v6.capabilities, repeats)
    || (v6.capabilities?.research_objects.find(({ id }) => id === scenarioDraft.researchObject)?.suite_types.includes(selectedSuite) ? null : "此研究对象未开放所选实验类型。")) : null;
  const previewBlockers = useMemo(() => preview?.rows.flatMap((row) => row.blockers.map((blocker) => `${row.method.display_name}: ${blockerLabel(blocker)}`)) ?? [], [preview]);
  const workloadRunnable = Boolean(workloadPreview && !workloadPreviewDirty && !workloadPreview.blockers.length && !workloadPreviewError);
  const resources = estimateFormalResources(selectedSuite, selected.length, seeds.length, repeats, topology, workload.txCount, workloadPoints, topologyPoints, faultPoints);
  const estimatedPrimaryBlockCount = Math.max(1, Math.ceil(workload.txCount / Math.max(1, blockProduction.block_size)));
  const currentSource = currentWorkloadSource();
  // MT_COUNT_UI_V1: reject out-of-range restored drafts and workload sweep points before preview/launch.
  const datasetForBounds = datasets.find((d) => d.dataset_id === workload.datasetId);
  const datasetCounts = validDatasetCounts(datasetForBounds);
  const scopeBlocker = workload.mode !== "synthetic" && datasetForBounds && (
    (workload.useFullDataset && datasetForBounds.allow_full_dataset === false) ||
    (!workload.useFullDataset && !datasetCounts.includes(workload.txCount)) ||
    (selectedSuite === "workload_sensitivity" && workloadPoints.some((p) => !datasetCounts.includes(p.tx_count)))
  ) ? `交易规模不在该数据集允许范围内（总计 ${datasetForBounds.row_count.toLocaleString("en-US")} 笔）；请重新选择有效规模。` : null;
  const configurationBlocker = scopeBlocker ?? formError({
    catalogReady,
    selected,
    selectedSuite,
    topology,
    blockProduction,
    source: currentSource,
    seeds,
    repeats,
    workloadPoints,
    topologyPoints,
    faultPoints,
    estimatedChildren: resources.children,
    workloadRunnable,
    workerCount,
  });
  const startBlocker = scenarioBlocker ?? configurationBlocker
    ?? (!preview || !previewRequest ? "请先生成正式实验矩阵预览。" : null)
    ?? (!previewRunnable ? (v6Preview?.response.blockers.join("；") || previewBlockers.join("；") || "正式实验矩阵包含不可运行项。") : null)
    ?? (workloadPreviewDirty ? "配置已经变化，请重新生成 workload preview 和正式矩阵。" : null);

  useEffect(() => { void loadCatalog(); }, []);
  useEffect(() => { if (datasets.length && !workload.datasetId) setWorkload((current) => ({ ...current, datasetId: datasets[0].dataset_id })); }, [datasets.length, workload.datasetId]);
  useEffect(() => {
    const draft: FormalRunDraftV1 = {
      schema_version: "mbe_v5_formal_run_draft_v1",
      saved_at: new Date().toISOString(),
      selectedMethods, selectedSuite, workerCount, topology, blockProduction, workload, skewPreset, repeats, workloadPoints, topologyPoints, faultPoints, windowReadyWakeup, homePrefetchFast,
      sourcePlan: v6 ? sourcePlan.current : undefined,
    };
    try {
      window.localStorage.setItem(storageKey, JSON.stringify(draft));
      if (v6) window.localStorage.setItem(scenarioStorageKey, JSON.stringify(scenarioDraft));
      setStorageError("");
      setDraftStatus("当前实验配置已自动保存在本机。");
    } catch {
      setStorageError("浏览器未能保存当前草稿。离开前可另存或导出配置。");
    }
  }, [selectedMethods, selectedSuite, workerCount, topology, blockProduction, workload, skewPreset, repeats, workloadPoints, topologyPoints, faultPoints, windowReadyWakeup, homePrefetchFast, storageKey, scenarioStorageKey, scenarioDraft]);
  useEffect(() => {
    if (!storageError || !v6) return;
    const warn = (event: BeforeUnloadEvent) => { event.preventDefault(); event.returnValue = ""; };
    window.addEventListener("beforeunload", warn);
    return () => window.removeEventListener("beforeunload", warn);
  }, [storageError, Boolean(v6)]);
  useEffect(() => {
    storageErrorListener?.(storageError);
  }, [storageErrorListener, storageError]);
  useEffect(() => () => storageErrorListener?.(""), [storageErrorListener]);
  useEffect(() => {
    const template = v6?.initialTemplate;
    if (!template || !catalogReady || loadedTemplate.current === template || (template.kind === "management_method" && !v6?.capabilities)) return;
    loadedTemplate.current = template;
    const revision = formRevision.current;
    void (async () => {
      try {
        if (template.kind !== "draft" && template.kind !== "management_method") {
          const context = buildComposerRequest();
          if (!context) throw new Error("请先为实验选择方法和负载，再载入模板。");
          await checkTemplate(template, context);
        }
        if (revision !== formRevision.current) throw new Error("实验条件已改变，请从编排页面重新载入模板。");
        restoreTemplate(template);
      } catch (caught) {
        setError(errorMessage(caught));
      }
    })();
  }, [catalogReady, v6?.initialTemplate, v6?.capabilities]);
  useEffect(() => {
    const experiment = v6?.initialExperiment;
    if (!experiment || !catalogReady || loadedExperiment.current === experiment) return;
    loadedExperiment.current = experiment;
    try {
      restoreDraftRequest(experiment);
    } catch (caught) {
      setError(errorMessage(caught));
    }
  }, [catalogReady, v6?.initialExperiment]);

  async function loadCatalog() {
    setBusy(true);
    try {
      const [pluginResponse, datasetResponse, profiles] = await Promise.all([
        fetchV5PluginCatalog("real_cluster"),
        fetchV5WorkloadDatasets(),
        v6 ? listV3SavedConfigs("method").catch((caught) => {
          setSavedMethodError(errorMessage(caught));
          return [];
        }) : [],
      ]);
      const availableSaved = profiles.flatMap((profile) => {
        const method = parseSavedV5Method(profile, pluginResponse);
        return method ? [method] : [];
      });
      setSavedMethods(availableSaved);
      setCatalog(pluginResponse);
      setDatasets(datasetResponse);
      // MBE_MV_UIFIX_V1 repair saved drafts whose old or wrong-tab datasets
      // are now hidden, without changing source facts or method selection.
      setWorkload((current) => {
        if (current.mode === "synthetic") return current;
        // Keep the dataset and count in an existing V6 draft even when the source becomes unavailable.
        if (v6 && current.datasetId) return current;
        const registeredDatasets = v6
          ? publishedWorkloadDatasets(datasetResponse, current.mode, true)
          : publishedWorkloadDatasets(datasetResponse, current.mode);
        const visible = registeredDatasets.filter((item) => item.selectable);
        const mappedId = canonicalFormalDatasetId(current.datasetId); // MBE_FW_PICKERFIX_V1_PAGE
        if (mappedId === current.datasetId && visible.some((item) => item.dataset_id === mappedId)) {
          const active = visible.find((item) => item.dataset_id === mappedId)!;
          const repairedCount = chooseDatasetCount(active, current.txCount);
          const repairedFull = current.useFullDataset && active.allow_full_dataset !== false;
          if (repairedCount === current.txCount && repairedFull === current.useFullDataset) return current;
          return { ...current, useFullDataset: repairedFull, txCount: repairedFull ? active.row_count : repairedCount };
        }
        const next = visible.find((item) => item.dataset_id === mappedId) ?? visible[0];
        if (!next) return current;
        const desired = current.mode === "dataset_original" ? "original" : "derived";
        // MBE_HENE_PAGE_DEFAULT_V1: new/migrated Henesys original selections use real prehistory by default.
        const hene = new Set(["hene_20250612_calls_v2","hene_20250824_calls_v2","henesys_20250612_v4","henesys_20250824_v4"]);
        const definition = (current.mode === "dataset_original" && hene.has(next.dataset_id)
          ? (next.variant_definitions ?? []).find((item) => item.variant_mode === "historical_window") : undefined)
          ?? (next.variant_definitions ?? []).find((item) => (item.kind ?? "original") === desired);
        if (!definition) return current;
        const parameters = Object.fromEntries((definition.parameters ?? []).flatMap((field) => field.default === undefined || field.default === null ? [] : [[field.name, field.default]]));
        return { ...current, datasetId: next.dataset_id, variantMode: definition.variant_mode,
          variantParameters: parameters, useFullDataset: false,
          txCount: chooseDatasetCount(next, current.txCount) };
      });
      const categories = new Set(pluginResponse.map((item) => item.category));
      setCatalogError(pluginResponse.length > 0 && defaultV5PluginSelections(pluginResponse).length === categories.size ? "" : "真实集群插件目录不完整。");
      const available = [...V5_BUILTIN_METHODS, ...availableSaved].map((item) => item.method_id);
      // MBE_METATRACK_UI_RETIRE_V1: old external selections also resolve to Full.
      const preferredMethodResolved = ["metatrack_sh_hash", "metatrack_sh_coacc"].includes(preferredMethodId) ? "metatrack_latest" : preferredMethodId;
      if (preferredMethodResolved && available.includes(preferredMethodResolved)) {
        setSelectedMethods([preferredMethodResolved]);
        if (v6) setSelectedSuite("main_experiment");
        preferredConsumed.current = true;
        onPreferredMethodConsumed?.();
      }
      else if (!v6) {
        setSelectedMethods((current) => {
          const filtered = effectiveRunMethodIdsV1(selectedSuite,
            Array.from(new Set(current.map((methodId) => ["metatrack_sh_hash", "metatrack_sh_coacc"].includes(methodId) ? "metatrack_latest" : methodId))))
            .filter((methodId) => available.includes(methodId));
          return filtered.length ? filtered : V5_DEFAULT_METHOD_IDS.filter((methodId) => available.includes(methodId));
        });
      }
      if (preferredMethodId && !preferredConsumed.current) { preferredConsumed.current = true; onPreferredMethodUnavailable?.(preferredMethodId); }
    } catch (caught) {
      setCatalogError(errorMessage(caught));
      setSelectedMethods((current) => current.length ? current : [...V5_DEFAULT_METHOD_IDS]);
    } finally {
      setBusy(false);
    }
  }

  function resetFormalRunDraft() {
    sourcePlan.current = undefined;
    if (v6) setScenarioDraft(defaultExperimentDraft);
    setSelectedMethods([...V5_DEFAULT_METHOD_IDS]);
    setSelectedSuite("comparison_experiment");
    setWorkerCount(4);
    setWindowReadyWakeup(true);
    setHomePrefetchFast(false);
    setTopology({ ...defaultTopology });
    setBlockProduction({ ...defaultBlockProduction });
    setWorkload({ ...cloneDefaultWorkload(), datasetId: datasets[0]?.dataset_id ?? "" });
    setSkewPreset("single_theta");
    setRepeats(1);
    setWorkloadPoints([]);
    setTopologyPoints([]);
    setFaultPoints([]);
    invalidateAll();
    setDraftStatus("已恢复系统默认配置；后续修改仍会自动保存。");
    setMessage("");
    setError("");
  }

  function invalidateAll(workloadChanged = true) {
    setV6Preview(null);
    formRevision.current += 1;
    setPreviewStatus("");
    if (previewStatus) setBusy(false); // old preview response is revision-guarded
    if (workloadChanged) setWorkloadPreviewDirty(true);
    setPreview(null);
    setPreviewRequest(null);
    setMethodCompatibility({});
  }
  function update(fn: () => void) { fn(); invalidateAll(); }
  function updateWorkload(next: WorkloadEditorState) {
    setWorkload(next);
    if (skewPreset === "theta_main") {
      const values = thetaOptionsForDataset(datasets, next.datasetId, next.variantMode);
      if (next.mode === "dataset_derived" && values.length > 1) {
        setSelectedSuite("workload_sensitivity");
        setWorkloadPoints(buildThetaSweepPoints(next.txCount, values));
      } else {
        setSkewPreset("single_theta");
        setWorkloadPoints([]);
      }
    }
    invalidateAll();
  }
  function selectSkewPreset(next: SkewExperimentPreset) {
    if (next === "theta_main") {
      const values = thetaOptionsForDataset(datasets, workload.datasetId, workload.variantMode);
      if (values.length < 2) { setError("当前真实派生负载没有可展开的 target_theta 扫描点。"); return; }
      setSkewPreset(next);
      setSelectedSuite("workload_sensitivity");
      setWorkloadPoints(buildThetaSweepPoints(workload.txCount, values));
      const visible = selectedMethods.filter((methodId) => methodDefinition(methodId)?.comparisonVisible);
      setSelectedMethods(visible.length ? visible : [...V5_DEFAULT_METHOD_IDS]);
    } else {
      setSkewPreset(next);
      if (selectedSuite === "workload_sensitivity") {
        setSelectedSuite("comparison_experiment");
        setWorkloadPoints([]);
        const visible = selectedMethods.filter((methodId) => methodDefinition(methodId)?.comparisonVisible);
        setSelectedMethods(visible.length ? visible : [...V5_DEFAULT_METHOD_IDS]);
      }
    }
    invalidateAll();
  }

  function selectSuite(suite: V5FormalSuite) {
    if (v6 && suite === selectedSuite) return;
    if (suite !== "workload_sensitivity" && skewPreset === "theta_main") setSkewPreset("single_theta");
    setSelectedSuite(suite);
    if (suite === "workload_sensitivity" && workloadPoints.length < 2) {
      const base = defaultWorkloadPoint(workload);
      const second = { ...base, tx_count: Math.max(1, Math.round(base.tx_count * 1.5)) };
      if (typeof base.target_alpha === "number") second.target_alpha = snapAlpha(base.target_alpha + 0.2);
      if (typeof base.target_theta === "number") second.target_theta = Math.min(1.2, Math.round((base.target_theta + 0.2) * 10) / 10);
      setWorkloadPoints([base, second]);
    }
    if (suite === "topology_scaling") {
      setTopologyPoints(workerScalingTopologyPoints(topology));
    }
    if (suite === "fault_recovery_experiment" && faultPoints.length < 2) {
      setFaultPoints([{ mode: "disabled" }, { mode: "delay_only", delay_ms: 5 }]);
    }
    if (suite === "ablation_experiment") {
      setSelectedMethods([...BATCH_SI_ABLATION_METHOD_IDS]);
    } else if (suite === "main_experiment") {
      const currentMain = selectedMethods.find((methodId) => methodDefinition(methodId)?.mainVisible);
      setSelectedMethods([currentMain ?? "hash_batch_si"]);
    } else if (suite === "fault_recovery_experiment") {
      const current = selectedMethods.find((methodId) => methodDefinition(methodId)?.comparisonVisible);
      setSelectedMethods([current ?? "hash_batch_si"]);
    } else if (suite === "topology_scaling") {
      setSelectedMethods([...BATCH_SI_WORKER_SCALING_METHOD_IDS]);
    } else {
      const visible = selectedMethods.filter((methodId) => methodDefinition(methodId)?.comparisonVisible);
      setSelectedMethods(visible.length ? visible : [...V5_DEFAULT_METHOD_IDS]);
    }
    invalidateAll();
  }

  // MBE_MT_NOCAP_SOLO_V1: selecting a NoCap card replaces the method selection,
  // so one click never starts the two NoCap variants together.
  function toggleNoCapSoloV1(methodId: string) {
    setSelectedMethods((current) => current.length === 1 && current[0] === methodId ? [] : [methodId]);
    invalidateAll();
  }

  function toggleMethodSelection(methodId: string) {
    const mode = FORMAL_SUITE_DEFINITIONS.find((item) => item.id === selectedSuite)?.methodMode ?? "multiple";
    if (mode === "single") {
      setSelectedMethods([methodId]);
    } else if (mode === "ablation") {
      const fullMethodId = frozenSelected(selectedMethods) || methodId.startsWith("mtf_") ? "mtf_full10" : selectedMethods.some((item) => item === "metatrack_latest" || item.startsWith("metatrack_ab_")) ? "metatrack_latest" : "hash_batch_si";
      if (methodId === fullMethodId) return;
      setSelectedMethods((current) => {
        const next = toggle(methodId, current);
        return next.includes(fullMethodId) ? next : [fullMethodId, ...next];
      });
    } else if (v6) {
      setSelectedMethods((current) => toggle(methodId, current));
    } else {
      setSelectedMethods((current) => toggle(methodId, [...effectiveRunMethodIdsV1(selectedSuite, current), ...current.filter((id) => additionalMethods.some(({ method_id }) => method_id === id))]));
    }
    invalidateAll();
  }

  function currentWorkloadSource(): V5WorkloadSourceSpec | null {
    const seed = seeds[0];
    if (!globalThis.Number.isInteger(seed)) return null;
    if (workload.replayMode === "fixed_rate" && (!globalThis.Number.isInteger(workload.targetSubmissionTPS) || workload.targetSubmissionTPS < 1 || workload.targetSubmissionTPS > 1_000_000)) return null;
    const targetSubmissionTPS = workload.replayMode === "fixed_rate" ? workload.targetSubmissionTPS : null;
    if (workload.mode === "synthetic") {
      return { source_type: "synthetic", plugin_id: "deterministic_signed_synthetic", requested_tx_count: workload.txCount, seed, selection_mode: "contiguous_window", replay_mode: workload.replayMode, target_submission_tps: targetSubmissionTPS };
    }
    const dataset = datasets.find((item) => item.dataset_id === workload.datasetId);
    if (!dataset?.selectable) return null;
    if (!Number.isSafeInteger(dataset.row_count) || dataset.row_count <= 0) return null;
    if (workload.useFullDataset) {
      if (dataset.allow_full_dataset === false) return null;
    } else if (!validDatasetCounts(dataset).includes(workload.txCount)) return null;
    const definitions = dataset.variant_definitions ?? [];
    const expectedKind = workload.mode === "dataset_derived" ? "derived" : "original";
    const frozenOriginal = frozenRuntime && workload.mode === "dataset_original";
    const definition = frozenOriginal
      ? definitions.find((item) => item.variant_mode === "original_window")
      : definitions.find((item) => item.variant_mode === workload.variantMode)
        ?? (v6 && workload.variantMode ? undefined : definitions.find((item) => (item.kind ?? "original") === expectedKind));
    if (!definition) return null;
    const variantParameters = frozenOriginal ? {} : { ...workload.variantParameters };
    const targetAlpha = typeof variantParameters.target_alpha === "number" ? variantParameters.target_alpha : undefined;
    const skewAxis = typeof variantParameters.skew_axis === "string" ? variantParameters.skew_axis : undefined;
    return {
      source_type: "dataset",
      plugin_id: "canonical_trace_replay",
      dataset_id: dataset.dataset_id,
      variant_mode: definition.variant_mode,
      requested_tx_count: workload.useFullDataset ? dataset.row_count : workload.txCount,
      use_full_dataset: workload.useFullDataset,
      seed,
      selection_mode: definition.selection_mode ?? "contiguous_window",
      replay_mode: workload.replayMode,
      target_submission_tps: targetSubmissionTPS,
      skew_axis: skewAxis,
      target_alpha: targetAlpha,
      variant_parameters: variantParameters,
      source_sha256: dataset.source_sha256,
    };
  }

  function methodSpec(
  method: V5FormalMethod,
  source: V5WorkloadSourceSpec,
): V5ExperimentSpec {
  const base: V5ExperimentSpec = {
    name: "v5_formal_real_cluster",
    execution_backend: "real_cluster",
    plugin_selections: defaultV5PluginSelections(catalog),
    topology,
    tx_count: source.requested_tx_count,
    seed: source.seed,
    workload_source: source,
    duration_ms: 3_600_000,
    fault_policy: {
      mode: "disabled",
    },
    requested_metrics: [],
  };

  const spec = applyV5MethodSelections(base, method, catalog);

  return {
    ...spec,
    plugin_selections: patchWorkerSelections(
      patchBlockProducerSelections(
        patchWorkloadSelections(
          spec.plugin_selections,
          source,
        ),
        blockProduction,
      ),
      workerCount,
    ),
  };
}

  function patchWorkloadSelections(selections: V5PluginSelection[], source: V5WorkloadSourceSpec): V5PluginSelection[] {
    return selections.map((selection) => {
      if (selection.category !== "workload") return selection;
      if (source?.source_type === "dataset") return { ...selection, plugin_id: "canonical_trace_replay", config: {} };
      return { ...selection, plugin_id: "deterministic_signed_synthetic", config: { ...selection.config, cross_shard_ratio: workload.crossShardRatio, timeout_every: workload.timeoutEnabled ? workload.timeoutEvery : 0 } };
    });
  }

  function patchBlockProducerSelections(selections: V5PluginSelection[], production: BlockProduction): V5PluginSelection[] {
    return selections.map((selection) => {
      if (selection.category !== "block_producer") return selection;
      return { ...selection, config: { ...selection.config, block_size: production.block_size, interval_ms: production.block_interval_ms } };
    });
  }

  function patchWorkerSelections(selections: V5PluginSelection[], workers: number): V5PluginSelection[] {
    return selections.map((selection) => {
      if (selection.category !== "block_executor") return selection;
      return { ...selection, config: { ...selection.config, worker_count: selection.plugin_id === "serial_block_executor" ? 1 : workers } };
    });
  }

  function buildRequest(): V5FormalRunRequest | null {
    const source = currentWorkloadSource();
    if (!source) return null;
    const previous = sourcePlan.current;
    const defaults = previous?.base_spec ?? {
      name: "v5_formal_real_cluster", duration_ms: 3_600_000, fault_policy: { mode: "disabled" }, requested_metrics: [],
    };
    const workloadSelections = patchWorkloadSelections(
      previous?.base_spec.plugin_selections ?? defaultV5PluginSelections(catalog), source,
    );
    const restoredProduction = previous && readBlockProduction(previous.base_spec.plugin_selections);
    const keepImplicitSyntheticSource = Boolean(previous && previous.base_spec.workload_source == null
      && source.source_type === "synthetic" && source.replay_mode === "max_throughput");
    const keepRestoredProducer = restoredProduction?.block_size === blockProduction.block_size
      && restoredProduction.block_interval_ms === blockProduction.block_interval_ms;
    const base_spec: V5ExperimentSpec = {
      ...defaults,
      execution_backend: "real_cluster",
      plugin_selections: keepRestoredProducer ? workloadSelections : patchBlockProducerSelections(workloadSelections, blockProduction),
      topology,
      tx_count: source.requested_tx_count,
      seed: keepImplicitSyntheticSource ? previous?.base_spec.seed ?? source.seed : source.seed,
      workload_source: keepImplicitSyntheticSource ? previous?.base_spec.workload_source : source,
    };
    const e2e = new URLSearchParams(window.location.search).get("e2e") === "1";
    const metatwine_runtime = frozenRuntime ? { window_ready_wakeup: windowReadyWakeup, home_prefetch_fast: homePrefetchFast } : undefined;
    return { execution_backend: "real_cluster", plan: {
      ...previous, name: previous?.name ?? "v5_formal_real_cluster",
      source_label: previous?.source_label ?? (e2e ? "e2e" : "user"), tags: previous?.tags ?? (e2e ? ["e2e"] : []),
      base_spec, suites: [selectedSuite], methods: selected, seeds, repeats, worker_count: workerCount,
      workload_points: cleanWorkloadPoints(workloadPoints), topology_points: topologyPoints, fault_points: faultPoints, metatwine_runtime,
    } };
  }

  function buildComposerRequest(): V6ExperimentRequest | null {
    if (!v6 || !catalogReady || !selected.length || (scenarioDraft.axes.length > 0 && !v6ScanPoints)) return null;
    const request = buildRequest();
    return request ? buildV6Experiment(request, scenarioDraft, v6.capabilities, v6.projectId) : null;
  }

  function restoreTemplate(template: WorkspaceTemplate) {
    if (template.kind === "topology") {
      update(() => setTopology(template.payload as Topology));
      return;
    }
    if (template.kind === "scenario") {
      const scenario = template.payload as V6Scenario;
      if ((scenario.management || scenario.events.some(({ type }) => type === "management_rotation")) && scenarioDraft.researchObject !== "management_committee") {
        throw new Error("请切换为管理委员会研究，再载入带管理域的场景。");
      }
      updateScenario({ ...scenarioDraft, scenario: { events: scenario.events, management: scenario.management ?? defaultExperimentDraft.scenario.management } });
      return;
    }
    if (template.kind === "management_method") {
      const method = template.payload.method as ManagementMethodConfiguration | undefined;
      const policy = typeof template.payload.member_selection_policy === "string" ? template.payload.member_selection_policy : undefined;
      let selection: ManagementSelection;
      if (method && v6?.capabilities?.management_methods?.some(({ id }) => id === method.id)) selection = { method };
      else if (policy && v6?.capabilities?.management_policies?.some(({ id }) => id === policy)) selection = { policy };
      else throw new Error("当前后端没有注册模板中的管理方法。");
      updateScenario(selectManagementMethod({ ...scenarioDraft, researchObject: "management_committee" }, selection, v6?.capabilities?.default_management_research));
      return;
    }
    restoreDraftRequest(template.payload as V6ExperimentRequest);
  }

  function restoreDraftRequest(payload: V6ExperimentRequest) {
    const plan = payload.experiment?.plan;
    if (payload.schema_version !== "mbe_experiment_v6" || !plan?.base_spec || plan.suites.length !== 1 || payload.experiment.execution_backend !== "real_cluster") {
      throw new Error("实验编排支持载入单一实验类型的 V6 真实集群草稿。");
    }
    const base = plan.base_spec;
    const source = base.workload_source;
    const dataset = datasets.find(({ dataset_id }) => dataset_id === source?.dataset_id);
    const variant = dataset?.variant_definitions?.find(({ variant_mode }) => variant_mode === source?.variant_mode);
    if (source?.source_type === "dataset" && !variant) throw new Error("草稿所用数据集或负载变体当前不可用，无法恢复。");
    const workloadConfig = base.plugin_selections.find(({ category }) => category === "workload")?.config;
    const timeoutEvery = finiteNumber(workloadConfig?.timeout_every, 0);
    sourcePlan.current = plan;
    setSelectedSuite(plan.suites[0]);
    setSelectedMethods(plan.methods.map(({ method_id }) => method_id));
    setWorkerCount(plan.worker_count ?? 4);
    setTopology(base.topology);
    setRepeats(plan.repeats);
    setBlockProduction(readBlockProduction(base.plugin_selections));
    setWorkload({
      ...cloneDefaultWorkload(),
      mode: source?.source_type !== "dataset" ? "synthetic" : variant?.kind === "derived" ? "dataset_derived" : "dataset_original",
      datasetId: dataset?.dataset_id ?? datasets[0]?.dataset_id ?? "",
      variantMode: source?.variant_mode ?? "",
      variantParameters: source?.variant_parameters ?? {},
      txCount: source?.requested_tx_count ?? base.tx_count,
      useFullDataset: Boolean(source?.use_full_dataset),
      seedText: plan.seeds.join(","),
      replayMode: source?.replay_mode ?? "max_throughput",
      targetSubmissionTPS: source?.target_submission_tps ?? defaultWorkload.targetSubmissionTPS,
      targetAlpha: source?.target_alpha ?? defaultWorkload.targetAlpha,
      skewAxis: source?.skew_axis ?? defaultWorkload.skewAxis,
      crossShardRatio: finiteNumber(workloadConfig?.cross_shard_ratio, 0),
      timeoutEvery,
      timeoutEnabled: timeoutEvery > 0,
    });
    setWorkloadPoints(readWorkloadPoints(plan.workload_points));
    setTopologyPoints(readTopologyPoints(plan.topology_points));
    setFaultPoints(readFaultPoints(plan.fault_points));
    setSkewPreset("single_theta");
    setWindowReadyWakeup(plan.metatwine_runtime?.window_ready_wakeup ?? false);
    setHomePrefetchFast(plan.metatwine_runtime?.home_prefetch_fast ?? false);
    setScenarioDraft({
      name: plan.name,
      researchObject: payload.research_object,
      scenario: { events: payload.scenario?.events ?? [], management: payload.scenario?.management ?? defaultExperimentDraft.scenario.management },
      scanMode: payload.scan?.mode ?? "cartesian",
      scanOrder: payload.scan?.order ?? "sequential",
      axes: payload.scan?.axes.map(({ parameter, values }) => ({ parameter, text: values.join(", ") })) ?? [],
    });
    invalidateAll();
    setError("");
  }

  function workloadPreviewInput(source: V5WorkloadSourceSpec): V5WorkloadSourceSpec {
    const policy = v6?.capabilities?.scan_parameters.find(({ id }) => id === alphaScanParameter)?.base_window_policy;
    if (policy && scansAlpha && source.source_type === "dataset" && source.selection_mode === "contiguous_window"
      && ["contract_zipf", "key_zipf"].includes(source.variant_mode ?? "")) {
      return { ...source, variant_parameters: { ...source.variant_parameters, base_window_policy: policy } };
    }
    return source;
  }

  async function previewWorkload() {
    const revision = formRevision.current; // MBE_FW_PICKERFIX_V1_PREVIEW_RACE
    setPreviewStatus("正在检查真实负载窗口；大型数据集可能需要扫描，请勿重复点击。");
    const source = currentWorkloadSource();
    if (!source) { setWorkloadPreviewError("workload_source 无法构造，请检查数据集可用性和 seed。"); return; }
    setBusy(true);
    try {
      const response = await previewV5Workload(workloadPreviewInput(source));
      if (revision !== formRevision.current) return;
      setWorkloadPreview(response);
      setWorkloadPreviewError("");
      setWorkloadPreviewDirty(Boolean(response.blockers.length));
      setV6Preview(null);
      setPreview(null);
      setPreviewRequest(null);
    } catch (caught) {
      if (revision !== formRevision.current) return;
      setWorkloadPreview(null);
      setWorkloadPreviewError(errorMessage(caught));
      setWorkloadPreviewDirty(true);
    } finally {
      if (revision === formRevision.current) { setBusy(false); setPreviewStatus(""); }
    }
  }

  function updateScenario(draft: ExperimentDraft) {
    setScenarioDraft(draft);
    invalidateAll(scansAlpha !== draft.axes.some(({ parameter }) => parameter === alphaScanParameter));
  }

  async function previewMatrix() {
    if (scenarioBlocker) { setError(scenarioBlocker); return; }
    const revision = formRevision.current; // MBE_FW_PICKERFIX_V1_MATRIX_RACE
    setPreviewStatus("正在预检负载和实验矩阵；大型数据集可能耗时较长。");
    const request = buildRequest();
    const source = currentWorkloadSource();
    let localWorkloadRunnable = workloadRunnable;
    if (source && (!workloadPreview || workloadPreviewDirty || workloadPreviewError)) {
      setBusy(true);
      try {
        const nextPreview = await previewV5Workload(workloadPreviewInput(source));
        if (revision !== formRevision.current) return;
        setWorkloadPreview(nextPreview);
        setWorkloadPreviewError("");
        setWorkloadPreviewDirty(Boolean(nextPreview.blockers.length));
        localWorkloadRunnable = !nextPreview.blockers.length;
      } catch (caught) {
        if (revision !== formRevision.current) return;
        setWorkloadPreview(null);
        setWorkloadPreviewError(errorMessage(caught));
        setWorkloadPreviewDirty(true);
        localWorkloadRunnable = false;
      } finally {
        if (revision === formRevision.current) setBusy(false);
      }
    }
    const form = formError({ catalogReady, selected, selectedSuite, topology, blockProduction, source, seeds, repeats, workloadPoints, topologyPoints, faultPoints, estimatedChildren: resources.children, workloadRunnable: localWorkloadRunnable, workerCount });
    if (!request || form) { setError(form ?? "无法构造 Formal RunGroup 请求。"); setPreviewStatus(""); return; }
    setBusy(true);
    try {
      if (!v6) {
        const compatibility = Object.fromEntries(await Promise.all(selected.map(async (method) => {
          const spec = methodSpec(method, request.plan.base_spec.workload_source ?? currentWorkloadSource()!);
          return [method.method_id, await validateV5ExperimentSpec(spec)] as const;
        })));
        if (revision !== formRevision.current) return;
        setMethodCompatibility(compatibility);
      }
      const v6Request = v6 ? buildV6Experiment(request, scenarioDraft, v6.capabilities, v6.projectId) : null;
      const v6Response = v6Request ? await previewV6Experiment(v6Request) : null;
      const response = v6Response ?? await previewV5FormalRun(request);
      if (revision !== formRevision.current) return;
      setV6Preview(v6Request && v6Response ? { request: v6Request, response: v6Response } : null);
      setPreview(response);
      setPreviewRequest(request);
      setError("");
    } catch (caught) {
      if (revision !== formRevision.current) return;
      setPreview(null);
      setPreviewRequest(null);
      setError(errorMessage(caught));
    } finally {
      if (revision === formRevision.current) { setBusy(false); setPreviewStatus(""); }
    }
  }

  async function startGroup() {
    if (!previewRequest || !previewRunnable || workloadPreviewDirty || scenarioBlocker) { setError("配置已变化，请重新预览。"); return; }
    // MBE_MT_METHODSEL_V1: never launch a frozen preview with extra/hidden methods.
    const planIds = previewRequest.plan.methods.map((method) => method.method_id);
    const currentIds = selected.map((method) => method.method_id);
    if (planIds.length !== currentIds.length || planIds.some((id, index) => id !== currentIds[index])) {
      setError("方法选择与矩阵预览不一致，请重新预览；已阻止隐藏方法被执行。");
      return;
    }
    setBusy(true);
    try {
      const group = v6Preview
        ? await createV6Experiment(v6Preview.request, v6Preview.response.preview_digest)
        : await createV5FormalRunGroup(previewRequest);
      setGroupId(group.run_group_id);
      window.localStorage.setItem(recentGroupKey, group.run_group_id);
      v6?.onStart(group.run_group_id);
      setMessage(`RunGroup 已启动：${group.run_group_id}`);
      setError("");
    } catch (caught) { setError(errorMessage(caught)); } finally { setBusy(false); }
  }

  const legacyOverview = <>
    <article className="overview-hero wide">
      <p className="eyebrow">{v6 ? "MBE V6" : "V5 Formal RunGroup"}</p>
      <h2>{v6 ? "编排正式实验" : "运行正式实验"}</h2>
      <p>{v6 ? "选择研究对象并定义对照条件。预检通过后，运行中心会跟踪各子实验的执行和证据。" : "负载来源进入 immutable Child ExperimentSpec。数据集 preview 和 Formal Matrix preview 都必须随配置变化重新生成。"}</p>
      <div className="button-row">
        <span className="muted" data-testid="v5-run-draft-status">{draftStatus}</span>
        <button type="button" className="ghost-button" data-testid="v5-reset-run-draft" onClick={resetFormalRunDraft}>恢复系统默认配置</button>
      </div>
      {catalogError && <p className="file-error">{catalogError}</p>}
      {message && <p className="notice">{message}</p>}
      {error && <p className="file-error">{error}</p>}
      <CurrentMethods suite={selectedSuite} methods={selected} preferredMethodId={preferredMethodId} workerCount={workerCount} childCount={resources.children} />
    </article>
  </>;

  const suiteSelection = <>
    <article className="final-card wide">
      <h3>{v6 ? "实验类型" : "① 选择实验类型"}</h3>
      <div className="formal-suite-grid">{FORMAL_SUITE_DEFINITIONS.map((suite) => {
        const checked = selectedSuite === suite.id;
        return <button type="button" key={suite.id} data-testid={`v5-suite-${suite.id}`} aria-pressed={checked} className={`experiment-choice-card ${checked ? "selected" : ""}`} onClick={() => selectSuite(suite.id)}>
          <input className="compatibility-checkbox" type="checkbox" aria-label={`${suite.title} ${suite.id}`} defaultChecked={checked} onClick={(event) => event.stopPropagation()} onChange={(event) => { if (event.target.checked) selectSuite(suite.id); }} />
          <span className="choice-check">{checked ? "✓" : ""}</span><strong>{suite.title}</strong><small>{suite.description}</small>
        </button>;
      })}</div>
    </article>
  </>;

  const methodSelection = <>
    <article className="final-card wide">
      <div className="section-heading"><div><h3>{v6 ? "系统方案与实验方法" : "② 选择实验对象"}</h3><p className="muted">{FORMAL_SUITE_DEFINITIONS.find((item) => item.id === selectedSuite)?.description}</p></div></div>
      {v6 && <div className="mbe-composer-toolbar">
        <label><span>实验类型</span><select value={selectedSuite} onChange={(event) => selectSuite(event.target.value as V5FormalSuite)}>
          {FORMAL_SUITE_DEFINITIONS.map((suite) => <option key={suite.id} value={suite.id}>{suite.title}</option>)}
        </select></label>
        <label><span>搜索方法</span><input type="search" value={methodQuery} placeholder="名称、方法 ID 或机制" onChange={(event) => setMethodQuery(event.target.value)} /></label>
        <div className="button-row" role="group" aria-label="方法显示方式">
          <button type="button" className="ghost-button" aria-pressed={methodView === "cards"} onClick={() => setMethodView("cards")}>分组卡片</button>
          <button type="button" className="ghost-button" aria-pressed={methodView === "table"} onClick={() => setMethodView("table")}>兼容方法目录</button>
        </div>
      </div>}
      {/* MBE_MT_LANE_UI_SINGLE_V4: single-method controls, NEVER select all three together. */}
      <div className="final-card" data-testid="v5-lane-final-panel">
        <div className="section-heading"><div><h4>双轨终轮 · 三组独立实验</h4><p className="muted">仅选择一个方法；上一组运行完成并退出后，才能启动下一组。非论文正式消融。</p></div></div>
        <div className="button-row compact-actions">
          {([
            ["metatrack_latest", "① Full（冻结基准）"],
            ["metatrack_lane_same8", "② 同序统一Ready（8 Worker）"],
            ["metatrack_lane_inherit", "③ 有界跨轨继承（8 Worker）"],
          ] as const).map(([id, label]) => <button key={id} type="button" data-testid={`v5-lane-only-${id}`} className={`ghost-button ${selectedSuite === "comparison_experiment" && selectedMethods.length === 1 && selectedMethods[0] === id ? "selected" : ""}`} aria-pressed={selectedSuite === "comparison_experiment" && selectedMethods.length === 1 && selectedMethods[0] === id} onClick={() => {
            selectSuite("comparison_experiment");
            update(() => setSelectedMethods([id]));
          }}>{label}</button>)}
        </div>
      </div>
      {selectedSuite === "comparison_experiment" && <div className="button-row compact-actions"><button type="button" className="ghost-button" onClick={() => update(() => setSelectedMethods(["hash_serial", "hash_aria", "hash_block_stm", "hash_groundhog", "hash_batch_si"]))}>论文五方法</button><button type="button" className="ghost-button" onClick={() => update(() => setSelectedMethods(["metatrack_latest"]))}>MetaTrack 对照组</button>{/* MBE_METATRACK_UI_RETIRE_V1: obsolete four-routing preset removed; Full and official ablation suites unaffected. */}</div>}
      {selectedSuite === "ablation_experiment" && <div className="ablation-target-grid" data-testid="v5-ablation-targets"><button type="button" className={`experiment-choice-card ${selectedMethods.some((item) => item === "metatrack_latest" || item.startsWith("metatrack_ab_")) || frozenSelected(selectedMethods) ? "" : "selected"}`} aria-pressed={!selectedMethods.some((item) => item === "metatrack_latest" || item.startsWith("metatrack_ab_")) && !frozenSelected(selectedMethods)} onClick={() => update(() => setSelectedMethods([...BATCH_SI_ABLATION_METHOD_IDS]))}><span className="choice-check">{!selectedMethods.some((item) => item === "metatrack_latest" || item.startsWith("metatrack_ab_")) && !frozenSelected(selectedMethods) ? "✓" : ""}</span><strong>Batch-SI</strong><small>已注册完整版本与四个针对性消融。</small></button><button type="button" className={`experiment-choice-card ${selectedMethods.some((item) => item === "metatrack_latest" || item.startsWith("metatrack_ab_")) ? "selected" : ""}`} aria-pressed={selectedMethods.some((item) => item === "metatrack_latest" || item.startsWith("metatrack_ab_"))} onClick={() => update(() => setSelectedMethods([...METATRACK_ABLATION_METHOD_IDS]))}><span className="choice-check">{selectedMethods.some((item) => item === "metatrack_latest" || item.startsWith("metatrack_ab_")) ? "✓" : ""}</span><strong>MetaTrack 旧消融</strong><small>保留历史方法与结果兼容。</small></button><button type="button" className={`experiment-choice-card ${frozenSelected(selectedMethods) ? "selected" : ""}`} aria-pressed={frozenSelected(selectedMethods)} onClick={() => update(() => { setSelectedMethods([...MT_FROZEN_ABLATION_METHOD_IDS]); setTopology({ nodes: 8, shards: 2, validators_per_shard: 4 }); setBlockProduction({ block_size: 1000, block_interval_ms: 100 }); setWorkerCount(8); setWorkload((w) => ({...w, mode: "dataset_original", variantMode: "original_window", variantParameters: {}, txCount: 10000, useFullDataset: false, replayMode: "max_throughput", seedText: "11"})); })}><span className="choice-check">{frozenSelected(selectedMethods) ? "✓" : ""}</span><strong>最新 MetaTwine（冻结10K）</strong><small>Full、三个单消融与 AllBasic；保留旧方法与历史归档。</small></button></div>}
      {(!v6 || methodView === "cards") && <div className="formal-method-groups">
        {(["stateful", "batch_si", "stateless", "metatrack"] as const).map((family) => {
          const definitions = FORMAL_METHOD_DEFINITIONS.filter((definition) => definition.family === family && (selectedSuite === "ablation_experiment" ? definition.ablationTarget === (frozenSelected(selectedMethods) ? "metatrack_frozen" : selectedMethods.some((item) => item === "metatrack_latest" || item.startsWith("metatrack_ab_")) ? "metatrack" : "batch_si") : selectedSuite === "main_experiment" ? definition.mainVisible : definition.comparisonVisible));
          if (!definitions.length) return null;
          const familyTitle = family === "stateful" ? "有状态执行方法" : family === "batch_si" ? (selectedSuite === "ablation_experiment" ? "Batch-SI 消融变体" : "Batch-SI") : family === "stateless" ? "无状态执行方法" : (selectedSuite === "ablation_experiment" ? "MetaTrack 消融变体" : "MetaTrack 方法");
          return <section key={family} className="method-family"><h4>{familyTitle}</h4><div className="selectable-card-grid">{definitions.map((definition) => {
            const method = methods.find((item) => item.method_id === definition.methodId);
            if (!method || (v6 && !queryMethod(method))) return null;
            const checked = selected.some((item) => item.method_id === method.method_id);
            const forced = selectedSuite === "ablation_experiment" && definition.isFullVariant;
            return <button type="button" key={method.method_id} data-testid={`v5-run-method-${method.method_id}`} aria-pressed={checked} className={`method-choice-card ${checked ? "selected" : ""}`} onClick={() => ["metatrack_nocap_full", "metatrack_nocap_online"].includes(method.method_id) ? toggleNoCapSoloV1(method.method_id) : toggleMethodSelection(method.method_id)} disabled={forced}>
              <input className="compatibility-checkbox" type="checkbox" aria-label={`${definition.title} ${method.method_id}`} checked={checked} disabled={forced} onClick={(event) => event.stopPropagation()} onChange={() => ["metatrack_nocap_full", "metatrack_nocap_online"].includes(method.method_id) ? toggleNoCapSoloV1(method.method_id) : toggleMethodSelection(method.method_id)} />
              <span className="choice-check">{checked ? "✓" : ""}</span><strong>{definition.title}</strong><small>{definition.description}</small>{forced && <em>完整版本（强制对照）</em>}
            </button>;
          })}</div></section>;
        })}
      </div>}
      {v6 && methodView === "table" && <div className="table-wrap mbe-composer-method-table"><table aria-label="兼容方法目录">
        <thead><tr><th>选择</th><th>执行方法</th><th>方法类别</th><th>本实验类型</th></tr></thead>
        <tbody>{methods.filter(queryMethod).map((method) => {
          const definition = methodDefinition(method.method_id);
          const eligible = !definition || selectedSuite === "ablation_experiment" && Boolean(definition.ablationTarget)
            || selectedSuite !== "ablation_experiment" && (selectedSuite === "main_experiment" ? definition.mainVisible : definition.comparisonVisible);
          const checked = selected.some(({ method_id }) => method_id === method.method_id);
          const required = selectedSuite === "ablation_experiment" && Boolean(checked && definition?.isFullVariant);
          return <tr key={method.method_id}>
            <td><input type="checkbox" aria-label={`${method.display_name} ${method.method_id}`} checked={checked} disabled={!eligible || required} onChange={() => {
              if (["metatrack_nocap_full", "metatrack_nocap_online"].includes(method.method_id)) toggleNoCapSoloV1(method.method_id);
              else toggleMethodSelection(method.method_id);
            }} /></td>
            <td><strong>{method.display_name}</strong><small>{method.method_id}</small>{definition?.description && <small>{definition.description}</small>}</td>
            <td>{method.role ?? "登记方法"}</td><td>{required ? "必选对照" : eligible ? "可选 · 待预检" : "本类型未开放"}</td>
          </tr>;
        })}</tbody>
      </table>{!methods.some(queryMethod) && <p className="muted">没有匹配的方法。</p>}</div>}
      {methodView === "cards" && additionalMethods.filter(queryMethod).length > 0 && <details className="v6-scan" open={methodQuery.trim() ? true : undefined}>
        <summary>已保存的方法与其他注册方法</summary>
        <div className="v6-field-grid">{additionalMethods.filter(queryMethod).map((method) => <label key={method.method_id}>
          <span>{method.display_name}</span><input type="checkbox" checked={selectedMethods.includes(method.method_id)} onChange={() => toggleMethodSelection(method.method_id)} />
        </label>)}</div>
      </details>}
      {savedMethodError && <p className="file-error" role="alert">无法载入已保存的方法。{savedMethodError}</p>}
      {!selected.length && <p className="file-error">尚未选择执行方法。</p>}
      {selectedSuite === "ablation_experiment" && <p className="notice">{frozenSelected(selectedMethods) ? "最新 MetaTwine 冻结10K：Full、三个单消融及 AllBasic（WakeOn）；WakeOff 仅供单独基础参考，不能归因于三个机制。" : selectedMethods.some((item) => item === "metatrack_latest" || item.startsWith("metatrack_ab_")) ? "完整 MetaTrack 始终作为主方法；三项主对照为去依赖感知增量执行分片、去本地 exact 状态供应与预取、去临界宽度共识窗口。当前状态对照仍保留版本生存期和可靠写回机制，不代表完整移除状态供应；双轨仍作为 Full 内部优化，历史双轨方法可用于单独诊断。" : "完整 Batch-SI 始终作为主方法；消融变体只复用 Batch-SI 自己的实现，不调用其他方案算法代码。"}</p>}
      {groundhogSelected && <p className="notice" data-testid="v5-groundhog-topology-notice">Groundhog 使用当前选择的节点数、分片数和每片验证节点数。核心复现要求跨片交易比例为 0；多分片时，各分片独立运行 Groundhog。</p>}
    </article>
  </>;

  const runtimeOptions = <>
    {frozenRuntime && <article className="final-card wide">
      <h3>MetaTwine 运行优化</h3>
      <label><input type="checkbox" checked={windowReadyWakeup} onChange={(event) => update(() => setWindowReadyWakeup(event.target.checked))} /> 完整投影到齐后唤醒提案（Full、NoM1、NoM3）</label>
      <label><input type="checkbox" checked={homePrefetchFast} onChange={(event) => update(() => setHomePrefetchFast(event.target.checked))} /> Home 批量预取快路径（实验性，Full、NoM1、NoM2）</label>
    </article>}
  </>;

  const workloadSource = <>
    <WorkloadSourceEditor state={workload} datasets={datasets} onChange={updateWorkload} requireOriginalWindow={frozenRuntime} includeRegisteredZipf={Boolean(v6)} />
    {workload.mode === "dataset_derived" && thetaOptions.length > 1 && <article className="final-card wide" data-testid="v5-skew-main-preset-panel">
      <div className="section-heading"><div><h3>真实派生/重构负载 · 实验预设</h3><p className="muted">偏斜度主实验直接使用数据集 manifest 已注册的 target_theta 档位，不生成或插值不存在的负载。</p></div></div>
      <div className="experiment-condition-grid">
        <label><span>实验预设</span><select data-testid="v5-skew-experiment-preset" value={skewPreset} onChange={(event) => selectSkewPreset(event.target.value as SkewExperimentPreset)}><option value="single_theta">单偏斜度实验</option><option value="theta_main">偏斜度主实验（θ={thetaOptions[0].toFixed(1)}–{thetaOptions[thetaOptions.length - 1].toFixed(1)}，共 {thetaOptions.length} 点）</option></select></label>
        {thetaMainActive && <><div className="readonly-field"><span>每个偏斜度交易规模</span><strong>{compactCount(workload.txCount)}</strong></div><div className="readonly-field"><span>偏斜度点数</span><strong>{thetaOptions.length}</strong></div><div className="readonly-field"><span>单方法总交易量</span><strong>{compactCount(thetaMainTransactionsPerMethod)}</strong></div></>}
      </div>
      {thetaMainActive && <p className="notice" data-testid="v5-skew-main-summary">已自动切换到负载敏感性实验并生成 {thetaOptions.length} 个独立 child 点：{thetaOptions.map((value) => `θ=${value.toFixed(1)}`).join("、")}。当前“交易规模”按每个 θ 解释；正式矩阵不会把这些点拼成一个大 trace。</p>}
    </article>}
  </>;

  const blockSettings = <>
    <article className="final-card wide">
      <h3>Block Production</h3>
      <div className="experiment-condition-grid">
        <NumericInput label="Transactions per block" aria="block size" value={blockProduction.block_size} min={10} max={5000} step={10} onChange={(value) => update(() => setBlockProduction({ ...blockProduction, block_size: boundedInteger(value, 10, 5000) }))} />
        <NumericInput label="Block interval (ms)" aria="block interval ms" value={blockProduction.block_interval_ms} min={25} max={5000} step={25} onChange={(value) => update(() => setBlockProduction({ ...blockProduction, block_interval_ms: boundedInteger(value, 25, 5000) }))} />
      </div>
      <div className="button-row">
        {[100, 250, 500, 1000].map((value) => <button type="button" key={value} className="ghost-button" onClick={() => update(() => setBlockProduction({ ...blockProduction, block_size: value }))}>{value} tx</button>)}
        {[50, 75, 100, 200, 500].map((value) => <button type="button" key={value} className="ghost-button" onClick={() => update(() => setBlockProduction({ ...blockProduction, block_interval_ms: value }))}>{value} ms</button>)}
      </div>
      <p className="muted">Smaller interval values cut blocks faster. Estimated primary block count: <strong data-testid="v5-estimated-block-count">{estimatedPrimaryBlockCount}</strong>.</p>
    </article>
  </>;

  const topologySettings = <>
    <article className="final-card wide">
      <div className="section-heading"><div><h3>{v6 ? "运行环境" : "③ 集群拓扑与节点内执行资源"}</h3><p className="muted">节点数决定独立 OS 进程数；Worker 是每个节点内部的执行并发上限，不代表节点数量。</p></div></div>
      <div className="experiment-condition-grid">
        <NumericInput label="节点数" aria="nodes" value={topology.nodes} min={1} onChange={(value) => update(() => setTopology((current) => topologyWithNodes(current, boundedInteger(value, 1, 128))))} />
        <NumericInput label="分片数" aria="shards" value={topology.shards} min={1} onChange={(value) => update(() => setTopology((current) => topologyWithShards(current, boundedInteger(value, 1, 64))))} />
        <NumericInput label="每片验证节点数" aria="validators per shard" value={topology.validators_per_shard} min={1} onChange={(value) => update(() => setTopology({ ...topology, validators_per_shard: boundedInteger(value, 1, 128) }))} />
        <NumericInput label="重复次数" aria="repeats" value={repeats} min={1} max={20} onChange={(value) => update(() => setRepeats(boundedInteger(value, 1, 20)))} />
      </div>
      <div className="resource-summary-grid">
        <div><span>预计节点进程</span><strong data-testid="v5-process-count">{topology.nodes}</strong><small>固定关系：1 节点 = 1 独立进程</small></div>
        <div><span>节点内 Worker</span><strong data-testid="v5-worker-count">{workerCount}</strong><small>并行方法使用；Serial 有效并发度固定为 1</small></div>
      </div>
      <div className="worker-option-group" data-testid="v5-worker-options">
        <span>节点内执行并发度（Worker 数）</span>
        <div className="segmented-control">{PARALLEL_WORKER_OPTIONS.map((value) => <button type="button" key={value} aria-pressed={workerCount === value} className={workerCount === value ? "selected" : ""} onClick={() => update(() => setWorkerCount(value))}>{value}</button>)}</div>
      </div>
      <p className="muted">普通方法对比和消融仍使用 1、2、4、8；拓扑与资源扩展中的 Worker 扫描使用 2、4、8、16、32。</p>
    </article>
  </>;

  const workloadCheck = <>
    <WorkloadPreviewPanel preview={workloadPreview} dirty={workloadPreviewDirty} error={workloadPreviewError} onPreview={() => void previewWorkload()} disabled={busy} />
  </>;

  const legacyPoints = <>
    {selectedSuite === "workload_sensitivity" && thetaMainActive && <article className="final-card wide" data-testid="v5-auto-theta-points"><div className="section-heading"><div><h3>自动偏斜度扫描点</h3><p className="muted">预设锁定为 manifest 中的 {thetaOptions.length} 个 θ 点；需要手动编辑时切回“单偏斜度实验”。</p></div></div><p>{thetaOptions.map((value) => `θ=${value.toFixed(1)} / ${compactCount(workload.txCount)}`).join("；")}</p></article>}

    {selectedSuite === "workload_sensitivity" && !thetaMainActive && <PointEditor title="负载扫描点" onAdd={() => update(() => setWorkloadPoints((items) => [...items, defaultWorkloadPoint(workload)]))}>{workloadPoints.map((point, index) => <div key={index} className="experiment-condition-grid">
      <NumericInput label="交易数量" value={point.tx_count} onChange={(value) => update(() => setWorkloadPoints(replace(workloadPoints, index, { ...point, tx_count: value })))} />
      {workload.mode === "dataset_derived" && typeof workload.variantParameters.target_alpha === "number" && <NumericInput label="target_alpha" value={point.target_alpha ?? workload.targetAlpha} step={0.2} onChange={(value) => update(() => setWorkloadPoints(replace(workloadPoints, index, { ...point, target_alpha: snapAlpha(value) })))} />}
      {workload.mode === "dataset_derived" && typeof workload.variantParameters.target_theta === "number" && <NumericInput label="target_theta" value={point.target_theta ?? Number(workload.variantParameters.target_theta)} step={0.1} min={0} max={1.2} onChange={(value) => update(() => setWorkloadPoints(replace(workloadPoints, index, { ...point, target_theta: Math.round(value * 10) / 10 })))} />}
      {workload.mode === "synthetic" && <><NumericInput label="跨片交易比例" value={point.cross_shard_ratio ?? 0} step={0.01} onChange={(value) => update(() => setWorkloadPoints(replace(workloadPoints, index, { ...point, cross_shard_ratio: value })))} /><NumericInput label="timeout_every" value={point.timeout_every ?? 0} onChange={(value) => update(() => setWorkloadPoints(replace(workloadPoints, index, { ...point, timeout_every: value })))} /></>}
      <button type="button" onClick={() => update(() => setWorkloadPoints(workloadPoints.filter((_, item) => item !== index)))}>删除点</button>
    </div>)}</PointEditor>}

    {selectedSuite === "topology_scaling" && <PointEditor title="拓扑与 Worker 扫描点" onAdd={() => update(() => setTopologyPoints((items) => [...items, { ...topology, worker_count: workerCount === 1 ? 2 : workerCount }]))}>{topologyPoints.map((point, index) => <div key={index} className="experiment-condition-grid topology-point-row">
      <NumericInput label="节点数" value={point.nodes} min={1} onChange={(value) => update(() => setTopologyPoints(replace(topologyPoints, index, topologyWithNodes(point, boundedInteger(value, 1, 128)))))} />
      <NumericInput label="分片数" value={point.shards} min={1} onChange={(value) => update(() => setTopologyPoints(replace(topologyPoints, index, topologyWithShards(point, boundedInteger(value, 1, 64)))))} />
      <NumericInput label="每片验证节点数" value={point.validators_per_shard} min={1} onChange={(value) => update(() => setTopologyPoints(replace(topologyPoints, index, { ...point, validators_per_shard: boundedInteger(value, 1, 128) })))} />
      <label><span>节点内 Worker 数</span><select value={point.worker_count ?? (workerCount === 1 ? 2 : workerCount)} onChange={(event) => update(() => setTopologyPoints(replace(topologyPoints, index, { ...point, worker_count: globalThis.Number(event.target.value) })))}>{WORKER_SCALING_OPTIONS.map((value) => <option key={value} value={value}>{value}</option>)}</select></label>
      <div className="readonly-field"><span>预计进程</span><strong>{point.nodes}</strong></div>
      <button type="button" onClick={() => update(() => setTopologyPoints(topologyPoints.filter((_, item) => item !== index)))}>删除点</button>
    </div>)}</PointEditor>}

    {selectedSuite === "fault_recovery_experiment" && <PointEditor title="故障扫描点" onAdd={() => update(() => setFaultPoints((items) => [...items, { mode: "disabled" }]))}>{faultPoints.map((point, index) => <div key={index} className="experiment-condition-grid">
      <label><span>故障模式</span><select value={point.mode} onChange={(event) => update(() => setFaultPoints(replace(faultPoints, index, defaultFaultPoint(event.target.value as FaultMode))))}>{(["disabled", "delay_only", "network_drop"] as FaultMode[]).map((mode) => <option key={mode} value={mode}>{faultModeLabel(mode)} ({mode})</option>)}</select></label>
      {point.mode !== "disabled" && <NumericInput label="delay_ms" value={point.delay_ms ?? 5} min={0} max={1000} onChange={(value) => update(() => setFaultPoints(replace(faultPoints, index, { ...point, delay_ms: value })))} />}
      {point.mode === "network_drop" && <NumericInput label="drop_rate" value={point.drop_rate ?? 0.1} min={0.01} max={1} step={0.01} onChange={(value) => update(() => setFaultPoints(replace(faultPoints, index, { ...point, drop_rate: value })))} />}
      <button type="button" onClick={() => update(() => setFaultPoints(faultPoints.filter((_, item) => item !== index)))}>删除点</button>
    </div>)}</PointEditor>}
  </>;

  const reviewSettings = <>
    <article className="final-card wide">
      <div className="section-heading"><div><h3>{v6 ? "预检与启动" : "④ 预检、矩阵预览与启动"}</h3><p className="muted">配置变化后，负载预览和正式矩阵都会失效，必须重新生成。</p></div></div>
      {!v6 && <p>预计子实验：<strong data-testid="v5-estimated-children">{resources.children}</strong>；预计节点进程启动次数：<strong data-testid="v5-estimated-process-starts">{resources.processStarts}</strong>；预计交易总量：<strong data-testid="v5-estimated-transactions">{resources.transactions}</strong></p>}
      {v6 && <div className="resource-summary-grid">
        <div><span>子实验</span><strong data-testid="v5-estimated-children">{v6Preview?.response.rows.length ?? (v6ScanPoints === null ? "预检后确定" : resources.children * v6ScanPoints)}</strong><small>{v6Preview ? "后端冻结矩阵" : "预估值"}</small></div>
        <div><span>单个子实验进程上限</span><strong>{v6Preview?.response.estimated_processes ?? "预检后确定"}</strong><small>业务与管理节点</small></div>
        <div><span>预计交易数</span><strong data-testid="v5-estimated-transactions">{v6Preview?.response.rows.reduce((sum, row) => sum + row.estimated_transactions, 0) ?? "预检后确定"}</strong><small>来自已编译的负载</small></div>
      </div>}
      <div className="preflight-panel" data-testid="v5-formal-preflight">
        <PreflightItem ok={Boolean(selectedSuite)} text={`实验类型：${FORMAL_SUITE_DEFINITIONS.find((item) => item.id === selectedSuite)?.title ?? "未选择"}`} />
        <PreflightItem ok={selected.length > 0 && !formalMethodError({ selectedSuite, selected })} text={`实验方法：已选择 ${selected.length} 个`} />
        <PreflightItem ok={workloadRunnable} text={workloadRunnable ? "Workload preview 已通过" : "Workload preview 尚未通过或已经失效"} />
        <PreflightItem ok={topology.nodes === topology.shards * topology.validators_per_shard} text={`拓扑：${topology.nodes} 节点 / ${topology.shards} 分片 / 每片 ${topology.validators_per_shard} 节点；${workerCount} Workers`} />
        <PreflightItem ok={Boolean(preview && previewRequest && previewRunnable)} text={preview && previewRequest ? `正式矩阵：${preview.rows.length} 行${previewRunnable ? "，全部可运行" : "，存在阻断"}` : "正式矩阵尚未生成"} />
      </div>
      {busy && previewStatus && <p role="status" aria-live="polite" data-testid="v5-large-dataset-preview-status">{previewStatus}</p>}
      <p className="muted" data-testid="v5-selected-method-count">本次实际选中 {selected.length} 个方法：{selected.map((method) => method.display_name).join("、") || "无"}</p>
      <div className="button-row"><button type="button" data-testid="v5-formal-preview-button" onClick={() => void previewMatrix()} disabled={busy || !catalogReady || !selected.length}>预览正式实验矩阵</button><button type="button" data-testid="v5-start-run-group-button" className="v3-secondary-button" onClick={() => void startGroup()} disabled={busy || Boolean(startBlocker)}>启动真实集群实验组</button></div>
      {startBlocker && <p className="file-error" data-testid="v5-start-blocker">无法启动：{startBlocker}</p>}
      {preview && !previewRunnable && <p className="file-error" data-testid="v5-formal-preview-blockers">启动被预览阻断：{previewBlockers.join("；") || "存在不可运行的矩阵行。"}</p>}
      {v6Preview?.response.blockers.map((blocker) => <p className="file-error" key={blocker}>{blockerLabel(blocker)}</p>)}
      {Object.entries(methodCompatibility).map(([id, result]) => <p key={id} className={result.valid ? "muted" : "file-error"}>方法 {methodDefinition(id)?.title ?? id}：{result.valid ? "兼容" : result.blockers.map(blockerLabel).join("；")}</p>)}
      {v6Preview && <div className="v6-preview-identity" data-testid="v6-preview-identity">
        <span>每个子实验最多启动 {v6Preview.response.estimated_processes.toLocaleString()} 个进程（业务与管理节点）</span>
        <span>预检摘要 <code>{v6Preview.response.preview_digest}</code></span>
        <button type="button" className="ghost-button" onClick={() => downloadV6Experiment(v6Preview.request)}>下载实验配置</button>
        <button type="button" className="ghost-button" onClick={() => downloadV6Preview(v6Preview.response)}>导出冻结矩阵</button>
      </div>}
      {v6Preview ? <V6PreviewMatrix preview={v6Preview.response} capabilities={v6?.capabilities ?? null} />
        : preview && <PreviewTable preview={preview} source={currentSource} datasets={datasets} />}
    </article>
  </>;
  if (v6) {
    const controls = (section: ComponentProps<typeof ExperimentControls>["section"]) => <ExperimentControls
      section={section} draft={scenarioDraft} suite={selectedSuite} capabilities={v6.capabilities}
      capabilityError={v6.capabilityError} onChange={updateScenario} onResearchObjectChange={v6.onResearchObjectChange} />;
    const researchObject = v6.capabilities?.research_objects.find(({ id }) => id === scenarioDraft.researchObject);
    const templates = (kind: ComponentProps<typeof ComposerTemplates>["kind"]) => <ComposerTemplates
      kind={kind} projectId={v6.projectId} defaultName={scenarioDraft.name.trim() + (kind === "topology" ? " · 拓扑" : kind === "scenario" ? " · 场景" : "")}
      getContext={buildComposerRequest} getPayload={() => kind === "draft" ? buildComposerRequest()
        : kind === "topology" ? topology : { events: activeScenarioEvents(scenarioDraft),
          ...(scenarioDraft.researchObject === "management_committee" ? { management: scenarioDraft.scenario.management } : {}),
        }}
      onApply={restoreTemplate} />;
    return <section className="v5-formal-run-page v6-composer" data-testid="v5-formal-run-page">
      <ComposerShell initialStep={v6.initialStep} onExit={v6.onExit && (() => {
        if (storageErrorListener || !storageError || window.confirm("浏览器未能保存当前草稿。确认离开实验编排？")) v6.onExit?.();
      })} history={templates("draft")}
        status={<div className="mbe-composer-status">{storageError && <p className="file-error">{storageError}</p>}{catalogError && <p className="file-error">{catalogError}</p>}{message && <p className="notice">{message}</p>}{error && <p className="file-error" role="alert">{error}</p>}</div>}
        tools={<><p className="muted" data-testid="v5-run-draft-status">{draftStatus}</p><button type="button" className="ghost-button" data-testid="v5-reset-run-draft" onClick={resetFormalRunDraft}>恢复系统默认配置</button>
          <button type="button" className="ghost-button" onClick={() => {
            const payload = buildComposerRequest();
            if (payload) downloadV6Experiment(payload);
            else setError("请先补全方法、负载和基础参数。");
          }}>导出当前草稿</button></>}
        summary={[
          ["计划名称", scenarioDraft.name], ["研究对象", researchObject?.title],
          ["系统方案", selected.map(({ display_name }) => display_name).join("、") || "未选择"],
          ["负载", (workload.mode === "synthetic" ? "合成负载" : workload.datasetId || "待选择数据集") + " · " + compactCount(currentSource?.requested_tx_count ?? workload.txCount) + " 笔"],
          ["业务拓扑", topology.nodes + " 节点 · " + topology.shards + " 分片"],
          ["管理域", scenarioDraft.researchObject === "management_committee" ? scenarioDraft.scenario.management.committee_size + " 活跃 / " + scenarioDraft.scenario.management.candidate_count + " 候选" : "未启用"],
          ...(scenarioDraft.researchObject === "management_committee" && scenarioDraft.scenario.management.method
            ? [["管理方法", v6.capabilities?.management_methods?.find(({ id }) => id === scenarioDraft.scenario.management.method?.id)?.title ?? scenarioDraft.scenario.management.method.id] as [string, string]]
            : []),
          ["动态事件", activeScenarioEvents(scenarioDraft).length + " 个"],
          ["子实验", v6Preview?.response.rows.length ?? (v6ScanPoints === null ? "预检后确定" : `${(resources.children * v6ScanPoints).toLocaleString()}（预计）`)],
          ["执行后端", "本地真实集群"],
        ]}
        sections={{
          object: controls("object"),
          method: <>
            {(preferredMethodId || selected.some(({ method_id }) => savedMethods.some((method) => method.method_id === method_id))) && <CurrentMethods suite={selectedSuite} methods={selected} preferredMethodId={preferredMethodId} workerCount={workerCount} childCount={resources.children} />}
            {methodSelection}{scenarioDraft.researchObject === "management_committee" && controls("policy")}{runtimeOptions}
          </>,
          workload: <>{workloadSource}{workloadCheck}</>,
          topology: <>{topologySettings}{blockSettings}{scenarioDraft.researchObject === "management_committee" && controls("topology")}{templates("topology")}
            <CompiledTopology rows={v6Preview?.response.rows} busy={busy} onPreview={() => void previewMatrix()} />
          </>,
          scenario: <>{controls("scenario")}{templates("scenario")}</>,
          design: <>{suiteSelection}
            <article className="final-card wide"><h4>共享条件与重复</h4>
              <NumericInput label="重复次数" aria="对照重复次数" value={repeats} min={1} max={20} onChange={(value) => update(() => setRepeats(boundedInteger(value, 1, 20)))} />
              <p className="muted">当前种子 {seeds.join("、") || "未配置"}。对照组共享负载来源、基础拓扑和资源，扫描轴及旧专项点定义各子实验的区别。</p>
            </article>
            {controls("scan")}{legacyPoints}</>,
          review: reviewSettings,
        }}
      />
    </section>;
  }

  return <section className="page-grid v5-formal-run-page" data-testid="v5-formal-run-page">
    {legacyOverview}{suiteSelection}{methodSelection}{runtimeOptions}{workloadSource}{blockSettings}{topologySettings}
    {workloadCheck}{legacyPoints}{reviewSettings}
    <FormalRunMonitor key={groupId} groupId={groupId} onOpenResults={onOpenResults} />
  </section>;
}
function V6PreviewMatrix({ preview, capabilities }: { preview: V6ExperimentPreview; capabilities: V6Capabilities | null }) {
  const names = new Map(capabilities?.scan_parameters.map(({ id, title }) => [id, title]));
  return <div className="table-wrap mbe-composer-matrix">
    <p data-testid="v5-formal-preview-summary"><strong>冻结矩阵</strong> · {preview.rows.length} 行 · {preview.execution_backend}</p>
    <table aria-label="正式冻结矩阵">
      <thead><tr><th>子实验 / 方法</th><th>实际扫描值</th><th>种子 / 重复</th><th>有效拓扑</th><th>校验结果</th></tr></thead>
      <tbody>{preview.rows.map((row) => {
        const management = row.v6?.effective_management;
        const workload = row.workload_point.workload_source;
        return <tr key={row.child_run_id} data-method-config-id={row.method_config_id}>
          <td><strong>{row.method.display_name}</strong><small>{row.child_run_id}</small>
            {isRecord(workload) && typeof workload.dataset_id === "string" && <small>{workload.dataset_id} · {stringValue(workload.variant_mode)}</small>}
            <small>{row.estimated_transactions.toLocaleString()} 笔交易</small></td>
          <td>{Object.entries(row.v6?.scan_values ?? {}).map(([key, value]) => <div key={key}>{names.get(key) ?? key} = {String(value)}</div>)}
            {row.scan_variable && !Object.keys(row.v6?.scan_values ?? {}).includes(row.scan_variable) && <small>{row.scan_variable} · {row.scan_value}</small>}</td>
          <td>{row.seed} / {row.repeat_index + 1}</td>
          <td>{stringValue(row.topology_point.nodes)} 节点 / {stringValue(row.topology_point.shards)} 分片
            {management && <small>{management.committee_size} 位活跃成员 / {management.candidate_count} 个候选 · {management.method
              ? (capabilities?.management_methods?.find(({ id }) => id === management.method?.id)?.title ?? management.method.id)
              : `替换 ${management.replace_count}`}</small>}
            {management?.method && <small>{management.method.parameters.mode} · {management.method.parameters.distribution} · 每 {management.method.parameters.evaluation_every} 轮评价</small>}</td>
          <td>{row.runnable && !row.blockers.length ? <strong>可运行</strong> : <strong className="file-error">已阻止</strong>}
            {row.blockers.map((blocker) => <small key={blocker}>{blockerLabel(blocker)}</small>)}
            {row.warnings.map((warning) => <small key={warning}>{warning}</small>)}</td>
        </tr>;
      })}</tbody>
    </table>
  </div>;
}

function PreviewTable({ preview, source, datasets }: { preview: V5FormalPreviewResponse; source: V5WorkloadSourceSpec | null; datasets: V5WorkloadDatasetSummary[] }) {
  return <div className="table-wrap formal-matrix-wrap">
    <p data-testid="v5-formal-preview-summary"><strong>执行后端：</strong>{preview.execution_backend}；<strong>矩阵行数：</strong>{preview.rows.length}</p>
    <p className="muted table-scroll-hint">矩阵列较多，保持字段横向可读；可在表格内左右滚动查看完整内容。</p>
    <table className="v5-formal-preview-table">
      <thead>
        <tr>
          <th>实验类型</th>
          <th>方法</th>
          <th>source_type</th>
          <th>dataset_id</th>
          <th>variant</th>
          <th>count</th>
          <th>seed</th>
          <th>axis</th>
          <th>alpha</th>
          <th>block_size</th>
          <th>block_interval_ms</th>
          <th>estimated_blocks</th>
          <th>nodes</th>
          <th>workers</th>
          {preview.rows.some((row) => row.v6) && <><th>扫描变量</th><th>管理进程 / 成员 / 替换</th></>}
          <th>truth</th>
          <th>materialization</th>
          <th>兼容性</th>
        </tr>
      </thead>
      <tbody>{preview.rows.map((row) => <tr key={row.child_run_id} data-method-config-id={row.method_config_id}>
        <td>{suiteLabel(row.suite_type)}</td>
        <td className="matrix-method-cell">{row.method.display_name}</td>
        <td>{source?.source_type ?? "synthetic"}</td>
        <td className="matrix-dataset-cell">{source?.dataset_id ?? "synthetic"}</td>
        <td className="matrix-variant-cell">{source?.variant_mode ?? "synthetic"}</td>
        <td>{row.estimated_transactions}</td>
        <td>{row.seed}</td>
        <td>{stringValue(source?.skew_axis ?? source?.variant_parameters?.skew_axis ?? source?.variant_parameters?.access_profile)}</td>
        <td>{stringValue(row.workload_point.target_alpha ?? row.workload_point.target_theta ?? source?.target_alpha ?? source?.variant_parameters?.target_theta)}</td>
        <td>{stringValue(row.block_size)}</td>
        <td>{stringValue(row.block_interval_ms)}</td>
        <td>{stringValue(row.estimated_block_count)}</td>
        <td>{stringValue(row.topology_point.nodes)}</td>
        <td>{stringValue(row.topology_point.worker_count ?? row.method.plugin_config_overrides?.block_executor?.worker_count)}</td>
        {row.v6 && <><td>{Object.entries(row.v6.scan_values ?? {}).map(([variable, value]) => variable + " = " + value).join(" · ") || "—"}</td>
          <td>{row.v6.effective_management ? [row.v6.effective_management.candidate_count, row.v6.effective_management.committee_size, row.v6.effective_management.replace_count].join(" / ") : "—"}</td></>}
        <td className="matrix-truth-cell">{source?.source_type === "dataset" ? (datasets.find((item) => item.dataset_id === source.dataset_id)?.truth_label ?? "dataset_truth_label_unavailable") : "synthetic_generated"}</td>
        <td className="matrix-materialization-cell">{source?.source_type === "dataset" ? "child_start_before_materialization" : "not_required"}</td>
        <td className="matrix-compatibility-cell">{row.runnable ? "可运行" : row.blockers.map(blockerLabel).join("；") || "已阻止"}</td>
      </tr>)}</tbody>
    </table>
  </div>;
}

function CurrentMethods({ suite, methods, preferredMethodId, workerCount, childCount }: { suite: V5FormalSuite; methods: V5FormalMethod[]; preferredMethodId: string; workerCount: number; childCount: number }) {
  const suiteTitle = FORMAL_SUITE_DEFINITIONS.find((item) => item.id === suite)?.title ?? suite;
  return <div data-testid="v5-run-preferred-method" className="current-experiment-summary">
    <div><span>当前实验</span><strong>{suiteTitle}</strong></div>
    <div><span>已选方法</span><strong>{methods.length ? methods.map((method) => methodDefinition(method.method_id)?.title ?? method.display_name).join("、") : "未选择"}</strong></div>
    <div><span>节点内并发</span><strong>{workerCount} Workers</strong></div>
    <div><span>预计子实验 / 上限</span><strong>{childCount} / {MAX_FORMAL_CHILD_RUNS}</strong></div>
    {preferredMethodId && methods.some((method) => method.method_id === preferredMethodId) && <small>包含从实验设计页带入的方法。</small>}
  </div>;
}

function PreflightItem({ ok, text }: { ok: boolean; text: string }) {
  return <div className={ok ? "preflight-item ok" : "preflight-item blocked"}><span aria-hidden="true">{ok ? "✓" : "×"}</span><span>{text}</span></div>;
}

function NumericInput({ label, aria, value, onChange, step = 1, min = 0, max }: { label: string; aria?: string; value: number; onChange: (value: number) => void; step?: number; min?: number; max?: number }) {
  return <label><span>{label}</span><input aria-label={aria ?? label} type="number" min={min} max={max} step={step} value={value} onChange={(event) => onChange(globalThis.Number(event.target.value))} /></label>;
}

function PointEditor({ title, onAdd, children }: { title: string; onAdd: () => void; children: ReactNode }) {
  return <article className="final-card wide" data-testid={`v5-point-editor-${title}`}><div className="section-heading"><h3>{title}</h3><button type="button" onClick={onAdd}>添加扫描点</button></div>{children}</article>;
}

function formalMethodError(input: { selectedSuite: V5FormalSuite; selected: V5FormalMethod[] }): string | null {
  // MBE_MT_ONE_METHOD_V1: comparison allows one or more methods; zero is rejected before preflight.
  if (input.selectedSuite === "ablation_experiment") {
    const mains = input.selected.filter((method) => method.role === "main");
    const variants = input.selected.filter((method) => method.role === "ablation" || method.role === "baseline");
    if (mains.length !== 1 || variants.length < 1) return "消融实验至少需要一个完整版本和一个消融变体。";
  }
  if (input.selectedSuite === "main_experiment" && input.selected.length !== 1) return "主实验只能选择一个研究方案。";
  if (input.selectedSuite === "fault_recovery_experiment" && input.selected.length !== 1) return "故障与恢复实验只能选择一个方法。";
  return null;
}

function readBlockProduction(selections: V5PluginSelection[]): BlockProduction {
  const config = selections.find(({ category }) => category === "block_producer")?.config;
  return {
    block_size: finiteNumber(config?.block_size, defaultBlockProduction.block_size),
    block_interval_ms: finiteNumber(config?.interval_ms, defaultBlockProduction.block_interval_ms),
  };
}

function formError(input: { catalogReady: boolean; selected: V5FormalMethod[]; selectedSuite: V5FormalSuite; topology: Topology; blockProduction: BlockProduction; source: V5WorkloadSourceSpec | null; seeds: number[]; repeats: number; workloadPoints: WorkloadPoint[]; topologyPoints: TopologyPoint[]; faultPoints: FaultPoint[]; estimatedChildren: number; workloadRunnable: boolean; workerCount: number }): string | null {
  if (!input.catalogReady) return "真实集群插件目录不完整，无法预览。";
  if (!input.selectedSuite) return "请选择一种实验类型。";
  if (!input.selected.length) return "请至少选择一个执行方法。";
  if (!input.seeds.length) return "随机种子必须是一到十个不重复整数。";
  if (!input.source) return "workload_source 无法构造，请检查数据集和 seed。";
  if (!input.workloadRunnable) return "配置已变化，请先重新运行 workload preview。";
  if (input.selected.some((method) => MT_FROZEN_METHOD_ID_SET.has(method.method_id))) {
    if (input.selected.some((method) => !MT_FROZEN_METHOD_ID_SET.has(method.method_id))) return "冻结 MetaTwine 方法不能与旧方法混用。";
    if (!["ablation_experiment", "comparison_experiment"].includes(input.selectedSuite)) return "冻结 MetaTwine 仅支持消融或对比实验。";
    if (input.selectedSuite === "ablation_experiment" && input.selected.some((method) => method.method_id === "mtf_wakeoff10")) return "WakeOff 仅限独立对比，不能进入三机制消融。";
    if (input.topology.nodes !== 8 || input.topology.shards !== 2 || input.topology.validators_per_shard !== 4 || input.workerCount !== 8) return "冻结10K仅支持8节点、2分片、每片4副本、8 Worker。";
    if (input.source?.source_type !== "dataset" || input.source.requested_tx_count !== 10000 || input.source.use_full_dataset || input.source.replay_mode !== "max_throughput") return "冻结10K只支持四组真实数据集的原始10K窗口和最大速率。";
    if (input.blockProduction.block_size !== 1000 || input.blockProduction.block_interval_ms !== 100) return "冻结10K必须使用1000交易/块、100ms提案间隔。";
  }
  if (input.topology.nodes < 1 || input.topology.shards < 1 || input.topology.validators_per_shard < 1 || input.topology.nodes !== input.topology.shards * input.topology.validators_per_shard) return "节点数必须等于分片数乘以每片验证节点数。";
  if (!PARALLEL_WORKER_OPTIONS.includes(input.workerCount as (typeof PARALLEL_WORKER_OPTIONS)[number])) return "Worker 数量必须为 1、2、4 或 8。";
  if (!globalThis.Number.isInteger(input.repeats) || input.repeats < 1 || input.repeats > 20) return "重复次数必须是 1 到 20 的整数。";
  if (!globalThis.Number.isInteger(input.blockProduction.block_size) || input.blockProduction.block_size < 10 || input.blockProduction.block_size > 5000) return "block_size 必须是 10 到 5000 的整数。";
  if (!globalThis.Number.isInteger(input.blockProduction.block_interval_ms) || input.blockProduction.block_interval_ms < 25 || input.blockProduction.block_interval_ms > 5000) return "block_interval_ms 必须是 25 到 5000 的整数。";
  const methodsError = formalMethodError(input);
  if (methodsError) return methodsError;
  if (input.selectedSuite === "workload_sensitivity" && input.workloadPoints.length < 2) return "负载敏感性实验至少需要两个负载扫描点。";
  if (input.selectedSuite === "topology_scaling") {
    if (input.topologyPoints.length < 2) return "拓扑与资源扩展实验至少需要两个扫描点。";
    const invalid = input.topologyPoints.find((point) => point.nodes < 1 || point.shards < 1 || point.validators_per_shard < 1 || point.nodes !== point.shards * point.validators_per_shard || !WORKER_SCALING_OPTIONS.includes((point.worker_count ?? (input.workerCount === 1 ? 2 : input.workerCount)) as (typeof WORKER_SCALING_OPTIONS)[number]));
    if (invalid) return "拓扑扫描点必须满足节点数=分片数×每片验证节点数，Worker 为 2、4、8、16 或 32。";
  }
  if (input.selectedSuite === "fault_recovery_experiment" && (input.faultPoints.length < 2 || !input.faultPoints.some((item) => item.mode === "disabled") || !input.faultPoints.some((item) => item.mode !== "disabled"))) return "故障实验需要无故障基准点和至少一个故障点。";
  if (input.estimatedChildren > MAX_FORMAL_CHILD_RUNS) return `正式矩阵超过 ${MAX_FORMAL_CHILD_RUNS} 个子实验硬上限。`;
  return null;
}

function defaultWorkloadPoint(workload: WorkloadEditorState): WorkloadPoint {
  if (workload.mode === "dataset_derived" && typeof workload.variantParameters.target_theta === "number") return { tx_count: workload.txCount, target_theta: Number(workload.variantParameters.target_theta) };
  if (workload.mode === "dataset_derived" && typeof workload.variantParameters.target_alpha === "number") return { tx_count: workload.txCount, target_alpha: Number(workload.variantParameters.target_alpha) };
  if (workload.mode === "dataset_derived" || workload.mode === "dataset_original") return { tx_count: workload.txCount };
  return { tx_count: workload.txCount, cross_shard_ratio: workload.crossShardRatio, timeout_every: workload.timeoutEnabled ? workload.timeoutEvery : 0 };
}
function defaultFaultPoint(mode: FaultMode): FaultPoint { if (mode === "delay_only") return { mode, delay_ms: 5 }; if (mode === "network_drop") return { mode, drop_rate: 0.1, delay_ms: 0 }; return { mode: "disabled" }; }
function estimateFormalResources(selectedSuite: V5FormalSuite, methods: number, seeds: number, repeats: number, topology: Topology, txCount: number, workloadPoints: WorkloadPoint[], topologyPoints: TopologyPoint[], faultPoints: FaultPoint[]): { children: number; processStarts: number; transactions: number } {
  const factor = methods * seeds * repeats;
  const points = selectedSuite === "workload_sensitivity"
    ? workloadPoints.map((point) => ({ nodes: topology.nodes, txCount: point.tx_count }))
    : selectedSuite === "topology_scaling"
      ? topologyPoints.map((point) => ({ nodes: point.nodes, txCount }))
      : selectedSuite === "fault_recovery_experiment"
        ? faultPoints.map(() => ({ nodes: topology.nodes, txCount }))
        : [{ nodes: topology.nodes, txCount }];
  return {
    children: points.length * factor,
    processStarts: points.reduce((sum, point) => sum + point.nodes * factor, 0),
    transactions: points.reduce((sum, point) => sum + point.txCount * factor, 0),
  };
}
function parseSeeds(value: string): number[] { const values = value.split(",").map((item) => item.trim()).filter(Boolean).map((item) => globalThis.Number(item)); return !values.length || values.length > 10 || values.some((item) => !globalThis.Number.isInteger(item)) ? [] : [...new Set(values)]; }
function boundedInteger(value: number, min: number, max: number): number { if (!globalThis.Number.isFinite(value)) return min; return Math.min(max, Math.max(min, Math.round(value))); }
function snapAlpha(value: number): number { return alphaValues.reduce((best, item) => Math.abs(item - value) < Math.abs(best - value) ? item : best, 0); }
function toggle<T>(item: T, values: T[]): T[] { return values.includes(item) ? values.filter((value) => value !== item) : [...values, item]; }
function replace<T>(items: T[], index: number, value: T): T[] { return items.map((item, current) => current === index ? value : item); }
function errorMessage(error: unknown): string { return error instanceof Error ? error.message : String(error); }
function stringValue(value: unknown): string { return value === undefined || value === null || value === "" ? "未提供" : String(value); }
function cleanWorkloadPoints(points: WorkloadPoint[]): Array<Record<string, number>> { return points.map((point) => Object.fromEntries(Object.entries(point).filter(([, value]) => typeof value === "number" && globalThis.Number.isFinite(value))) as Record<string, number>); }
