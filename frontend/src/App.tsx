import { lazy, Suspense, useEffect, useMemo, useRef, useState } from "react";

import {
  API_BASE_URL,
  fetchV1AblationPresets,
  fetchV1CustomRunFiles,
  fetchV1CustomRunSummary,
  fetchV1Experiments,
  fetchV1FabricTraceStatus,
  fetchV1Status,
  fetchV1SweepFiles,
  fetchV1SweepReport,
  fetchV1SweepSummary,
  fetchV1Workloads,
  fetchV2CalibrationConfigs,
  fetchV2ChainBackends,
  fetchV2FabricSmokeStatus,
  fetchV2Protocols,
  fetchV2RunArtifacts,
  fetchV2Runs,
  fetchV2Sweeps,
  fetchV2TraceSources,
  runV1CustomExperiment,
  runV1Sweep,
  runV2Calibration,
  runV2DualChainReplay,
  runV2ProtocolReplay,
  runV2Sweep,
  v1CustomRunFileDownloadURL,
  v1SweepFileDownloadURL,
  v2ArtifactDownloadURL,
  type V1AblationPreset,
  type V1CustomRunRequest,
  type V1FabricTraceStatus,
  type V1StageStatus,
  type V1SweepFile,
  type V1SweepRow,
  type V1WorkloadOption,
  type V2Artifact,
  type V2CalibrationInfo,
  type V2CalibrationRunResponse,
  type V2ChainBackend,
  type V2FabricSmokeStatus,
  type V2ProtocolInfo,
  type V2RunSummary,
  type V2SweepInfo,
  type V2SweepRunResponse,
  type V2TraceSource,
} from "./api";
import V2Dashboard from "./components/V2Dashboard";
import ResultChartPanel from "./components/experiment/ResultChartPanel";
import RunStageFlow from "./components/experiment/RunStageFlow";
import RealismModePanel from "./components/v4/RealismModePanel";
import V3ComposerPage from "./pages/V3ComposerPage";
import RealClusterWorkbench from "./components/v5/RealClusterWorkbench";
import V5WorkloadLibraryPage from "./pages/WorkloadLibraryPage";
import ResearchOverview from "./v6/ResearchOverview";
import RunCenter from "./v6/RunCenter";
import { getV6Capabilities, type ManagementSelection, type V6Capabilities, type V6ExperimentRequest } from "./v6/api";
import WorkspaceProjects from "./v6/WorkspaceProjects";
import { ArchivePage, ControlPlanePage, EnvironmentPage, ResourcesPage } from "./v6/WorkspacePages";
import { PageHeading, Pill, TabRow } from "./v6/Workbench";
import { CommitteeRunPanel, CommitteeSimulationPage, type SimulationConfig, type SimulationEntry } from "./v6/CommitteeSimulation";
import { composerKindKey, recentResearchObject } from "./v6/experimentDraft";
import { listWorkspaceProjects, type WorkspaceProject, type WorkspaceTemplate } from "./v6/workspaceApi";
import "./v6/workbench.css";
import "./v6/workbench-shell.css";

const V5FormalRunPage = lazy(() => import("./pages/V5FormalRunPage"));
const V5ResultsPage = lazy(() => import("./pages/V5ResultsPage"));
const V5MethodDesignPage = lazy(() => import("./pages/V5MethodDesignPage"));

type PageId =
  | "overview"
  | "single"
  | "ablation"
  | "dual"
  | "protocol"
  | "sweep"
  | "calibration"
  | "v3composer"
  | "runexperiment"
  | "v5realcluster"
  | "v4realism"
  | "runs"
  | "artifacts"
  | "workloads"
  | "boundaries"
  | "developer"
  | "advanced"
  | "v5design"
  | "research"
  | "v6experiment"
  | "v6committee"
  | "runcenter"
  | "projects"
  | "resources"
  | "archive"
  | "environment"
  | "controlplane";

const defaultCustomForm: V1CustomRunRequest = {
  workload: "asset_hotspot_v1",
  source_type: "synthetic",
  tx_count: 100,
  seed: 42,
  hot_tx_ratio: 0.6,
  conflict_injection_ratio: 0.3,
  commutative_update_ratio: 0.35,
  access_set_size: 4,
  multi_hotspot_count: 3,
  arrival_rate: 100,
  burst_rate: 500,
  routing_policy: "co_access",
  dual_track_enabled: true,
  hot_update_aggregation_enabled: true,
  preset: "full_v1",
  trace_path: "tests/golden/trace_small.jsonl.gz",
};

const navGroups: { title: string; items: { id: PageId; label: string }[] }[] = [
  {
    title: "实验流程",
    items: [
      { id: "v3composer", label: "① 选择方案" },
      { id: "v4realism", label: "② 验证 / 真实运行" },
    ],
  },
  {
    title: "数据与结果",
    items: [
      { id: "runs", label: "运行记录" },
      { id: "artifacts", label: "实验产物" },
    ],
  },
  {
    title: "系统",
    items: [
      { id: "boundaries", label: "真实性边界" },
      { id: "advanced", label: "高级功能" },
    ],
  },
];

const primaryNavGroups: { title: string; items: { id: PageId; label: string }[] }[] = [
  {
    title: "实验流程",
    items: [
      { id: "v5design", label: "① 实验设计" },
      { id: "runexperiment", label: "② 运行实验" },
      { id: "runs", label: "③ 结果与产物" },
    ],
  },
  { title: "公共资源", items: [{ id: "workloads", label: "负载库" }] },
  {
    title: "研究工作台",
    items: [
      { id: "research", label: "研究总览" },
      { id: "v6experiment", label: "实验编排" },
      { id: "runcenter", label: "运行中心" },
    ],
  },
  {
    title: "系统",
    items: [
      { id: "boundaries", label: "真实性边界" },
      { id: "advanced", label: "高级功能" },
    ],
  },
];

const workbenchNavigation: { id: PageId; label: string; icon: string }[] = [
  { id: "research", label: "平台总览", icon: "▦" },
  { id: "projects", label: "研究项目", icon: "▱" },
  { id: "v5design", label: "方法设计", icon: "◇" },
  { id: "v6experiment", label: "实验编排", icon: "☷" },
  { id: "runcenter", label: "运行中心", icon: "▷" },
  { id: "runs", label: "结果分析", icon: "▥" },
  { id: "resources", label: "资源管理", icon: "▤" },
  { id: "archive", label: "实验档案", icon: "▣" },
  { id: "environment", label: "运行环境 / 边界", icon: "⚙" },
];

const legacyWorkspace = new URLSearchParams(window.location.search).get("workspace") === "legacy";
const extraPages: PageId[] = ["overview", "single", "ablation", "dual", "protocol", "sweep", "calibration", "v5realcluster", "developer", "controlplane", "v6committee"];

function pageFromLocation(): PageId {
  const query = new URLSearchParams(window.location.search);
  const page = query.get("page");
  if (!legacyWorkspace && page === "v6experiment" && query.get("kind") === "committee_simulation") return "v6committee";
  const known = [...workbenchNavigation.map(({ id }) => id), ...primaryNavGroups.flatMap(({ items }) => items.map(({ id }) => id)), ...navGroups.flatMap(({ items }) => items.map(({ id }) => id)), ...extraPages];
  return known.find((id) => id === page) ?? (legacyWorkspace ? "v5design" : "research");
}

function App() {
  const [activePage, setActivePage] = useState<PageId>(pageFromLocation);
  const [researchEntry, setResearchEntry] = useState<string>(() => {
    const kind = new URLSearchParams(window.location.search).get("kind");
    return kind === "joint" ? "management_committee" : kind === "transaction" ? "transaction_processing" : recentResearchObject(window.localStorage.getItem("mbe.v6ProjectId") ?? undefined);
  });
  const [simulationEntry, setSimulationEntry] = useState<SimulationEntry>({ kind: "draft" });
  const [simulationToken, setSimulationToken] = useState(0);
  const [committeeRun, setCommitteeRun] = useState(() => new URLSearchParams(window.location.search).get("committee") || "");
  const [showCommitteeRuns, setShowCommitteeRuns] = useState(Boolean(committeeRun));
  const [committeeAnalysis, setCommitteeAnalysis] = useState(() => new URLSearchParams(window.location.search).get("result_kind") === "committee_simulation");
  const [showCommitteeArchive, setShowCommitteeArchive] = useState(false);
  const [initialManagementMethod, setInitialManagementMethod] = useState<ManagementSelection>();
  const [initialTemplate, setInitialTemplate] = useState<WorkspaceTemplate>();
  const [archiveConfig, setArchiveConfig] = useState<{ groupId: string; experiment: V6ExperimentRequest }>();
  const [composerStorageError, setComposerStorageError] = useState("");
  const [projects, setProjects] = useState<WorkspaceProject[]>([]);
  const [projectsError, setProjectsError] = useState("");
  const [projectRevision, setProjectRevision] = useState(0);
  const [storedProjectId, setProjectId] = useState(() => window.localStorage.getItem("mbe.v6ProjectId") ?? "");
  const activeProject = projects.find(({ id }) => id === storedProjectId);
  const projectId = storedProjectId || undefined;
  const [v6PreferredMethodId, setV6PreferredMethodId] = useState("");
  const [capabilities, setCapabilities] = useState<V6Capabilities | null>(null);
  const [capabilityError, setCapabilityError] = useState("");
  const [capabilityRevision, setCapabilityRevision] = useState(0);
  const [preferredMethodId, setPreferredMethodId] = useState(() => window.localStorage.getItem("mbe.v5PreferredMethodId") ?? "");
  const [preferredGroupId, setPreferredGroupId] = useState(() => new URLSearchParams(window.location.search).get("group") ?? (legacyWorkspace ? window.localStorage.getItem("mbe.v5FormalRunGroupId") ?? "" : ""));
  const [initialResultTab, setInitialResultTab] = useState<"artifacts" | undefined>(() => new URLSearchParams(window.location.search).get("view") === "artifacts" ? "artifacts" : undefined);
  const legacyLoadedRef = useRef(false);
  const [v1Stages, setV1Stages] = useState<V1StageStatus[]>([]);
  const [workloads, setWorkloads] = useState<V1WorkloadOption[]>([]);
  const [presets, setPresets] = useState<V1AblationPreset[]>([]);
  const [fabricTrace, setFabricTrace] = useState<V1FabricTraceStatus | null>(null);
  const [customForm, setCustomForm] = useState<V1CustomRunRequest>(defaultCustomForm);
  const [customSummary, setCustomSummary] = useState<V1SweepRow | null>(null);
  const [customFiles, setCustomFiles] = useState<V1SweepFile[]>([]);
  const [customMessage, setCustomMessage] = useState("尚未运行单链实验。");
  const [sweepRows, setSweepRows] = useState<V1SweepRow[]>([]);
  const [sweepFiles, setSweepFiles] = useState<V1SweepFile[]>([]);
  const [v1Report, setV1Report] = useState("");
  const [v2Runs, setV2Runs] = useState<V2RunSummary[]>([]);
  const [selectedRunId, setSelectedRunId] = useState("");
  const [selectedArtifacts, setSelectedArtifacts] = useState<V2Artifact[]>([]);
  const [traceSources, setTraceSources] = useState<V2TraceSource[]>([]);
  const [backends, setBackends] = useState<V2ChainBackend[]>([]);
  const [protocols, setProtocols] = useState<V2ProtocolInfo[]>([]);
  const [sweeps, setSweeps] = useState<V2SweepInfo[]>([]);
  const [calibrations, setCalibrations] = useState<V2CalibrationInfo[]>([]);
  const [fabricSmokeStatus, setFabricSmokeStatus] = useState<V2FabricSmokeStatus | null>(null);
  const [v2Result, setV2Result] = useState<Record<string, unknown> | null>(null);
  const [v2Artifacts, setV2Artifacts] = useState<V2Artifact[]>([]);
  const [sweepId, setSweepId] = useState("v2_baseline_sweep");
  const [calibrationId, setCalibrationId] = useState("v2_synthetic_calibration_sample");
  const [legacyBusy, setLegacyBusy] = useState("");
  const [legacyError, setLegacyError] = useState("");
  const [designDirty, setDesignDirty] = useState(false);
  const [pendingNavigation, setPendingNavigation] = useState<(() => void) | null>(null);
  const [designSaveRequestToken, setDesignSaveRequestToken] = useState(0);

  useEffect(() => { if (isLegacyPage(activePage) && !legacyLoadedRef.current) { legacyLoadedRef.current = true; void loadAll(); } }, [activePage]);

  useEffect(() => {
    if (legacyWorkspace) return;
    const controller = new AbortController();
    void listWorkspaceProjects({ archived: false }, controller.signal).then(({ items }) => {
      setProjects(items);
      setProjectsError("");
    }).catch((caught) => {
      if (!controller.signal.aborted) setProjectsError(errorMessage(caught));
    });
    return () => controller.abort();
  }, [projectRevision]);

  useEffect(() => {
    if (legacyWorkspace) return;
    const url = new URL(window.location.href);
    url.searchParams.set("page", activePage);
    if (activePage === "v6experiment") url.searchParams.set("kind", researchEntry === "management_committee" ? "joint" : "transaction");
    else if (activePage === "v6committee") url.searchParams.set("kind", "committee_simulation");
    else url.searchParams.delete("kind");
    if (activePage === "runs" && committeeAnalysis) url.searchParams.set("result_kind", "committee_simulation");
    else url.searchParams.delete("result_kind");
    if (committeeRun && (activePage === "runs" && committeeAnalysis || activePage === "runcenter" && showCommitteeRuns)) url.searchParams.set("committee", committeeRun);
    else url.searchParams.delete("committee");
    window.history.replaceState(null, "", url);
  }, [activePage, researchEntry, committeeAnalysis, committeeRun, showCommitteeRuns]);

  useEffect(() => {
    if (activePage !== "v6experiment") return;
    try { window.localStorage.setItem(composerKindKey(projectId), researchEntry); }
    catch { /* The composer reports storage failures for the draft itself. */ }
  }, [activePage, projectId, researchEntry]);

  function selectProject(id: string) {
    if (activePage === "v6experiment" && !canLeaveComposer()) return;
    setProjectId(id);
    setCommitteeRun("");
    setSimulationEntry({ kind: "draft" });
    setInitialManagementMethod(undefined);
    setInitialTemplate(undefined);
    setArchiveConfig(undefined);
    setV6PreferredMethodId("");
    setPreferredGroupId("");
    setInitialResultTab(undefined);
    syncRunLocation("");
    if (id) window.localStorage.setItem("mbe.v6ProjectId", id);
    else window.localStorage.removeItem("mbe.v6ProjectId");
  }

  function canLeaveComposer() {
    return !composerStorageError || window.confirm("实验草稿无法写入浏览器存储。确定离开当前草稿？");
  }

  const needsCapabilities = activePage === "research" || activePage === "v6experiment" || activePage === "controlplane" || activePage === "resources" || activePage === "archive";
  useEffect(() => {
    if (!needsCapabilities || capabilities) return;
    const controller = new AbortController();
    setCapabilityError("");
    void getV6Capabilities(controller.signal)
      .then(setCapabilities)
      .catch((caught) => {
        if (!controller.signal.aborted) setCapabilityError(errorMessage(caught));
      });
    return () => controller.abort();
  }, [needsCapabilities, capabilities, capabilityRevision]);

  const runnableV2 = useMemo(() => ({
    dual: backends.some((item) => item.backend_type === "local_virtual" && item.status === "runnable"),
    protocol: protocols.some((item) => item.name === "lock_mint_serial" && item.status === "runnable"),
    sweep: sweeps.some((item) => item.id === "v2_baseline_sweep"),
    calibration: calibrations.some((item) => item.id === "v2_synthetic_calibration_sample"),
  }), [backends, protocols, sweeps, calibrations]);

  function openResults(groupId: string, initialTab?: "artifacts") {
    setCommitteeAnalysis(false);
    setPreferredGroupId(groupId);
    setInitialResultTab(initialTab);
    syncRunLocation(groupId, initialTab);
    window.localStorage.setItem("mbe.v5FormalRunGroupId", groupId);
    setActivePage("runs");
  }

  function syncRunLocation(groupId: string, view?: "artifacts") {
    if (legacyWorkspace) return;
    const url = new URL(window.location.href);
    if (groupId) url.searchParams.set("group", groupId);
    else url.searchParams.delete("group");
    if (view) url.searchParams.set("view", view);
    else url.searchParams.delete("view");
    window.history.replaceState(null, "", url);
  }

  function openCommitteeSimulation(entry: SimulationEntry = { kind: "draft" }) {
    navigate("v6committee", () => {
      setSimulationEntry(entry);
      setSimulationToken((previous) => previous + 1);
    });
  }

  const restoreCommitteeSimulation = (config: SimulationConfig) => openCommitteeSimulation({ kind: "restore", config });
  const selectSimulationMethod = (modelId: string) => openCommitteeSimulation({ kind: "method", modelId });

  function openCommitteeRun(id: string) {
    setCommitteeRun(id);
    setShowCommitteeRuns(true);
    navigate("runcenter");
  }

  function openCommitteeResults(id: string) {
    navigate("runs", () => { setCommitteeRun(id); setCommitteeAnalysis(true); });
  }

  function openResearchExperiment(researchObject?: string, managementMethod?: ManagementSelection) {
    if (activePage === "v6experiment" && !canLeaveComposer()) return;
    navigate("v6experiment", () => {
      setV6PreferredMethodId("");
      setResearchEntry(researchObject ?? recentResearchObject(projectId));
      setInitialManagementMethod(managementMethod);
      setInitialTemplate(undefined);
      setArchiveConfig(undefined);
    });
  }

  function openV6WithMethod(configId: string) {
    setDesignDirty(false);
    setV6PreferredMethodId(configId);
    setResearchEntry("transaction_processing");
    setInitialManagementMethod(undefined);
    setInitialTemplate(undefined);
    setArchiveConfig(undefined);
    setActivePage("v6experiment");
  }

  function openTemplate(template: WorkspaceTemplate) {
    if (template.kind === "committee_simulation") { restoreCommitteeSimulation(template.payload as unknown as SimulationConfig); return; }
    navigate("v6experiment", () => {
      setV6PreferredMethodId("");
      const payload = template.payload;
      const scenario = payload.scenario as V6ExperimentRequest["scenario"] | undefined;
      const joint = template.kind === "management_method" || Boolean(scenario?.management || payload.management);
      setResearchEntry(typeof payload.research_object === "string" ? payload.research_object : joint ? "management_committee" : recentResearchObject(projectId));
      setInitialManagementMethod(undefined);
      setInitialTemplate(template);
      setArchiveConfig(undefined);
    });
  }

  function openArchivedExperiment(groupId: string, experiment: V6ExperimentRequest) {
    navigate("v6experiment", () => {
      setV6PreferredMethodId("");
      setResearchEntry(experiment.research_object);
      setInitialManagementMethod(undefined);
      setInitialTemplate(undefined);
      setArchiveConfig({ groupId, experiment });
    });
  }

  async function loadAll() {
    try {
      setLegacyBusy("正在加载平台状态...");
      const [status, workloadItems, presetItems, fabricStatus, latestCustom, customFileList, sweepSummary, sweepReport, sweepFileList, runs, sources, backendItems, protocolItems, sweepItems, calibrationItems, fabricSmoke] = await Promise.all([
        fetchV1Status(),
        fetchV1Workloads(),
        fetchV1AblationPresets(),
        fetchV1FabricTraceStatus(),
        fetchV1CustomRunSummary(),
        fetchV1CustomRunFiles(),
        fetchV1SweepSummary(),
        fetchV1SweepReport(),
        fetchV1SweepFiles(),
        fetchV2Runs(50),
        fetchV2TraceSources(),
        fetchV2ChainBackends(),
        fetchV2Protocols(),
        fetchV2Sweeps(),
        fetchV2CalibrationConfigs(),
        fetchV2FabricSmokeStatus(),
      ]);
      setV1Stages(status.stages);
      setWorkloads(workloadItems);
      setPresets(presetItems);
      setFabricTrace(fabricStatus);
      setCustomSummary(latestCustom.summary && Object.keys(latestCustom.summary).length ? latestCustom.summary : null);
      setCustomFiles(customFileList.files);
      setSweepRows(sweepSummary.rows);
      setV1Report(sweepReport.content || "");
      setSweepFiles(sweepFileList.files);
      setV2Runs(runs);
      setTraceSources(sources);
      setBackends(backendItems);
      setProtocols(protocolItems);
      setSweeps(sweepItems);
      setCalibrations(calibrationItems);
      setFabricSmokeStatus(fabricSmoke);
      setLegacyError("");
    } catch (caught) {
      setLegacyError(errorMessage(caught));
    } finally {
      setLegacyBusy("");
    }
  }

  function navigate(page: PageId, prepare?: () => void) {
    const enter = () => { prepare?.(); setActivePage(page); };
    if (activePage === "v5design" && designDirty && page !== "v5design") { setPendingNavigation(() => enter); return; }
    if (activePage === "v6experiment" && page !== "v6experiment" && !canLeaveComposer()) return;
    enter();
  }

  function openRunWithMethod(configId: string) {
    setDesignDirty(false); setPreferredMethodId(configId); window.localStorage.setItem("mbe.v5PreferredMethodId", configId); setActivePage("runexperiment");
  }

  async function runSingleChain() {
    const validation = validateCustomForm(customForm);
    if (validation) {
      setCustomMessage(validation);
      return;
    }
    try {
      setLegacyBusy("正在运行单链机制实验...");
      const result = await runV1CustomExperiment(customForm);
      setCustomSummary(result.summary);
      setCustomFiles(result.files);
      setCustomMessage(`运行完成：${result.run_id || result.output_dir}`);
      await refreshRuns(result.run_id);
      setLegacyError("");
    } catch (caught) {
      setCustomMessage(`运行失败：${errorMessage(caught)}`);
    } finally {
      setLegacyBusy("");
    }
  }

  async function runAblationSweep() {
    try {
      setLegacyBusy("正在运行 V1 sweep/report...");
      await runV1Sweep();
      const [summary, report, files] = await Promise.all([fetchV1SweepSummary(), fetchV1SweepReport(), fetchV1SweepFiles()]);
      setSweepRows(summary.rows);
      setV1Report(report.content || "");
      setSweepFiles(files.files);
      setLegacyError("");
    } catch (caught) {
      setLegacyError(errorMessage(caught));
    } finally {
      setLegacyBusy("");
    }
  }

  async function runDualReplay() {
    await runV2Action("正在运行双链回放...", () => runV2DualChainReplay());
  }

  async function runProtocolReplay() {
    await runV2Action("正在运行跨链协议基线...", () => runV2ProtocolReplay());
  }

  async function runSweepExperiment() {
    await runV2Action("正在运行批量对比与报告...", () => runV2Sweep(sweepId));
  }

  async function runCalibrationExperiment(id = calibrationId) {
    await runV2Action("正在运行真实链轨迹校准...", () => runV2Calibration(id));
  }

  async function runV2Action(message: string, action: () => Promise<Record<string, unknown>>) {
    try {
      setLegacyBusy(message);
      const result = await action();
      setV2Result(result);
      const artifacts = Array.isArray(result.artifacts) ? result.artifacts as V2Artifact[] : [];
      setV2Artifacts(artifacts);
      const runId = typeof result.run_id === "string" ? result.run_id : "";
      if (runId) await refreshRuns(runId);
      setLegacyError("");
    } catch (caught) {
      setLegacyError(errorMessage(caught));
    } finally {
      setLegacyBusy("");
    }
  }

  async function refreshFabricSmoke() {
    try {
      setFabricSmokeStatus(await fetchV2FabricSmokeStatus());
      setLegacyError("");
    } catch (caught) {
      setLegacyError(errorMessage(caught));
    }
  }

  async function refreshRuns(runId = selectedRunId) {
    const runs = await fetchV2Runs(50);
    setV2Runs(runs);
    const next = runId || runs[0]?.run_id || "";
    setSelectedRunId(next);
    if (next) {
      const response = await fetchV2RunArtifacts(next);
      setSelectedArtifacts(response.artifacts);
    }
  }

  async function selectRun(runId: string) {
    setSelectedRunId(runId);
    if (!runId) {
      setSelectedArtifacts([]);
      return;
    }
    try {
      setSelectedArtifacts((await fetchV2RunArtifacts(runId)).artifacts);
      setLegacyError("");
    } catch (caught) {
      setLegacyError(errorMessage(caught));
    }
  }

  function applyPreset(id: string) {
    const preset = presets.find((item) => item.id === id);
    setCustomForm((form) => ({
      ...form,
      preset: id,
      routing_policy: preset?.routing_policy ?? form.routing_policy,
      dual_track_enabled: preset?.dual_track_enabled ?? form.dual_track_enabled,
      hot_update_aggregation_enabled: preset?.hot_update_aggregation_enabled ?? form.hot_update_aggregation_enabled,
    }));
  }

  return <div className={legacyWorkspace ? "final-shell" : "mbe-v6-shell"}>
    {legacyWorkspace ? <aside className="final-sidebar" data-testid="primary-navigation">
      <div className="brand-block"><span>MBE</span><strong>元宇宙区块链实验平台</strong><small>方法、实验、运行与证据</small></div>
      {primaryNavGroups.map((group) => <nav key={group.title} aria-label={group.title}>
        <p>{group.title}</p>
        {group.items.map((item) => <button key={item.id} type="button" className={activePage === item.id ? "nav-active" : ""} onClick={() => item.id === "v6experiment" ? openResearchExperiment() : navigate(item.id)}>{item.label}</button>)}
      </nav>)}
    </aside> : <aside className="wb-sidebar" data-testid="primary-navigation">
      <div className="wb-brand"><span aria-hidden="true" className="wb-brand-mark">M</span><div><strong>MBE</strong><small>区块链实验平台</small></div></div>
      <nav aria-label="工作台">
        {workbenchNavigation.map((item) => {
          const current = item.id === activePage || (item.id === "v5design" && activePage === "controlplane") || (item.id === "v6experiment" && activePage === "v6committee");
          return <button key={item.id} type="button" className={current ? "nav-active" : ""} aria-current={current ? "page" : undefined}
            onClick={() => item.id === "v6experiment" && activePage !== item.id ? openResearchExperiment() : navigate(item.id)}>
            <span className="wb-nav-icon" aria-hidden="true">{item.icon}</span>{item.label}
          </button>;
        })}
      </nav>
      <div className="wb-sidebar-footer">MBE V6 · 研究工作台</div>
    </aside>}
    <main className={legacyWorkspace ? "final-main" : "wb-main"}>
      {legacyWorkspace ? <header className="final-topbar">
        <div><p className="eyebrow">当前后端：{API_BASE_URL}</p><h1>{pageTitle(activePage)}</h1></div>
        {isLegacyPage(activePage) && <button type="button" onClick={loadAll}>刷新历史平台状态</button>}
      </header> : <header className="wb-topbar">
        <label className="wb-topbar-select"><span>当前项目</span><select aria-label="当前项目" value={projectId ?? ""} onChange={(event) => selectProject(event.target.value)}>
          <option value="">所有项目</option>{projects.map((item) => <option key={item.id} value={item.id}>{item.name}</option>)}
        </select></label>
        <button type="button" className="wb-secondary" onClick={() => navigate("projects")}>管理项目</button>
        {projectsError && <span className="wb-muted" role="status">项目服务不可用</span>}
        <div className="wb-topbar-status"><Pill tone="blue">本地研究环境</Pill></div>
      </header>}
      <div className={legacyWorkspace ? undefined : "wb-content"}>
      {!legacyWorkspace && (isLegacyPage(activePage) || ["boundaries", "runexperiment", "workloads"].includes(activePage)) &&
        <PageHeading title={pageTitle(activePage)} actions={<><button type="button" className="wb-secondary" onClick={() => navigate("environment")}>运行环境 / 边界</button>{isLegacyPage(activePage) && <button type="button" className="wb-secondary" onClick={loadAll}>刷新历史平台状态</button>}</>} />}
      {isLegacyPage(activePage) && legacyBusy && <p className="notice">{legacyBusy}</p>}
      {isLegacyPage(activePage) && legacyError && <p className="file-error">{legacyError}</p>}
      <Suspense fallback={<p role="status" className="wb-muted">正在加载工作区…</p>}>
      {activePage === "overview" && <OverviewPage runnableV2={runnableV2} setActivePage={setActivePage} fabricSmokeStatus={fabricSmokeStatus} />}
      {activePage === "single" && <SingleChainPage form={customForm} setForm={setCustomForm} presets={presets} workloads={workloads} fabricTrace={fabricTrace} customSummary={customSummary} customFiles={customFiles} customMessage={customMessage} applyPreset={applyPreset} runSingleChain={runSingleChain} />}
      {activePage === "ablation" && <AblationPage rows={sweepRows} files={sweepFiles} report={v1Report} runAblationSweep={runAblationSweep} />}
      {activePage === "dual" && <DualPage backends={backends} result={v2Result} artifacts={v2Artifacts} runDualReplay={runDualReplay} />}
      {activePage === "protocol" && <ProtocolPage protocols={protocols} result={v2Result} artifacts={v2Artifacts} runProtocolReplay={runProtocolReplay} />}
      {activePage === "sweep" && <SweepPage sweeps={sweeps} sweepId={sweepId} setSweepId={setSweepId} result={v2Result as V2SweepRunResponse | null} artifacts={v2Artifacts} runSweepExperiment={runSweepExperiment} />}
      {activePage === "calibration" && <CalibrationPage calibrations={calibrations} calibrationId={calibrationId} setCalibrationId={setCalibrationId} fabricSmokeStatus={fabricSmokeStatus} refreshFabricSmoke={refreshFabricSmoke} result={v2Result as V2CalibrationRunResponse | null} artifacts={v2Artifacts} runCalibrationExperiment={runCalibrationExperiment} />}
      {!legacyWorkspace && (activePage === "v5design" || activePage === "controlplane") && <>
        <PageHeading title="方法设计" description="选择、配置和复用交易处理及委员会方法。" />
        <TabRow label="方法类型" active={activePage} tabs={[{ id: "v5design", label: "交易处理方法" }, { id: "controlplane", label: "委员会方法" }]} onSelect={navigate} />
      </>}
      {activePage === "v5design" && <>
        <V5MethodDesignPage workbench={!legacyWorkspace} onDirtyChange={setDesignDirty} saveRequestToken={designSaveRequestToken} onSaveRequestHandled={(token) => setDesignSaveRequestToken((current) => current === token ? 0 : current)} onOpenRun={openRunWithMethod} onOpenV6={openV6WithMethod} />
      </>}
      {activePage === "v3composer" && <V3ComposerPage onRunCompleted={(runId) => { void refreshRuns(runId); }} onNextToRunExperiment={() => setActivePage("runexperiment")} />}
      {activePage === "runexperiment" && <V5FormalRunPage preferredMethodId={preferredMethodId} onPreferredMethodConsumed={() => { setPreferredMethodId(""); window.localStorage.removeItem("mbe.v5PreferredMethodId"); }} onPreferredMethodUnavailable={() => { setPreferredMethodId(""); window.localStorage.removeItem("mbe.v5PreferredMethodId"); }} onOpenResults={openResults} />}
      {activePage === "research" && <ResearchOverview capabilities={capabilities} error={capabilityError} projectId={projectId} projects={projects}
        onRetry={() => setCapabilityRevision((value) => value + 1)} onCompose={openResearchExperiment} onOpenResults={openResults}
        onOpenProjects={() => navigate("projects")} onOpenRunCenter={() => navigate("runcenter")} onOpenEnvironment={() => navigate("environment")} />}
      {!legacyWorkspace && (activePage === "v6experiment" || activePage === "v6committee") && <TabRow label="实验方式"
        active={activePage === "v6committee" ? "simulation" : researchEntry === "management_committee" ? "joint" : "transaction"}
        tabs={[{ id: "transaction", label: "交易处理实验" }, { id: "simulation", label: "委员会仿真" }, { id: "joint", label: "委员会与业务联合实验" }]}
        onSelect={(type) => {
          if (type === "simulation") { if (activePage !== "v6committee") openCommitteeSimulation(); }
          else {
            const object = type === "joint" ? "management_committee" : "transaction_processing";
            if (activePage !== "v6experiment" || researchEntry !== object) openResearchExperiment(object);
          }
        }} />}
      {activePage === "v6experiment" && <V5FormalRunPage key={`${projectId ?? ""}/${researchEntry}/${initialManagementMethod ? JSON.stringify(initialManagementMethod) : ""}/${initialTemplate?.id ?? ""}/${archiveConfig?.groupId ?? ""}`} preferredMethodId={v6PreferredMethodId}
        onPreferredMethodConsumed={() => setV6PreferredMethodId("")}
        onPreferredMethodUnavailable={() => setV6PreferredMethodId("")} v6={{
        initialResearchObject: researchEntry, onResearchObjectChange: legacyWorkspace ? undefined : (object) => { if (object !== researchEntry) openResearchExperiment(object); },
        initialManagementMethod, initialTemplate, initialExperiment: archiveConfig?.experiment, projectId, capabilities, capabilityError,
        initialStep: archiveConfig || initialTemplate?.kind === "draft" ? "review"
          : initialTemplate?.kind === "topology" || initialTemplate?.kind === "scenario" ? initialTemplate.kind
          : initialManagementMethod || initialTemplate?.kind === "management_method" ? "method" : undefined,
        onExit: () => navigate("research"),
        onStorageError: setComposerStorageError,
        onStart: (groupId) => { setShowCommitteeRuns(false); setPreferredGroupId(groupId); syncRunLocation(groupId); setActivePage("runcenter"); },
      }} />}
      {activePage === "v6committee" && <CommitteeSimulationPage key={`${projectId ?? ""}/${simulationToken}`} projectId={projectId}
        entry={simulationEntry} onStart={openCommitteeRun} onBack={legacyWorkspace ? () => navigate("controlplane") : undefined} />}
      {activePage === "runcenter" && <>
        {!legacyWorkspace && <div className="wb-actions" aria-label="运行类型">
          <button type="button" className="wb-secondary" aria-pressed={!showCommitteeRuns} onClick={() => setShowCommitteeRuns(false)}>真实集群</button>
          <button type="button" className="wb-secondary" aria-pressed={showCommitteeRuns} onClick={() => setShowCommitteeRuns(true)}>委员会仿真</button>
        </div>}
        {showCommitteeRuns && !legacyWorkspace ? <CommitteeRunPanel key={projectId ?? ""} initialRun={committeeRun} projectId={projectId} onRestore={restoreCommitteeSimulation} onOpenResults={openCommitteeResults} />
          : <RunCenter key={projectId ?? ""} initialGroupId={preferredGroupId} projectId={projectId} onOpenResults={openResults} onCompose={openResearchExperiment} />}
      </>}
      {activePage === "v5realcluster" && <RealClusterWorkbench />}
      {activePage === "v4realism" && <RealismModePanel />}
      {activePage === "runs" && <>
        {!legacyWorkspace && <><PageHeading title="结果分析" description="查看实验结果、策略对照与原始证据。" />
          <TabRow label="结果类型" active={committeeAnalysis ? "simulation" : "real"}
            tabs={[{ id: "real", label: "真实集群" }, { id: "simulation", label: "委员会仿真" }]}
            onSelect={(type) => setCommitteeAnalysis(type === "simulation")} /></>}
        {committeeAnalysis && !legacyWorkspace ? <CommitteeRunPanel key={projectId ?? ""} analysis projectId={projectId} initialRun={committeeRun} onSelectRun={setCommitteeRun} onRestore={restoreCommitteeSimulation} />
          : <V5ResultsPage key={projectId ?? ""} workbench={!legacyWorkspace} projectId={projectId} preferredGroupId={preferredGroupId} initialTab={initialResultTab} />}
      </>}
      {activePage === "projects" && <WorkspaceProjects projectId={projectId} onSelectProject={selectProject} onChange={() => setProjectRevision((value) => value + 1)} onOpenResults={openResults} onOpenTemplate={openTemplate} />}
      {activePage === "resources" && <ResourcesPage projectId={projectId} capabilities={capabilities} error={capabilityError}
        onApplyTemplate={openTemplate} onSimulate={selectSimulationMethod} onCompose={(selection) => openResearchExperiment("management_committee", selection)} />}
      {activePage === "archive" && <>
        <div className="wb-actions" aria-label="档案运行类型">
          <button type="button" className="wb-secondary" aria-pressed={!showCommitteeArchive} onClick={() => setShowCommitteeArchive(false)}>真实集群</button>
          <button type="button" className="wb-secondary" aria-pressed={showCommitteeArchive} onClick={() => setShowCommitteeArchive(true)}>委员会仿真</button>
        </div>
        {showCommitteeArchive ? <CommitteeRunPanel key={projectId ?? ""} archive projectId={projectId} onRestore={restoreCommitteeSimulation} onOpenResults={openCommitteeResults} />
          : <ArchivePage key={projectId ?? ""} projectId={projectId} capabilities={capabilities} onOpenResults={(id) => openResults(id, "artifacts")} onOpenConfiguration={openArchivedExperiment} />}
      </>}
      {activePage === "environment" && <EnvironmentPage legacyLinks={[
        ["真实性边界详情", () => navigate("boundaries")], ["历史平台与高级工具", () => navigate("advanced")],
        ["旧版实验运行", () => navigate("runexperiment")], ["历史实验产物", () => navigate("artifacts")],
      ]} />}
      {activePage === "controlplane" && <ControlPlanePage key={projectId ?? ""} embedded={!legacyWorkspace} capabilities={capabilities} error={capabilityError} projectId={projectId} onBack={() => navigate("v5design")} onSimulate={selectSimulationMethod} onCompose={(selection) => openResearchExperiment("management_committee", selection)} />}
      {activePage === "artifacts" && <RunHistoryPage runs={v2Runs} selectedRunId={selectedRunId} artifacts={selectedArtifacts} selectRun={selectRun} refreshRuns={() => refreshRuns()} />}
      {activePage === "workloads" && <V5WorkloadLibraryPage />}
      {activePage === "boundaries" && <BoundariesPage />}
      {activePage === "developer" && <DeveloperPage traceSources={traceSources} backends={backends} protocols={protocols} sweeps={sweeps} calibrations={calibrations} v1Stages={v1Stages} />}
      {activePage === "advanced" && <AdvancedPage setActivePage={navigate} traceSources={traceSources} backends={backends} protocols={protocols} sweeps={sweeps} calibrations={calibrations} v1Stages={v1Stages} />}
      </Suspense>
      {pendingNavigation && <div className="modal-backdrop" role="dialog" aria-modal="true" aria-label="未保存方法设计"><article className="final-card"><h2>当前方法设计尚未保存</h2><p>直接离开后，运行实验不会使用这些修改。</p><div className="button-row"><button type="button" onClick={() => { setDesignSaveRequestToken((value) => value + 1); setPendingNavigation(null); }}>保存并进入运行实验</button><button type="button" onClick={() => { setDesignDirty(false); setPendingNavigation(null); pendingNavigation(); }}>放弃修改并离开</button><button type="button" className="v3-secondary-button" onClick={() => setPendingNavigation(null)}>继续编辑</button></div></article></div>}
      </div>
    </main>
  </div>;
}

function OverviewPage({ runnableV2, setActivePage, fabricSmokeStatus }: { runnableV2: Record<string, boolean>; setActivePage: (page: PageId) => void; fabricSmokeStatus: V2FabricSmokeStatus | null }) {
  return <section className="page-grid">
    <article className="overview-hero"><p className="eyebrow">平台总览</p><h2>V3-ready 本地模块化跨链实验平台</h2><p>V2 已把 registry、trace source、job/artifact、dual-chain replay、protocol baseline、sweep/report、chain-backed calibration 串成可演示的本地实验平台。</p><BoundaryNote /></article>
    <CapabilityGrid items={[
      ["V1 单链 MetaTrack 实验", "可运行", "single"],
      ["V2.5 双链回放实验", runnableV2.dual ? "可运行" : "不可用", "dual"],
      ["V2.6 跨链协议基线", runnableV2.protocol ? "可运行" : "不可用", "protocol"],
      ["V2.8 批量对比与报告", runnableV2.sweep ? "可运行" : "不可用", "sweep"],
      ["V2.9 真实链轨迹校准", fabricSmokeStatus?.status === "ready" ? "Fabric trace ready" : "synthetic 可运行 / Fabric 视 trace 状态", "calibration"],
      ["V3 live backend", "规划中", "boundaries"],
    ]} setActivePage={setActivePage} />
  </section>;
}

function CapabilityGrid({ items, setActivePage }: { items: [string, string, PageId][]; setActivePage: (page: PageId) => void }) {
  return <div className="final-card-grid">{items.map(([title, status, page]) => <article key={title} className="final-card"><StatusBadge status={status.includes("规划") ? "planned" : status.includes("不可") ? "blocked" : "runnable"} /><h3>{title}</h3><p>{status}</p><button type="button" onClick={() => setActivePage(page)}>进入</button></article>)}</div>;
}

function SingleChainPage(props: {
  form: V1CustomRunRequest;
  setForm: (form: V1CustomRunRequest) => void;
  presets: V1AblationPreset[];
  workloads: V1WorkloadOption[];
  fabricTrace: V1FabricTraceStatus | null;
  customSummary: V1SweepRow | null;
  customFiles: V1SweepFile[];
  customMessage: string;
  applyPreset: (id: string) => void;
  runSingleChain: () => void;
}) {
  const { form, setForm } = props;
  return <section className="page-grid">
    <InfoPanel title="单链机制实验（MetaTrack）" note="只展示 V1 single-chain 机制：co-access routing、dual-track execution、hot update aggregation。Fabric 轨迹只回放已有 trace，不启动 Fabric。" />
    <article className="final-card wide">
      <h3>实验配置</h3>
      <div className="form-grid">
        <label><span>数据来源</span><select value={form.source_type} onChange={(e) => setForm({ ...form, source_type: e.target.value })}><option value="synthetic">合成负载回放（synthetic_replay）</option><option value="existing_trace">已有轨迹回放（existing_trace_replay）</option><option value="chain_backed">Fabric 轨迹回放（网页只 replay）</option></select></label>
        <label><span>workload</span><select value={form.workload} onChange={(e) => setForm({ ...form, workload: e.target.value })}>{props.workloads.filter((item) => item.source_type === "synthetic").map((item) => <option key={item.id} value={item.id}>{item.label}（{item.id}）</option>)}</select></label>
        <label><span>机制组合</span><select value={form.preset} onChange={(e) => props.applyPreset(e.target.value)}>{props.presets.map((preset) => <option key={preset.id} value={preset.id}>{preset.id}</option>)}</select></label>
        {form.source_type === "existing_trace" && <label><span>trace_path</span><input value={form.trace_path ?? ""} onChange={(e) => setForm({ ...form, trace_path: e.target.value })} /></label>}
        {form.source_type === "chain_backed" && <label><span>trace_path</span><input value=".cache/fabric_smoke/latest/trace.jsonl.gz" disabled /></label>}
      </div>
      <div className="toggle-row">
        <label><input type="checkbox" checked={form.routing_policy === "co_access"} onChange={(e) => setForm({ ...form, routing_policy: e.target.checked ? "co_access" : "hash", preset: "custom" })} /> 共访问路由（co_access）</label>
        <label><input type="checkbox" checked={form.dual_track_enabled} onChange={(e) => setForm({ ...form, dual_track_enabled: e.target.checked, preset: "custom" })} /> 双轨执行（dual_track）</label>
        <label><input type="checkbox" checked={form.hot_update_aggregation_enabled} onChange={(e) => setForm({ ...form, hot_update_aggregation_enabled: e.target.checked, preset: "custom" })} /> 热更新聚合（hot_update_aggregation）</label>
      </div>
      <button type="button" onClick={props.runSingleChain}>运行单链实验</button>
      <p className="muted">{props.customMessage}</p>
      {form.source_type === "synthetic" && <p className="acceptance-note">当前为小规模 synthetic/smoke 输入，用于验证流程；完整性能对比请使用 sweep/report 或更大 workload。</p>}
      {(form.source_type === "existing_trace" || form.source_type === "chain_backed") && <p className="acceptance-note">轨迹模式会复用已有 trace；网页不启动链，也不会自动生成真实链数据。</p>}
      <p className="muted">Fabric trace 状态：{props.fabricTrace?.message ?? "未检查"}。网页不会启动 Docker/Fabric/network.sh。</p>
    </article>
    <MetricsCard title="最新单链结果" row={props.customSummary} keys={["tx_count", "success_count", "failed_count", "throughput_tps", "avg_latency_ms", "p95_latency_ms", "p99_latency_ms"]} />
    <article className="final-card wide"><p className="acceptance-note">当前样例 trace 的虚拟延迟分布可能较窄，avg/p95/p99 可能相同。若 `latency.csv` 中每笔 latency 本身相同，这不是前端字段绑定错误；请使用更大 workload 或 sweep/report 观察分布差异。</p></article>
    <LegacyArtifactList files={props.customFiles} urlFor={v1CustomRunFileDownloadURL} preferred={["summary.csv", "latency.csv", "runtime.log", "report.md"]} />
  </section>;
}

function AblationPage({ rows, files, report, runAblationSweep }: { rows: V1SweepRow[]; files: V1SweepFile[]; report: string; runAblationSweep: () => void }) {
  return <section className="page-grid">
    <InfoPanel title="单链消融对比" note="对比 baseline_hash_only、co_access_only、co_access_dual_track、full_v1。当前默认使用小规模 smoke trace，结果用于验证配置链路和产物生成。" />
    <article className="final-card wide"><p className="acceptance-note">当前消融结果为 smoke-level validation，仅验证配置链路、机制开关传递和产物生成，不代表最终机制效果。若四组 TPS/P99 相同，请同时查看 routing/dual-track/aggregation 机制指标。</p><button type="button" onClick={runAblationSweep}>运行 V1 sweep / report</button><div className="table-scroll"><table><thead><tr><th>name</th><th>TPS</th><th>P99 latency</th><th>aggregation saved</th><th>fast track</th><th>routing policy</th></tr></thead><tbody>{rows.map((row) => <tr key={String(row.name)}><td>{String(row.name)}</td><td>{formatMetricValue(row.throughput_tps, "tps")}</td><td>{formatMetricValue(row.p99_latency_ms, "latency")}</td><td>{formatMetricValue(row.aggregation_saved_commit_count, "count")}</td><td>{formatMetricValue(row.fast_track_tx_count, "count")}</td><td>{String(row.routing_policy ?? "-")}</td></tr>)}</tbody></table></div></article>
    <LegacyArtifactList files={files} urlFor={v1SweepFileDownloadURL} preferred={["sweep_summary.csv", "sweep_summary.json", "report.md"]} />
    <article className="final-card wide"><h3>报告摘要</h3><pre>{report || "尚未生成 report.md"}</pre></article>
  </section>;
}

function DualPage({ backends, result, artifacts, runDualReplay }: { backends: V2ChainBackend[]; result: Record<string, unknown> | null; artifacts: V2Artifact[]; runDualReplay: () => void }) {
  return <section className="page-grid">
    <InfoPanel title="双链回放实验（V2.5）" note="本地虚拟时间回放，不是真实链执行。planned live backend 不显示运行按钮。" />
    <div className="final-card-grid">{backends.map((backend) => <article key={backend.backend_type} className="final-card"><BackendBadge backendType={backend.backend_type} /><StatusBadge status={backend.status} /><p>virtual={String(backend.supports_virtual_time)} replay={String(backend.supports_replay)} real={String(backend.supports_real_time)}</p></article>)}</div>
    <ActionResultCard title="运行双链回放" button="运行双链回放" onRun={runDualReplay} result={result} keys={["run_id", "data_truth_label", "backend_type", "source_backend_type", "target_backend_type", "cross_tx_count", "stage_record_count", "finality_wait_time_ms", "source_wait_time_ms", "target_wait_time_ms", "chain_speed_imbalance"]} artifacts={artifacts} />
  </section>;
}

function ProtocolPage({ protocols, result, artifacts, runProtocolReplay }: { protocols: V2ProtocolInfo[]; result: Record<string, unknown> | null; artifacts: V2Artifact[]; runProtocolReplay: () => void }) {
  return <section className="page-grid">
    <InfoPanel title="跨链协议基线（V2.6）" note="本地协议基线回放，不是生产级跨链桥。这不是 MetaFlow；committee_bridge_basic 不包含真实签名或证明。" />
    <div className="final-card-grid">{protocols.map((protocol) => <article key={protocol.name} className="final-card"><StatusBadge status={protocol.status} /><h3>{protocol.name === "disabled" ? "无跨链协议对照项（disabled）" : protocol.name}</h3><p>{protocol.reason}</p></article>)}</div>
    <ActionResultCard title="运行协议基线" button="运行协议基线" onRun={runProtocolReplay} result={result} keys={["run_id", "protocol_truth", "data_truth_label", "backend_type"]} artifacts={artifacts} />
  </section>;
}

function SweepPage({ sweeps, sweepId, setSweepId, result, artifacts, runSweepExperiment }: { sweeps: V2SweepInfo[]; sweepId: string; setSweepId: (id: string) => void; result: V2SweepRunResponse | null; artifacts: V2Artifact[]; runSweepExperiment: () => void }) {
  return <section className="page-grid">
    <InfoPanel title="批量对比与报告（V2.8）" note="本地 sweep/report，不是真实链实验。报告可下载，普通页面不展开 raw case artifacts。" />
    <article className="final-card wide"><label><span>sweep 类型</span><select value={sweepId} onChange={(e) => setSweepId(e.target.value)}>{sweeps.map((sweep) => <option key={sweep.id} value={sweep.id}>{sweep.name}（{sweep.id}）</option>)}</select></label><button type="button" onClick={runSweepExperiment}>运行批量实验</button></article>
    <MetricsCard title="批量实验结果" row={result?.summary as V1SweepRow | undefined ?? null} keys={["sweep_id", "case_count", "completed_count", "failed_count", "data_truth_label", "backend_type"]} />
    <ArtifactList artifacts={artifacts} />
  </section>;
}

function CalibrationPage({ calibrations, calibrationId, setCalibrationId, fabricSmokeStatus, refreshFabricSmoke, result, artifacts, runCalibrationExperiment }: { calibrations: V2CalibrationInfo[]; calibrationId: string; setCalibrationId: (id: string) => void; fabricSmokeStatus: V2FabricSmokeStatus | null; refreshFabricSmoke: () => void; result: V2CalibrationRunResponse | null; artifacts: V2Artifact[]; runCalibrationExperiment: (id?: string) => void }) {
  return <section className="page-grid">
    <InfoPanel title="真实链轨迹校准（V2.9）" note="这是 chain-backed trace calibration，不是 V3 live backend。网页不控制 Fabric。" />
    <div className="final-card-grid">
      <article className="final-card"><h3>合成样例校准</h3><p>用于验证 calibration 流程，不是真实链数据。</p></article>
      <article className="final-card"><h3>Fabric 轨迹校准</h3><p>使用已有 Fabric smoke trace。网页不启动 Docker/Fabric/network.sh，不是 FabricLiveBackend。</p></article>
    </div>
    <article className="final-card wide"><label><span>calibration config</span><select value={calibrationId} onChange={(e) => setCalibrationId(e.target.value)}>{calibrations.map((item) => <option key={item.id} value={item.id}>{item.name}（{item.id}）</option>)}</select></label><div className="button-row"><button type="button" onClick={refreshFabricSmoke}>检查 Fabric 轨迹状态</button><button type="button" onClick={() => runCalibrationExperiment("v2_synthetic_calibration_sample")}>运行合成样例校准</button><button type="button" onClick={() => runCalibrationExperiment("v2_fabric_smoke_calibration")}>运行 Fabric 轨迹校准</button></div></article>
    <article className="final-card wide"><h3>Fabric 轨迹状态</h3><StatusBadge status={fabricSmokeStatus?.status ?? "unknown"} /><p>{fabricSmokeStatus?.status === "missing" ? "Fabric 轨迹文件缺失。" : "Fabric 轨迹文件状态取决于本机已有文件。"}</p><pre>{fabricSmokeStatus?.cli_command ?? "python scripts/v1_fabric_smoke.py --strict --channel mbechannel --out .cache/fabric_smoke/latest"}</pre><p className="muted">网页不会启动 Fabric / Docker / network.sh。</p></article>
    <MetricsCard title="校准结果" row={result?.summary as V1SweepRow | undefined ?? null} keys={["calibration_id", "matched_record_count", "unmatched_observed_count", "avg_abs_latency_error_ms", "data_truth_label", "calibration_truth"]} />
    <ArtifactList artifacts={artifacts} />
  </section>;
}

function RunHistoryPage({ runs, selectedRunId, artifacts, selectRun, refreshRuns }: { runs: V2RunSummary[]; selectedRunId: string; artifacts: V2Artifact[]; selectRun: (id: string) => void; refreshRuns: () => void }) {
  const selectedRun = runs.find((run) => run.run_id === selectedRunId) || null;
  const summary = selectedRun ? selectedRun as Record<string, unknown> : null;
  const logArtifacts = artifacts.filter((artifact) => /runtime\.log|consensus|txpool|execution|pbft|network|log/i.test(artifact.name));
  return <section className="page-grid">
    <article className="final-card wide page-hero">
      <p className="eyebrow">Results and Artifacts</p>
      <h2>结果与产物</h2>
      <p>选择 run 或 run group，查看指标图表、日志摘要和产物下载。</p>
      <p className="muted">当前仍分为 V2/V3 历史 run artifacts 与 V4 realism artifacts；后续会通过统一 run registry 合并入口。</p>
    </article>
    <article className="final-card wide">
      <div className="button-row"><button type="button" onClick={refreshRuns}>刷新运行记录</button></div>
      <label><span>选择 run</span><select value={selectedRunId} onChange={(e) => selectRun(e.target.value)}><option value="">请选择</option>{runs.map((run) => <option key={run.run_id} value={run.run_id}>{run.run_id} / {run.stage} / {run.status}</option>)}</select></label>
    </article>
    <article className="final-card wide">
      <p className="eyebrow">Summary</p>
      <h3>摘要卡片</h3>
      {selectedRun ? (
        <dl className="result-summary-grid">
          <div><dt>run_id</dt><dd>{selectedRun.run_id}</dd></div>
          <div><dt>status</dt><dd><StatusBadge status={selectedRun.status} /></dd></div>
          <div><dt>stage</dt><dd>{selectedRun.stage}</dd></div>
          <div><dt>source</dt><dd>{selectedRun.source}</dd></div>
          <div><dt>artifact_count</dt><dd>{selectedRun.artifact_count}</dd></div>
          <div><dt>report_available</dt><dd>{String(selectedRun.report_available)}</dd></div>
        </dl>
      ) : <p className="muted">请选择一个 run 查看摘要。</p>}
    </article>
    <article className="final-card wide">
      <ResultChartPanel summary={summary} artifacts={artifacts} />
    </article>
    <article className="final-card wide">
      <RunStageFlow summary={summary} />
    </article>
    <article className="final-card wide">
      <p className="eyebrow">Logs</p>
      <h3>日志摘要</h3>
      {logArtifacts.length ? (
        <div className="log-summary-list">
          {logArtifacts.map((artifact) => (
            <div key={artifact.name}>
              <strong>{artifact.name}</strong>
              <small>{artifact.size_bytes} bytes</small>
              <a href={v2ArtifactDownloadURL(artifact.download_url)}>下载</a>
            </div>
          ))}
        </div>
      ) : <p className="muted">未发现 runtime.log / consensus / txpool / execution 等日志产物。</p>}
    </article>
    <article className="final-card wide">
      <p className="eyebrow">Downloads</p>
      <h3>下载区</h3>
      <div className="download-grid">
        <div className="download-card">
          <strong>单文件下载</strong>
          <p className="muted">下方产物列表继续提供单文件下载。</p>
        </div>
        <div className="download-card">
          <strong>下载全部</strong>
          <span className="download-disabled">暂不可用</span>
          <p className="muted">通用一键下载将在统一 run registry 后支持。</p>
        </div>
      </div>
    </article>
    <div className="final-card-grid">{runs.map((run) => <article key={run.run_id} className="final-card"><StatusBadge status={run.status} /><h3>{run.run_id}</h3><p>{run.stage} / {run.source}</p><TruthBadge label={run.data_truth_label} /><p>artifacts={run.artifact_count} report={String(run.report_available)}</p></article>)}</div>
    <ArtifactList artifacts={artifacts} />
  </section>;
}

function BoundariesPage() {
  return <section className="page-grid"><InfoPanel title="真实性边界" note="V5 real_cluster 是本地研究运行时，不是生产级区块链。" /><article className="final-card wide"><h3>已实现能力</h3><ul className="boundary-list"><li>每个逻辑节点独立 OS 进程、localhost TCP、签名交易、每节点独立交易池、PBFT 风格法定人数消息、确定性执行、本地持久化状态/区块/回执/交易索引、状态根一致性证据、跨片中继与最终确认、真实运行产物，以及无静默回退。</li><li>V5 workload source 可选择模拟负载或本地注册数据集；真实数据集先通过 adapter 规范化为通用 canonical workload record，再进入 real_cluster。</li></ul><h3>未声明能力</h3><ul className="boundary-list"><li>production blockchain=false；production PBFT=false；完整拜占庭安全=false；多服务器部署=false。</li><li>Fabric/EVM 实时后端=false；production exactly-once=false；跨片可靠重传与中途重启闭环=false。</li><li>Decentraland replay 是 research-grade workload modelling，不等同于 Polygon EVM 执行、合约字节码回放或完整链状态回放。</li></ul></article></section>;
}

function DeveloperPage(props: { traceSources: V2TraceSource[]; backends: V2ChainBackend[]; protocols: V2ProtocolInfo[]; sweeps: V2SweepInfo[]; calibrations: V2CalibrationInfo[]; v1Stages: V1StageStatus[] }) {
  return <section className="page-grid">
    <InfoPanel title="开发者模式" note="仅用于调试。raw JSON、capabilities、limitations、blocked_by 等信息默认不干扰普通实验流程。" />
    <article className="final-card wide"><details><summary>V2 调试控制台（旧 Dashboard）</summary><V2Dashboard /></details></article>
    <article className="final-card wide"><details><summary>Raw API / JSON</summary><pre>{JSON.stringify(props, null, 2)}</pre></details></article>
  </section>;
}

function WorkloadLibraryPage() {
  return <section className="page-grid">
    <InfoPanel title="负载库" note="当前正式负载为确定性签名合成负载，支持片内、跨片与超时退款工况。" />
    <article className="final-card wide"><p>cross_shard_ratio 与 timeout_every 只用于模拟负载；真实数据集负载通过 workload_source、dataset manifest 和 adapter 选择原始窗口或派生偏斜物化。</p><p>Decentraland 是首个正式 adapter；其它来源可通过新增 manifest + adapter，或提供符合 canonical_csv_v1 的通用字段文件接入。</p></article>
    <article className="final-card wide">
      <h3>负载接入边界</h3>
      <p className="muted">V5 Formal 当前仅运行确定性签名合成负载。它是合成输入，不是实际元宇宙数据或真实公链数据集；执行前请在运行实验中预览正式实验矩阵。</p>
    </article>
  </section>;
}

function AdvancedPage(props: { setActivePage: (page: PageId) => void; traceSources: V2TraceSource[]; backends: V2ChainBackend[]; protocols: V2ProtocolInfo[]; sweeps: V2SweepInfo[]; calibrations: V2CalibrationInfo[]; v1Stages: V1StageStatus[] }) {
  const entries: Array<[PageId, string, string]> = [
    ["v5realcluster", "V5 真实集群单次调试", "用于单次开发与诊断；正式实验主入口是 Formal RunGroup。"],
    ["v3composer", "V3 Composer（历史兼容）", "历史兼容与回归入口。"],
    ["v4realism", "V4 真实性验证（历史）", "历史真实性验证证据。"],
    ["artifacts", "V1/V2 运行记录与产物（历史）", "历史 V1/V2 运行记录与产物。"],
    ["overview", "平台总览", "历史 V1/V2 总览入口"],
    ["single", "V1 单链机制实验", "MetaTrack 早期单链机制实验"],
    ["ablation", "V1 单链消融对比", "早期单链 sweep / report"],
    ["dual", "V2 双链回放实验", "本地虚拟双链回放"],
    ["protocol", "V2 跨链协议基线", "本地协议基线回放"],
    ["sweep", "V2 批量对比与报告", "V2 sweep / report"],
    ["calibration", "V2 真实链轨迹校准", "已有 trace 的校准回放"],
    ["developer", "开发者模式", "Raw JSON 与旧调试面板"],
  ];
  return (
    <section className="page-grid" data-testid="advanced-navigation">
      <InfoPanel title="高级功能" note="旧 V1/V2/V3/V4 与单次 V5 Workbench 保留为历史兼容、回归和开发调试入口，但不干扰当前 V5 Design → Run → Results 主流程。" />
      <div className="final-card-grid">
        {entries.map(([page, title, note]) => (
          <article key={page} className="final-card">
            <h3>{title}</h3>
            <p>{note}</p>
            <button type="button" onClick={() => props.setActivePage(page)}>进入</button>
          </article>
        ))}
      </div>
      <details className="final-card wide v3-foldout">
        <summary className="v3-foldout-summary">开发者调试详情</summary>
        <DeveloperPage traceSources={props.traceSources} backends={props.backends} protocols={props.protocols} sweeps={props.sweeps} calibrations={props.calibrations} v1Stages={props.v1Stages} />
      </details>
    </section>
  );
}

function InfoPanel({ title, note }: { title: string; note: string }) {
  return <article className="final-card wide"><h2>{title}</h2><p>{note}</p></article>;
}

function BoundaryNote() {
  return <p className="boundary-note">当前 V2 是本地 replay / calibration 实验平台，不是真实链实时部署平台。local_virtual backend 不是真实链；protocol baseline 不是生产级跨链桥；FabricLiveBackend / EVMLiveBackend 属于 V3 规划。</p>;
}

function ActionResultCard({ title, button, onRun, result, keys, artifacts }: { title: string; button: string; onRun: () => void; result: Record<string, unknown> | null; keys: string[]; artifacts: V2Artifact[] }) {
  const summary = (result?.summary && typeof result.summary === "object" ? result.summary : {}) as Record<string, unknown>;
  const merged = result ? { ...summary, ...result } as V1SweepRow : null;
  return <article className="final-card wide"><h3>{title}</h3><button type="button" onClick={onRun}>{button}</button>{result ? <><MetricsCard title="运行结果" row={merged} keys={keys} /><ArtifactList artifacts={artifacts} /></> : <p className="muted">尚未运行；不会显示旧 artifact。</p>}</article>;
}

function MetricsCard({ title, row, keys }: { title: string; row: V1SweepRow | null; keys: string[] }) {
  return <article className="final-card wide"><h3>{title}</h3>{row ? <dl className="metrics-grid compact">{keys.map((key) => <div key={key}><dt>{key}</dt><dd>{formatMetricByKey(key, row[key])}</dd></div>)}</dl> : <p className="muted">暂无结果。</p>}</article>;
}

function LegacyArtifactList({ files, urlFor, preferred }: { files: V1SweepFile[]; urlFor: (name: string) => string; preferred: string[] }) {
  return <article className="final-card wide"><h3>产物下载</h3><ul className="file-list">{preferred.map((name) => {
    const file = files.find((item) => item.name === name);
    return <li key={name}><span>{name}<small>{artifactDescription(name)}</small></span><span className={file ? "file-present" : "file-missing"}>{file ? `${file.size_bytes} bytes` : "缺失"}</span>{file ? <a href={urlFor(name)}>下载</a> : <span>-</span>}</li>;
  })}</ul></article>;
}

function ArtifactList({ artifacts }: { artifacts: V2Artifact[] }) {
  return <article className="final-card wide"><h3>产物下载</h3>{artifacts.length ? <ul className="file-list">{artifacts.map((artifact) => <li key={artifact.name}><span>{artifact.name}<small>{artifactDescription(artifact.name)}</small></span><span className="file-present">{artifact.size_bytes} bytes</span><a href={v2ArtifactDownloadURL(artifact.download_url)}>下载</a></li>)}</ul> : <p className="muted">暂无可下载产物。</p>}</article>;
}

function StatusBadge({ status }: { status: string }) {
  const cls = status === "runnable" || status === "completed" || status === "可运行" ? "badge-success" : status === "planned" || status === "blocked" || status === "missing" ? "badge-planned" : status === "failed" || status === "invalid" ? "badge-danger" : "badge-cli";
  const text: Record<string, string> = { runnable: "可运行", planned: "规划中", experimental: "实验性", invalid: "不可用", completed: "完成", failed: "失败", running: "运行中", created: "已创建", blocked: "阻塞", missing: "缺失" };
  return <span className={`badge ${cls}`}>{text[status] ?? status}</span>;
}

function TruthBadge({ label }: { label: string }) {
  const text: Record<string, string> = {
    synthetic_replay: "合成回放 / 非真实链",
    existing_trace_replay: "轨迹回放 / 不启动链",
    fabric_chain_backed_trace_replay: "Fabric 轨迹 / 网页回放",
    public_chain_imported_trace_semantic_unknown: "公链轨迹 / 语义未知",
    planned_cross_chain_replay: "规划回放 / 不可运行",
  };
  return <span className="badge badge-cli">{text[label] ?? label}</span>;
}

function BackendBadge({ backendType }: { backendType: string }) {
  const normalized = backendType === "fabric_live" ? "fabric_live_planned" : backendType === "evm_live" ? "evm_live_planned" : backendType;
  const text: Record<string, string> = {
    local_virtual: "本地虚拟 / 非真实链",
    trace_replay: "轨迹回放",
    fabric_live_planned: "Fabric Live / V3 规划",
    evm_live_planned: "EVM Live / V3 规划",
  };
  return <span className={`badge ${normalized.includes("planned") ? "badge-planned" : "badge-success"}`}>{text[normalized] ?? backendType}</span>;
}

function pageTitle(page: PageId): string {
  const title = legacyWorkspace ? undefined : workbenchNavigation.find((item) => item.id === page)?.label;
  return title ?? primaryNavGroups.flatMap((group) => group.items).find((item) => item.id === page)?.label ?? (page === "v4realism" ? "V4 真实性验证详情" : "平台总览");
}

function isLegacyPage(page: PageId): boolean {
  return ["overview", "single", "ablation", "dual", "protocol", "sweep", "calibration", "artifacts", "developer", "advanced", "v3composer", "v4realism", "v5realcluster"].includes(page);
}

function validateCustomForm(form: V1CustomRunRequest): string {
  if (!Number.isFinite(form.tx_count) || form.tx_count < 1 || form.tx_count > 100000) return "tx_count 必须在 1 到 100000 之间。";
  if (form.source_type === "existing_trace" && !form.trace_path) return "已有轨迹回放需要 trace_path。";
  return "";
}

function formatMetricByKey(key: string, value: V1SweepRow[string]): string {
  if (key.includes("throughput") || key.endsWith("_tps")) return formatMetricValue(value, "tps");
  if (key.includes("latency") || key.includes("wait_time") || key.includes("_time_ms")) return formatMetricValue(value, "latency");
  if (key.includes("ratio")) return formatMetricValue(value, "ratio");
  if (key.includes("count") || key.endsWith("_depth")) return formatMetricValue(value, "count");
  return value === undefined || value === null || value === "" ? "-" : String(value);
}

function formatMetricValue(value: V1SweepRow[string], kind: "tps" | "latency" | "ratio" | "count"): string {
  if (value === undefined || value === null || value === "") return "-";
  const numeric = Number(value);
  if (!Number.isFinite(numeric)) return String(value);
  if (kind === "tps") return `${numeric.toFixed(2)} TPS`;
  if (kind === "latency") return `${numeric.toFixed(2)} ms`;
  if (kind === "ratio") return numeric <= 1 ? `${(numeric * 100).toFixed(2)}%` : numeric.toFixed(2);
  return String(Math.round(numeric));
}

function artifactDescription(name: string): string {
  const descriptions: Record<string, string> = {
    "summary.csv": "单次实验汇总",
    "latency.csv": "交易延迟明细",
    "runtime.log": "运行日志",
    "report.md": "实验报告",
    "sweep_summary.csv": "批量实验汇总表",
    "sweep_summary.json": "批量实验汇总数据",
    "sweep_report.md": "批量实验报告",
    "dual_chain_summary.json": "双链回放汇总",
    "stage_metrics.csv": "阶段级指标",
    "protocol_summary.json": "协议基线汇总",
    "protocol_results.csv": "协议交易结果",
    "protocol_events.csv": "协议事件明细",
    "calibration_summary.json": "校准汇总",
    "replay_vs_observed.csv": "回放与观测对比表",
    "calibration_report.md": "校准报告",
    "used_config.yaml": "本次运行配置",
  };
  return descriptions[name] ?? "运行产物";
}

function errorMessage(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}

export default App;
