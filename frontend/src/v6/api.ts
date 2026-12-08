import {
  request,
  type V5FormalMethod,
  type V5FormalPreviewResponse,
  type V5FormalRunGroupSummary,
  type V5FormalRunRequest,
  type V5FormalSuite,
} from "../api";

export type ResearchObject = {
  id: string;
  title: string;
  description: string;
  status: "runnable" | "planned";
  suite_types: V5FormalSuite[];
};

export type TriggerKind = "management_operations" | "elapsed_ms" | "business_height" | "management_epoch";

export type TriggerDefinition = {
  kind: TriggerKind;
  title: string;
  requires_domain: boolean;
  minimum: number;
  maximum: number;
};

export type EventDefinition = {
  id: string;
  title: string;
  description: string;
  trigger_types: TriggerKind[];
  trigger_definitions?: TriggerDefinition[];
  parameters?: Array<{ id: string; title: string; minimum: number; maximum: number }>;
};

export type V6ScanValue = number | string | boolean;
export type V6ScanParameter = { id: string; title: string; kind?: "integer" | "number" | "enum" | "boolean"; minimum?: number; maximum?: number; values?: V6ScanValue[]; base_window_policy?: string };

export type ManagementMethodParameters = {
  mode: "paper" | "author_code";
  distribution: "exponential" | "triangular";
  initial_reputation: "zero" | "normal" | "exponential";
  feedback_window: number;
  divisor: number;
  schedule: "terminal_v1" | "mbe_interpolated_v1";
  warmup_rounds: number;
  evaluation_every: number;
};

type RegisteredManagementMethodId = "recon_feedback_mbe_v1";

export type ManagementMethodConfiguration = {
  id: RegisteredManagementMethodId;
  parameters: ManagementMethodParameters;
};

export type CommitteeBaseline = "fixed_v1" | "periodic_partial_v1";
export type ManagementSelection = { method: ManagementMethodConfiguration } | { policy: string } | { baseline: CommitteeBaseline };

export type CommitteeCatalogEntry = {
  title: string;
  subtitle: string;
  description: string;
  mechanism_steps: string[];
  offline_model_ids: string[];
  default_offline_model_id: string;
} & (
  | { id: CommitteeBaseline; category: "baseline"; real: { kind: "fixed" | "periodic"; supported: boolean } }
  | { id: RegisteredManagementMethodId; category: "paper"; real: { kind: "registered"; registered_method_id: RegisteredManagementMethodId; supported: boolean } }
  | { id: string; category: "offline_paper"; topology: "multishard"; real: { kind: "unsupported"; supported: false };
      status: "runnable" | "blocked"; unavailable_reason?: string; paper: { title: string; url: string; year: number } }
);

export type ManagementMethodSchemaField = {
  id: keyof ManagementMethodParameters;
  title: string;
  kind: "enum" | "integer" | "number";
  minimum?: number;
  maximum?: number;
  values?: string[];
  visible_when?: Partial<ManagementMethodParameters>;
  inactive_value?: number;
  active_default?: number;
};

export type ManagementMethodDefinition = {
  id: RegisteredManagementMethodId;
  title: string;
  description: string;
  version: string;
  run_type: "real_cluster";
  status: "pending_acceptance" | "runnable";
  unavailable_reason?: string | null;
  acceptance_execution_enabled?: boolean;
  paper: { title: string; authors: string[]; year: number; venue: string; doi: string; url: string; source_url: string; source_commit: string };
  method_schema: ManagementMethodSchemaField[];
  default_parameters: ManagementMethodParameters;
  reproduction: string;
  offline_models: Array<{ id: string; title: string; run_type: "offline"; command?: string }>;
  mechanism_steps?: string[];
  mechanism_boundary?: string;
};

export type ManagementFault = {
  node_id: string;
  start_round: number;
  end_round: number;
  behavior: "withhold" | "invalid_signature" | "slow";
  delay_ms: number;
  every: number;
};

export type ManagementResearch = {
  arrival_interval_ms: number;
  queue_capacity: number;
  drain_timeout_ms: number;
  request_timeout_ms: number;
  faults: ManagementFault[];
};

type SchemaProperty = { minimum?: number; maximum?: number; enum?: string[]; maxItems?: number; $ref?: string; items?: SchemaProperty };
export type ManagementResearchSchema = {
  properties?: Partial<Record<keyof ManagementResearch, SchemaProperty>>;
  $defs?: Record<string, { properties?: Partial<Record<keyof ManagementFault, SchemaProperty>> }>;
};

export type V6Capabilities = {
  schema_version: string;
  research_objects: ResearchObject[];
  event_types: EventDefinition[];
  methods: V5FormalMethod[];
  management_settings_schema?: { properties?: Record<string, { minimum?: number; maximum?: number }> };
  management_policies?: Array<{ id: string; title: string; description: string }>;
  management_methods?: ManagementMethodDefinition[];
  committee_method_catalog?: CommitteeCatalogEntry[];
  default_management_research?: ManagementResearch;
  management_research_schema?: ManagementResearchSchema;
  scan_parameters: V6ScanParameter[];
};

export type RotationEvent = {
  id: string;
  type: "management_rotation";
  trigger: { kind: TriggerKind; value: number; domain?: string };
  timeout_ms?: number;
};

export type NetworkDelayEvent = {
  id: string;
  type: "business_network_delay";
  trigger: { kind: "elapsed_ms"; value: number };
  delay_ms: number;
  duration_ms: number;
};

export type ScenarioEvent = RotationEvent | NetworkDelayEvent;
export type ManagementSettings = {
  candidate_count: number;
  committee_size: number;
  replace_count: number;
  operations: number;
  member_selection_policy?: string;
  method?: ManagementMethodConfiguration;
  research?: ManagementResearch;
};
export type V6Scenario = { management?: ManagementSettings | null; events: ScenarioEvent[] };

export type V6Scan = {
  axes: Array<{ parameter: string; values: V6ScanValue[] }>;
  mode: "joint" | "cartesian";
  order: "sequential" | "abba";
};

export type V6ExperimentRequest = {
  schema_version: "mbe_experiment_v6";
  research_object: string;
  project_id?: string;
  experiment: V5FormalRunRequest;
  scenario?: V6Scenario;
  scan?: V6Scan;
};

export type V6ExperimentPreview = V5FormalPreviewResponse & {
  preview_digest: string;
  blockers: string[];
  estimated_processes: number;
};

export type V6ExperimentMetadata = {
  schema_version?: string;
  research_object: string;
  preview_digest?: string;
  effective_config_digest?: string;
  resolved_plugins_digest?: string;
  management_comparison?: {
    conditions_digest: string;
    safety_model: string;
    fixed_is_performance_reference: boolean;
    management_method_id?: string;
    management_method_version?: string;
    management_parameters?: ManagementMethodParameters;
    research_protocol?: string;
  };
  scan_values?: Record<string, V6ScanValue>;
  effective_management?: ManagementSettings & { events: ScenarioEvent[] };
  topology?: {
    business_nodes: Array<{ id: string; consensus_domain: string; execution_domain: string; storage_domain: string; role: string }>;
    management_candidates: Array<{ id: string; role: string }>;
    processes: { business: number; management: number; auxiliary: number };
  };
  scenario?: V6Scenario | null;
  scan?: V6Scan | null;
};

export function getV6Capabilities(signal?: AbortSignal): Promise<V6Capabilities> {
  return request<V6Capabilities>("/api/v6/capabilities", { signal });
}

function postJSON<T>(path: string, payload: object): Promise<T> {
  return request<T>(path, { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify(payload) });
}

export function previewV6Experiment(payload: V6ExperimentRequest): Promise<V6ExperimentPreview> {
  return postJSON("/api/v6/experiments/preview", payload);
}

export function createV6Experiment(payload: V6ExperimentRequest, previewDigest: string): Promise<V5FormalRunGroupSummary> {
  return postJSON("/api/v6/experiments/run-groups", { ...payload, preview_digest: previewDigest });
}

export type ManagementEvent = {
  id?: string;
  event_id?: string;
  type?: string;
  kind?: string;
  stage?: string;
  status?: string;
  phase?: string;
  timestamp_ms?: number;
  at_unix_ms?: number;
  timestamp?: string;
  epoch?: number;
  node_id?: string;
  request_id?: string;
  operation_id?: string;
  reason?: string;
  error?: string;
  [key: string]: unknown;
};

export type ManagementResearchStream = "policy_decisions" | "round_observations" | "management_requests" | "membership_timeline" | "fault_truth";
export type ManagementDecision = ManagementEvent & {
  method_id: string;
  round: number;
  epoch: number;
  status: string;
  observation_digest: string;
  parameter_digest: string;
  target_members?: string[];
  joining?: string[];
  departing?: string[];
  ranking?: Array<{ id: string; reputation: number }>;
};
export type ManagementMembership = ManagementEvent & { epoch: number; members: string[]; head: string; source: string };
export type ManagementObservation = ManagementEvent & {
  round: number; offered_round: number; members: string[]; outcome: "certified" | "failed";
};
export type ManagementRequestTransition = ManagementEvent & { offered_round: number; status: string; timestamp_unix_nano: number; detail?: string };
export type ManagementFaultTruth = ManagementEvent & ManagementFault & { malicious: boolean };
export type ManagementRequestCounts = Partial<Record<"planned" | "offered" | "admitted" | "started" | "certified" | "applied" | "failed" | "timed_out" | "unfinished" | "not_observed", number>>;
export type ManagementResearchSummary = {
  analysis_v4?: {
    requests: { terminal_or_unsettled_exclusive: Record<string, number> };
    risk: { phases: Record<"offered" | "started" | "certified", { sample_count: number; above_fault_budget: number; unresolved_membership: number }> };
    observations: { vote_exchange_outcomes: Record<string, number> };
  };
  schema_version: "mbe_v6_management_research_summary_v1";
  status: string;
  method_id: string;
  parameters?: ManagementMethodParameters;
  request_counts?: ManagementRequestCounts;
  service?: {
    certified_tps?: number | null; applied_tps?: number | null;
    latency_p50_ms?: number | null; latency_p99_ms?: number | null;
    queue_p50_ms?: number | null; queue_p99_ms?: number | null;
    application_p50_ms?: number | null; application_p99_ms?: number | null;
    observed_window_ms?: number | null;
  };
  rotation_decisions?: { decision_count: number; by_status: Record<string, number>; activated_count: number };
  risk?: {
    samples: Array<{ offered_round: number; committee_size: number; malicious_member_count: number; fault_budget: number }>;
    sample_count: number; above_fault_budget_count: number; above_fault_budget_rate: number | null;
    above_fault_budget_sample_span_ms: number | null; certificate_history_correctness_passed: boolean | null;
    observed_uncertified_round_count: number;
  };
  artifacts?: Record<string, string>;
};

export function fetchManagementEvents<T extends ManagementEvent = ManagementEvent>(groupId: string, childId: string, attempt: number | undefined, cursor: number, signal: AbortSignal, node?: string, stream?: ManagementResearchStream): Promise<{
  available: boolean;
  terminal: boolean;
  attempt: number;
  events: T[];
  next_cursor: number;
}> {
  const query = new URLSearchParams({ cursor: String(cursor), limit: "100" });
  if (node) query.set("node", node);
  if (stream) query.set("stream", stream);
  if (attempt !== undefined && attempt > 0) query.set("attempt", String(attempt));
  return request(`/api/v6/experiments/run-groups/${encodeURIComponent(groupId)}/children/${encodeURIComponent(childId)}/events?${query}`, { signal });
}

export function downloadV6Experiment(payload: V6ExperimentRequest): void {
  downloadV6JSON(payload, "mbe-v6-experiment.json");
}

export function downloadV6Preview(preview: V6ExperimentPreview): void {
  downloadV6JSON(preview, "mbe-v6-preview.json");
}

function downloadV6JSON(payload: V6ExperimentRequest | V6ExperimentPreview, filename: string): void {
  const url = URL.createObjectURL(new Blob([JSON.stringify(payload, null, 2) + "\n"], { type: "application/json" }));
  const link = document.createElement("a");
  link.href = url;
  link.download = filename;
  link.click();
  window.setTimeout(() => URL.revokeObjectURL(url), 1000);
}
