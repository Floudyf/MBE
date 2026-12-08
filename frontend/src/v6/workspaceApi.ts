import { request, type V5FormalRunGroupSummary, type V5FormalRunGroupSummaryPage } from "../api";
import type { V6ExperimentPreview, V6ExperimentRequest } from "./api";

export type WorkspaceProject = {
  id: string;
  name: string;
  description: string;
  archived: boolean;
  revision: number;
  created_at: string;
  updated_at: string;
  method_ids: string[];
  plan_ids: string[];
  run_group_ids: string[];
};

export type WorkspaceRun = V5FormalRunGroupSummary & { project_id?: string | null; management_method_ids?: string[] };

export type WorkspaceEnvironment = {
  platform?: string;
  logical_cpus?: number | null;
  disk?: { total_bytes: number | null; free_bytes: number | null };
  backend_pid?: number;
  tools?: Record<string, unknown>;
  support?: Record<string, unknown>;
};

export type WorkspaceOverview = {
  project_id?: string | null;
  queue: { queued?: number; starting?: number; running?: number; cancelling?: number };
  recent_groups: WorkspaceRun[];
  recorded_group_count: number;
  environment: WorkspaceEnvironment;
};

export type WorkspaceTemplateKind = "draft" | "topology" | "scenario" | "management_method" | "committee_simulation";
export type WorkspaceTemplate = {
  id: string;
  kind: WorkspaceTemplateKind;
  name: string;
  description: string;
  project_id?: string | null;
  payload: Record<string, unknown>;
  revision: number;
  archived: boolean;
  created_at: string;
  updated_at: string;
};

function query(values: Record<string, string | boolean | undefined>) {
  const params = new URLSearchParams();
  for (const [key, value] of Object.entries(values)) {
    if (value !== undefined && value !== "") params.set(key, String(value));
  }
  return params.size ? "?" + params : "";
}

function write<T>(path: string, method: "POST" | "PATCH", body: object | null) {
  return request<T>(path, {
    method, headers: { "Content-Type": "application/json" }, body: JSON.stringify(body),
  });
}

export function getWorkspaceOverview(projectId?: string, signal?: AbortSignal, limit?: number) {
  return request<WorkspaceOverview>("/api/v6/workspace/overview" + query({ project_id: projectId, limit: limit?.toString() }), { signal });
}

export function listWorkspaceRuns(options: { project_id?: string; limit?: number; offset?: number; status?: string; method_id?: string; management_method_id?: string; suite?: string; search?: string; include_tests?: boolean }, signal?: AbortSignal) {
  const { limit, offset, ...filters } = options;
  return request<V5FormalRunGroupSummaryPage & { items: WorkspaceRun[] }>("/api/v6/workspace/run-groups" + query({
    ...filters, limit: limit?.toString(), offset: offset?.toString(),
  }), { signal });
}

export function getWorkspaceEnvironment(signal?: AbortSignal) {
  return request<WorkspaceEnvironment>("/api/v6/workspace/environment", { signal });
}

export function listWorkspaceProjects(options: { archived?: boolean; q?: string } = {}, signal?: AbortSignal) {
  return request<{ items: WorkspaceProject[]; unclassified_group_count: number }>("/api/v6/projects" + query(options), { signal });
}

export function createWorkspaceProject(name: string, description: string) {
  return write<WorkspaceProject>("/api/v6/projects", "POST", { name, description });
}

export function updateWorkspaceProject(project: WorkspaceProject, fields: Partial<Pick<WorkspaceProject, "name" | "description" | "archived">>) {
  return write<WorkspaceProject>(`/api/v6/projects/${encodeURIComponent(project.id)}`, "PATCH", { revision: project.revision, ...fields });
}

export function associateWorkspaceProject(project: WorkspaceProject, kind: "method" | "plan" | "run_group", objectId: string, associated: boolean) {
  return write<WorkspaceProject>(`/api/v6/projects/${encodeURIComponent(project.id)}/associations`, "POST", {
    revision: project.revision, kind, object_id: objectId, associated,
  });
}

export function listWorkspaceTemplates(kind?: WorkspaceTemplateKind, projectId?: string, signal?: AbortSignal, archived?: boolean) {
  return request<{ items: WorkspaceTemplate[] }>(`/api/v6/workspace/templates${query({ kind, project_id: projectId, archived })}`, { signal });
}

export function getWorkspaceTemplate(id: string) {
  return request<WorkspaceTemplate>(`/api/v6/workspace/templates/${encodeURIComponent(id)}`);
}

export function updateWorkspaceTemplate(template: WorkspaceTemplate, fields: Partial<Pick<WorkspaceTemplate, "name" | "description" | "project_id" | "payload" | "archived">>) {
  return write<WorkspaceTemplate>(`/api/v6/workspace/templates/${encodeURIComponent(template.id)}`, "PATCH", { revision: template.revision, ...fields });
}

export function createWorkspaceTemplate(input: Pick<WorkspaceTemplate, "kind" | "name" | "description" | "project_id" | "payload">) {
  return write<WorkspaceTemplate>("/api/v6/workspace/templates", "POST", input);
}

export function cloneWorkspaceTemplate(template: WorkspaceTemplate, name: string) {
  return write<WorkspaceTemplate>(`/api/v6/workspace/templates/${encodeURIComponent(template.id)}/clone`, "POST", { name });
}

export function validateWorkspaceTemplate(template: WorkspaceTemplate, context?: V6ExperimentRequest) {
  return write<V6ExperimentPreview>(
    `/api/v6/workspace/templates/${encodeURIComponent(template.id)}/validate`, "POST", context ?? null,
  );
}

export function getLegacyWorkspaceScan(signal?: AbortSignal) {
  return request<Record<string, unknown>>("/api/v6/workspace/legacy-scan", { signal });
}

export function getArchivedExperiment(groupId: string, signal?: AbortSignal) {
  return request<V6ExperimentRequest>(`/api/v6/experiments/run-groups/${encodeURIComponent(groupId)}/configuration`, { signal });
}
