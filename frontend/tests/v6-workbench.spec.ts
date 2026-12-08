import { expect, test, type Page } from "@playwright/test";
import { mkdir, writeFile } from "node:fs/promises";
import managementMatrix from "../../configs/experiments/v6_management_committee.json";
import { deleteMethod } from "./v5-formal-test-helpers";

async function composerStep(page: Page, step: string) {
  const button = page.getByTestId("v6-composer-step-" + step);
  await button.click();
  await expect(button).toHaveAttribute("aria-current", "step");
}

test("V6 previews numeric alpha scans with the real Decentraland replay manifest", async ({ page, request }, testInfo) => {
  test.skip(process.env.MBE_V6_REAL_DERIVED_ALPHA !== "1", "Requires the full Decentraland source referenced by the registered manifest.");
  const datasetId = "dcl_sales_polygon_271868";
  const datasetResponse = await request.get("/api/v5/workloads/datasets/" + datasetId);
  expect(datasetResponse.ok(), await datasetResponse.text()).toBeTruthy();
  const dataset = await datasetResponse.json();
  expect(dataset.selectable).toBe(true);
  expect(dataset.source_sha256).toMatch(/^[a-f0-9]{64}$/);
  await page.setViewportSize({ width: 1440, height: 950 });
  await page.goto("/?e2e=1&page=v6experiment");
  await page.getByLabel("实验名称").fill("Decentraland · α 浮点扫描验收");
  await composerStep(page, "method");
  const metatrack = page.getByTestId("v5-run-method-metatrack_latest");
  await expect(metatrack).toHaveAttribute("aria-pressed", "true");
  await metatrack.click();
  await expect(page.getByTestId("v5-run-method-hash_serial")).toHaveAttribute("aria-pressed", "true");
  await expect(page.getByTestId("v5-run-method-hash_block_stm")).toHaveAttribute("aria-pressed", "true");
  await composerStep(page, "workload");
  await page.getByTestId("workload-mode-derived").click();
  await page.getByLabel("dataset_id").selectOption(datasetId);
  await expect(page.getByLabel("variant_mode")).toHaveValue("key_zipf");
  await page.getByLabel("dataset tx count").selectOption("1000");
  await page.getByLabel("dataset seed").fill("11");
  await composerStep(page, "design");
  await page.getByRole("button", { name: "添加扫描变量" }).click();
  await page.getByLabel("扫描变量", { exact: true }).selectOption("workload.target_alpha");
  await page.getByLabel("取值（逗号分隔）").fill("0.2, 1.2");
  await composerStep(page, "review");
  const waitingForSource = page.waitForResponse((response) => response.url().endsWith("/api/v5/workloads/preview"), { timeout: 120_000 });
  const waiting = page.waitForResponse((response) => response.url().endsWith("/api/v6/experiments/preview"), { timeout: 120_000 });
  await page.getByTestId("v5-formal-preview-button").click();
  const sourceResponse = await waitingForSource;
  expect(sourceResponse.ok(), await sourceResponse.text()).toBeTruthy();
  const sourcePreview = await sourceResponse.json();
  expect(sourceResponse.request().postDataJSON().variant_parameters.base_window_policy).toBe("mbe_v6_zipf_matched_window_v1");
  expect(sourcePreview.blockers).toEqual([]);
  expect(sourcePreview.selected_window_preview.base_window_sha256).toMatch(/^[a-f0-9]{64}$/);
  const response = await waiting;
  expect(response.ok(), await response.text()).toBeTruthy();
  const payload = response.request().postDataJSON();
  const preview = await response.json();
  expect(payload.scan.axes).toEqual([{ parameter: "workload.target_alpha", values: [0.2, 1.2] }]);
  expect(payload.experiment.plan.base_spec.workload_source).toMatchObject({
    source_type: "dataset", dataset_id: datasetId, plugin_id: "canonical_trace_replay",
    variant_mode: "key_zipf", source_sha256: dataset.source_sha256, requested_tx_count: 1000, seed: 11,
  });
  expect(preview.blockers).toEqual([]);
  expect(preview.rows).toHaveLength(4);
  for (const alpha of [0.2, 1.2]) {
    const rows = preview.rows.filter((row: { v6: { scan_values: Record<string, number> } }) => row.v6.scan_values["workload.target_alpha"] === alpha);
    expect(rows.map((row: { method: { method_id: string } }) => row.method.method_id).sort()).toEqual(["hash_block_stm", "hash_serial"]);
    expect(rows.every((row: { runnable: boolean; estimated_transactions: number }) => row.runnable && row.estimated_transactions === 1000)).toBe(true);
  }
  await expect(page.getByRole("table", { name: "正式冻结矩阵" }).locator("tbody tr")).toHaveCount(4);
  await expect(page.getByTestId("v5-start-run-group-button")).toBeEnabled();
  await mkdir(testInfo.outputDir, { recursive: true });
  await writeFile(testInfo.outputPath("derived-alpha-request.json"), JSON.stringify(payload, null, 2) + "\n");
  await writeFile(testInfo.outputPath("derived-alpha-preview.json"), JSON.stringify(preview, null, 2) + "\n");
  await writeFile(testInfo.outputPath("derived-alpha-source-preview.json"), JSON.stringify(sourcePreview, null, 2) + "\n");
  await page.screenshot({ path: testInfo.outputPath("derived-alpha-frozen-matrix.png"), fullPage: true });

  // Exercise a source becoming unavailable after the user saved a draft.
  await page.route("**/api/v5/workloads/datasets", async (route) => {
    const response = await route.fetch();
    const catalog = await response.json();
    await route.fulfill({ response, json: catalog.map((item: { dataset_id: string }) =>
      item.dataset_id === datasetId ? { ...item, selectable: false } : item) });
  });
  await page.reload();
  await composerStep(page, "workload");
  await expect(page.getByLabel("dataset_id")).toHaveValue(datasetId);
  await expect(page.getByTestId("workload-selection-blocked")).toBeVisible();
  await composerStep(page, "review");
  await expect(page.getByTestId("v5-start-run-group-button")).toBeDisabled();
});

test("V5 historical MetaTrack ablation drafts migrate to the formal four-method group", async ({ page }) => {
  await page.addInitScript(() => {
    localStorage.setItem("mbe.v5FormalRunDraft.v1", JSON.stringify({
      schema_version: "mbe_v5_formal_run_draft_v1",
      selectedSuite: "ablation_experiment",
      selectedMethods: ["metatrack_exp", "metatrack_ab_route"],
    }));
  });
  await page.goto("/?workspace=legacy&page=runexperiment");
  await expect(page.getByTestId("v5-suite-ablation_experiment")).toHaveAttribute("aria-pressed", "true");
  for (const method of ["metatrack_latest", "metatrack_ab_flow", "metatrack_ab_supply", "metatrack_ab_cons"]) {
    await expect(page.getByTestId(`v5-run-method-${method}`)).toHaveAttribute("aria-pressed", "true");
  }
  await expect(page.locator('[data-testid^="v5-run-method-"][aria-pressed="true"]')).toHaveCount(4);
});

async function composeManagement(page: Page) {
  await page.setViewportSize({ width: 1440, height: 950 });
  await page.goto("/?e2e=1");
  await expect(page.getByTestId("v6-research-overview").getByText("规划中").first()).toBeVisible();
  await page.getByRole("button", { name: "编排管理委员会实验", exact: true }).click();
  await expect(page.getByRole("group", { name: "研究对象" }).getByRole("button", { name: /管理委员会/ })).toHaveAttribute("aria-pressed", "true");
  await page.getByLabel("实验名称").fill("V6 管理委员会浏览器验收");
  await composerStep(page, "method");
  await page.getByLabel("实验类型").selectOption("main_experiment");
  await page.getByTestId("v5-run-method-hash_block_stm").click();
  await composerStep(page, "workload");
  await page.getByLabel("tx_count").fill("40");
  await composerStep(page, "topology");
  await page.getByLabel("shards").fill("1");
  await page.getByLabel("nodes").fill("4");
  await page.getByLabel("validators per shard").fill("4");
  await page.getByLabel("管理请求总数").fill("6");
  await page.getByLabel("每次替换成员数").fill("1");
  await composerStep(page, "scenario");
  await page.getByRole("button", { name: "添加轮换事件" }).click();
  await page.getByRole("button", { name: "添加轮换事件" }).click();
}

test("V6 management preview is tied to the scenario and persisted draft", async ({ page }, testInfo) => {
  await composeManagement(page);
  await composerStep(page, "review");
  const preview = page.waitForResponse((res) => res.url().endsWith("/api/v6/experiments/preview"));
  await page.getByTestId("v5-formal-preview-button").click();
  const response = await preview;
  expect(response.ok(), await response.text()).toBeTruthy();
  const matrix = await response.json();
  expect(matrix.rows).toHaveLength(1);
  expect(matrix.rows[0].v6.effective_management.events.map((event: { trigger: { value: number } }) => event.trigger.value)).toEqual([2, 4]);
  await expect(page.getByTestId("v6-preview-identity")).toContainText("12 个进程");
  await expect(page.getByTestId("v5-start-run-group-button")).toBeEnabled();
  const download = page.waitForEvent("download");
  await page.getByRole("button", { name: "下载实验配置" }).click();
  expect((await download).suggestedFilename()).toBe("mbe-v6-experiment.json");
  await page.screenshot({ path: testInfo.outputPath("v6-management-preflight.png"), fullPage: true });
  await composerStep(page, "scenario");
  await page.getByLabel("已完成管理操作数").last().fill("3");
  await composerStep(page, "review");
  await expect(page.getByTestId("v5-start-run-group-button")).toBeDisabled();
  await page.getByTestId("primary-navigation").getByRole("button", { name: "运行中心", exact: true }).click();
  await expect(page.getByTestId("v6-run-center")).toBeVisible();
  await page.getByRole("button", { name: "实验编排", exact: true }).click();
  await expect(page.getByRole("group", { name: "研究对象" }).getByRole("button", { name: /管理委员会/ })).toHaveAttribute("aria-pressed", "true");
  await expect(page.getByLabel("实验名称")).toHaveValue("V6 管理委员会浏览器验收");
  await composerStep(page, "scenario");
  await expect(page.getByLabel("已完成管理操作数").last()).toHaveValue("3");
  await composerStep(page, "review");
  await expect(page.getByTestId("v5-start-run-group-button")).toBeDisabled();
});

test("V6 authenticated management run reaches the run center and evidence", async ({ page }, testInfo) => {
  test.skip(process.env.MBE_V6_REAL_E2E !== "1", "Enable only when no other real-cluster acceptance run is active.");
  test.setTimeout(240_000);
  await composeManagement(page);
  await composerStep(page, "review");
  await page.getByTestId("v5-formal-preview-button").click();
  await expect(page.getByTestId("v5-start-run-group-button")).toBeEnabled();
  const launch = page.waitForResponse((res) => res.url().endsWith("/api/v6/experiments/run-groups"));
  await page.getByTestId("v5-start-run-group-button").click();
  const launched = await launch;
  expect(launched.ok(), await launched.text()).toBeTruthy();
  const group = await launched.json();
  await testInfo.attach("run-group", { body: JSON.stringify({ run_group_id: group.run_group_id }, null, 2), contentType: "application/json" });
  await expect(page.getByTestId("v6-run-center")).toBeVisible();
  await expect(page.getByTestId("v5-formal-group-summary")).toContainText("状态：已完成", { timeout: 200_000 });
  const members = page.getByRole("table", { name: "管理成员交接" });
  await expect(members.locator("tbody tr")).toHaveCount(2);
  await expect(page.getByTestId("v6-management-evidence")).toContainText("证据校验 通过");
  await expect(page.getByRole("table", { name: "认证纪元成员矩阵" })).toBeVisible();
  await expect(page.getByRole("table", { name: "业务节点网络累计" })).toBeVisible();
  await expect(page.getByText("当前尝试暂无业务节点网络计数。")).toHaveCount(0);
  await page.screenshot({ path: testInfo.outputPath("v6-management-run-result.png"), fullPage: true });
  await page.getByTestId("v6-management-evidence").screenshot({ path: testInfo.outputPath("v6-management-evidence.png") });
  await verifyManagementResult(page);
  const result = page.getByTestId("v6-scenario-result");
  await expect(result.getByRole("heading", { name: "认证配置与业务入场" })).toBeVisible();
  const sceneLink = result.getByRole("link", { name: "下载业务入场证据", exact: true });
  await expect(sceneLink).toBeVisible();
  const sceneResponse = await page.request.get(await sceneLink.getAttribute("href") ?? "");
  expect(sceneResponse.ok()).toBeTruthy();
  const scene = await sceneResponse.json();
  expect(scene).toHaveLength(8);
  expect(scene.every((step: { nodes: unknown[] }) => step.nodes.length === 4)).toBeTruthy();
  await result.screenshot({ path: testInfo.outputPath("13_committee_results.png") });
  const probe = result.getByRole("link", { name: "下载可用性探测证据", exact: true });
  await expect(probe).toBeVisible();
  const response = await page.request.get(await probe.getAttribute("href") ?? "");
  expect(response.ok()).toBeTruthy();
  const samples = (await response.text()).trim().split("\n").map((line) => JSON.parse(line).result);
  expect(samples.length).toBeGreaterThan(1);
  expect(new Set(samples.map((sample) => sample.nonce)).size).toBe(samples.length);
  for (const epoch of [0, 2]) {
    expect(samples.some((sample) => sample.head.epoch === epoch && sample.accepts >= sample.quorum)).toBeTruthy();
  }
});

async function verifyManagementResult(page: Page) {
  await page.getByRole("button", { name: "查看结果与产物", exact: true }).click();
  await page.getByRole("button", { name: "委员会轮换", exact: true }).click();
  const result = page.getByTestId("v6-scenario-result");
  await expect(result.getByTestId("v6-management-evidence")).toContainText("已验证回执");
  await expect(result.getByRole("table", { name: "管理成员交接" }).locator("tbody tr")).toHaveCount(2);
  const evidenceLink = result.getByRole("link", { name: "下载管理原始证据", exact: true });
  await expect(evidenceLink).toBeVisible();
  const evidence = await page.request.get(await evidenceLink.getAttribute("href") ?? "");
  expect(evidence.ok()).toBeTruthy();
  expect((await evidence.json()).receipts).toHaveLength(8);
}

test("V6 compares three real management policies under the same business conditions", async ({ page, request }, testInfo) => {
  test.skip(process.env.MBE_V6_REAL_MATRIX !== "1", "Requires three serial cluster runs with the shared cooldown.");
  test.setTimeout(360_000);
  const previewResponse = await request.post("/api/v6/experiments/preview", { data: managementMatrix });
  expect(previewResponse.ok(), await previewResponse.text()).toBeTruthy();
  const preview = await previewResponse.json();
  expect(preview.blockers).toEqual([]);
  expect(preview.rows).toHaveLength(3);
  expect(new Set(preview.rows.map((row: { v6: { management_comparison: { conditions_digest: string } } }) =>
    row.v6.management_comparison.conditions_digest)).size).toBe(1);
  const launchResponse = await request.post("/api/v6/experiments/run-groups", {
    data: { ...managementMatrix, preview_digest: preview.preview_digest },
  });
  expect(launchResponse.ok(), await launchResponse.text()).toBeTruthy();
  const { run_group_id: groupId } = await launchResponse.json();
  await testInfo.attach("matrix-run-group", { body: groupId, contentType: "text/plain" });
  await page.setViewportSize({ width: 1440, height: 950 });
  await page.goto("/?page=runcenter");
  await page.getByLabel("实验组 ID").fill(groupId);
  await page.getByRole("button", { name: "查询实验组" }).click();
  await expect(page.getByTestId("v5-formal-group-summary")).toContainText("状态：已完成", { timeout: 320_000 });
  await page.getByRole("button", { name: "查看结果与产物", exact: true }).click();
  await page.getByRole("button", { name: "委员会轮换", exact: true }).click();
  const matrix = page.getByRole("table", { name: "同条件管理对照" });
  await expect(matrix.locator("tbody tr")).toHaveCount(3);
  await expect(matrix.getByRole("cell", { name: "通过", exact: true })).toHaveCount(3);
  await expect(matrix.getByRole("cell", { name: "固定参照", exact: true })).toHaveCount(1);
  await matrix.screenshot({ path: testInfo.outputPath("13_management_comparison.png") });
});

test("V6 management archive reopens with authenticated evidence and download", async ({ page }, testInfo) => {
  const groupId = process.env.MBE_V6_E2E_EXISTING_GROUP;
  test.skip(!groupId, "Provide a completed browser acceptance RunGroup to verify its persisted evidence.");
  await page.setViewportSize({ width: 1440, height: 950 });
  await page.goto("/");
  await page.getByTestId("primary-navigation").getByRole("button", { name: "运行中心", exact: true }).click();
  await page.getByLabel("实验组 ID").fill(groupId!);
  await page.getByRole("button", { name: "查询实验组", exact: true }).click();
  await expect(page.getByTestId("v5-formal-group-summary")).toContainText("状态：已完成");
  await verifyManagementResult(page);
  await page.getByTestId("v6-scenario-result").screenshot({ path: testInfo.outputPath("v6-management-final-result.png") });
});

test("V6 exposes advertised triggers and compiles a mixed network scenario", async ({ page }) => {
  await composeManagement(page);
  const trigger = page.getByLabel("触发方式").last();
  await expect(trigger.locator("option")).toHaveCount(4);
  await trigger.selectOption("business_height");
  await page.getByLabel("业务共识域").fill("s0");
  await page.getByRole("button", { name: "添加网络延迟事件" }).click();
  await page.getByLabel("消息延迟（ms）").fill("15");
  await composerStep(page, "review");
  const pending = page.waitForResponse((res) => res.url().endsWith("/api/v6/experiments/preview"));
  await page.getByTestId("v5-formal-preview-button").click();
  const response = await pending;
  expect(response.ok(), await response.text()).toBeTruthy();
  const matrix = await response.json();
  expect(matrix.blockers).toEqual([]);
  expect(matrix.rows[0].v6.scenario.events).toEqual(expect.arrayContaining([
    expect.objectContaining({ type: "management_rotation", trigger: { kind: "business_height", value: 1, domain: "s0" } }),
    expect.objectContaining({ type: "business_network_delay", delay_ms: 15 }),
  ]));
  await expect(page.getByTestId("v5-start-run-group-button")).toBeEnabled();
});

test("V6 run center routes cancel and selected resume through the existing lifecycle", async ({ page }) => {
  const groupId = "v6-ui-test-group";
  const childId = "v6-ui-test-child";
  const endpoint = "**/api/v5/formal/run-groups/" + groupId;
  let status = "running";
  let resumed: unknown;
  const summary = () => ({
    run_group_id: groupId, plan_name: "运行中心生命周期", status, execution_backend: "real_cluster",
    completed_child_runs: 0, total_child_runs: 1, failed_child_runs: 0,
    v6: { research_object: "transaction_processing" },
  });

  await page.route("**/api/v6/workspace/overview?limit=20", (route) => route.fulfill({ json: {
    queue: { running: status === "running" ? 1 : 0 }, recent_groups: [summary()], recorded_group_count: 1, environment: {},
  } }));
  await page.route(endpoint, (route) => route.fulfill({ json: {
    group: summary(), children: [{ status, method: { display_name: "Serial" }, child_run_id: childId, suite_type: "main_experiment", seed: 11, estimated_transactions: 20, attempt: 1 }],
  } }));
  await page.route(endpoint + "/cancel", (route) => {
    status = "cancelled";
    return route.fulfill({ json: summary() });
  });
  await page.route(endpoint + "/resume-candidates", (route) => route.fulfill({ json: {
    candidate_count: 1, resume_unfinished_count: 1, retry_failed_count: 0, selection_allowed: true,
    candidates: [{ mode: "resume_unfinished", child_run_id: childId, method_name: "Serial", status: "cancelled", attempt: 1, repeat_index: 0, estimated_transactions: 20, estimated_processes: 4 }],
  } }));
  await page.route(endpoint + "/resume-selected", (route) => {
    resumed = route.request().postDataJSON();
    status = "running";
    return route.fulfill({ json: summary() });
  });

  await page.goto("/");
  await page.getByTestId("primary-navigation").getByRole("button", { name: "运行中心", exact: true }).click();
  await page.getByRole("button", { name: "运行中心生命周期" }).click();
  await expect(page.getByTestId("v5-formal-group-summary")).toContainText("状态：运行中");
  await page.getByTestId("v5-cancel-run-group-button").click();
  await expect(page.getByTestId("v5-formal-group-summary")).toContainText("状态：已取消");
  await page.getByTestId("v5-resume-run-group-button").click();
  await page.getByRole("button", { name: "开始选中的 1 个子实验" }).click();
  await expect(page.getByTestId("v5-formal-group-summary")).toContainText("状态：运行中");
  expect(resumed).toEqual({ mode: "resume_unfinished", child_run_ids: [childId] });
});

test("V6 real cancellation reaps the supervisor and resumes from frozen configuration", async ({ page }, testInfo) => {
  test.skip(process.env.MBE_V6_REAL_E2E !== "1", "Requires an isolated runtime and a 60 second cooldown.");
  test.setTimeout(240_000);
  await composeManagement(page);
  await composerStep(page, "topology");
  await page.getByLabel("管理请求总数").fill("48");
  await composerStep(page, "review");
  await page.getByTestId("v5-formal-preview-button").click();
  await expect(page.getByTestId("v5-start-run-group-button")).toBeEnabled();
  const launchedResponse = page.waitForResponse((response) =>
    response.url().endsWith("/api/v6/experiments/run-groups") && response.request().method() === "POST");
  await page.getByTestId("v5-start-run-group-button").click();
  const launched = await launchedResponse;
  expect(launched.ok(), await launched.text()).toBeTruthy();
  const { run_group_id: groupId } = await launched.json();
  await testInfo.attach("cancel-resume-group", { body: groupId, contentType: "text/plain" });
  const groupPath = "/api/v5/formal/run-groups/" + groupId;
  const firstSnapshot = await page.waitForResponse(async (response) => {
    if (!response.url().includes(groupId) || !response.url().endsWith("/snapshot?attempt=1") || !response.ok()) return false;
    return (await response.json()).nodes.length > 0;
  }, { timeout: 45_000 });
  const snapshotPath = new URL(firstSnapshot.url()).pathname;
  const first = await firstSnapshot.json();
  await page.getByTestId("v5-cancel-run-group-button").click();
  const monitor = page.getByTestId("v5-formal-group-summary");
  await expect(monitor).toContainText("状态：已取消");
  const cancelled = await (await page.request.get(snapshotPath + "?attempt=1")).json();
  expect(cancelled.status).toBe("cancelled");
  expect(cancelled.supervisor.status).toBe("reaped");
  expect(cancelled.supervisor.termination_reason).toBe("cancel_requested");
  expect(cancelled.supervisor.reaped_at).toBeTruthy();
  const stopped = await (await page.request.get(groupPath)).json();
  expect(stopped.children[0].status).toBe("cancelled");
  const childId = stopped.children[0].child_run_id;
  await page.getByTestId("v5-resume-run-group-button").click();
  await page.getByRole("button", { name: "开始选中的 1 个子实验" }).click();
  await expect(monitor).toContainText("状态：已完成", { timeout: 150_000 });
  const completed = await (await page.request.get(groupPath)).json();
  expect(completed.children[0]).toMatchObject({ child_run_id: childId, attempt: 2, status: "completed" });
  const resumed = await (await page.request.get(snapshotPath + "?attempt=2")).json();
  expect(resumed.status).toBe("completed");
  expect(resumed.run_id).not.toBe(first.run_id);
  expect(Date.parse(resumed.supervisor.started_at) - Date.parse(cancelled.supervisor.reaped_at)).toBeGreaterThanOrEqual(60_000);
  await page.screenshot({ path: testInfo.outputPath("real-cancel-resume-attempt-2.png"), fullPage: true });
});

test("V6 composes a run from an existing saved V5 method", async ({ page, request }) => {
  const name = "V6 saved method browser fixture";
  let configId = "";
  try {
    await page.goto("/?e2e=1&page=v5design");
    await page.getByTestId("v5-method-name").fill(name);
    await page.getByTestId("v5-method-validate").click();
    await expect(page.getByTestId("v5-method-compatibility")).toContainText("true");
    const save = page.waitForResponse((response) => response.url().endsWith("/api/v3/saved-configs") && response.request().method() === "POST");
    await page.getByTestId("v5-method-save").click();
    const response = await save;
    expect(response.ok(), await response.text()).toBeTruthy();
    configId = (await response.json()).config_id;
    const card = page.getByTestId("v5-saved-method-library").locator("article").filter({ hasText: configId });
    await card.getByRole("button", { name: "用于 V6 实验" }).click();
    await expect(page.getByRole("group", { name: "研究对象" }).getByRole("button", { name: /交易处理/ })).toHaveAttribute("aria-pressed", "true");
    await composerStep(page, "method");
    await expect(page.getByTestId("v5-run-preferred-method")).toContainText(name);
    await composerStep(page, "topology");
    await page.getByLabel("shards").fill("1");
    await page.getByLabel("nodes").fill("4");
    await composerStep(page, "workload");
    await page.getByLabel("tx_count").fill("40");
    await composerStep(page, "review");
    const pending = page.waitForResponse((res) => res.url().endsWith("/api/v6/experiments/preview"));
    await page.getByTestId("v5-formal-preview-button").click();
    const preflight = await pending;
    expect(preflight.ok(), await preflight.text()).toBeTruthy();
    const preview = await preflight.json();
    expect(preview.rows).toHaveLength(1);
    expect(preview.rows[0].method.method_id).toBe(configId);
  } finally {
    await deleteMethod(request, configId);
  }
});

test("V6 seven-step workflow preserves typed conditions and backend drafts", async ({ page }, testInfo) => {
  await composeManagement(page);
  await page.getByRole("button", { name: "添加网络延迟事件" }).click();
  await expect(page.getByRole("heading", { name: "计划时间线" })).toBeVisible();
  await page.screenshot({ path: testInfo.outputPath("08-scenario.png"), fullPage: true });
  const scenarioTemplates = page.getByTestId("v6-composer-templates-scenario");
  await scenarioTemplates.getByRole("button", { name: "场景模板" }).click();
  await scenarioTemplates.getByLabel("场景模板名称").fill("Browser scenario fixture");
  await scenarioTemplates.getByRole("button", { name: "另存副本" }).click();
  await expect(scenarioTemplates.getByRole("status")).toContainText("已保存");
  await page.getByRole("button", { name: "移除 delay-1" }).click();
  await scenarioTemplates.getByRole("button", { name: "载入" }).first().click();
  await expect(scenarioTemplates.getByRole("status")).toContainText("已载入");
  await expect(page.getByRole("button", { name: "移除 delay-1" })).toBeVisible();

  await composerStep(page, "design");
  await page.getByRole("button", { name: "添加扫描变量" }).click();
  await page.getByLabel("扫描变量", { exact: true }).selectOption("management.member_selection_policy", { timeout: 15000 });
  await page.getByRole("group", { name: /可用取值/ }).getByRole("button", { name: "确定性种子排序" }).click();
  await page.getByRole("group", { name: /可用取值/ }).getByRole("button", { name: "节点编号排序" }).click();
  await page.screenshot({ path: testInfo.outputPath("09-experiment-design.png"), fullPage: true });

  await composerStep(page, "review");
  const compiling = page.waitForResponse((response) => response.url().endsWith("/api/v6/experiments/preview"));
  await page.getByTestId("v5-formal-preview-button").click();
  const compiled = await compiling;
  expect(compiled.ok(), await compiled.text()).toBeTruthy();
  const preview = await compiled.json();
  expect(preview.rows.map((row: { v6: { scan_values: Record<string, string> } }) => row.v6.scan_values["management.member_selection_policy"])).toEqual(["sha256_seeded_v1", "canonical_order_v1"]);
  await expect(page.getByTestId("v5-start-run-group-button")).toBeEnabled();
  await expect(page.getByRole("table", { name: "正式冻结矩阵" }).locator("tbody tr")).toHaveCount(2);
  const archive = page.waitForEvent("download");
  await page.getByRole("button", { name: "导出冻结矩阵" }).click();
  expect((await archive).suggestedFilename()).toEqual("mbe-v6-preview.json");
  await page.screenshot({ path: testInfo.outputPath("10-frozen-preflight.png"), fullPage: true });
  await composerStep(page, "topology");
  await expect(page.getByRole("table", { name: "业务节点角色与物理域" }).locator("tbody tr")).toHaveCount(4);
  await expect(page.getByRole("table", { name: "管理候选节点" }).locator("tbody tr")).toHaveCount(8);
  await page.screenshot({ path: testInfo.outputPath("07-compiled-topology.png"), fullPage: true });
  const topologyTemplates = page.getByTestId("v6-composer-templates-topology");
  await topologyTemplates.getByRole("button", { name: "拓扑模板" }).click();
  await topologyTemplates.getByLabel("拓扑模板名称").fill("Browser topology fixture");
  await topologyTemplates.getByRole("button", { name: "另存副本" }).click();
  await expect(topologyTemplates.getByRole("status")).toContainText("已保存");
  await topologyTemplates.getByRole("button", { name: "载入" }).first().click();
  await expect(topologyTemplates.getByRole("status")).toContainText("已载入");

  await composerStep(page, "object");
  await page.screenshot({ path: testInfo.outputPath("04-research-object.png"), fullPage: true });
  const drafts = page.getByTestId("v6-composer-templates-draft");
  await drafts.getByRole("button", { name: "计划草稿" }).click();
  await drafts.getByLabel("计划草稿名称").fill("Browser study draft fixture");
  await drafts.getByRole("button", { name: "另存副本" }).click();
  await expect(drafts.getByRole("status")).toContainText("已保存");
  await page.getByLabel("实验名称").fill("Unsaved temporary field");
  await drafts.getByRole("button", { name: "载入" }).first().click();
  await expect(drafts.getByRole("status")).toContainText("已载入");
  await expect(page.getByLabel("实验名称")).toHaveValue("V6 管理委员会浏览器验收");
  await drafts.getByRole("button", { name: "计划草稿" }).click();
  await composerStep(page, "workload");
  await expect(page.getByLabel("tx_count")).toHaveValue("40");
  await page.screenshot({ path: testInfo.outputPath("06-workload.png"), fullPage: true });
  await composerStep(page, "method");
  await expect(page.getByTestId("v5-run-method-hash_block_stm")).toHaveAttribute("aria-pressed", "true");
  await page.screenshot({ path: testInfo.outputPath("05-system-methods.png"), fullPage: true });
  await page.getByLabel("实验类型").selectOption("comparison_experiment");
  await page.getByRole("button", { name: "兼容方法目录" }).click();
  await page.getByLabel("搜索方法").fill("porygon");
  await expect(page.getByRole("table", { name: "兼容方法目录" })).toContainText("stateless_porygon");
  await page.screenshot({ path: testInfo.outputPath("17-legacy-methods.png"), fullPage: true });
  await composerStep(page, "design");
  await page.getByTestId("v5-suite-topology_scaling").click();
  await expect(page.getByLabel("节点内 Worker 数").last()).toHaveValue("32");
  await page.screenshot({ path: testInfo.outputPath("18-worker-scaling.png"), fullPage: true });
  for (const width of [1024, 1280, 1440, 1920]) {
    await page.setViewportSize({ width, height: 950 });
    await expect(page.getByRole("navigation", { name: "实验编排步骤" })).toBeVisible();
    expect(await page.evaluate(() => document.documentElement.scrollWidth)).toBeLessThanOrEqual(width);
    if (width !== 1440) await page.screenshot({ path: testInfo.outputPath(`responsive-${width}.png`), fullPage: true });
  }
});
