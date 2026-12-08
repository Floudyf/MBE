import { expect, test } from "@playwright/test";
import { writeFile } from "node:fs/promises";

const endpoint = "/api/v6/committee-simulations";
const card = "management-method-card-recon_feedback_mbe_v1";

test("older backends without cross capability keep the native topology switch", async ({ page }, testInfo) => {
  await page.setViewportSize({ width: 1440, height: 1020 });
  await page.route("**" + endpoint + "/capabilities", async (route) => {
    const response = await route.fetch();
    const { cross_topology: _cross, ...native } = await response.json();
    await route.fulfill({ response, json: native });
  });
  await page.goto("/?page=v6committee");
  const single = page.getByRole("region", { name: "单委员会方法" });
  const multi = page.getByRole("region", { name: "多委员会方法" });
  const option = (id: string) => page.getByTestId("committee-choice-" + id);
  const fixed = option("offline_fixed_v1");
  const periodic = option("offline_periodic_partial_v1");
  const paper = option("recon_paper_model_v1");
  const author = option("recon_author_model_v1");
  const rapid = option("rapidchain_bounded_cuckoo_v1");
  const zhang = option("zhang2024_reorganization_assumed_v1");
  const start = page.getByRole("button", { name: "启动委员会仿真" });
  const previewButton = page.getByRole("button", { name: "预检委员会仿真" });

  const name = page.getByLabel("仿真实验名称");
  const epochs = page.getByRole("spinbutton", { name: "重配置纪元数" });

  await expect(page.getByRole("tablist", { name: "研究拓扑" })).toHaveCount(0);
  await expect(single.getByRole("button")).toHaveCount(4);
  await expect(multi.getByRole("button")).toHaveCount(2);
  await expect(page.getByText(/当前后端不支持跨组对比/)).toBeVisible();
  await expect(zhang).toContainText("assumption_profile_v1");
  await name.fill("单委员会草稿");
  await expect(paper).toHaveAttribute("aria-pressed", "true");
  await fixed.getByText("Fixed", { exact: true }).click();
  await periodic.focus();
  await periodic.press("Space");
  await expect(fixed).toHaveClass(/\bselected\b/);
  await expect(fixed.locator(".choice-check")).toHaveText("✓");
  await expect(periodic).toHaveAttribute("aria-pressed", "true");
  await expect(author).toHaveAttribute("aria-pressed", "false");
  await test.step("single-committee preview uses the original model IDs", async () => {
    const waiting = page.waitForResponse((res) => res.url().endsWith(endpoint + "/preview"));
    await previewButton.click();
    const response = await waiting;
    expect(response.ok()).toBe(true);
    const result = await response.json();
    expect(result.configuration.methods).toEqual(["recon_paper_model_v1", "offline_fixed_v1", "offline_periodic_partial_v1"]);
    await expect(start).toBeEnabled();
    await author.click();
    await expect(start).toBeDisabled();
  });
  await zhang.click();
  await expect(page.getByRole("status").filter({ hasText: "已切换到多委员会" })).toBeVisible();
  await expect(single.locator('[aria-pressed="true"]')).toHaveCount(0);
  await expect(rapid).toHaveAttribute("aria-pressed", "false");
  await expect(zhang).toHaveAttribute("aria-pressed", "true");
  await expect(start).toBeDisabled();
  await epochs.fill("5");
  await zhang.click();
  await expect(previewButton).toBeDisabled();
  await rapid.click();
  await zhang.click();
  await page.mouse.move(1400, 200);
  await page.evaluate(() => window.scrollTo(0, 0));
  await page.screenshot({ path: testInfo.outputPath("committee-method-groups.png"), animations: "disabled" });

  const waiting = page.waitForResponse((res) => res.url().endsWith(endpoint + "/preview"));
  await previewButton.click();
  const response = await waiting;
  expect(response.ok()).toBe(true);
  const mixed = await response.json();
  expect(mixed.configuration.schema_version).toBe("mbe_committee_multishard_v2");
  expect(mixed.configuration.methods).toEqual(["rapidchain_bounded_cuckoo_v1", "zhang2024_reorganization_assumed_v1"]);
  expect(mixed.configuration.parameters.epochs).toBe(5);
  await fixed.click();
  await expect(fixed).toHaveAttribute("aria-pressed", "true");
  await expect(single.locator('[aria-pressed="true"]')).toHaveCount(1);
  await expect(multi.locator('[aria-pressed="true"]')).toHaveCount(0);
  await expect(name).toHaveValue("单委员会草稿");
  await expect(start).toBeDisabled();
  await rapid.click();
  await expect(rapid).toBeDisabled();
  await expect(zhang).toHaveAttribute("aria-pressed", "false");
  await page.getByRole("button", { name: "选择多方法对照" }).click();
  await expect(zhang).toHaveAttribute("aria-pressed", "true");
  await expect(rapid).toBeEnabled();
  await expect(epochs).toHaveValue("5");
  await page.setViewportSize({ width: 390, height: 844 });
  for (const group of [single, multi]) {
    await expect.poll(() => group.evaluate((node) => node.scrollWidth <= node.clientWidth)).toBe(true);
  }
});

test("ReCon card opens independent simulation and restores its archive", async ({ page, request }, testInfo) => {
  test.setTimeout(150_000);
  await page.setViewportSize({ width: 1440, height: 1020 });
  await page.goto("/?page=controlplane");
  await expect(page.getByTestId(card).getByRole("button", { name: "真实联合实验", exact: true })).toBeEnabled();
  await page.screenshot({ path: testInfo.outputPath("01-recon-card.png") });
  await page.getByTestId(card).getByRole("button", { name: "委员会仿真", exact: true }).click();
  await expect(page.getByRole("heading", { name: "实验编排 · 委员会仿真" })).toBeVisible();
  await expect(page.getByLabel("业务数据集", { exact: true })).toHaveCount(0);
  await expect(page.getByLabel("交易数量", { exact: true })).toHaveCount(0);
  await page.getByLabel("仿真实验名称").fill("V4 单方法真实仿真");
  await page.getByRole("button", { name: "保存仿真模板" }).click();
  await expect(page.getByRole("status")).toContainText("已保存");
  await page.reload();
  await expect(page.getByLabel("仿真实验名称")).toHaveValue("V4 单方法真实仿真");
  const saved = await (await request.get("/api/v6/workspace/templates?kind=committee_simulation")).json();
  const matching = saved.items.find(({ name }: { name: string }) => name === "V4 单方法真实仿真");
  expect(matching.payload.execution_kind).toBe("committee_simulation");
  await page.getByRole("combobox", { name: "已保存仿真模板", exact: true }).selectOption(matching.id);
  await page.getByRole("button", { name: "恢复模板" }).click();
  await page.screenshot({ path: testInfo.outputPath("02-simulation-parameters.png") });
  const previewResponse = page.waitForResponse((resp) => resp.url().endsWith(endpoint + "/preview"));
  await page.getByRole("button", { name: "预检委员会仿真" }).click();
  const preview = await (await previewResponse).json();
  expect(preview.rows).toHaveLength(1);
  expect(preview.rows[0].seeds).toEqual(["11"]);
  expect(preview.rows[0].parameters).toMatchObject({ nodes: 16, committee_size: 7, rounds: 200, alpha0: 0.2, mode: "paper" });
  const start = page.getByRole("button", { name: "启动委员会仿真" });
  await expect(start).toBeEnabled();
  await page.screenshot({ path: testInfo.outputPath("03-frozen-preview.png") });
  await page.getByRole("spinbutton", { name: "初始恶意概率 α", exact: true }).fill("0.3");
  await expect(start).toBeDisabled();
  await page.getByRole("spinbutton", { name: "初始恶意概率 α", exact: true }).fill("0.2");
  await page.getByRole("button", { name: "预检委员会仿真" }).click();
  await expect(start).toBeEnabled();
  const launch = page.waitForResponse((resp) => resp.url().endsWith(endpoint + "/runs") && resp.request().method() === "POST");
  await start.click();
  const response = await launch;
  expect(response.status(), await response.text()).toBe(202);
  const run = await response.json();
  console.log("a1=" + run.run_id);
  await expect(page.getByTestId("committee-run-status")).toContainText("已完成", { timeout: 90_000 });
  await expect(page.getByTestId("committee-result-table")).toBeVisible();
  await page.screenshot({ path: testInfo.outputPath("05-results.png"), fullPage: true });
  const raw = await (await request.get(endpoint + "/runs/" + run.run_id + "/children/" + preview.rows[0].row_id + "/artifacts/stdout.json")).json();
  expect(raw.model).toBe("recon_paper_model_v1");
  expect(raw.replicates[0].normal_success + raw.replicates[0].failure + raw.replicates[0].simulated_forgery).toBe(200);
  await page.getByRole("button", { name: "查看结果", exact: true }).click();
  await expect(page).toHaveURL(/page=runs/);
  await expect(page.getByTestId("committee-result-chart")).toHaveAttribute("data-chart", "bar");
  await expect(page.getByTestId("committee-error-bar")).toHaveCount(0);
  await page.reload();
  await expect(page.getByTestId("committee-run-status")).toContainText(run.run_id);
  await expect(page.getByTestId("committee-result-table")).toBeVisible();
  await expect(page.getByRole("button", { name: "按冻结配置重试" })).toHaveCount(0);
  await page.getByRole("button", { name: "实验档案", exact: false }).first().click();
  await page.getByRole("button", { name: "委员会仿真", exact: true }).click();
  await page.getByRole("button", { name: /V4 单方法真实仿真.*已完成/ }).first().click();
  await expect(page.getByRole("link", { name: "下载 CSV" })).toBeVisible();
  await page.screenshot({ path: testInfo.outputPath("06-archive-restore.png"), fullPage: true });
  await page.getByRole("button", { name: "恢复历史仿真配置" }).click();
  await expect(page.getByLabel("仿真实验名称")).toHaveValue("V4 单方法真实仿真");
  await expect(page.getByRole("button", { name: "启动委员会仿真" })).toBeDisabled();
});

test("committee catalog, routing, isolated drafts, and exclusive scan fields", async ({ page, request }, testInfo) => {
  page.setDefaultTimeout(10_000);
  const api = await (await request.get("/api/v6/capabilities")).json();
  const capability = await (await request.get(endpoint + "/capabilities")).json();
  expect(api.management_methods.map(({ id }: { id: string }) => id)).toEqual(["recon_feedback_mbe_v1"]);
  expect(api.committee_method_catalog.map(({ real }: { real: { kind: string } }) => real.kind)).toEqual(["fixed", "periodic", "registered", "unsupported", "unsupported"]);
  expect(api.committee_method_catalog.flatMap(({ offline_model_ids }: { offline_model_ids: string[] }) => offline_model_ids).sort())
    .toEqual([...new Set([...capability.methods, ...capability.multishard_v2.methods].map(({ id }: { id: string }) => id))].sort());
  await page.setViewportSize({ width: 1440, height: 1000 });
  const tab = (name: string) => page.getByRole("tab", { name, exact: true });
  const card = (id: string) => page.getByTestId("management-method-card-" + id);
  const open = (id: string) => card(id).getByRole("button", { name: "委员会仿真", exact: true }).click();
  const draft = () => page.evaluate(() => JSON.parse(localStorage.getItem("mbe.v6.committeeSimulation/default") ?? "null"));
  const scan = page.getByRole("combobox", { name: "单轴扫描", exact: true });
  await page.goto("/?page=v5design");
  await expect(tab("交易处理方法")).toHaveAttribute("aria-selected", "true");
  const methodName = page.getByTestId("v5-method-name");
  await methodName.fill("尚未保存的交易方法");
  await tab("委员会方法").click();
  const guard = page.getByRole("dialog", { name: "未保存方法设计" });
  await expect(guard).toBeVisible();
  await guard.getByRole("button", { name: "继续编辑", exact: true }).click();
  await expect(methodName).toHaveValue("尚未保存的交易方法");
  await tab("委员会方法").click();
  await guard.getByRole("button", { name: "放弃修改并离开", exact: true }).click();
  const search = page.getByRole("searchbox", { name: "搜索委员会方法" });
  for (const [query, id] of [["Fixed", "fixed_v1"], ["周期部分轮换", "periodic_partial_v1"], ["Feher", "recon_feedback_mbe_v1"]]) {
    await search.fill(query);
    await expect(card(id)).toBeVisible();
    await expect(page.getByTestId(/management-method-card-/)).toHaveCount(1);
  }
  await search.clear();
  await page.screenshot({ path: testInfo.outputPath("01-methods.png"), fullPage: true });
  await open("fixed_v1");
  await expect(page.getByTestId("committee-choice-offline_fixed_v1")).toHaveAttribute("aria-pressed", "true");
  await page.getByRole("spinbutton", { name: "候选节点数", exact: true }).fill("18");
  await page.getByRole("button", { name: "方法设计", exact: true }).click();
  await tab("委员会方法").click();
  await open("recon_feedback_mbe_v1");
  await expect.poll(async () => (await draft())?.methods).toEqual(["recon_paper_model_v1"]);
  await expect(page.getByRole("spinbutton", { name: "候选节点数", exact: true })).toHaveValue("18");
  await page.getByTestId("committee-choice-recon_author_model_v1").click();
  await scan.selectOption("distribution");
  await page.getByLabel("扫描取值（逗号分隔）").fill("triangular, exponential");
  const preview = page.waitForResponse((response) => response.url().endsWith(endpoint + "/preview"));
  await page.getByRole("button", { name: "预检委员会仿真" }).click();
  const result = await (await preview).json();
  expect(result.rows.map(({ model_id }: { model_id: string }) => model_id)).toEqual([
    "recon_paper_model_v1", "recon_author_model_v1", "recon_paper_model_v1", "recon_author_model_v1",
  ]);
  const invalid = await request.post(endpoint + "/preview", { data: {
    ...result.configuration, methods: [...result.configuration.methods, "offline_fixed_v1"],
  } });
  expect(invalid.status()).toBe(422);
  await page.getByTestId("committee-choice-offline_fixed_v1").click();
  await expect(scan).toHaveValue("");
  await expect(page.getByRole("button", { name: "启动委员会仿真" })).toBeDisabled();
  await expect(page.getByText("已清除与所选方案不兼容的扫描变量。")).toBeVisible();
  await page.getByTestId("committee-choice-offline_fixed_v1").click();
  await scan.selectOption("distribution");
  await page.getByLabel("扫描取值（逗号分隔）").fill("triangular, exponential");
  await page.getByRole("button", { name: "资源管理", exact: true }).click();
  await tab("方法库 · 控制平面").click();
  await open("periodic_partial_v1");
  await expect.poll(async () => (await draft())?.methods).toEqual(["offline_periodic_partial_v1"]);
  await expect(page.getByLabel("仿真实验名称")).toHaveValue("Periodic 委员会仿真");
  await expect(scan).toHaveValue("");
  await expect(page.getByText("已清除与所选方案不兼容的扫描变量。")).toBeVisible();
  await expect(page.getByRole("spinbutton", { name: "候选节点数", exact: true })).toHaveValue("18");
  await page.screenshot({ path: testInfo.outputPath("02-composer.png"), fullPage: true });

  await tab("交易处理实验").click();
  await page.getByLabel("实验名称", { exact: true }).fill("交易草稿");
  await tab("委员会与业务联合实验").click();
  await page.getByLabel("实验名称", { exact: true }).fill("联合草稿");
  await tab("委员会仿真").click();
  await expect(page.getByRole("spinbutton", { name: "候选节点数", exact: true })).toHaveValue("18");
  await tab("交易处理实验").click();
  await expect(page.getByLabel("实验名称", { exact: true })).toHaveValue("交易草稿");
  await tab("委员会与业务联合实验").click();
  await page.reload();
  await expect(tab("委员会与业务联合实验")).toHaveAttribute("aria-selected", "true");
  await expect(page.getByLabel("实验名称", { exact: true })).toHaveValue("联合草稿");
});

test("each committee card freezes the correct real experiment identity", async ({ page }, testInfo) => {
  await page.setViewportSize({ width: 1440, height: 1000 });
  for (const id of ["fixed_v1", "periodic_partial_v1", "recon_feedback_mbe_v1"]) {
    await page.goto("/?page=controlplane");
    const card = page.getByTestId("management-method-card-" + id);
    await card.getByRole("button", { name: "真实联合实验", exact: true }).click();
    await expect(page.getByRole("tab", { name: "委员会与业务联合实验" })).toHaveAttribute("aria-selected", "true");
    await expect(page.getByTestId("v6-composer-step-method")).toHaveAttribute("aria-current", "step");
    const selected = page.getByTestId("v6-experiment-controls-policy").getByTestId("management-method-card-" + id);
    await expect(selected.getByRole("button", { name: "已选用", exact: true })).toBeDisabled();
    await page.getByTestId("v6-composer-step-review").click();
    const preview = page.waitForResponse((response) => response.url().endsWith("/api/v6/experiments/preview") && response.request().method() === "POST");
    await page.getByTestId("v5-formal-preview-button").click();
    const response = await preview;
    expect(response.ok(), await response.text()).toBe(true);
    const result = await response.json();
    expect(result.blockers).toEqual([]);
    expect(result.rows.length).toBeGreaterThan(0);
    for (const row of result.rows) {
      const management = row.v6.effective_management;
      if (id === "recon_feedback_mbe_v1") expect(management.method.id).toBe(id);
      else expect(management.method).toBeUndefined();
      if (id === "periodic_partial_v1") {
        expect(management.replace_count).toBeGreaterThan(0);
        expect(management.events).toHaveLength(1);
        expect(management.events[0].trigger.kind).toBe("management_operations");
      } else {
        expect(management.replace_count).toBe(0);
        expect(management.events).toEqual([]);
      }
    }
    console.log(`${id} real preview ${JSON.stringify(result.rows[0].v6.effective_management)}`);
    await writeFile(testInfo.outputPath(id + "-joint-preview.json"), JSON.stringify(result, null, 2));
    await page.screenshot({ path: testInfo.outputPath(id + "-joint-preview.png"), fullPage: true });
  }
});

test("reuse the V4 alpha matrix and restore its exact frozen configuration", async ({ page, request }, testInfo) => {
  const id = process.env.MBE_E2E_COMMITTEE_ALPHA_RUN;
  test.skip(!id, "Requires the saved V4 alpha comparison on the acceptance server");
  const path = endpoint + "/runs/" + id;
  const [frozen, stored] = await Promise.all([
    request.get(path + "/artifacts/plan.json").then((response) => response.json()),
    request.get(path + "/result").then((response) => response.json()),
  ]);
  expect(stored.rows).toHaveLength(9);
  expect(frozen.total_replicates).toBe(27);
  await page.setViewportSize({ width: 1440, height: 1000 });
  await page.goto(`/?page=runs&result_kind=committee_simulation&committee=${id}`);
  const chart = page.getByTestId("committee-result-chart");
  await expect(chart).toHaveAttribute("data-chart", "line");
  await expect(chart.locator("g[data-scan-value]")).toHaveCount(9);
  await expect(page.getByTestId("committee-error-bar")).toHaveCount(9);
  await expect(page.getByTestId("committee-result-table").locator("tbody tr")).toHaveCount(81);
  for (const row of stored.rows) {
    const stats = row.metrics.normal_success_rate;
    const visible = page.getByTestId("committee-result-table").getByRole("row").filter({ hasText: "正常成功率" })
      .filter({ has: page.getByRole("cell", { name: row.model_id, exact: true }) })
      .filter({ has: page.getByRole("cell", { name: String(row.scan_value), exact: true }) })
      .filter({ has: page.getByRole("cell", { name: "正常成功率", exact: true }) });
    await expect(visible.getByRole("cell").nth(4)).toHaveText(new Intl.NumberFormat("zh-CN", { style: "percent", maximumFractionDigits: 2 }).format(stats.mean));
  }
  await page.getByLabel("比较指标").selectOption("total_replacements");
  await expect(chart.getByRole("img")).toHaveAccessibleName(/累计替换人数/);
  await page.getByLabel("比较指标").selectOption("normal_success_rate");
  await page.setViewportSize({ width: 1440, height: 1160 });
  await page.screenshot({ path: testInfo.outputPath("03-results-alpha.png"), fullPage: false });
  for (const artifact of ["下载冻结配置", "下载 JSON", "下载 CSV"]) {
    const href = await page.getByRole("link", { name: artifact, exact: true }).getAttribute("href");
    expect((await request.get(href!)).ok()).toBe(true);
  }
  const history = await (await request.get(endpoint + "/runs")).json();
  const cancelled = history.items.find((item: { status: string }) => item.status === "cancelled");
  const select = page.getByLabel("选择委员会仿真");
  await select.selectOption(cancelled.run_id);
  await expect(page.getByTestId("committee-run-status")).toContainText("已取消");
  await expect(chart).toHaveCount(0);
  await select.selectOption(id!);
  await select.selectOption(cancelled.run_id);
  await select.selectOption(id!);
  await expect(page.getByTestId("committee-run-status")).toContainText(id!);
  await expect(chart).toHaveAttribute("data-chart", "line");
  await page.getByRole("button", { name: "恢复历史仿真配置" }).click();
  await expect(page.getByLabel("扫描取值（逗号分隔）")).toHaveValue("0.1, 0.2, 0.3");
  await expect(page.getByRole("button", { name: "启动委员会仿真" })).toBeDisabled();
  const preview = page.waitForResponse((response) => response.url().endsWith(endpoint + "/preview"));
  await page.getByRole("button", { name: "预检委员会仿真" }).click();
  const current = await (await preview).json();
  expect(current.configuration).toEqual(frozen.configuration);
  expect(current.rows).toEqual(frozen.rows);
  expect(current.total_replicates).toBe(27);
  await writeFile(testInfo.outputPath("alpha-preview-as-restored.json"), JSON.stringify(current, null, 2));
  await page.screenshot({ path: testInfo.outputPath("04-history-restored-preview.png"), fullPage: true });
});

test("old drafts migrate only to their original composer and project changes clear run selection", async ({ page, request }) => {
  const response = await request.post("/api/v6/projects", { data: { name: "委员会草稿隔离 " + Date.now(), description: "browser acceptance" } });
  expect(response.ok()).toBe(true);
  const project = await response.json();
  const old = {
    name: "旧联合草稿", researchObject: "management_committee", scanMode: "cartesian", scanOrder: "sequential", axes: [],
    scenario: { management: { candidate_count: 8, committee_size: 4, replace_count: 2, operations: 9 },
      events: [{ id: "prior-handoff", type: "management_rotation", trigger: { kind: "management_operations", value: 4 }, timeout_ms: 10000 }] },
  };
  await page.goto("/?page=v5design");
  await page.evaluate((saved) => localStorage.setItem("mbe.v6ScenarioDraft.v1", JSON.stringify(saved)), old);
  await page.getByRole("button", { name: "实验编排", exact: true }).click();
  const tab = (name: string) => page.getByRole("tab", { name, exact: true });
  await expect(tab("委员会与业务联合实验")).toHaveAttribute("aria-selected", "true");
  await expect(page.getByLabel("实验名称", { exact: true })).toHaveValue(old.name);
  await tab("交易处理实验").click();
  await expect(page.getByLabel("实验名称", { exact: true })).not.toHaveValue(old.name);
  await expect.poll(() => page.evaluate(() => JSON.parse(localStorage.getItem("mbe.v6ScenarioDraft.v1") ?? "null"))).toEqual(old);
  await tab("委员会仿真").click();
  const label = page.getByLabel("仿真实验名称");
  await label.fill("全项目仿真草稿");
  const select = page.getByRole("combobox", { name: "当前项目" });
  await select.selectOption(project.id);
  await expect(label).not.toHaveValue("全项目仿真草稿");
  await label.fill("项目专用仿真草稿");
  await page.reload();
  await expect(label).toHaveValue("项目专用仿真草稿");
  const historical = process.env.MBE_E2E_COMMITTEE_ALPHA_RUN;
  if (historical) {
    await page.goto(`/?page=runs&result_kind=committee_simulation&committee=${historical}`);
    await expect(page.getByRole("alert")).toContainText("此仿真记录不属于当前项目");
    await expect(page.getByTestId("committee-result-table")).toHaveCount(0);
    await select.selectOption("");
    await expect(page).not.toHaveURL(/committee=csim_/);
    await expect(page.getByTestId("committee-result-table")).toHaveCount(0);
  }
});

test("analysis preserves missing rows and failure states in a categorical plan", async ({ page, request }) => {
  const id = process.env.MBE_E2E_COMMITTEE_ALPHA_RUN;
  test.skip(!id, "Requires the saved V4 alpha comparison as a fixture");
  const path = endpoint + "/runs/" + id;
  const frozen = await (await request.get(path + "/artifacts/plan.json")).json();
  const stored = await (await request.get(path + "/result")).json();
  const sample = stored.rows[2];
  const absent = stored.rows[5];
  const run = await (await request.get(path)).json();
  // Controlled API fixture for presentation only. Historical records are read-only.
  await page.route("**" + path + "/artifacts/plan.json", (route) => route.fulfill({ json: {
    ...frozen, configuration: { ...frozen.configuration, scan: { parameter: "distribution", values: ["triangular", "exponential"] } },
    rows: [{ ...sample, scan_value: "triangular" }, { ...absent, scan_value: "exponential" }],
  } }));
  await page.route("**" + path + "/result", (route) => route.fulfill({ json: { ...stored, paired_inputs: [{ scan_value: "triangular", matched: false }],
    rows: [{ ...sample, scan_value: "triangular", metrics: { ...sample.metrics,
      normal_success_rate: { n: 1, mean: sample.metrics.normal_success_rate.mean, sample_stddev: null } } }],
  } }));
  await page.route("**" + path, (route) => route.fulfill({ json: { ...run, status: "failed",
    children: [{ ...run.children[2], status: "completed" }, { ...run.children[5], status: "failed" }],
  } }));
  await page.goto(`/?page=runs&result_kind=committee_simulation&committee=${id}`);
  await expect(page.getByTestId("committee-run-status")).toContainText("失败");
  await expect(page.getByText("仅展示已完成的子实验。")).toBeVisible();
  await expect(page.getByText(/外生输入摘要有差异/)).toBeVisible();
  const chart = page.getByTestId("committee-result-chart");
  await expect(chart).toHaveAttribute("data-chart", "bar");
  await expect(chart.locator("text").filter({ hasText: /^(三角|指数)$/ })).toHaveText(["三角", "指数"]);
  await expect(chart.locator("g[data-scan-value]")).toHaveCount(1);
  await expect(page.getByTestId("committee-error-bar")).toHaveCount(0);
});

test("an active native simulation stops and records its process exit", async ({ page, request }, testInfo) => {
  test.setTimeout(120_000);
  await page.setViewportSize({ width: 1440, height: 1000 });
  await page.goto("/?page=v6committee");
  await page.getByLabel("仿真实验名称").fill("V4 取消与进程回收");
  await page.getByRole("spinbutton", { name: "候选节点数", exact: true }).fill("5000");
  await page.getByRole("spinbutton", { name: "委员会规模", exact: true }).fill("100");
  await page.getByRole("spinbutton", { name: "仿真轮次", exact: true }).fill("10000");
  await page.getByRole("spinbutton", { name: "重复次数", exact: true }).fill("100");
  await page.getByRole("button", { name: "预检委员会仿真" }).click();
  await expect(page.getByTestId("committee-preview")).toContainText("100");
  const launch = page.waitForResponse((item) => item.url().endsWith(endpoint + "/runs") && item.request().method() === "POST");
  await page.getByRole("button", { name: "启动委员会仿真" }).click();
  const run = await (await launch).json();
  const child = run.children[0].row_id;
  console.log("a5=" + run.run_id);
  await expect(page.getByTestId("committee-run-status")).toContainText("运行中");
  const api = endpoint + "/runs/" + run.run_id;
  const processes = api + "/children/" + child + "/artifacts";
  await expect.poll(async () => (await request.get(processes + "/stdout.json")).status(), { timeout: 40_000 }).toBe(200);
  await page.screenshot({ path: testInfo.outputPath("04-running.png") });
  await page.getByRole("button", { name: "取消仿真", exact: true }).click();
  await expect(page.getByTestId("committee-run-status")).toContainText("已取消", { timeout: 25_000 });
  const evidence = await (await request.get(processes + "/process.json")).json();
  expect(evidence.process_reaped).toBe(true);
  expect(evidence.status).toBe("cancelled");
  expect((await request.get(api + "/result")).status()).toBe(404);
});
