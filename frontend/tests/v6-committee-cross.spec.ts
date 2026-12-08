import { expect, test, type Page } from "@playwright/test";
import { readFile, writeFile } from "node:fs/promises";

const api = "/api/v6/committee-simulations";
const singleSchema = "mbe_committee_simulation_v1";
const crossSchema = "mbe_committee_cross_topology_v1";
const fixed = "offline_fixed_v1";
const periodic = "offline_periodic_partial_v1";
const paper = "recon_paper_model_v1";
const author = "recon_author_model_v1";
const rapid = "rapidchain_bounded_cuckoo_v1";
const zhang = "zhang2024_reorganization_assumed_v1";
const card = (page: Page, id: string) => page.getByTestId("committee-choice-" + id);
const field = (page: Page, name: string) => page.getByRole("spinbutton", { name, exact: true });
const previewButton = (page: Page) => page.getByRole("button", { name: "预检委员会仿真" });
const start = (page: Page) => page.getByRole("button", { name: "启动委员会仿真" });

async function preview(page: Page) {
  const waiting = page.waitForResponse((res) => res.url().endsWith(api + "/preview"));
  await previewButton(page).click();
  return waiting;
}

test("cross choices, parameters, templates and project drafts", async ({ page, request }, info) => {
  await page.setViewportSize({ width: 1440, height: 1060 });
  await page.goto("/?page=v6committee");
  const single = page.getByRole("region", { name: "单委员会方法" });
  const multi = page.getByRole("region", { name: "多委员会方法" });
  await expect(single.getByRole("button")).toHaveCount(4);
  await expect(multi.getByRole("button")).toHaveCount(2);
  await expect(card(page, zhang)).toContainText("assumption_profile_v1");
  await card(page, fixed).getByText("Fixed", { exact: true }).click();
  await card(page, periodic).press("Space");
  await expect(card(page, fixed)).toHaveClass(/\bselected\b/);
  await expect((await (await preview(page)).json()).configuration.schema_version).toBe(singleSchema);
  await expect(start(page)).toBeEnabled();
  await card(page, rapid).click();
  await expect(card(page, fixed)).toHaveAttribute("aria-pressed", "true");
  await expect(card(page, paper)).toHaveAttribute("aria-pressed", "true");
  await expect(start(page)).toBeDisabled();
  await field(page, "候选节点数").fill("65");
  await expect(page.getByText(/请调整节点数与分片数/)).toBeVisible();
  expect((await preview(page)).status()).toBe(422);
  await expect(card(page, rapid)).toHaveAttribute("aria-pressed", "true");
  await field(page, "候选节点数").fill("64");
  await field(page, "公共步数").fill("4");
  await field(page, "周期轮换间隔").fill("2");
  await card(page, author).click();
  await card(page, zhang).click();
  await field(page, "历史衰减系数 ρ").fill("0.7");
  const scan = page.getByRole("combobox", { name: "单轴扫描", exact: true });
  await expect(scan.locator("option")).toHaveCount(2);
  await scan.selectOption("alpha0");
  await page.getByLabel("扫描取值（逗号分隔）").fill("0.1, 0.2, 0.3");
  const frozen = await (await preview(page)).json();
  expect(frozen.configuration.schema_version).toBe(crossSchema);
  expect(frozen.rows).toHaveLength(18);
  expect(frozen.topologies.single).toMatchObject({ row_count: 12 });
  expect(frozen.topologies.multi).toMatchObject({ row_count: 6 });
  await writeFile(info.outputPath("cross-18-row-preview.json"), JSON.stringify(frozen, null, 2));
  const name = page.getByLabel("仿真实验名称");
  await name.fill("跨组模板验收");
  await page.getByRole("button", { name: "保存仿真模板" }).click();
  const templates = page.getByLabel("已保存仿真模板");
  await expect(templates.getByRole("option", { name: "跨组模板验收" })).toBeAttached();
  await card(page, rapid).click();
  await card(page, zhang).click();
  const returned = await (await preview(page)).json();
  expect(returned.configuration.schema_version).toBe(singleSchema);
  expect(returned.configuration.parameters).toMatchObject({ nodes: 64, rounds: 4, committee_size: 16, periodic_interval: 2 });
  await card(page, zhang).click();
  await expect(field(page, "历史衰减系数 ρ")).toHaveValue("0.7");
  await page.reload();
  await expect(field(page, "公共步数")).toHaveValue("4");
  await expect(field(page, "历史衰减系数 ρ")).toHaveValue("0.7");
  for (const id of [paper, fixed, periodic, author, zhang]) await card(page, id).click();
  await expect(previewButton(page)).toBeDisabled();
  await expect(start(page)).toBeDisabled();
  await templates.selectOption({ label: "跨组模板验收" });
  await page.getByRole("button", { name: "恢复模板" }).click();
  await expect(card(page, rapid)).toHaveAttribute("aria-pressed", "true");
  await expect(field(page, "历史衰减系数 ρ")).toHaveValue("0.7");
  const projectResponse = await request.post("/api/v6/projects", { data: { name: "跨组项目隔离", description: "" } });
  expect(projectResponse.ok()).toBe(true);
  const project = await projectResponse.json();
  await page.reload();
  const scope = page.getByRole("combobox", { name: "当前项目" });
  await scope.selectOption(project.id);
  await expect(card(page, rapid)).toHaveAttribute("aria-pressed", "false");
  await scope.selectOption("");
  await expect(card(page, rapid)).toHaveAttribute("aria-pressed", "true");
  await page.goto("/?page=controlplane");
  await page.getByTestId("management-method-card-" + rapid).getByRole("button", { name: "委员会仿真" }).click();
  await expect(card(page, rapid)).toHaveAttribute("aria-pressed", "true");
  await expect(page.locator('button[data-testid^="committee-choice-"][aria-pressed="true"]')).toHaveCount(1);
  expect((await (await preview(page)).json()).configuration.schema_version).toBe("mbe_committee_multishard_v1");
  await page.setViewportSize({ width: 390, height: 844 });
  await expect.poll(() => single.evaluate((node) => node.scrollWidth <= node.clientWidth)).toBe(true);
  await expect.poll(() => multi.evaluate((node) => node.scrollWidth <= node.clientWidth)).toBe(true);
});

test("one frozen six-method browser and Go run", async ({ page, request }, info) => {
  const fixture = process.env.MBE_E2E_CROSS_FIXTURE;
  test.skip(!fixture, "Opt-in bounded actual Go acceptance");
  const config = JSON.parse(await readFile(fixture!, "utf8"));
  await page.setViewportSize({ width: 1600, height: 1250 });
  await page.goto("/?page=v6committee");
  // Fresh test context starts with the native single-method default.
  await card(page, paper).click();
  for (const id of config.methods) await card(page, id).click();
  await page.getByLabel("仿真实验名称").fill(config.name);
  await field(page, "候选节点数").fill("64");
  await field(page, "分片数").fill("4");
  await field(page, "公共步数").fill("4");
  await field(page, "周期轮换间隔").fill("2");
  const frozen = await (await preview(page)).json();
  expect(frozen.configuration).toEqual(config);
  expect(frozen.rows).toHaveLength(6);
  await writeFile(info.outputPath("browser-frozen-plan.json"), JSON.stringify(frozen, null, 2));
  await page.evaluate(() => window.scrollTo(0, 0));
  await page.screenshot({ path: info.outputPath("01-composition.png"), animations: "disabled" });
  const launched = page.waitForResponse((res) => res.url().endsWith(api + "/runs") && res.request().method() === "POST");
  await start(page).click();
  const response = await launched;
  expect(response.status(), await response.text()).toBe(202);
  const run = await response.json();
  await writeFile(info.outputPath("browser-launch.json"), JSON.stringify(run, null, 2));
  await expect(page.getByRole("button", { name: "查看结果", exact: true })).toBeVisible({ timeout: 100_000 });
  const actual = await (await request.get(api + "/runs/" + run.run_id)).json();
  expect(actual.children).toHaveLength(6);
  for (const row of frozen.rows) {
    const path = api + "/runs/" + run.run_id + "/children/" + row.row_id + "/artifacts/";
    const process = await (await request.get(path + "process.json")).json();
    const raw = await (await request.get(path + "stdout.json")).json();
    expect(process).toMatchObject({ process_reaped: true, return_code: 0, executor_sha256: expect.stringMatching(/^[a-f0-9]{64}$/) });
    expect(raw.model).toBe(row.model_id);
    expect(raw.replicates.map((sample: { seed: string | number }) => String(sample.seed))).toEqual(row.seeds);
    if (row.topology === "single") {
      expect(process.command).toEqual(expect.arrayContaining(["-committee", "16", "-rounds", "4", "-seed", "11"]));
      expect(raw.replicates[0].parameters).toEqual(row.parameters);
    } else {
      expect(process.command).toContain("-input");
      expect(raw.consumed).toEqual(row.input);
      expect(await (await request.get(path + "input.json")).json()).toEqual(row.input);
    }
  }
  await page.getByRole("button", { name: "查看结果", exact: true }).click();
  const chart = page.getByTestId("committee-result-chart");
  await expect(chart).toHaveAttribute("data-chart", "bar");
  await expect(chart.getByRole("img")).toHaveAccessibleName(/超出人数容错预算的委员会观测比例/);
  await expect(page.getByText(/共同人数风险仅作描述性比较/)).toBeVisible();
  await expect(page.getByTestId("committee-seed-counts")).toContainText("/ 6");
  const legend = chart.locator('[aria-label="图例"] .wb-committee-swatch');
  await expect(legend).toHaveCount(6);
  expect(new Set(await legend.evaluateAll((nodes) => nodes.map((node) => getComputedStyle(node).backgroundColor))).size).toBe(6);
  const result = await (await request.get(api + "/runs/" + run.run_id + "/result")).json();
  if (result.rows.find((row: { model_id: string }) => row.model_id === zhang).counts.failed) {
    await expect(chart.locator('g[data-model="' + zhang + '"] g[data-scan-value]')).toHaveCount(0);
  }
  await page.evaluate(() => window.scrollTo(0, 0));
  await page.screenshot({ path: info.outputPath("02-results.png"), animations: "disabled" });
  await page.getByLabel("比较指标").selectOption("normal_success_rate");
  await expect(legend).toHaveCount(4);
  await page.getByLabel("比较指标").selectOption("reputation_unsafe_shard_epoch_rate");
  await expect(legend).toHaveCount(1);
  await page.getByRole("button", { name: "恢复历史仿真配置" }).click();
  expect((await (await preview(page)).json()).configuration).toEqual(frozen.configuration);
});

test("one cross run cancellation reaps the active Go process", async ({ request }, info) => {
  test.skip(process.env.MBE_E2E_CROSS_CANCEL !== "1", "Opt-in bounded real cancellation");
  const config = {
    schema_version: crossSchema, name: "跨拓扑取消回收验收", methods: [paper, rapid], replicates: 2,
    parameters: { nodes: 4000, shards: 4, steps: 10000, multi: { joins_per_epoch: 0, leaves_per_epoch: 0 } },
  };
  const previewResponse = await request.post(api + "/preview", { data: config });
  expect(previewResponse.ok(), await previewResponse.text()).toBe(true);
  const frozen = await previewResponse.json();
  const response = await request.post(api + "/runs", { data: { request: config, preview_digest: frozen.preview_digest } });
  expect(response.status(), await response.text()).toBe(202);
  const launched = await response.json();
  await writeFile(info.outputPath("cancel-launch.json"), JSON.stringify(launched, null, 2));
  const path = api + "/runs/" + launched.run_id;
  const child = path + "/children/" + launched.children[0].row_id + "/artifacts/";
  await expect.poll(async () => (await request.get(child + "stdout.json")).status(), {
    intervals: [30, 50, 100], timeout: 45_000,
  }).toBe(200);
  expect((await request.post(path + "/cancel", { data: {} })).ok()).toBe(true);
  await expect.poll(async () => (await (await request.get(path)).json()).status, { timeout: 25_000 }).toBe("cancelled");
  const receipt = await (await request.get(child + "process.json")).json();
  const result = await (await request.get(path + "/result")).json();
  expect(receipt).toMatchObject({ process_reaped: true, status: "cancelled" });
  expect(result.rows.map((row: { status: string }) => row.status)).toEqual(["cancelled", "not_started"]);
  expect(result.counts).toMatchObject({ completed: 0, cancelled: 2, not_started: 2 });
});

test("saved cross result shows real chart and preserves gaps in a scan fixture", async ({ page, request }, info) => {
  const id = process.env.MBE_E2E_CROSS_ARCHIVE;
  test.skip(!id, "Requires the saved bounded six-method run");
  const path = api + "/runs/" + id;
  const [frozen, result] = await Promise.all([
    request.get(path + "/artifacts/plan.json").then((response) => response.json()),
    request.get(path + "/result").then((response) => response.json()),
  ]);
  const chart = page.getByTestId("committee-result-chart");
  const url = "/?page=runs&result_kind=committee_simulation&committee=" + id;
  await page.setViewportSize({ width: 1600, height: 1250 });
  await page.goto(url);
  await expect(chart).toHaveAttribute("data-chart", "bar");
  await expect(chart.locator('[aria-label="图例"] .wb-committee-swatch')).toHaveCount(6);
  await chart.screenshot({ path: info.outputPath("03-results-chart.png"), animations: "disabled" });

  const points = [.1, .2, .3];
  const scan = { parameter: "alpha0", values: points };
  const scanPlan = {
    ...frozen, configuration: { ...frozen.configuration, scan },
    rows: points.flatMap((scan_value, index) => frozen.rows.map((row: { row_id: string }) =>
      ({ ...row, row_id: row.row_id + index, scan_value }))),
  };
  const scanResult = {
    ...result,
    rows: points.flatMap((scan_value, index) => result.rows.map((row: { row_id: string; model_id: string; metrics: object }) => {
      const metric = row.model_id === fixed && index === 1 ? { n: 0, mean: null, sample_stddev: null }
        : { n: 2, mean: index / 4, sample_stddev: .05 };
      return { ...row, row_id: row.row_id + index, scan_value, metrics: { ...row.metrics, common_budget_exceed_rate: metric } };
    })),
  };
  await page.route("**" + path + "/artifacts/plan.json", (route) => route.fulfill({ json: scanPlan }));
  await page.route("**" + path + "/result", (route) => route.fulfill({ json: scanResult }));
  await page.reload();
  await expect(chart).toHaveAttribute("data-chart", "line");
  const fixedSeries = chart.locator('g[data-model="' + fixed + '"]');
  await expect(fixedSeries.locator("g[data-scan-value]")).toHaveCount(2);
  await expect(fixedSeries.locator("line")).toHaveCount(0);
  await expect(fixedSeries.getByTestId("committee-error-bar")).toHaveCount(2);
  await expect(chart.getByText(/图中保留空缺/)).toBeVisible();
  await chart.screenshot({ path: info.outputPath("04-scan-chart-mock.png"), animations: "disabled" });
});
