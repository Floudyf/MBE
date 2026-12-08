import { expect, test } from "@playwright/test";

const endpoint = "/api/v6/committee-simulations";
const zhang = "zhang2024_reorganization_assumed_v1";
const rapid = "rapidchain_bounded_cuckoo_v1";

test("Zhang and RapidChain mixed pilot uses the frozen engines and restores both versions", async ({ page, request }, info) => {
  await page.setViewportSize({ width: 1440, height: 1100 });
  await page.goto("/?page=controlplane");
  const card = page.getByTestId("management-method-card-" + zhang);
  await expect(card).toContainText("assumption_profile_v1");
  await expect(card.getByRole("button", { name: "真实联合实验" })).toHaveCount(0);
  await page.screenshot({ path: info.outputPath("01-zhang-catalog.png"), fullPage: true });
  await card.getByRole("button", { name: "委员会仿真" }).click();
  await expect(page.getByTestId("committee-choice-" + zhang)).toHaveAttribute("aria-pressed", "true");
  await expect(page.getByRole("region", { name: "多委员会方法" }).getByTestId("committee-choice-" + zhang)).toHaveAttribute("aria-pressed", "true");
  await page.getByRole("button", { name: "小规模试跑" }).click();
  await expect(page.getByTestId("committee-choice-" + rapid)).toHaveAttribute("aria-pressed", "true");
  const scan = page.getByRole("combobox", { name: "单轴扫描", exact: true });
  await expect(scan.locator('option[value="rho"]')).toHaveCount(0);
  const previewResponse = page.waitForResponse((res) => res.url().endsWith(endpoint + "/preview"));
  await page.getByRole("button", { name: "预检委员会仿真" }).click();
  const preview = await (await previewResponse).json();
  expect(preview.rows.map((row: { model_id: string }) => row.model_id)).toEqual([rapid, zhang]);
  expect(preview.rows[0].input.parameters.observations_per_epoch).toBe(0);
  expect(preview.rows[1].input.parameters).toMatchObject({ expulsion_threshold: 0, assumption_profile: "v1", nodes: 64, shards: 4, epochs: 4 });
  expect(preview.rows[1].seeds).toEqual(["11"]);
  await page.screenshot({ path: info.outputPath("02-mixed-frozen.png"), fullPage: true });
  const launched = page.waitForResponse((res) => res.url().endsWith(endpoint + "/runs") && res.request().method() === "POST");
  await page.getByRole("button", { name: "启动委员会仿真" }).click();
  const response = await launched;
  expect(response.status(), await response.text()).toBe(202);
  const run = await response.json();
  console.log("zhang-pilot=" + run.run_id);
  await expect(page.getByTestId("committee-run-status")).toContainText("已完成", { timeout: 45_000 });
  const result = await (await request.get(`${endpoint}/runs/${run.run_id}/result`)).json();
  expect(result.schema_version).toBe("mbe_committee_multishard_analysis_v2");
  expect(result.paired_inputs[0]).toMatchObject({ matched: true, complete: true, external_match: true });
  for (const row of preview.rows) {
    const raw = await (await request.get(`${endpoint}/runs/${run.run_id}/children/${row.row_id}/artifacts/stdout.json`)).json();
    expect(raw.consumed ?? { parameters: row.parameters, seeds: row.seeds, trace: true }).toEqual(row.input);
    expect(raw.replicates[0].epochs).toHaveLength(4);
  }
  await page.getByRole("button", { name: "查看结果", exact: true }).click();
  const metric = page.getByRole("combobox", { name: "比较指标", exact: true });
  const chart = page.getByTestId("committee-result-chart");
  await expect(metric).toHaveValue("pbft_unsafe_shard_epoch_rate");
  await expect(chart.locator(`g[data-model="${rapid}"]`)).toHaveCount(1);
  await expect(chart.locator(`g[data-model="${zhang}"]`)).toHaveCount(1);
  await metric.selectOption("reputation_unsafe_shard_epoch_rate");
  await expect(chart.locator(`g[data-model="${rapid}"]`)).toHaveCount(0);
  await expect(chart.locator(`g[data-model="${zhang}"]`)).toHaveCount(1);
  await page.screenshot({ path: info.outputPath("03-zhang-native-analysis.png") });
  await metric.selectOption("pbft_unsafe_shard_epoch_rate");
  await page.screenshot({ path: info.outputPath("04-shared-analysis.png") });
  const csv = await (await request.get(`${endpoint}/runs/${run.run_id}/artifacts/results.csv`)).text();
  expect(csv).toContain("reputation");
  expect(csv).toContain("pbft");
  await page.getByRole("button", { name: "恢复历史仿真配置" }).click();
  await expect(page.getByTestId("committee-choice-" + zhang)).toHaveAttribute("aria-pressed", "true");
  await expect(page.getByRole("button", { name: "启动委员会仿真" })).toBeDisabled();
  const legacy = process.env.MBE_E2E_RAPID_V1_RUN;
  if (legacy) {
    await page.goto(`/?page=runs&result_kind=committee_simulation&committee=${legacy}`);
    await expect(page.getByTestId("committee-result-table")).toBeVisible();
    await page.getByRole("button", { name: "恢复历史仿真配置" }).click();
    await expect(page.getByTestId("committee-choice-" + rapid)).toHaveAttribute("aria-pressed", "true");
    await expect(page.getByTestId("committee-choice-" + zhang)).toHaveAttribute("aria-pressed", "false");
  }
});

test("live Zhang cancellation reaps Go and retains the frozen child", async ({ request }) => {
  const cap = await (await request.get(endpoint + "/capabilities")).json();
  const config = cap.multishard_v2.default;
  Object.assign(config.parameters, { nodes: 4000, epochs: 1000, joins_per_epoch: 0, leaves_per_epoch: 0, observations_per_epoch: 20, expulsion_threshold: 0 });
  const plan = await (await request.post(endpoint + "/preview", { data: config })).json();
  const started = await request.post(endpoint + "/runs", { data: { request: config, preview_digest: plan.preview_digest } });
  expect(started.status(), await started.text()).toBe(202);
  const run = await started.json();
  console.log("zhang-cancel=" + run.run_id);
  const path = `${endpoint}/runs/${run.run_id}`;
  const child = `${path}/children/${plan.rows[0].row_id}/artifacts`;
  await expect.poll(async () => (await request.get(child + "/stdout.json")).status(), { timeout: 30_000 }).toBe(200);
  expect((await request.post(path + "/cancel", { data: {} })).ok()).toBe(true);
  await expect.poll(async () => (await (await request.get(path)).json()).status, { timeout: 20_000 }).toBe("cancelled");
  expect(await (await request.get(child + "/process.json")).json()).toMatchObject({ status: "cancelled", process_reaped: true, engine_id: "zhang2024" });
  expect((await request.get(path + "/result")).status()).toBe(404);
});

test("existing v2 partial output exposes failed seeds and does not claim full pairing", async ({ page }, info) => {
  const id = process.env.MBE_E2E_ZHANG_C2_RUN;
  test.skip(!id, "Requires the already saved C2 matrix");
  await page.setViewportSize({ width: 1440, height: 1100 });
  await page.goto(`/?page=runs&result_kind=committee_simulation&committee=${id}`);
  await expect(page.getByTestId("committee-run-status")).toContainText("失败");
  await expect(page.getByText("已完成子实验 / 计划").locator("..")).toContainText("3 / 6");
  await expect(page.getByText(/外生摘要一致，部分种子未完成/)).toHaveCount(3);
  const chart = page.getByTestId("committee-result-chart");
  await expect(chart.locator(`g[data-model="${zhang}"] g[data-scan-value]`)).toHaveCount(1);
  await expect(page.getByText(/存在缺失点/)).toBeVisible();
  await page.screenshot({ path: info.outputPath("05-c2-partial.png") });
});
