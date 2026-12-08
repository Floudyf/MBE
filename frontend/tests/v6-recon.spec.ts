import { expect, test, type Page } from "@playwright/test";

const reconId = "recon_feedback_mbe_v1";

async function step(page: Page, name: string) {
  const item = page.getByTestId("v6-composer-step-" + name);
  await item.click();
  await expect(item).toHaveAttribute("aria-current", "step");
}

async function preview(page: Page) {
  await step(page, "review");
  const response = page.waitForResponse((item) => item.url().endsWith("/api/v6/experiments/preview") && item.request().method() === "POST");
  await page.getByTestId("v5-formal-preview-button").click();
  const result = await response;
  expect(result.ok(), await result.text()).toBe(true);
  const data = await result.json();
  expect(data.blockers, JSON.stringify(data.rows.map((row: { blockers: string[] }) => row.blockers))).toEqual([]);
  expect(data.rows.every((row: { runnable: boolean }) => row.runnable)).toBe(true);
  return data;
}

test("ReCon library details and project template round trip into a certified committee preview", async ({ page, request }, testInfo) => {
  await page.setViewportSize({ width: 1440, height: 1000 });
  const capabilitiesResponse = await request.get("/api/v6/capabilities");
  expect(capabilitiesResponse.ok()).toBe(true);
  const { management_methods } = await capabilitiesResponse.json();
  const definition = management_methods?.find((method: { id: string }) => method.id === reconId);
  expect(definition).toBeDefined();
  await page.goto("/?e2e=1&page=controlplane");
  const card = page.getByTestId("management-method-card-" + reconId);
  await expect(card).toBeVisible();
  await page.screenshot({ path: testInfo.outputPath("recon-card.png") });
  await page.getByRole("searchbox", { name: "搜索委员会方法" }).fill("不存在的委员会方法");
  await expect(card).toHaveCount(0);
  await page.getByRole("searchbox", { name: "搜索委员会方法" }).fill("ReCon");
  await card.getByRole("button", { name: "查看详情", exact: true }).click();
  await expect(page.getByRole("link", { name: "论文原文", exact: true })).toHaveAttribute("href", definition.paper.url);
  await expect(page.getByRole("link", { name: "作者源码（固定版本）", exact: true })).toHaveAttribute("href", definition.paper.source_url);
  await expect(page.getByText("recon_author_model_v1", { exact: true })).toBeVisible();
  if (definition.status !== "runnable" && !definition.acceptance_execution_enabled) {
    await expect(card.getByRole("button", { name: "真实联合实验", exact: true })).toBeDisabled();
    return;
  }

  const projectResponse = await request.post("/api/v6/projects", { data: { name: "ReCon browser " + Date.now(), description: "e2e workspace" } });
  expect(projectResponse.ok(), await projectResponse.text()).toBe(true);
  const project = await projectResponse.json();
  const fields = Object.fromEntries(definition.method_schema.map((field: { id: string; title: string }) => [field.id, field.title]));
  const templateName = "ReCon 三角配置";
  await page.reload();
  await page.getByRole("combobox", { name: "当前项目" }).selectOption(project.id);
  await card.getByRole("button", { name: "配置并保存", exact: true }).click();
  await page.getByRole("combobox", { name: fields.distribution as string, exact: true }).selectOption("triangular");
  await page.getByLabel(fields.divisor as string, { exact: true }).fill("35");
  await page.getByLabel(fields.evaluation_every as string, { exact: true }).fill("3");
  await page.getByLabel("模板名称", { exact: true }).fill(templateName);
  await page.screenshot({ path: testInfo.outputPath("recon-configuration.png"), fullPage: true });
  const save = page.waitForResponse((item) => item.url().endsWith("/api/v6/workspace/templates") && item.request().method() === "POST");
  await page.getByRole("button", { name: "保存管理方法模板", exact: true }).click();
  const saved = await save;
  expect(saved.ok(), await saved.text()).toBe(true);
  const template = await saved.json();
  expect(template.project_id).toBe(project.id);
  expect(template.payload.method.parameters).toMatchObject({ distribution: "triangular", divisor: 35, evaluation_every: 3 });
  await page.reload();
  await expect(page.getByRole("combobox", { name: "当前项目" })).toHaveValue(project.id);
  await page.getByRole("article").filter({ hasText: templateName }).getByRole("button", { name: "用于委员会实验", exact: true }).click();
  await expect(page.getByTestId("v6-composer-step-method")).toHaveAttribute("aria-current", "step");
  await expect(page.getByLabel(fields.evaluation_every as string, { exact: true })).toHaveValue("3");
  await expect(page.getByRole("combobox", { name: fields.distribution as string, exact: true })).toHaveValue("triangular");
  await page.getByLabel("实验类型").selectOption("main_experiment");
  await page.getByTestId("v5-run-method-hash_block_stm").click();
  await step(page, "workload");
  await page.getByLabel("tx_count").fill("40");
  await step(page, "topology");
  await page.getByLabel("管理请求总数").fill("6");
  await step(page, "scenario");
  await expect(page.getByRole("button", { name: "添加轮换事件", exact: true })).toHaveCount(0);
  await expect(page.getByLabel("请求到达间隔（ms）", { exact: true })).toBeVisible();
  await step(page, "method");
  await page.screenshot({ path: testInfo.outputPath("recon-composer.png"), fullPage: true });
  const single = await preview(page);
  expect(single.rows).toHaveLength(1);
  expect(single.rows[0].v6.effective_management.method).toEqual(template.payload.method);
  expect(single.rows[0].v6.effective_management.events).toEqual([]);
  await step(page, "method");
  await page.getByRole("button", { name: "加入固定与周期部分轮换对照", exact: true }).click();
  const paired = await preview(page);
  expect(paired.rows).toHaveLength(3);
  expect(paired.rows.map((row: { v6: { management_comparison: { management_method_id: string } } }) => row.v6.management_comparison.management_method_id)).toEqual([
    "fixed_v1", "periodic_partial_v1", reconId,
  ]);
  expect(new Set(paired.rows.map((row: { v6: { management_comparison: { conditions_digest: string } } }) => row.v6.management_comparison.conditions_digest)).size).toBe(1);
  await page.screenshot({ path: testInfo.outputPath("recon-frozen-matrix.png"), fullPage: true });

  await page.goto("/?e2e=1&page=resources");
  await page.getByRole("tab", { name: "方法库 · 控制平面", exact: true }).click();
  await expect(card).toBeVisible();
  await expect(page.getByRole("button", { name: templateName, exact: false })).toBeVisible();
});
