import { expect, test } from "@playwright/test";
import { readFile } from "node:fs/promises";

const configurationPath = process.env.MBE_E2E_RECON_REQUEST;
const reconId = "recon_feedback_mbe_v1";

test("ReCon real comparison launches from the stored configuration and displays authenticated results", async ({ page, request }, testInfo) => {
  test.skip(!configurationPath, "Set MBE_E2E_RECON_REQUEST to an approved local real-cluster configuration.");
  test.setTimeout(360_000);
  const config = JSON.parse(await readFile(configurationPath!, "utf8"));
  const directResponse = await request.post("/api/v6/experiments/preview", { data: config });
  expect(directResponse.ok(), await directResponse.text()).toBe(true);
  const direct = await directResponse.json();
  expect(direct.blockers).toEqual([]);
  const label = "ReCon real browser " + Date.now();
  const saved = await request.post("/api/v6/workspace/templates", {
    data: { kind: "draft", name: label, description: "Local real-cluster acceptance configuration", payload: config },
  });
  expect(saved.ok(), await saved.text()).toBe(true);
  await page.setViewportSize({ width: 1440, height: 1000 });
  await page.goto("/?e2e=1&page=resources");
  await page.getByRole("tab", { name: "实验方案", exact: true }).click();
  await page.getByRole("button", { name: label, exact: false }).click();
  await page.getByRole("button", { name: "在实验编排中使用", exact: true }).click();
  const preview = page.waitForResponse((item) => item.url().endsWith("/api/v6/experiments/preview") && item.request().method() === "POST");
  await page.getByTestId("v5-formal-preview-button").click();
  const frozenResponse = await preview;
  expect(frozenResponse.ok(), await frozenResponse.text()).toBe(true);
  const frozen = await frozenResponse.json();
  expect(frozen.blockers).toEqual([]);
  expect(frozen.rows).toHaveLength(3);
  type FrozenRow = { v6: { effective_management: unknown; management_comparison: { conditions_digest: string; management_method_id: string } } };
  const summarize = (rows: FrozenRow[]) => rows.map(({ v6 }) => ({
    method: v6.management_comparison.management_method_id,
    condition: v6.management_comparison.conditions_digest,
    settings: v6.effective_management,
  }));
  expect(summarize(frozen.rows)).toEqual(summarize(direct.rows));
  await page.screenshot({ path: testInfo.outputPath("recon-real-frozen.png"), fullPage: true });
  if (process.env.MBE_E2E_RECON_PREVIEW_ONLY === "1") return;
  const starting = page.waitForResponse((item) => item.url().endsWith("/api/v6/experiments/run-groups") && item.request().method() === "POST");
  await page.getByTestId("v5-start-run-group-button").click();
  const started = await starting;
  expect(started.ok(), await started.text()).toBe(true);
  const groupId = (await started.json()).run_group_id as string;
  await testInfo.attach("run-group", { body: groupId, contentType: "text/plain" });
  console.log("ReCon real browser group: " + groupId);
  const address = "/api/v5/formal/run-groups/" + groupId;
  await expect.poll(async () => {
    const response = await request.get(address);
    return response.ok() ? (await response.json()).group.status : "request_unavailable";
  }, { timeout: 305_000, intervals: [1_000, 2_000, 5_000] }).toMatch(/^completed(?:_with_failures)?$/);
  const group = await (await request.get(address)).json();
  const child = group.children.find((row: FrozenRow) => row.v6.management_comparison.management_method_id === reconId);
  expect(child?.child_run_id).toBeTruthy();
  await page.getByRole("button", { name: "查看结果与产物", exact: true }).click();
  await page.getByRole("button", { name: "委员会轮换", exact: true }).click();
  const evidence = page.getByTestId("v6-management-research-evidence");
  await expect(evidence.first()).toBeVisible({ timeout: 45_000 });
  const decisions = await request.get("/api/v6/experiments/run-groups/" + groupId + "/children/" + child.child_run_id
    + "/events?stream=policy_decisions");
  expect(decisions.ok(), await decisions.text()).toBe(true);
  await testInfo.attach("authenticated-recon-group", { body: JSON.stringify(group), contentType: "application/json" });
  await page.screenshot({ path: testInfo.outputPath("recon-real-result.png"), fullPage: true });
});
