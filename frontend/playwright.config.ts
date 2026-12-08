import { defineConfig, devices } from "@playwright/test";

const backendPort = process.env.MBE_E2E_BACKEND_PORT ?? "8000";
const frontendPort = process.env.MBE_E2E_FRONTEND_PORT ?? "5173";
const backendURL = "http://127.0.0.1:" + backendPort;
const frontendURL = "http://127.0.0.1:" + frontendPort;
const existingFrontendURL = process.env.MBE_E2E_BASE_URL;

export default defineConfig({
  testDir: "./tests",
  outputDir: "./test-results",
  timeout: 180_000,
  expect: {
    timeout: 15_000,
  },
  fullyParallel: false,
  // Formal logical-runtime flows share local artifact roots and must not overlap.
  workers: 1,
  retries: 1,
  reporter: [["list"], ["html", { outputFolder: "playwright-report", open: "never" }]],
  webServer: existingFrontendURL ? undefined : [
    {
      command: "python -m uvicorn backend.app.main:app --host 127.0.0.1 --port " + backendPort,
      cwd: "..",
      url: backendURL + "/health",
      timeout: 120_000,
      reuseExistingServer: !process.env.CI && !process.env.MBE_E2E_BACKEND_PORT,
      stdout: "pipe",
      stderr: "pipe",
    },
    {
      command: "npm run dev -- --host 127.0.0.1 --strictPort --port " + frontendPort,
      env: { MBE_E2E_BACKEND_PORT: backendPort },
      url: frontendURL,
      timeout: 120_000,
      reuseExistingServer: !process.env.CI && !process.env.MBE_E2E_FRONTEND_PORT,
      stdout: "pipe",
      stderr: "pipe",
    },
  ],
  use: {
    baseURL: existingFrontendURL ?? frontendURL,
    trace: "retain-on-failure",
    screenshot: "only-on-failure",
    video: "retain-on-failure",
  },
  projects: [
    {
      name: "chromium",
      use: { ...devices["Desktop Chrome"] },
    },
  ],
});
