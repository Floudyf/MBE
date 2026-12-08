import { defineConfig } from "vite";
import react from "@vitejs/plugin-react";

const backendPort = process.env.MBE_E2E_BACKEND_PORT ?? process.env.MBE_BACKEND_PORT ?? "8000";

export default defineConfig({
  plugins: [react()],
  server: {
    proxy: {
      "/api": "http://127.0.0.1:" + backendPort,
    },
  },
});
