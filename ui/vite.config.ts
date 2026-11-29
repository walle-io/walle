import tailwindcss from "@tailwindcss/vite";
import react from "@vitejs/plugin-react";
import { defineConfig } from "vitest/config";

export default defineConfig({
  plugins: [react(), tailwindcss()],
  build: { manifest: true, sourcemap: false },
  server: {
    port: 5173,
    proxy: {
      "/api": "http://127.0.0.1:8464",
      "/auth": "http://127.0.0.1:8464",
    },
  },
  test: {
    // Only the unit tests: e2e/*.spec.ts belong to Playwright (`bun run e2e`).
    include: ["src/**/*.{test,spec}.{ts,tsx}"],
    environment: "happy-dom",
    pool: "forks",
    setupFiles: ["src/test/setup.ts"],
  },
});
