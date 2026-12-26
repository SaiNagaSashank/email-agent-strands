import { defineConfig } from "vite";
import react from "@vitejs/plugin-react";
import { execSync } from "node:child_process";

const buildId = execSync("git rev-parse --short=12 HEAD", { encoding: "utf8" }).trim();
const buildBranch = execSync("git rev-parse --abbrev-ref HEAD", { encoding: "utf8" }).trim();

const apiTarget = process.env.STRANDS_VITE_API_TARGET || "http://127.0.0.1:8000";

export default defineConfig({
  plugins: [react()],
  define: {
    __BUILD_ID__: JSON.stringify(buildId),
    __BUILD_BRANCH__: JSON.stringify(buildBranch),
  },
  server: {
    host: "127.0.0.1",
    port: 5173,
    proxy: {
      "/api": apiTarget,
      "/health": apiTarget,
    },
  },
});
