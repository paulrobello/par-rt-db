import { execSync } from "node:child_process";
import react from "@vitejs/plugin-react";
import { defineConfig, type Plugin } from "vite";

// Same-origin in production (the server serves this SPA from RTDB_STATIC_DIR).
// In dev, Vite proxies the API/WS/auth routes to a backend so the OAuth session
// cookie and /sync + /admin/stream WebSockets behave as same-origin.
const backend = process.env.RTDB_BACKEND ?? "http://127.0.0.1:8300";

/** Short git sha (CI's GITHUB_SHA first, then `git`), or null when neither is available. */
function gitSha(): string | null {
  if (process.env.GITHUB_SHA) return process.env.GITHUB_SHA.slice(0, 7);
  try {
    return execSync("git rev-parse --short HEAD", {
      encoding: "utf8",
      stdio: ["ignore", "pipe", "ignore"],
    }).trim();
  } catch {
    return null;
  }
}

/** Defines `__APP_VERSION__` and writes `version.json` next to index.html for the update check. */
function versionStamp(version: string): Plugin {
  return {
    name: "par-rt-db-version",
    config: () => ({
      define: { __APP_VERSION__: JSON.stringify(version) },
    }),
    generateBundle() {
      this.emitFile({
        type: "asset",
        fileName: "version.json",
        source: `${JSON.stringify({ version })}\n`,
      });
    },
  };
}

export default defineConfig(() => {
  const stamp = new Date()
    .toISOString()
    .replace(/[-:]/g, "")
    .replace(/\.\d+Z$/, "Z");
  const sha = gitSha();
  const version = sha ? `${sha}-${stamp}` : stamp;
  return {
    plugins: [react(), versionStamp(version)],
    server: {
      port: 8310,
      strictPort: true,
      proxy: {
        "/sync": { target: backend, ws: true, changeOrigin: true },
        // /admin/... is the control-plane API (+ the /admin/stream WebSocket).
        // Anchored so it does NOT swallow client routes like /admins (which the
        // same-origin SPA fallback serves in production; the dev server would
        // otherwise forward it to the backend and 404).
        "^/admin($|/)": { target: backend, ws: true, changeOrigin: true },
        "/api": backend,
        "/auth": { target: backend, changeOrigin: true },
        "/storage": backend,
        "/healthz": backend,
      },
    },
    build: {
      outDir: "dist",
      // SEC-137: never ship source maps — the dashboard SPA is served from a
      // private repo via ServeDir, and a public /assets/*.js.map would recover
      // the full TypeScript source of the operator console.
      sourcemap: false,
    },
  };
});
