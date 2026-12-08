import tailwindcss from "@tailwindcss/vite";
import react from "@vitejs/plugin-react";
import { loadEnv } from "vite";
import { defineConfig } from "vitest/config";

// The Studio is served by the Krusta binary under `/studio/` (see crates/krusta-studio).
// `pnpm dev` proxies the API to a running `krusta dev` (KRUSTA_URL, default port 4111).
export default defineConfig(({ command, mode }) => ({
  // Built links are relative (`./assets/...`): the server rewrites them for its base path
  // or CDN (crates/krusta-studio). `pnpm dev` serves under `/studio/`.
  base: command === "build" ? "./" : "/studio/",
  plugins: [react(), tailwindcss()],
  resolve: {
    // Decoded so that a checkout path with spaces or non-ASCII characters still resolves.
    alias: { "@": decodeURIComponent(new URL("./src", import.meta.url).pathname) },
  },
  build: {
    outDir: "../crates/krusta-studio/assets",
    emptyOutDir: true,
    // Hashed file names under assets/ are cached forever by the server.
    assetsDir: "assets",
    sourcemap: false,
  },
  server: {
    proxy: { "/v1": loadEnv(mode, ".", "KRUSTA_").KRUSTA_URL ?? "http://127.0.0.1:4111" },
  },
  test: {
    environment: "node",
    // A zone west of UTC, so a date formatted in local time instead of UTC fails a test
    // on CI runners too (they run in UTC).
    env: { TZ: "America/Los_Angeles" },
    include: ["src/**/*.test.ts"],
  },
}));
