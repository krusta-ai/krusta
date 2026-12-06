import { svelte } from "@sveltejs/vite-plugin-svelte";
import { defineConfig } from "vitest/config";

// Unit and component tests (fake client, happy-dom). The end-to-end suite against the dev
// server has its own config: vitest.e2e.config.ts.
export default defineConfig({
  plugins: [svelte()],
  // Svelte's client runtime (`mount`), not its server build.
  resolve: { conditions: ["browser"] },
  test: {
    include: ["test/*.test.{ts,tsx}"],
  },
});
