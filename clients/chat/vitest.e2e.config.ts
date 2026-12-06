import { defineConfig } from "vitest/config";

// End-to-end tests against a real server (`npm run test:e2e`). The global setup starts
// `cargo run -p krusta-server --example dev_server` unless KRUSTA_E2E_URL is set.
export default defineConfig({
  test: {
    include: ["test/e2e/**/*.test.ts"],
    // Reuses the client package's setup, which starts the dev server.
    globalSetup: ["../ts/test/e2e/global-setup.mjs"],
    testTimeout: 30_000,
    hookTimeout: 30_000,
  },
});
