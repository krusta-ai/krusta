import { defineConfig } from "vitest/config";

// Unit tests (mocked fetch). The end-to-end suite has its own config: vitest.e2e.config.ts.
export default defineConfig({
  test: {
    include: ["test/*.test.ts"],
  },
});
