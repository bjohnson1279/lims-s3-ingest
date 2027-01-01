import { defineConfig } from "vitest/config";

export default defineConfig({
  test: {
    include: ["tests/**/*.test.ts"],
    environment: "node",
    coverage: {
      provider: "v8",
      include: ["src/**/*.ts"],
      reporter: ["text"],
      // Needs DATABASE_URL: without it the Postgres tests are skipped and this fails.
      thresholds: { statements: 95, lines: 95, functions: 95, branches: 90 },
    },
  },
});
