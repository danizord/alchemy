import { defineConfig } from "vitest/config";

export default defineConfig({
  test: { include: ["packages/integration-tests/test/DBOS/evidence/*.oracle.ts"] },
});
