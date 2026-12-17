#!/usr/bin/env bash
# Run the repository's own conformance suite without a live Cloudflare account.
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"
report=$(mktemp -d)
echo "Reports in $report"
export CI=true NO_COLOR=1

pnpm test:integration test/DBOS/WorkflowEngines.test.ts \
  --retry 0 --concurrency 1 2>&1 | tee "$report/dbos.log"
pnpm test:integration test/Cloudflare/Workers/WorkflowEngines.test.ts \
  --tags 'local && !live' --test-name-pattern 'Workflows on the durable-object engine' \
  --retry 0 --concurrency 1 --stage local-dbos-4445 2>&1 | tee "$report/cloudflare.log"

# A missing or skipped test can leave both commands green. Compare titles too.
node --input-type=module - "$report" <<'JS'
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
const cases = (file, group) => readFileSync(process.argv[2] + "/" + file + ".log", "utf8")
  .split("\n")
  .filter(line => line.includes("✓ test/") && line.includes(" > Workflows on the " + group + " engine"))
  .map(line => line.split(" > ").at(-1).trim().replace(/ \([0-9.]+m?s\)$/, ""))
  .sort();

const reference = cases("cloudflare", "durable-object");
assert.equal(reference.length, 33);
assert.equal(new Set(reference).size, 33);
for (const engine of ["DBOS native", "DBOS durable-object"]) {
  assert.deepEqual(cases("dbos", engine), reference);
  console.log(engine, "passed all", reference.length, "Cloudflare Durable Object cases");
}
JS
