#!/usr/bin/env bash
# From the repository root, after pnpm install --frozen-lockfile.
set -euo pipefail

suite=packages/integration-tests/test/DBOS/evidence
cd "$(git rev-parse --show-toplevel)"
report=$(mktemp -d)
echo "Reports in $report"

# Use a fresh database, including for intentional failures. Never pick up
# credentials from a developer's application.
password=$(node -p 'crypto.randomUUID()')
pg=$(docker run --detach --rm -p 127.0.0.1::5432 -e POSTGRES_PASSWORD="$password" postgres:17-alpine)
trap 'docker stop "$pg" >/dev/null' EXIT
for attempt in {1..60}; do
  if docker exec "$pg" pg_isready -h 127.0.0.1 -U postgres >/dev/null; then break; fi
  if [[ $attempt == 60 ]]; then exit 1; fi
  sleep 1
done
address=$(docker port "$pg" 5432/tcp)
export DBOS_TEST_DATABASE_URL="postgresql://postgres:$password@$address/postgres"

if [[ ${BEFORE:-0} == 1 ]]; then
  node "$suite/before.mjs"
  exit 0
fi

bun test "./$suite/compatibility.spec.ts" "./$suite/recovery.spec.ts"
bun test "./$suite/ordering.spec.ts"

# Either increment can finish first. On the faulty host either ordering must
# produce the same wrong counts. Compare the post-round state on each replay.
token=tpbt1_VFBCVAEBpMziSc4v4kIBAAAIAAAAAgEDAAIIAB6JPEM
model=(pnpm exec tear test "$suite/objects.tear.ts")
for i in 1 2; do
  if "${model[@]}" --plant-bug --replay "$token" --json >"$report/control-$i.json"; then
    echo "The model missed the planted key collision" >&2
    exit 1
  fi
done
node --input-type=module - "$report"/control-{1,2}.json <<'JS'
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
for (const file of process.argv.slice(2)) {
  const control = JSON.parse(readFileSync(file, "utf8"));
  assert.equal(control.reproducedFailure, true);
  assert.equal(control.failure.kind.name, "counts-by-key");
  assert.deepEqual(control.failure.kind.expected, [1, 1, 0, 0]);
  assert.deepEqual(control.failure.kind.observed, [2, 0, 0, 0]);
}
console.log("Detected the planted key collision on both replays");
JS
"${model[@]}" --fixed --replay "$token" --twice
"${model[@]}" --fixed --seed 4445 --runs 100

# By default, check the authored regressions. FULL=1 also searches for
# unobserved changes in the rest of the module.
set --
if [[ ${FULL:-0} != 1 ]]; then
  ids=$(node -p "require('./$suite/mutants/activities.json').map(m => 'authored:' + m.id).join(',')")
  set -- --only "$ids"
fi
pnpm exec oracle-gaps --package . --source packages/dbos/src/internal/Activities.ts \
  --config "$suite/vitest.config.ts" --tsconfig "$suite/tsconfig.json" \
  --mutants "$suite/mutants" --seed 4445 --contexts 1 --no-store \
  --out "$report/oracles" "$@"

# A completed exploration can still report a failing baseline or a gap.
node --input-type=module - "$report/oracles/results.json" "$suite/mutants/activities.json" <<'JS'
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
const [run, mutations] = process.argv.slice(2).map((path) => JSON.parse(readFileSync(path)));
assert.equal(run.provisional, false);
assert.deepEqual(run.nondeterministic, []);
assert.deepEqual(run.typecheck.diagnostics, []);
assert.equal(run.baseline.length, 4);
for (const file of run.baseline) {
  assert.ok(file.replays && file.passed && !file.failed && !file.skipped, file.file);
}
for (const { id } of mutations) {
  const result = run.results.find((test) => test.authoredId === id);
  assert.equal(result?.outcome, "killed", id);
  console.log(id, result.laws);
}
// Edits outside a function can have no owning oracle. Report these
// separately and fail on any behavioral change the suite missed.
const gaps = run.results.filter((m) => m.outcome !== "killed");
for (const gap of gaps) {
  assert.equal(gap.outcome, "unowned", gap.id);
  assert.equal(gap.function, "<module>", gap.id);
  console.log("Unowned module edit", gap.original, "→", gap.replacement);
}
JS
