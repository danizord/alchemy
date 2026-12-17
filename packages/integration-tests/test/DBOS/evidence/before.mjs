// Require a pass on the current adapter and the specific regression on
// the old one. A missing test or an unrelated error fails the comparison.
import assert from "node:assert/strict";
import { execFileSync, spawnSync } from "node:child_process";
import { copyFileSync, mkdirSync, mkdtempSync, rmSync, symlinkSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";

const base = "7c7a287693cfa116a126abc60728201ee917268c";
const regressions = [
  ["compatibility", "two visits to a completed attempt", /\+\s+2,/],
  ["ordering", "an acknowledged client signal.*workflow", /\+\s+2,/],
  ["ordering", "an acknowledged client signal.*activity", /\+\s+2,/],
  ["recovery", "bun to bun.*a signal emitted", /save\/1 was recorded when DBOS\.recv was expected/],
];

const dir = mkdtempSync(join(tmpdir(), "dbos-before-"));
const cwd = join(dir, "packages/integration-tests/test/DBOS/evidence");

const run = (file, title, symptom) => {
  const child = spawnSync("bun", ["test", "./" + file + ".spec.ts", "-t", title], {
    cwd: symptom ? cwd : import.meta.dirname,
    env: { ...process.env, NO_COLOR: "1" },
    encoding: "utf8",
    timeout: 60_000,
  });
  if (child.error) throw child.error;
  const output = child.stdout + child.stderr;
  assert.equal(child.status, symptom ? 1 : 0, output);
  if (symptom) assert.match(output, symptom, output);
  assert.match(output, new RegExp((symptom ? "[(]fail[)]" : "[(]pass[)]") + " .*" + title), output);
};

try {
  mkdirSync(join(cwd, "node_modules/@alchemy.run"), { recursive: true });
  for (const path of ["node_modules", "packages/integration-tests/node_modules"]) {
    symlinkSync(resolve(path), join(dir, path), "dir");
  }
  for (const file of [
    "activity",
    "signals",
    "worker",
    "recovery-worker",
    "recovery.spec",
    "compatibility.spec",
    "ordering.spec",
  ]) {
    copyFileSync(join(import.meta.dirname, file + ".ts"), join(cwd, file + ".ts"));
  }
  // Only the SDK adapter changes between runs.
  execFileSync("tar", ["-xf", "-", "-C", dir], {
    input: execFileSync("git", [
      "archive",
      base,
      "packages/dbos/src",
      "packages/dbos/package.json",
    ]),
  });
  symlinkSync(
    resolve("packages/dbos/node_modules"),
    join(dir, "packages/dbos/node_modules"),
    "dir",
  );
  symlinkSync(join(dir, "packages/dbos"), join(cwd, "node_modules/@alchemy.run/dbos"), "dir");
  for (const [file, title, symptom] of regressions) {
    run(file, title);
    run(file, title, symptom);
    console.log(title, "passed on this branch and failed as expected on", base.slice(0, 8));
  }
} finally {
  rmSync(dir, { recursive: true, force: true });
}
