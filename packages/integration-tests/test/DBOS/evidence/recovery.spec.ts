import { describe, expect, test } from "bun:test";
import { spawnSync } from "node:child_process";
import { randomBytes } from "node:crypto";

describe.each([
  { from: "bun", to: "bun" },
  { from: "bun", to: "node" },
  { from: "node", to: "bun" },
  { from: "node", to: "node" },
] as const)("$from to $to", ({ from, to }) => {
  const processes = (scenario: "receipt" | "split" | "shared") => {
    const schema = "restart_" + randomBytes(12).toString("hex");
    return (phase: "crash" | "producer" | "deliver" | "recover") => {
      const runtime = phase === "crash" ? from : to;
      const result = spawnSync(
        runtime === "bun" ? process.execPath : "node",
        ["recovery-worker.ts", schema, phase, scenario],
        {
          cwd: import.meta.dirname,
          encoding: "utf8",
          timeout: 25_000,
        },
      );
      if (result.error) throw result.error;
      expect(result.status, result.stderr).toBe(phase === "crash" ? 73 : 0);
      return result.stdout.split("\n").filter((line) => line.startsWith("event "));
    };
  };

  test("a signal emitted by an Activity and completed receipts survive a worker crash", () => {
    const worker = processes("receipt");
    expect(worker("crash")).toEqual(["event published", "event observed ok", "event saved"]);
    expect(worker("recover")).toEqual(["event ok/receipt/receipt/ok"]);
  }, 55_000);

  test.each([
    { scenario: "shared", delivery: "online" },
    { scenario: "shared", delivery: "offline" },
    { scenario: "split", delivery: "online" },
    { scenario: "split", delivery: "offline" },
  ] as const)(
    "recovers $scenario waits with $delivery delivery",
    ({ scenario, delivery }) => {
      const worker = processes(scenario);
      const shared = scenario === "shared";
      expect(worker("crash")).toEqual(
        shared ? ["event pending"] : ["event saved b", "event pending"],
      );
      if (delivery === "offline") expect(worker("producer")).toEqual(["event sent"]);
      const recovered = worker(delivery === "offline" ? "recover" : "deliver");
      expect(recovered).toEqual(shared ? ["event saved a", "event a/a/a"] : ["event b/a/a"]);
    },
    80_000,
  );
});
