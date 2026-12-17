/**
 * This oracle checks the receipt and side effects of each completed Activity
 * on DBOS.Workflows.NativeEngine. It covers makeRun and activityExecute in
 * packages/dbos/src/internal/Activities.ts.
 *
 *     yield* reserve          // → receipt 1
 *     yield* reserve          // → receipt 1 again
 *     yield* decline          // → typed failure 2
 *     yield* reserve          // → receipt 3 on attempt 2
 *
 * DBOS numbers steps by position. Effect identifies an Activity by name and
 * attempt within a run. Two positions may refer to the very same receipt.
 *
 * For every sequence in one execution, the first completed attempt supplies
 * both the exit and the only recorded effect for that name and attempt.
 * See Activity.make in Effect and the activity journal in WorkflowEngine.layerMemory.
 * A different attempt or execution must be free to run again.
 *
 * Filter the input down to first occurrences. Their positions in that list
 * predict receipt numbers independently of DBOS. Compare the returned
 * receipts and an external log, including a caught failure and a later retry.
 * A failure while executing valid input is itself an unexpected observation.
 *
 * Two callers start each execution concurrently. Within that execution
 * the activity calls are sequential. Suspensions have a separate oracle.
 */
import { NativeEngine } from "@alchemy.run/dbos/Workflows";
import { DBOS } from "@dbos-inc/dbos-sdk";
import { differs, oracleProperty, pass } from "@tanstack/oracles";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Scope from "effect/Scope";
import * as fc from "fast-check";
import { afterAll, beforeAll } from "vitest";
import { type Call, receipts } from "./activity.ts";
import { startWorker } from "./worker.ts";

const setup = Effect.gen(function* () {
  const execute = yield* receipts(NativeEngine);
  yield* startWorker("activity");
  return execute;
});
const scope = Scope.makeUnsafe();
let run: Effect.Success<typeof setup>;
beforeAll(async () => {
  run = await Effect.runPromise(Scope.provide(setup, scope));
});
afterAll(() => Effect.runPromise(Scope.close(scope, Exit.void)));

const same = (a: Call) => (b: Call) => a.name === b.name && a.attempt === b.attempt;
const model = (calls: Call[]) => {
  const effects = calls.filter((call, index) => calls.findIndex(same(call)) === index);
  const results = calls.map(
    (call) => (effects.findIndex(same(call)) + 1) * (call.name === "decline" ? -1 : 1),
  );
  return { effects, results: [results, results] };
};

const a = { name: "reserve", attempt: 1 } as const;
const b = { name: "decline", attempt: 1 } as const;
const retry = { name: "reserve", attempt: 2 } as const;
const nul = { name: "a\0b", attempt: 1 } as const;
const escaped = { name: "a\\u0000b", attempt: 1 } as const;
const law = "one receipt per completed attempt";

oracleProperty({
  id: "dbos.activity.receipts",
  owns: [
    "packages/dbos/src/internal/Activities.ts#makeRun",
    "packages/dbos/src/internal/Activities.ts#activityExecute",
  ],
  law: {
    statement:
      "For every execution, a completed (name, attempt) issues one receipt and returns that exit on every subsequent visit.",
    authority:
      "Effect Activity.make and WorkflowEngine.layerMemory, Alchemy DurableObjectEngine.activityExecute",
    limits:
      "Two simultaneous starts per execution. One to eight sequential calls, three attempts. No suspended attempts.",
  },
  histories: {
    arbitrary: fc.array(
      fc.record({
        name: fc.constantFrom(
          "reserve",
          "decline",
          "reserve/1",
          "__proto__",
          "",
          "café",
          nul.name,
          escaped.name,
        ),
        attempt: fc.integer({ min: 1, max: 3 }),
      }),
      { minLength: 1, maxLength: 8 },
    ),
    fixedSeeds: [4445],
    runs: 25,
    states: ["reuse", "retry", "caught failure"],
    constructed: [
      { name: "twice", enters: ["reuse"], build: () => [a, a] },
      { name: "distinct text keys", enters: ["reuse"], build: () => [nul, escaped, nul] },
      {
        name: "interleaved",
        enters: ["reuse", "retry", "caught failure"],
        build: () => [a, b, retry, b, a],
      },
    ],
  },
  model,
  reached: (calls, _, expected) => [
    ...(calls.length > expected.effects.length ? ["reuse"] : []),
    ...(calls.some((c) => calls.some((o) => o.name === c.name && o.attempt !== c.attempt))
      ? ["retry"]
      : []),
    ...(calls.some((c) => c.name === "decline") ? ["caught failure"] : []),
  ],
  async driver(calls, observe) {
    // A mutant can turn a completed step into an indefinite wait. Bound
    // the workflow itself to avoid leaving it running after a failed check.
    const result = await DBOS.withWorkflowTimeout(5_000, () =>
      Effect.runPromiseExit(run(calls).pipe(Effect.timeout("10 seconds"))),
    );
    observe("workflow", Exit.isSuccess(result) ? result.value : { error: String(result.cause) });
  },
  check: (_, trace, expected) => differs("workflow", law, trace[0]?.value, expected) ?? pass,
  calibrations: [
    {
      name: "repeated side effect hidden by a cached return value",
      history: { constructed: "twice" },
      law,
      corrupt: () => [
        {
          checkpoint: "workflow",
          value: {
            effects: [a, a],
            results: [
              [1, 1],
              [1, 1],
            ],
          },
        },
      ],
    },
    {
      name: "second attempt sees the first receipt",
      history: { constructed: "interleaved" },
      law,
      corrupt: () => [
        {
          checkpoint: "workflow",
          value: {
            effects: [a, b, retry],
            results: [
              [1, -2, 1, -2, 1],
              [1, -2, 1, -2, 1],
            ],
          },
        },
      ],
    },
  ],
});
