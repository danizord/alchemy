import { afterAll, beforeAll, expect, test } from "bun:test";
import { layerObjectHost } from "@alchemy.run/dbos/ObjectHost";
import { layerDurableObjectEngine, NativeEngine } from "@alchemy.run/dbos/Workflows";
import { gen, property, registerProfile } from "@anomaly/tear/pbt";
import { propTest } from "@anomaly/tear/pbt/bun";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Layer from "effect/Layer";
import * as Scope from "effect/Scope";
import { WorkflowEngine } from "effect/workflow";
import { receipts } from "./activity.ts";
import { deliveries, reviews } from "./signals.ts";
import { startWorker } from "./worker.ts";

const setup = Effect.gen(function* () {
  const memory = yield* receipts(WorkflowEngine.layerMemory);
  const native = yield* receipts(NativeEngine);
  const objects = yield* receipts(
    layerDurableObjectEngine().pipe(Layer.provide(layerObjectHost("Workflows"))),
  );
  const signals = [
    yield* reviews(WorkflowEngine.layerMemory),
    yield* reviews(NativeEngine),
    yield* reviews(layerDurableObjectEngine().pipe(Layer.provide(layerObjectHost("Signals")))),
  ] as const;
  yield* startWorker("compare");
  return { memory, native, objects, signals };
});

const scope = Scope.makeUnsafe();
let engines: Effect.Success<typeof setup>;
beforeAll(async () => {
  engines = await Effect.runPromise(Scope.provide(setup, scope));
});
afterAll(() => Effect.runPromise(Scope.close(scope, Exit.void)));

// Each history runs through two Postgres-backed runtimes and Effect in memory.
registerProfile("postgres", { totalGenerationTimeoutMs: 180_000 });
const calls = gen.array(
  gen.record({
    name: gen.constantFrom("a", "b", "a/1", "decline", "", "__proto__", "💎", "a\0b", "a\\u0000b"),
    attempt: gen.int({ min: 1, max: 3 }),
  }),
  { minLength: 1, maxLength: 9 },
);

propTest(
  "completed activities agree with Effect's memory engine",
  { profile: "postgres", seed: 4445, maxRuns: 100, showStats: true, timeout: 240_000 },
  property(calls, async (history) => {
    const [memory, native, objects] = await Effect.runPromise(
      Effect.all([engines.memory(history), engines.native(history), engines.objects(history)], {
        concurrency: 3,
      }).pipe(Effect.timeout("15 seconds")),
    );
    expect(native).toEqual(memory);
    expect(objects).toEqual(memory);
  }),
);

test("two visits to a completed attempt issue a single receipt", async () => {
  const call = { name: "a", attempt: 1 };
  for (const run of [engines.memory, engines.native, engines.objects]) {
    const observed = await Effect.runPromise(run([call, call]).pipe(Effect.timeout("5 seconds")));
    expect(observed).toEqual({
      results: [
        [1, 1],
        [1, 1],
      ],
      effects: [call],
    });
  }
}, 18_000);

test("overlapping executions keep their own receipts and failures", async () => {
  const a = { name: "a", attempt: 1 };
  const retry = { name: "a", attempt: 2 };
  const decline = { name: "decline", attempt: 1 };
  for (const run of [engines.memory, engines.native, engines.objects]) {
    const [left, right] = await Effect.runPromise(
      Effect.all([run([a, decline, retry, a]), run([decline, a, decline])], {
        concurrency: 2,
      }).pipe(Effect.timeout("10 seconds")),
    );
    expect(left).toEqual({
      effects: [a, decline, retry],
      results: [
        [1, -2, 3, 1],
        [1, -2, 3, 1],
      ],
    });
    expect(right).toEqual({
      effects: [decline, a],
      results: [
        [-1, 2, -1],
        [-1, 2, -1],
      ],
    });
  }
}, 35_000);

test.each(deliveries)(
  "signal delivery agrees with Effect for %o",
  async (delivery) => {
    const result = (start: (typeof engines.signals)[number]) =>
      start(delivery).pipe(Effect.flatMap((run) => run.result));
    const [memory, native, objects] = await Effect.runPromise(
      Effect.all(engines.signals.map(result), { concurrency: 3 }).pipe(
        Effect.timeout("10 seconds"),
      ),
    );
    expect(native).toEqual(memory);
    expect(objects).toEqual(memory);
  },
  15_000,
);
