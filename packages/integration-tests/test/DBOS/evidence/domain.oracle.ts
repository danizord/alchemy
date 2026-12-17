/**
 * Retrying an Activity in a Domain saga must replay the same command IDs.
 * Two increments in the step (+1 and +2) should count once each. A separate
 * saga run with the same input should apply both again.
 *
 *     yield* saga.start("first", { id })   // → 3, even after a retry
 *     yield* saga.start("second", { id })  // → 6
 *
 * Keep the aggregate in memory so only the workflow engine changes.
 */
import { layerObjectHost } from "@alchemy.run/dbos/ObjectHost";
import { layerDurableObjectEngine, NativeEngine } from "@alchemy.run/dbos/Workflows";
import * as Domain from "@alchemy.run/domain";
import { InMemory } from "@alchemy.run/domain/InMemory";
import { differs, oracleProperty, pass } from "@tanstack/oracles";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Layer from "effect/Layer";
import * as Schema from "effect/Schema";
import { Activity } from "effect/workflow";
import { Counter, Increment } from "../../Domain/conformance/model.ts";
import { startWorker } from "./worker.ts";

class Send extends Domain.Saga("Send", {
  key: Schema.String,
  input: { id: Schema.String },
}) {}
class Commands extends Domain.Model("Commands", { aggregates: [Counter], sagas: [Send] }) {}

const SendLive = Send.toLayer(
  Effect.gen(function* () {
    const counters = yield* Counter;
    return Effect.fn(function* ({ id }) {
      yield* Activity.make({
        name: "increment",
        error: Schema.String,
        execute: Effect.gen(function* () {
          for (const by of [1, 2]) {
            yield* counters.send(new Increment({ id, by })).pipe(Effect.orDie);
          }
          if ((yield* Activity.CurrentAttempt) === 1) return yield* Effect.fail("retry");
        }),
      }).pipe(Activity.retry({ times: 2 }), Effect.orDie);
    });
  }),
);

const law = "each run applies both increments once";
const engines = ["memory", "native", "object"] as const;
oracleProperty({
  id: "dbos.domain.commands",
  owns: ["packages/dbos/src/internal/Activities.ts#executeStep"],
  law: {
    statement: law,
    authority: "Domain's automatic command IDs for saga steps in Saga.test.ts",
    limits: "One aggregate, two runs, a declared failure on the first attempt of each.",
  },
  histories: { enumerated: engines, states: engines },
  model: () => [3, 6],
  reached: (kind) => [kind],
  async driver(kind, observe) {
    const model = Commands.layer(SendLive);
    const engine =
      kind === "native"
        ? NativeEngine
        : layerDurableObjectEngine().pipe(Layer.provide(layerObjectHost("Sagas")));
    const live = (kind === "memory" ? model : model.pipe(Layer.provide(engine))).pipe(
      Layer.provide(InMemory),
    );
    const program = Effect.gen(function* () {
      const saga = yield* Send;
      const counters = yield* Counter;
      if (kind !== "memory") yield* startWorker("commands");
      const id = "shared";
      return yield* Effect.forEach(["first", "second"], (key) =>
        Effect.gen(function* () {
          const run = yield* saga.start(key, { id });
          yield* run.result;
          return (yield* counters.get(Counter.ref(id))).total;
        }),
      );
    });
    const result = await Effect.runPromiseExit(
      program.pipe(Effect.provide(live), Effect.timeout("20 seconds"), Effect.scoped),
    );
    observe("totals", Exit.isSuccess(result) ? result.value : { failure: String(result.cause) });
  },
  check: (_, trace, expected) => differs("totals", law, trace[0]?.value, expected) ?? pass,
  calibrations: [
    {
      name: "a retry issues both commands again",
      history: { enumerated: 1 },
      law,
      corrupt: () => [{ checkpoint: "totals", value: [6, 12] }],
    },
  ],
});
