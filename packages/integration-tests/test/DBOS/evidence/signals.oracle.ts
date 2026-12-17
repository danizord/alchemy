/**
 * For any signal name, two reads must see the first completion. This
 * exercises DBOS.Workflows.NativeEngine using makeRun, executeStep,
 * activityExecute and deferredResult in packages/dbos/src/internal/Activities.ts.
 *
 *     const run = yield* review.start({ id, name: "raceAll/approval", path: "client" })
 *     yield* run.signal(approval, "first")
 *     yield* run.signal(approval, "later")
 *     yield* run.result          // → ["first", "first"]
 *
 * Effect allows any string as a deferred name. An ordinary wait must block
 * until a value arrives. A race must be able to look for its previous winner
 * before starting any participants. The name alone cannot decide which.
 *
 * Model the first value sent for each key, including two keys in one step.
 * The driver observes the workflow result and bounds the wait for a broken
 * implementation. No claim about the ordering of two concurrent senders.
 */
import { NativeEngine } from "@alchemy.run/dbos/Workflows";
import { DBOS } from "@dbos-inc/dbos-sdk";
import { differs, oracleProperty, pass } from "@tanstack/oracles";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Schedule from "effect/Schedule";
import * as Scope from "effect/Scope";
import { afterAll, beforeAll } from "vitest";
import { deliveries, type Delivery, reviews } from "./signals.ts";
import { startWorker } from "./worker.ts";

const setup = Effect.gen(function* () {
  const execute = yield* reviews(NativeEngine);
  yield* startWorker("signal");
  return execute;
});

const scope = Scope.makeUnsafe();
let start: Effect.Success<typeof setup>;
beforeAll(async () => {
  start = await Effect.runPromise(Scope.provide(setup, scope));
});
afterAll(() => Effect.runPromise(Scope.close(scope, Exit.void)));

// When a workflow and a step wait for the same signal, DBOS must be
// able to finish the step before the client sends. Only the workflow
// can perform a blocking receive.
const stepCheckpointed = (id: string) =>
  Effect.promise(() => DBOS.listWorkflowSteps(id)).pipe(
    Effect.map((steps) => steps?.some((step) => step.name === "read/1") ?? false),
    Effect.repeat({ until: (found) => found, schedule: Schedule.spaced("25 millis") }),
    Effect.timeoutOption("3 seconds"),
    Effect.map((result) => result._tag === "Some"),
  );

const law = "both reads see the first completion";
const released = "a waiting activity releases its step before delivery";
oracleProperty({
  id: "dbos.signal.names",
  owns: [
    "packages/dbos/src/internal/Activities.ts#makeRun",
    "packages/dbos/src/internal/Activities.ts#activityExecute",
    "packages/dbos/src/internal/Activities.ts#executeStep",
    "packages/dbos/src/internal/Activities.ts#deferredResult",
  ],
  law: {
    statement:
      "Each key returns its first completion on both reads. A different key can complete independently. Waiting in an activity checkpoints the step before a shared signal arrives.",
    authority:
      "Effect DurableDeferred.await, WorkflowEngine.layerMemory and Alchemy's workflow signal conformance test",
    limits: "Ordered client messages, one local sender or a single-arm race. Up to two keys.",
  },
  histories: {
    enumerated: deliveries,
    states: [
      "client",
      "activity",
      "sibling",
      "step",
      "pair",
      "race",
      "across",
      "second-step",
      "shared",
      "shared-step",
      "reverse",
    ],
  },
  model: ({ path }: Delivery) =>
    path === "pair" || path === "reverse" ? ["first", "independent", "first"] : ["first", "first"],
  reached: ({ path }) => [path],
  async driver(input, observe) {
    const run = await Effect.runPromise(start(input));
    if (input.path === "shared-step")
      observe("checkpoint", await Effect.runPromise(stepCheckpointed(run.executionId)));
    const result = await Effect.runPromiseExit(run.result.pipe(Effect.timeout("3 seconds")));
    if (Exit.isFailure(result)) await DBOS.cancelWorkflow(run.executionId);
    observe("reads", Exit.isSuccess(result) ? result.value : { failure: String(result.cause) });
  },
  check: (input, trace, expected) => {
    if (input.path === "shared-step") {
      const failure = differs("checkpoint", released, trace[0]?.value, true);
      if (failure) return failure;
    }
    return differs("reads", law, trace.at(-1)?.value, expected) ?? pass;
  },
  calibrations: [
    {
      name: "step stays open until the signal",
      history: { enumerated: deliveries.findIndex((delivery) => delivery.path === "shared-step") },
      law: released,
      corrupt: () => [
        { checkpoint: "checkpoint", value: false },
        { checkpoint: "reads", value: ["first", "first"] },
      ],
    },
    {
      name: "second read sees later value",
      history: { enumerated: 0 },
      law,
      corrupt: () => [{ checkpoint: "reads", value: ["first", "later"] }],
    },
  ],
});
