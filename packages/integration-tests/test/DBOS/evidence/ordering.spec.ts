import { expect, test } from "bun:test";
import { NativeEngine } from "@alchemy.run/dbos/Workflows";
import * as Workflows from "alchemy/Workflows";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Schema from "effect/Schema";
import { Activity, DurableDeferred, Workflow } from "effect/workflow";
import { startWorker } from "./worker.ts";

test.each(["workflow", "activity"])(
  "an acknowledged client signal wins over a second completion in the %s",
  async (sender) => {
    const scenario = Effect.gen(function* () {
      const delivered = yield* Deferred.make<void>();
      const gate = DurableDeferred.make("receipt", { success: Schema.Number });
      const first = Activity.make({ name: "barrier", execute: Deferred.await(delivered) });
      const repeat = Effect.andThen(
        DurableDeferred.into(Effect.succeed(2), gate),
        DurableDeferred.await(gate),
      );
      const handler = Effect.gen(function* () {
        // Wait inside a real step so we can acknowledge the first write
        // without making a workflow decision based on wall-clock timing.
        yield* first;
        const value = yield* sender === "workflow"
          ? repeat
          : Activity.make({
              name: "compete",
              success: Schema.Number,
              execute: repeat,
            });
        return [value, yield* DurableDeferred.await(gate)];
      });
      const Receive = Workflow.make("Receive", {
        payload: { id: Schema.String },
        success: Schema.Array(Schema.Number),
        idempotencyKey: ({ id }) => id,
      });
      const context = yield* Layer.build(
        Workflows.layer(Receive, () => handler).pipe(Layer.provideMerge(NativeEngine)),
      );
      yield* startWorker("ordered");
      const client = yield* Effect.provideContext(Workflows.RunWorkflow(Receive), context);
      const run = yield* client.start({ id: sender });
      yield* run.signal(gate, 1);
      yield* Deferred.succeed(delivered, undefined);
      return yield* run.result;
    });
    expect(
      await Effect.runPromise(scenario.pipe(Effect.timeout("12 seconds"), Effect.scoped)),
    ).toEqual([1, 1]);
  },
  18_000,
);
