import * as Workflows from "alchemy/Workflows";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Schema from "effect/Schema";
import { Activity, DurableDeferred, Workflow, type WorkflowEngine } from "effect/workflow";

const Path = Schema.Literals([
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
]);
export type Delivery = { name: string; path: typeof Path.Type };
const Review = Workflow.make("Review", {
  payload: { id: Schema.String, name: Schema.String, path: Path },
  success: Schema.Array(Schema.String),
  idempotencyKey: ({ id }) => id,
});

const approval = (name: string) => DurableDeferred.make(name, { success: Schema.String });
const other = approval("a\\u0000b");
const names = ["approval", "raceAll/approval", "a/b", "__proto__", "", "a\0b", "a\\u0000b"];

export const deliveries: Delivery[] = [
  ...names.flatMap((name): Delivery[] => [
    { name, path: "client" },
    { name, path: "activity" },
  ]),
  { name: "raceAll/approval", path: "sibling" },
  { name: "raceAll/approval", path: "step" },
  { name: "a\0b", path: "pair" },
  { name: "approval", path: "race" },
  { name: "approval", path: "across" },
  { name: "approval", path: "second-step" },
  { name: "raceAll/approval", path: "shared" },
  { name: "approval", path: "shared-step" },
  { name: "a\0b", path: "reverse" },
];

const Live = Workflows.layer(Review, ({ name, path }) =>
  Effect.gen(function* () {
    const gate = approval(name);
    const read = DurableDeferred.await(gate);
    const send = DurableDeferred.into(Effect.succeed("first"), gate);
    switch (path) {
      case "client":
        return [yield* read, yield* read];
      case "shared":
        return yield* Effect.all([read, read], { concurrency: 2 });
      case "shared-step":
        return yield* Effect.all(
          [read, Activity.make({ name: "read", success: Schema.String, execute: read })],
          { concurrency: 2 },
        );
      case "reverse": {
        const values = yield* Effect.all([read, DurableDeferred.await(other)], { concurrency: 2 });
        return [...values, yield* read];
      }
      case "sibling": {
        const [first] = yield* Effect.all([read, send], { concurrency: 2 });
        return [first, yield* read];
      }
      case "step":
      case "activity": {
        const first = yield* Activity.make({
          name: "read",
          success: Schema.String,
          execute: path === "step" ? Effect.andThen(send, read) : read,
        });
        return [first, yield* read];
      }
      case "across":
      case "second-step": {
        yield* Activity.make({
          name: "publish",
          success: Schema.String,
          execute: send,
        });
        const again = DurableDeferred.into(Effect.succeed("later"), gate);
        const next = Effect.andThen(again, read);
        const first = yield* path === "across"
          ? next
          : Activity.make({
              name: "repeat",
              success: Schema.String,
              execute: next,
            });
        return [first, yield* read];
      }
      case "pair": {
        // On the second suspension the first wait is already satisfied.
        const both = yield* Activity.make({
          name: "both",
          success: Schema.Array(Schema.String),
          execute: Effect.gen(function* () {
            return [yield* read, yield* DurableDeferred.await(other)];
          }),
        });
        return [...both, yield* read];
      }
      case "race": {
        // A race's first lookup must return immediately so its participants
        // can start. A later lookup of the same race must find its winner.
        const race = (value: string) =>
          Activity.raceAll(name, [
            Activity.make({ name: value, success: Schema.String, execute: Effect.succeed(value) }),
          ]);
        return [yield* race("first"), yield* race("later")];
      }
    }
  }),
);

export const reviews = (engine: Layer.Layer<WorkflowEngine.WorkflowEngine>) =>
  Effect.gen(function* () {
    const context = yield* Layer.build(Live.pipe(Layer.provideMerge(engine)));
    const review = yield* Effect.provideContext(Workflows.RunWorkflow(Review), context);
    let next = 0;
    return Effect.fn(function* (input: Delivery) {
      const run = yield* review.start({ ...input, id: String(++next) });
      const result = Effect.gen(function* () {
        if (input.path === "reverse") yield* run.signal(other, "independent");
        if (
          ["client", "activity", "pair", "shared", "shared-step", "reverse"].includes(input.path)
        ) {
          const signal = approval(input.name);
          yield* run.signal(signal, "first");
          yield* run.signal(signal, "later");
          if (input.path === "pair") yield* run.signal(other, "independent");
        }
        return yield* run.result;
      });
      return { executionId: run.executionId, result };
    });
  });
