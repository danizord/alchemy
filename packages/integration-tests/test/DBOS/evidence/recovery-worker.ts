import { writeSync } from "node:fs";
import * as DBOS from "@alchemy.run/dbos";
import { DBOS as SDK } from "@dbos-inc/dbos-sdk";
import * as Workflows from "alchemy/Workflows";
import * as Config from "effect/Config";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Schedule from "effect/Schedule";
import * as Schema from "effect/Schema";
import { Activity, DurableDeferred, Workflow } from "effect/workflow";

const [schema, phase, scenario] = process.argv.slice(2);
const Checkpoint = Workflow.make("Checkpoint", {
  payload: { id: Schema.String },
  success: Schema.Array(Schema.String),
  idempotencyKey: ({ id }) => id,
});
const accepted = DurableDeferred.make("accepted", { success: Schema.String });
const log = (entry: string) => writeSync(1, "event " + entry + "\n");
const publish = Activity.make({
  name: "publish",
  success: Schema.String,
  execute: DurableDeferred.into(
    Effect.sync(() => {
      log("published");
      return "ok";
    }),
    accepted,
  ),
});
// DBOS only receives in a workflow. The body may restart at this wait.
// Observe the effect *after* the signal, once the attempt can finish.
const verify = Activity.make({
  name: "verify",
  success: Schema.String,
  execute: Effect.gen(function* () {
    yield* DurableDeferred.into(Effect.succeed("later"), accepted);
    const signal = yield* DurableDeferred.await(accepted);
    log("observed " + signal);
    return signal;
  }),
});
const save = Activity.make({
  name: "save",
  success: Schema.String,
  execute: Effect.sync(() => {
    log("saved");
    return "receipt";
  }),
});
const completed = Effect.gen(function* () {
  yield* publish;
  yield* verify;
  const signal = yield* DurableDeferred.await(accepted);
  const first = yield* save;
  yield* Activity.make({
    name: "restart",
    execute: Effect.sync(() => {
      if (phase === "crash") process.exit(73);
    }),
  });
  return [signal, first, yield* save, yield* verify];
});

// Either the two readers share a signal or one finishes before the other.
// An effect in a completed branch must stay completed on recovery.
const gate = DurableDeferred.make("raceAll/a", { success: Schema.String });
const pending = (split: boolean) =>
  Effect.gen(function* () {
    const read = Activity.make({
      name: "read",
      success: Schema.String,
      execute: DurableDeferred.await(gate),
    });
    const outer = Effect.gen(function* () {
      const value = yield* DurableDeferred.await(split ? accepted : gate);
      return yield* Activity.make({
        name: "save-b",
        success: Schema.String,
        execute: Effect.sync(() => {
          log("saved " + value);
          return value;
        }),
      });
    });
    const values = yield* Effect.all([outer, read], { concurrency: 2 });
    return [...values, yield* read];
  });

const Live = Workflows.layer(Checkpoint, ({ id }) =>
  id === "receipt" ? completed : pending(id === "split"),
).pipe(Layer.provideMerge(DBOS.Workflows.NativeEngine));

await Effect.gen(function* () {
  const application = {
    name: "recovery",
    systemDatabaseUrl: yield* Config.Redacted("DBOS_TEST_DATABASE_URL"),
    systemDatabaseSchemaName: schema,
  };
  const payload = { id: scenario };
  const executionId = yield* Checkpoint.executionId(payload);

  if (phase === "producer") {
    // The producer never registers the handler or launches an executor.
    return yield* Effect.gen(function* () {
      const client = yield* Workflows.RunWorkflow(Checkpoint);
      const run = client.get(executionId);
      yield* run.signal(gate, "a");
      yield* run.signal(gate, "later");
      log("sent");
    }).pipe(
      Effect.provide(DBOS.Workflows.layerRemoteEngine({ queueName: "recovery" }, Checkpoint)),
      Effect.provide(DBOS.Client.layer(application)),
    );
  }

  const context = yield* Layer.build(Live);
  yield* DBOS.launch(application, {
    applicationVersion: "test",
    executorID: "recovery",
    logLevel: "error",
    workflowCompletionTimeoutMS: 500,
  });
  const workflow = yield* Effect.provideContext(Workflows.RunWorkflow(Checkpoint), context);
  // Recovery must come from the worker. Only the first process starts a run.
  const run = phase === "crash" ? yield* workflow.start(payload) : workflow.get(executionId);

  if (phase === "crash" && scenario !== "receipt") {
    if (scenario === "split") yield* run.signal(accepted, "b");
    // Crash after DBOS records the wait and any completed sibling.
    yield* Effect.promise(() => SDK.listWorkflowSteps(executionId)).pipe(
      Effect.map((steps) => steps?.map((s) => s.name) ?? []),
      Effect.repeat({
        until: (names) =>
          names.includes("read/1") && (scenario !== "split" || names.includes("save-b/1")),
        schedule: Schedule.spaced("25 millis"),
      }),
      Effect.timeout("10 seconds"),
    );
    log("pending");
    process.exit(73);
  }
  if (phase === "deliver") yield* run.signal(gate, "a");
  const result = yield* run.result.pipe(Effect.timeout("12 seconds"));
  log(result.join("/"));
}).pipe(Effect.scoped, Effect.runPromise);
