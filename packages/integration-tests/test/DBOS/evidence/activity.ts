import * as Workflows from "alchemy/Workflows";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Schema from "effect/Schema";
import { Activity, Workflow, type WorkflowEngine } from "effect/workflow";

const Call = Schema.Struct({ name: Schema.String, attempt: Schema.Number });
export type Call = typeof Call.Type;

const Receipts = Workflow.make("Receipts", {
  payload: { id: Schema.String, calls: Schema.Array(Call) },
  success: Schema.Array(Schema.Number),
  idempotencyKey: ({ id }) => id,
});

export const receipts = (engine: Layer.Layer<WorkflowEngine.WorkflowEngine>) =>
  Effect.gen(function* () {
    // This log is outside the workflow. Replaying the same result after applying
    // the side effect twice must still fail the test.
    const effects = new Map<string, Call[]>();
    const Live = Workflows.layer(Receipts, ({ id, calls }) =>
      Effect.forEach(calls, ({ name, attempt }) =>
        Activity.make({
          name,
          success: Schema.Number,
          error: Schema.Number,
          execute: Effect.gen(function* () {
            const actual = yield* Activity.CurrentAttempt;
            const receipt = effects.get(id)!.push({ name, attempt: actual });
            return name === "decline" ? yield* Effect.fail(receipt) : receipt;
          }),
        }).pipe(
          Effect.provideService(Activity.CurrentAttempt, attempt),
          Effect.catch((receipt) => Effect.succeed(-receipt)),
        ),
      ),
    ).pipe(Layer.provideMerge(engine));
    const context = yield* Layer.build(Live);
    let next = 0;
    return Effect.fn(function* (calls: ReadonlyArray<Call>) {
      const id = String(++next);
      const log: Call[] = [];
      effects.set(id, log);
      const execute = Receipts.execute({ id, calls }).pipe(Effect.provideContext(context));
      // Two clients race to start the same execution. Both get the same
      // receipts even if the first run has already finished.
      const results = yield* Effect.all([execute, execute], { concurrency: 2 }).pipe(
        Effect.ensuring(Effect.sync(() => effects.delete(id))),
      );
      return { results, effects: log };
    });
  });
