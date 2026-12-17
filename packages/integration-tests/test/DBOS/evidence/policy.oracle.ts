/**
 * A transient defect goes to the configured retry layer. Native retries
 * reuse one DBOS step. With SuspendOnFailure the Effect attempt resumes
 * without recording a failed step. Disabling both paths exposes the defect.
 * A timeout or cancellation must also interrupt the underlying Effect.
 *
 *     yield* work.annotate(ActivityStepConfig, { retriesAllowed: false })
 *
 * Compare both the final status and the worker's observations. A cancelled
 * promise can otherwise look correct while its fiber keeps running.
 */
import { ActivityStepConfig, NativeEngine } from "@alchemy.run/dbos/Workflows";
import { DBOS } from "@dbos-inc/dbos-sdk";
import { differs, oracleProperty, pass } from "@tanstack/oracles";
import * as Workflows from "alchemy/Workflows";
import * as Cause from "effect/Cause";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Layer from "effect/Layer";
import * as Record from "effect/Record";
import * as Schema from "effect/Schema";
import type * as Scope from "effect/Scope";
import { Activity, Workflow, WorkflowEngine } from "effect/workflow";
import { startWorker } from "./worker.ts";

const Work = Workflow.make("Work", {
  payload: { id: Schema.String },
  success: Schema.Number,
  idempotencyKey: ({ id }) => id,
});

const outcomes = {
  uncaptured: { attempts: 2, status: "Completed", steps: ["work/1"], failedSteps: 0 },
  "no retry": { attempts: 1, status: "Died" },
  timeout: { attempts: 1, status: "Died", interrupted: true },
  cancel: { attempts: 1, status: "Interrupted", interrupted: true },
  resume: { attempts: 2, status: "Completed", failedSteps: 0 },
  outside: { error: "Error: Expected a native DBOS workflow" },
};
type Policy = keyof typeof outcomes;

const outside = Effect.gen(function* () {
  const engine = yield* WorkflowEngine.WorkflowEngine;
  const activity = Activity.make({ name: "outside", execute: Effect.void });
  return yield* engine.activityExecute(activity, 1);
}).pipe(
  Effect.provideService(
    WorkflowEngine.WorkflowInstance,
    WorkflowEngine.WorkflowInstance.initial(Work, "no-worker"),
  ),
  Effect.provide(NativeEngine),
);

const scenario = (id: Policy) =>
  Effect.gen(function* () {
    const started = yield* Deferred.make<void>();
    const interrupted = yield* Deferred.make<void>();
    let attempts = 0;
    const wait = id === "cancel" || id === "timeout";
    // Only defects escaping the Effect workflow are eligible for native retries.
    const workflow =
      id === "resume"
        ? Work.annotate(Workflow.SuspendOnFailure, true)
        : wait
          ? Work
          : Work.annotate(Workflow.CaptureDefects, false);
    const step = Activity.make({
      name: "work",
      success: Schema.Number,
      execute: Effect.gen(function* () {
        attempts++;
        yield* Deferred.succeed(started, undefined);
        if (wait)
          return yield* Effect.never.pipe(
            Effect.onInterrupt(() => Deferred.succeed(interrupted, undefined)),
          );
        if (attempts === 1) return yield* Effect.die(new Error("transient"));
        return attempts;
      }),
    });
    const configured =
      id === "timeout"
        ? step.annotate(ActivityStepConfig, { timeoutMS: 250 })
        : id === "no retry"
          ? step.annotate(ActivityStepConfig, { retriesAllowed: false })
          : step;
    const context = yield* Layer.build(
      Workflows.layer(workflow, () => configured).pipe(Layer.provideMerge(NativeEngine)),
    );
    yield* startWorker("native");
    const client = yield* Effect.provideContext(Workflows.RunWorkflow(workflow), context);
    const run = yield* client.start({ id });
    yield* Deferred.await(started);
    if (id === "cancel") yield* Effect.promise(() => DBOS.cancelWorkflow(run.executionId));
    if (id === "resume")
      yield* workflow.resume(run.executionId).pipe(Effect.provideContext(context));
    yield* Effect.exit(run.result);
    const status = (yield* run.status)._tag;
    if (wait) {
      const stopped = yield* Deferred.await(interrupted).pipe(Effect.timeoutOption("2 seconds"));
      return { attempts, status, interrupted: stopped._tag === "Some" };
    }
    if (id === "uncaptured" || id === "resume") {
      const steps = yield* Effect.promise(() => DBOS.listWorkflowSteps(run.executionId));
      return {
        attempts,
        status,
        failedSteps: steps?.filter((step) => step.error).length,
        ...(id === "uncaptured" ? { steps: steps?.map((step) => step.name) } : {}),
      };
    }
    return { attempts, status };
  });

const law = "only the configured retry path runs and stopped work releases its fiber";
const policies = Record.keys(outcomes);
oracleProperty({
  id: "dbos.native.policies",
  owns: [
    "packages/dbos/src/internal/Activities.ts#currentRun",
    "packages/dbos/src/internal/Activities.ts#executeStep",
    "packages/dbos/src/internal/Activities.ts#activityExecute",
  ],
  law: {
    statement: law,
    authority:
      "Effect workflow annotations, DBOS StepConfig and the Alchemy workflow status contract",
    limits: "A single transient defect, a suspended step, a never-ending step or a missing worker.",
  },
  histories: { enumerated: policies, states: policies },
  model: (id: Policy) => outcomes[id],
  reached: (id) => [id],
  async driver(id, observe) {
    const run: Effect.Effect<unknown, unknown, Scope.Scope> =
      id === "outside" ? outside : scenario(id);
    const result = await Effect.runPromiseExit(
      run.pipe(Effect.timeout("12 seconds"), Effect.scoped),
    );
    observe(
      "outcome",
      Exit.isSuccess(result) ? result.value : { error: String(Cause.squash(result.cause)) },
    );
  },
  check: (_, trace, expected) => differs("outcome", law, trace[0]?.value, expected) ?? pass,
  calibrations: [
    {
      name: "timeout leaves a running fiber",
      history: { enumerated: policies.indexOf("timeout") },
      law,
      corrupt: () => [
        { checkpoint: "outcome", value: { ...outcomes.timeout, interrupted: false } },
      ],
    },
  ],
});
