import { randomBytes } from "node:crypto";
import { launch } from "@alchemy.run/dbos/Application";
import * as Config from "effect/Config";
import * as Effect from "effect/Effect";

// oracle-gaps seeds global crypto.randomUUID for replay. Use fresh database
// schemas even when two trials deliberately make identical workflow requests.
export const startWorker = (prefix: string) =>
  Effect.gen(function* () {
    const systemDatabaseUrl = yield* Config.Redacted("DBOS_TEST_DATABASE_URL");
    yield* launch(
      {
        name: "compatibility",
        systemDatabaseUrl,
        systemDatabaseSchemaName: prefix + "_" + randomBytes(12).toString("hex"),
      },
      {
        applicationVersion: "test",
        logLevel: "error",
        deregister: true,
        workflowCompletionTimeoutMS: 500,
      },
    );
  });
