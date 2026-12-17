import * as DBOS from "@alchemy.run/dbos";
import { assert, choice, expect, host, test } from "@anomaly/tear/mbt";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Scope from "effect/Scope";
import { startWorker } from "./worker.ts";

const counter = Effect.gen(function* () {
  const { storage } = yield* DBOS.DurableObjectState;
  const read = () => Effect.map(storage.get<number>("n"), (n) => n ?? 0);
  const increment = Effect.fn(function* () {
    const n = yield* read();
    yield* storage.put("n", n + 1);
    return n + 1;
  });
  return {
    read,
    increment,
    rollback: () =>
      storage
        .transaction(increment().pipe(Effect.andThen(Effect.fail("rollback"))))
        .pipe(Effect.catch(() => Effect.succeed(null))),
  };
});
class Counter extends DBOS.DurableObject<Counter>()("Counter", counter) {}
class Other extends DBOS.DurableObject<Other>()("Counter/a", counter) {}

const open = Effect.gen(function* () {
  const counters = yield* Counter;
  const others = yield* Other;
  yield* startWorker("objects");
  // Both pairs collide if either the class separator or NUL is escaped incorrectly.
  return [
    counters.getByName("a/b"),
    others.getByName("b"),
    counters.getByName("a\0b"),
    counters.getByName("a\\u0000b"),
  ];
}).pipe(Effect.provide(DBOS.layerObjectHost("Counters")));

type Action = { op: "increment" | "rollback"; key: number };
type App = { counters: Effect.Success<typeof open>; scope: Scope.Closeable };
type State = { counts: number[]; receipts: number[][] };

const objects = host<App, Action, number | null, number[]>({
  async open() {
    const scope = Scope.makeUnsafe();
    const counters = await Effect.runPromise(Scope.provide(open, scope));
    return { counters, scope };
  },
  act({ counters }, { key, op }, ctx) {
    const object = counters[ctx.bug === "alias" ? 0 : key]!;
    return Effect.runPromise(object[op]());
  },
  observe({ counters }) {
    return Effect.runPromise(
      Effect.forEach(counters, (object) => object.read(), { concurrency: 4 }),
    );
  },
  close({ scope }) {
    return Effect.runPromise(Scope.close(scope, Exit.void));
  },
});

export default test<Action, State, { objects: typeof objects }>({
  id: "partitioned-counters",
  bug: "alias",
  hosts: { objects },
  concurrency: 3,
  maxSteps: 10,
  state: () => ({ counts: [0, 0, 0, 0], receipts: [[], [], [], []] }),
  choices: (w) =>
    w.state.counts.flatMap((_, key) => [
      choice<Action>({ op: "increment", key }, 3),
      choice<Action>({ op: "rollback", key }),
    ]),
  act(w, action) {
    if (action.op === "increment") w.state.counts[action.key]!++;
    w.hosts.objects.send(action);
  },
  reply(w, { action }, receipt) {
    if (action.op === "increment") {
      assert(typeof receipt === "number", "numeric-receipt");
      w.state.receipts[action.key]!.push(receipt);
    } else {
      expect(receipt, "aborted-transaction").toEqual(null);
    }
  },
  check(w) {
    // Either order is legal within a round. Every successful call must have
    // issued a distinct receipt, including those in earlier rounds.
    expect(w.snapshots.objects, "counts-by-key").toEqual([...w.state.counts]);
    w.state.counts.forEach((n, key) => {
      const receipts = [...w.state.receipts[key]!].sort((a, b) => a - b);
      expect(receipts, "serial-receipts").toEqual(Array.from({ length: n }, (_, i) => i + 1));
    });
  },
});
