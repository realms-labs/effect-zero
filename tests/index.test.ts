/** biome-ignore-all lint/suspicious/noExplicitAny: allowed in tests */
/** biome-ignore-all lint/style/noNonNullAssertion: allowed in tests */
/** biome-ignore-all lint/suspicious/noConfusingVoidType: allowed in tests */
// @effect-diagnostics importFromBarrel:off
// @effect-diagnostics missingReturnYieldStar:off

import dotenv from "dotenv";

dotenv.config({ path: "tests/.env", quiet: true });
dotenv.config({ quiet: true });

import { createServer } from "node:http";
import { beforeEach } from "node:test";
import { NodeHttpServer } from "@effect/platform-node";
import { beforeAll, expect, expectTypeOf, it, test, vi } from "@effect/vitest";
import { createBuilder } from "@rocicorp/zero";
import { asQueryInternals } from "@rocicorp/zero/bindings";
import { zeroDrizzle } from "@rocicorp/zero/server/adapters/drizzle";
import { count, eq } from "drizzle-orm";
import { drizzle } from "drizzle-orm/postgres-js";
import {
  Cause,
  Chunk,
  Console,
  Data,
  DateTime,
  Duration,
  Effect,
  Exit,
  Fiber,
  identity,
  Latch,
  Layer,
  Logger,
  Option,
  pipe,
  References,
  Schedule,
  Schema,
  Stream,
  Tracer,
} from "effect";
import * as FetchHttpClient from "effect/http/FetchHttpClient";
import * as HttpRouter from "effect/http/HttpRouter";
import * as HttpServerRequest from "effect/http/HttpServerRequest";
import * as HttpServerResponse from "effect/http/HttpServerResponse";
import * as Predicate from "effect/Predicate";
import * as AsyncResult from "effect/reactivity/AsyncResult";
import * as Atom from "effect/reactivity/Atom";
import * as AtomRegistry from "effect/reactivity/AtomRegistry";
import * as SchemaGetter from "effect/SchemaGetter";
import * as ZfxClient from "effect-zero/client";
import * as ZfxClientTransaction from "effect-zero/client-transaction";
import * as ZfxMutator from "effect-zero/mutator";
import * as ZfxQuery from "effect-zero/query";
import * as ZfxResult from "effect-zero/result";
import * as ZfxServer from "effect-zero/server";
import * as ZfxServerTransaction from "effect-zero/server-transaction";
import { TransformRequestMessage } from "effect-zero/types/custom-queries";
import { MutateParams, type MutateResponse } from "effect-zero/types/mutate-server";
import { PushBody } from "effect-zero/types/push";
import { nanoid } from "nanoid";
import postgres from "postgres";
import { WebSocket } from "undici";
import { messages } from "./drizzle.schema";
import { schema } from "./schema";
import type { Message } from "./schema.gen";

globalThis.WebSocket = WebSocket as typeof globalThis.WebSocket;

const rawDb = postgres(process.env.ZERO_UPSTREAM_DB!, { onnotice: () => {} });
const ddb = drizzle(rawDb);
const database = zeroDrizzle(schema, ddb);

const clientTransaction = ZfxClientTransaction.make("ClientTransaction", schema);
const serverTransaction = ZfxServerTransaction.make("ServerTransaction", database, clientTransaction);

const transformArgsClient = vi.fn(
  Effect.fn(function* (a) {
    yield* clientTransaction.use(async () => {});
    return a;
  }),
);

const transformArgsServer = vi.fn(
  Effect.fn(function* (a) {
    yield* serverTransaction.use(async () => {});
    return a;
  }),
);

class Unauthorized extends Data.TaggedError("Unauthorized") {}

class MessageLimitExceeded extends Schema.TaggedError<MessageLimitExceeded>()("MessageLimitExceeded", {
  resetsAt: Schema.DateTimeUtcFromMillis,
}) {}

const messageLimitExceeded = new MessageLimitExceeded({ resetsAt: DateTime.makeUnsafe("2027-01-03T12:00:00Z") });

const insertMessage = (id: string) =>
  clientTransaction.use(async (tx) => {
    await tx.mutate.messages.insert({ id, body: "hello world" });
  });

const noop = ZfxMutator.make({ payload: Schema.Void, mutator: Effect.fn(function* () {}) });

const insertWithDeclaredError = ZfxMutator.make({
  payload: Schema.String,
  error: MessageLimitExceeded,
  mutator: insertMessage,
});

const mutators = ZfxMutator.registry(clientTransaction, {
  messages: {
    create: ZfxMutator.make({
      payload: Schema.Struct({ id: Schema.String, body: Schema.String }),
      mutator: (msg) =>
        clientTransaction.use(async (tx) => {
          await tx.mutate.messages.insert(msg);
        }),
    }),
    updateMessage: ZfxMutator.make({
      payload: Schema.Struct({ id: Schema.String, body: Schema.String }),
      mutator: Effect.fn(function* (msg) {
        yield* clientTransaction.use(async (tx) => {
          await tx.mutate.messages.update(msg);
        });
      }),
    }),
    deleteAll: ZfxMutator.make({
      payload: Schema.Void,
      mutator: Effect.fn(function* () {
        yield* clientTransaction.use(async (_tx) => {});
      }),
    }),
  },
  optionalVoidArg: noop,
  nullableArg: ZfxMutator.make({
    payload: Schema.NullOr(Schema.Struct({ id: Schema.String, body: Schema.String })),
    mutator: Effect.fn(function* (msg) {
      yield* clientTransaction.use(async (tx) => {
        if (msg !== null) await tx.mutate.messages.insert(msg);
      });
    }),
  }),
  transformArgs: ZfxMutator.make({
    payload: Schema.Struct({ foo: Schema.NumberFromString }),
    mutator: Effect.fn(function* (a) {
      return yield* transformArgsClient(a);
    }),
  }),
  throwsError: noop,
  throwsErrorInsideTransaction: noop,
  throwsErrorAfterTransaction: noop,
  clientThrowsError: ZfxMutator.make({
    payload: Schema.Void,
    mutator: Effect.fn(function* () {
      yield* Effect.void;
      throw new Error("client error");
    }),
  }),
  clientYieldsError: ZfxMutator.make({
    payload: Schema.Void,
    mutator: Effect.fn(function* () {
      return yield* new Unauthorized();
    }),
  }),
  yieldsError: noop,
  yieldsErrorInsideTransaction: noop,
  yieldsErrorAfterTransaction: noop,
  noTransaction: noop,
  doubleTransaction: noop,
  concurrentTransactions: noop,
  rawInsertDuplicate: ZfxMutator.make({
    payload: Schema.String,
    mutator: Effect.fn(function* (_id) {
      yield* clientTransaction.use(async () => {});
    }),
  }),
  retriedInsert: ZfxMutator.make({
    payload: Schema.Struct({ id: Schema.String, failingRuns: Schema.Number }),
    success: Schema.Number,
    mutator: Effect.fn(function* () {
      yield* clientTransaction.use(async () => {});
      return 0;
    }),
  }),
  commitFails: noop,
  returnsSuccess: ZfxMutator.make({
    payload: Schema.String,
    success: Schema.Struct({ createdAt: Schema.DateTimeUtcFromMillis }),
    mutator: (id) => insertMessage(id).pipe(Effect.as({ createdAt: DateTime.makeUnsafe(0) })),
  }),
  returnsSuccessWithoutOverride: ZfxMutator.make({
    payload: Schema.String,
    success: Schema.Struct({ createdAt: Schema.DateTimeUtcFromMillis }),
    mutator: (id) => insertMessage(id).pipe(Effect.as({ createdAt: DateTime.makeUnsafe("2027-01-02T12:00:00Z") })),
  }),
  returnsInvalidSuccess: ZfxMutator.make({
    payload: Schema.String,
    success: Schema.Number,
    mutator: (id) => insertMessage(id).pipe(Effect.as(0)),
  }),
  returnsUndeclaredValue: ZfxMutator.make({
    payload: Schema.String,
    mutator: (id) => insertMessage(id).pipe(Effect.as("unsent")),
  }),
  clientYieldsDeclaredError: ZfxMutator.make({
    payload: Schema.String,
    error: MessageLimitExceeded,
    mutator: (id) => insertMessage(id).pipe(Effect.andThen(messageLimitExceeded)),
  }),
  yieldsDeclaredError: insertWithDeclaredError,
  yieldsDeclaredErrorInsideTransaction: insertWithDeclaredError,
  yieldsUndeclaredErrorInsideTransaction: insertWithDeclaredError,
  diesWithDeclaredError: insertWithDeclaredError,
  diesWithDeclaredErrorInsideTransaction: insertWithDeclaredError,
});

// How each server transaction ended, as `execute` returned it to the override.
const retriedInsertExits: Exit.Exit<number, unknown>[] = [];
const commitFailsExits: Exit.Exit<void, unknown>[] = [];
const returnsInvalidSuccessExits: Exit.Exit<string, unknown>[] = [];

// Server-only behaviour. Mutators that aren't overridden run their shared body in a server transaction.
const serverMutators = ZfxMutator.server(mutators, {
  transformArgs: Effect.fn(function* (a) {
    return yield* transformArgsServer(a).pipe(serverTransaction.execute);
  }),
  throwsError: Effect.fn(function* () {
    yield* Effect.void;
    throw new Error("error in throwsError");
  }),
  throwsErrorInsideTransaction: Effect.fn(function* () {
    yield* serverTransaction
      .use(() => {
        throw new Error("error in throwsErrorInsideTransaction");
      })
      .pipe(serverTransaction.execute);
  }),
  throwsErrorAfterTransaction: Effect.fn(function* () {
    yield* serverTransaction
      .use(async (tx) => {
        await tx.dbTransaction.wrappedTransaction.insert(messages).values({ id: nanoid(), body: "hello world" });
      })
      .pipe(serverTransaction.execute);
    throw new Error("error in throwsErrorAfterTransaction");
  }),
  yieldsError: Effect.fn(function* () {
    yield* Effect.fail(new Error("error in yieldsError"));
  }),
  yieldsErrorInsideTransaction: Effect.fn(function* () {
    yield* Effect.fail(new Error("error in yieldsErrorInsideTransaction")).pipe(serverTransaction.execute);
  }),
  yieldsErrorAfterTransaction: Effect.fn(function* () {
    yield* serverTransaction
      .use(async (tx) => {
        await tx.mutate.messages.insert({ id: nanoid(), body: "hello world" });
      })
      .pipe(serverTransaction.execute);
    yield* Effect.fail(new Error("error in yieldsErrorAfterTransaction"));
  }),
  // No transaction at all, which the server rejects.
  noTransaction: Effect.fn(function* () {}),
  doubleTransaction: Effect.fn(function* () {
    yield* serverTransaction
      .use(async (tx) => {
        await tx.mutate.messages.insert({ id: nanoid(), body: "hello world" });
      })
      .pipe(serverTransaction.execute);
    yield* serverTransaction
      .use(async (tx) => {
        await tx.mutate.messages.insert({ id: nanoid(), body: "hello world" });
      })
      .pipe(serverTransaction.execute);
  }),
  concurrentTransactions: Effect.fn(function* () {
    yield* Effect.all(
      [
        serverTransaction
          .use(async (tx) => {
            await tx.mutate.messages.insert({ id: nanoid(), body: "hello world" });
          })
          .pipe(serverTransaction.execute),
        serverTransaction
          .use(async (tx) => {
            await tx.mutate.messages.insert({ id: nanoid(), body: "hello world" });
          })
          .pipe(serverTransaction.execute),
      ],
      { concurrency: "unbounded" },
    );
  }),
  // Asks Zero to re-run it on any failure, and fails its first `failingRuns` runs. Each run writes its number.
  retriedInsert: Effect.fn(function* ({ id, failingRuns }) {
    let runs = 0;
    const exit = yield* serverTransaction
      .use(async (tx) => {
        tx.retryOn(() => true);
        runs++;
        await tx.mutate.messages.upsert({ id, body: `run ${runs}` });
        if (runs <= failingRuns) throw new Error(`run ${runs} failed`);
        return runs;
      })
      .pipe(serverTransaction.execute, Effect.exit);
    retriedInsertExits.push(exit);
    return yield* exit;
  }),
  // The mutator succeeds, but the database fails the transaction at `COMMIT`: a deferred unique constraint.
  commitFails: Effect.fn(function* () {
    const exit = yield* serverTransaction
      .use(async (tx) => {
        await tx.dbTransaction.query(
          "create temp table commit_fails (id int unique deferrable initially deferred) on commit drop",
          [],
        );
        await tx.dbTransaction.query("insert into commit_fails values (1), (1)", []);
      })
      .pipe(serverTransaction.execute, Effect.exit);
    commitFailsExits.push(exit);
    return yield* exit;
  }),
  returnsSuccess: (id) =>
    insertMessage(id).pipe(
      Effect.as({ createdAt: DateTime.makeUnsafe("2027-01-02T12:00:00Z") }),
      serverTransaction.execute,
    ),
  // Only the transaction returns something other than the success.
  returnsInvalidSuccess: Effect.fn(function* (id) {
    const exit = yield* insertMessage(id).pipe(Effect.as("secret"), serverTransaction.execute, Effect.exit);
    returnsInvalidSuccessExits.push(exit);
    yield* exit;
    return 0;
  }),
  yieldsDeclaredError: () => messageLimitExceeded,
  yieldsDeclaredErrorInsideTransaction: (id) =>
    insertMessage(id).pipe(Effect.andThen(messageLimitExceeded), serverTransaction.execute),
  yieldsUndeclaredErrorInsideTransaction: (id) =>
    insertMessage(id).pipe(Effect.andThen(new Unauthorized()), serverTransaction.execute),
  diesWithDeclaredError: () => Effect.die(messageLimitExceeded),
  diesWithDeclaredErrorInsideTransaction: (id) =>
    insertMessage(id).pipe(Effect.andThen(Effect.die(messageLimitExceeded)), serverTransaction.execute),
  // A plain Drizzle insert (no `ON CONFLICT`): since Zero 1.9, CRUD `insert` ignores primary-key collisions.
  rawInsertDuplicate: Effect.fn(function* (id) {
    yield* serverTransaction
      .use(async (tx) => {
        await tx.dbTransaction.wrappedTransaction.insert(messages).values({ id, body: "dup" });
      })
      .pipe(serverTransaction.execute);
  }),
});

// Records every span the client and server create, to check the mutation tracing.
const recordedSpans: Tracer.NativeSpan[] = [];
const recordingTracer = Tracer.make({
  span: (options) => {
    const span = new Tracer.NativeSpan(options);
    recordedSpans.push(span);
    return span;
  },
});

const builder = createBuilder(schema);

const messageByIdQuery = ZfxQuery.make({
  name: "messageById",
  payload: Schema.String,
  query: Effect.fn(function* (id) {
    return yield* Effect.succeed(builder.messages.where("id", id).one());
  }),
});

const messagesQuery = ZfxQuery.make({
  name: "messages",
  payload: Schema.Void,
  query: Effect.fn(function* () {
    // TODO: figure out why base queries (without `.limit()`) don't receive `completed` events
    return yield* Effect.succeed(builder.messages.limit(100));
  }),
});

const messageCountQuery = ZfxQuery.make({
  name: "messageCount",
  payload: Schema.Void,
  query: () => Effect.succeed(builder.messages.count()),
});

const transformArgsQuerySpy = vi.fn();

const DateFromNumber = Schema.Number.pipe(
  Schema.decodeTo(Schema.Date, {
    decode: SchemaGetter.transform((n: number) => new Date(n)),
    encode: SchemaGetter.transform((d: Date) => d.getTime()),
  }),
);

const transformArgsQuery = ZfxQuery.make({
  name: "transformArgs",
  payload: DateFromNumber,
  query: Effect.fn(function* (a) {
    expectTypeOf<typeof a>().toEqualTypeOf<Date>();
    transformArgsQuerySpy(a);
    return yield* Effect.succeed(builder.messages);
  }),
});

const queries = [
  messageByIdQuery,
  messagesQuery,
  messageCountQuery,
  transformArgsQuery,
] satisfies ZfxQuery.MakeQueryResult[];

// Zero's rows carry its own symbol-keyed bookkeeping (a reference count), which `toEqual` compares. A structured clone
// drops it, leaving the row's columns.
const plain = <A>(value: A) => structuredClone(value);

// Waits for a complete result that matches, rather than the last result within a fixed window: zero-cache can make
// a client reconnect (e.g. after a test truncates a table), which delays its results.
const waitForComplete = <A extends { readonly _tag: string }, E, R>(
  stream: Stream.Stream<A, E, R>,
  predicate: (result: Extract<A, { readonly _tag: "Complete"; readonly value: unknown }>) => boolean,
) =>
  stream.pipe(
    Stream.filter(
      (result): result is Extract<A, { readonly _tag: "Complete"; readonly value: unknown }> =>
        result._tag === "Complete",
    ),
    Stream.filter(predicate),
    Stream.runHead,
    Effect.flatMap(Effect.fromOption),
    Effect.map((result) => ({ ...result, value: plain(result.value) })),
    Effect.timeout(Duration.seconds(10)),
  );

// Retries an assertion until it passes, for an outcome that lands in the background, rather than checking once after a
// fixed wait. It fails with the assertion's last error.
const eventually = (assertion: () => void) =>
  Effect.try({ try: assertion, catch: identity }).pipe(
    Effect.retry({ schedule: Schedule.spaced(Duration.millis(20)), times: 500 }),
  );

// Waits until the client has synced the messages that match from zero-cache. zero-cache can confirm a query before it
// has replicated a write made just before, so a test that asserts on what the server confirms waits for this first.
const waitForSync = (z: Effect.Success<typeof initZero>, predicate: (rows: ReadonlyArray<Message>) => boolean) =>
  messagesQuery().pipe(Effect.flatMap((q) => waitForComplete(ZfxQuery.stream(z, q), ({ value }) => predicate(value))));

// Collects an atom's successes until one matches, rather than whatever arrives within a fixed window. `onFirst` runs
// once the first success arrives, so a write it makes can't land before the atom has shown the value it replaces.
const successesUntil = <A, E>(
  atom: Atom.Atom<AsyncResult.AsyncResult<A, E>>,
  predicate: (value: A) => boolean,
  onFirst: Effect.Effect<unknown> = Effect.void,
) =>
  Effect.gen(function* () {
    const first = yield* Latch.make();
    const fiber = yield* atom.pipe(
      Atom.toStream,
      Stream.filter(AsyncResult.isSuccess),
      Stream.tap(() => first.open),
      Stream.takeUntil(({ value }) => predicate(value)),
      Stream.map(AsyncResult.map(plain)),
      Stream.runCollect,
      Effect.forkScoped,
    );
    yield* first.await;
    yield* onFirst;
    return yield* Fiber.join(fiber);
  }).pipe(Effect.scoped, Effect.timeout(Duration.seconds(10)));

const initZero = Effect.gen(function* () {
  const z = yield* ZfxClient.make(mutators, {
    userID: null,
    server: "http://localhost:4848",
    mutateURL: "http://localhost:3000/push",
    queryURL: "http://localhost:3000/query",
  });

  const c = yield* Effect.promise(() =>
    ddb
      .select({ count: count() })
      .from(messages)
      .then((r) => r[0]!.count),
  );
  if (c > 0) {
    yield* Effect.promise(() => rawDb`truncate table messages`);

    // Wait until the view has synced the truncation. zero-cache can make a new client reconnect first, which
    // delays its first sync past a fixed window.
    const q = yield* messagesQuery();
    yield* ZfxQuery.stream(z, q).pipe(
      Stream.filter((d) => Predicate.isTagged(d, "Complete") && d.value.length === 0),
      Stream.runHead,
      Effect.timeout(Duration.seconds(10)),
    );
  }

  return z;
});

let responses = Chunk.empty<MutateResponse>();

beforeAll(async () => {
  const pushRoute = HttpRouter.add(
    "POST",
    "/push",
    Effect.gen(function* () {
      const params = yield* HttpRouter.schemaParams(MutateParams);
      const payload = yield* HttpServerRequest.schemaBodyJson(PushBody);
      // `handleMutate` returns the upstream push response already in wire format, so no encoding step.
      // No auth in this test harness, so the client is logged out (`userId: null`).
      const result = yield* ZfxServer.handleMutate({
        transaction: serverTransaction,
        mutators: serverMutators,
        query: params,
        body: payload,
        userId: null,
      });

      responses = Chunk.append(responses, result);

      return (yield* HttpServerResponse.json(result)).pipe(
        HttpServerResponse.setStatus(200),
        HttpServerResponse.setHeader("content-type", "application/json"),
      );
    }).pipe(
      Effect.catch((e) =>
        Effect.gen(function* () {
          yield* Console.error("Push processor error:", e);
          return HttpServerResponse.empty({ status: 500 });
        }),
      ),
    ),
  );

  const queryRoute = HttpRouter.add(
    "POST",
    "/query",
    Effect.gen(function* () {
      const payload = yield* HttpServerRequest.schemaBodyJson(TransformRequestMessage);
      const response = yield* ZfxServer.handleQuery({ queries, schema, body: payload, userId: null });
      return yield* HttpServerResponse.json(response);
    }).pipe(
      Effect.catchCause(
        Effect.fn(function* (c) {
          yield* Effect.logError("query error:", c);
          return HttpServerResponse.empty({ status: 500 });
        }),
      ),
    ),
  );

  const healthRoute = HttpRouter.add("GET", "/health", HttpServerResponse.text("OK"));

  const routes = Layer.mergeAll(pushRoute, queryRoute, healthRoute);

  const server = Effect.gen(function* () {
    const serverStarted = yield* Latch.make();
    const app = routes.pipe(
      HttpRouter.serve,
      Layer.provide(NodeHttpServer.layer(() => createServer(), { port: 3000 })),
      Layer.tap(() => serverStarted.open),
    );
    yield* Layer.launch(app).pipe(Effect.withTracer(recordingTracer), Effect.forkDetach);
    yield* serverStarted.await;
  }).pipe(Effect.provide(FetchHttpClient.layer));

  await Effect.runPromise(server);
});

beforeEach(() => {
  responses = Chunk.empty<MutateResponse>();
});

test("server is running", async () => {
  const response = await fetch("http://localhost:3000/health");
  await expect(response.text()).resolves.toEqual("OK");
});

it.live(
  "rows are returned after data is inserted",
  Effect.fn(function* () {
    const z = yield* initZero;

    const value1 = {
      id: nanoid(),
      body: "hello world",
    };
    yield* Effect.promise(() => ddb.insert(messages).values(value1));

    const q = yield* messagesQuery();
    const stream = ZfxQuery.stream(z, q);

    {
      const result = yield* waitForComplete(stream, (result) => result.value.length === 1);
      expect(result.value).toEqual([value1]);
    }

    const value2 = {
      id: nanoid(),
      body: "hello world 2",
    };
    yield* Effect.promise(() => ddb.insert(messages).values(value2));

    {
      const result = yield* waitForComplete(stream, (result) => result.value.length === 2);
      expect(result.value).toEqual(expect.arrayContaining([value1, value2]));
    }
  }),
);

it.live(
  "mutators create and update rows",
  Effect.fn(function* () {
    const z = yield* initZero;

    const item: Message = { id: nanoid(), body: "Original body" };
    const create = z.mutate(mutators.messages.create(item));
    expect(yield* Effect.promise(() => create.client)).toEqual({ type: "success" });
    expect(yield* Effect.promise(() => create.server)).toEqual({ type: "success" });

    const updatedItem: Message = { id: item.id, body: "Updated body" };
    expect(yield* Effect.promise(() => z.mutate(mutators.messages.updateMessage(updatedItem)).server)).toEqual({
      type: "success",
    });

    const result = yield* Effect.promise(() => ddb.select({ id: messages.id, body: messages.body }).from(messages));
    expect(result).toEqual([updatedItem]);
  }),
);

it.live(
  "schema validation rejects invalid mutator arguments",
  Effect.fn(function* () {
    const z = yield* initZero;

    // Calling a mutator encodes its args, so invalid args throw right away.
    expect(() => mutators.messages.create({} as any)).toThrow();

    // Args that reach the client mutator malformed (here, a hand-made request) fail its decoding. That surfaces
    // as a `ClientArgsParseError` app error, whose `message` getter masks the schema detail.
    const request = mutators.messages.create({ id: nanoid(), body: "valid" });
    const result = yield* Effect.promise(() => z.mutate({ ...request, args: {} }).client);
    expect(result).toMatchObject({ type: "error", error: { type: "app", message: "Internal error" } });
    expect(JSON.stringify(result)).not.toContain("Parsed message");
  }),
);

it.live(
  "schema transformations are applied to mutator arguments",
  Effect.fn(function* () {
    const z = yield* initZero;

    yield* Effect.promise(() => z.mutate(mutators.transformArgs({ foo: 1 })).server);

    expect(transformArgsClient).toBeCalledWith({ foo: 1 });
    expect(transformArgsServer).toBeCalledWith({ foo: 1 });
  }),
);

it.live(
  "mutator that throws error should reject",
  Effect.fn(function* () {
    const z = yield* initZero;

    const result = yield* Effect.promise(() => z.mutate(mutators.throwsError()).server);
    expect(result).toEqual({
      type: "error",
      error: expect.objectContaining({
        type: "app",
        message: "error in throwsError",
      }),
    });
  }),
);

it.live(
  "mutator that throws error inside transaction should reject",
  Effect.fn(function* () {
    const z = yield* initZero;

    const result = yield* Effect.promise(() => z.mutate(mutators.throwsErrorInsideTransaction()).server);
    expect(result).toEqual({
      type: "error",
      error: expect.objectContaining({
        type: "app",
        message: "error in throwsErrorInsideTransaction",
      }),
    });
  }),
);

it.live(
  "mutator that throws error after transaction should resolve",
  Effect.fn(function* () {
    const z = yield* initZero;

    yield* Effect.promise(() => expect(z.mutate(mutators.throwsErrorAfterTransaction()).server).resolves.toBeDefined());
  }),
);

it.live(
  "client mutator that throws error should reject",
  Effect.fn(function* () {
    const z = yield* initZero;

    const mut = z.mutate(mutators.clientThrowsError());

    const clientResult = yield* Effect.promise(() => mut.client);
    expect(clientResult).toEqual({
      type: "error",
      error: expect.objectContaining({
        type: "app",
        message: "client error",
      }),
    });
    const serverResult = yield* Effect.promise(() => mut.server);
    expect(serverResult).toEqual({
      type: "error",
      error: expect.objectContaining({
        type: "app",
        message: "client error",
      }),
    });
  }),
);

it.live(
  "Zero's own logs go through Effect's logger",
  Effect.fn(function* () {
    const logged: Array<{ readonly message: unknown; readonly logLevel: string }> = [];
    const z = yield* ZfxClient.make(mutators, {
      userID: null,
      server: "http://localhost:4848",
      mutateURL: "http://localhost:3000/push",
    }).pipe(Effect.provide(Logger.layer([Logger.make(({ message, logLevel }) => logged.push({ message, logLevel }))])));

    // Zero logs a client mutator's failure as an error.
    yield* Effect.promise(() => z.mutate(mutators.clientThrowsError()).client);

    yield* eventually(() =>
      expect(logged).toContainEqual({
        message: expect.arrayContaining([expect.stringContaining('Mutator "clientThrowsError" app error on client')]),
        logLevel: "Error",
      }),
    );
  }),
);

it.live(
  "a logSink option overrides the Effect logger",
  Effect.fn(function* () {
    const effectLogs: unknown[] = [];
    const sinkLogs: unknown[] = [];
    const z = yield* ZfxClient.make(mutators, {
      userID: null,
      server: "http://localhost:4848",
      mutateURL: "http://localhost:3000/push",
      logSink: { log: (_level, _context, ...args) => sinkLogs.push(args) },
    }).pipe(Effect.provide(Logger.layer([Logger.make(({ message }) => effectLogs.push(message))])));

    yield* Effect.promise(() => z.mutate(mutators.clientThrowsError()).client);

    yield* eventually(() =>
      expect(sinkLogs).toContainEqual(
        expect.arrayContaining([expect.stringContaining('Mutator "clientThrowsError" app error on client')]),
      ),
    );
    expect(effectLogs).not.toContainEqual(
      expect.arrayContaining([expect.stringContaining('Mutator "clientThrowsError" app error on client')]),
    );
  }),
);

it.live(
  "mutator that yields error should reject",
  Effect.fn(function* () {
    const z = yield* initZero;

    const result = yield* Effect.promise(() => z.mutate(mutators.yieldsError()).server);
    expect(result).toEqual({
      type: "error",
      error: expect.objectContaining({
        type: "app",
        message: "error in yieldsError",
      }),
    });
  }),
);

it.live(
  "mutator that yields error inside transaction should reject",
  Effect.fn(function* () {
    const z = yield* initZero;

    const result = yield* Effect.promise(() => z.mutate(mutators.yieldsErrorInsideTransaction()).server);
    expect(result).toEqual({
      type: "error",
      error: expect.objectContaining({
        type: "app",
        message: "error in yieldsErrorInsideTransaction",
      }),
    });
  }),
);

it.live(
  "mutator that yields error after transaction should resolve",
  Effect.fn(function* () {
    const z = yield* initZero;

    yield* Effect.promise(() => expect(z.mutate(mutators.yieldsErrorAfterTransaction()).server).resolves.toBeDefined());
  }),
);

it.live(
  "mutator without transaction should reject",
  Effect.fn(function* () {
    const z = yield* initZero;

    const result = yield* Effect.promise(() => z.mutate(mutators.noTransaction()).server);
    expect(result).toEqual({
      type: "error",
      error: expect.objectContaining({
        type: "app",
        message: "No transaction detected in a mutation, a transaction is required.",
      }),
    });
  }),
);

it.live(
  "mutator that invokes transaction more than once should resolve",
  Effect.fn(function* () {
    const z = yield* initZero;

    yield* Effect.promise(() => expect(z.mutate(mutators.doubleTransaction()).server).resolves.toBeDefined());
  }),
);

it.live(
  "out of order mutations should be rejected",
  Effect.fn(function* () {
    const z = yield* initZero;

    yield* Effect.promise(() => z.mutate(mutators.messages.create({ id: nanoid(), body: "hello world" })).server);

    // Simulate database corruption
    yield* Effect.promise(() => rawDb`truncate table zero_0.clients`);

    /*
    In case of "out of order" error, the mutation promise is not rejected, but retried under the hood.
    Since it won't ever be resolved or rejected in our case, we just run the mutation and check that
    the last server response was a top-level "PushFailed" error with reason "oooMutation".
    (Upstream Zero reworked out-of-order handling into a top-level push error that stops the batch,
    rather than a per-mutation `oooMutation` result.)
  */
    z.mutate(mutators.messages.create({ id: nanoid(), body: "hello world" })).server.then();

    yield* eventually(() =>
      expect(pipe(responses, Chunk.last, Option.getOrThrow)).toMatchObject({
        kind: "PushFailed",
        origin: "server",
        reason: "oooMutation",
      }),
    );
  }),
);

it.live(
  "non-existing mutator should reject",
  Effect.fn(function* () {
    // A client registry with a mutator the server doesn't have.
    const mutators = ZfxMutator.registry(clientTransaction, {
      nonExistingMutator: ZfxMutator.make({ payload: Schema.Void, mutator: Effect.fn(function* () {}) }),
    });
    const z = yield* ZfxClient.make(mutators, {
      userID: null,
      server: "http://localhost:4848",
      mutateURL: "http://localhost:3000/push",
    });

    const result = yield* Effect.promise(() => z.mutate(mutators.nonExistingMutator()).server);
    expect(result).toEqual({
      type: "error",
      error: expect.objectContaining({
        type: "app",
        message: "Mutator not found: nonExistingMutator",
      }),
    });
  }),
);

it.live(
  "nullable mutator arguments accept null",
  Effect.fn(function* () {
    const z = yield* initZero;

    // `null` must reach a `Schema.NullOr` decoder as-is on both the client and the server.
    const nullResult = z.mutate(mutators.nullableArg(null));
    yield* Effect.promise(() => expect(nullResult.client).resolves.toEqual({ type: "success" }));
    yield* Effect.promise(() => expect(nullResult.server).resolves.toEqual({ type: "success" }));

    const id = nanoid();
    const result = z.mutate(mutators.nullableArg({ id, body: "hello" }));
    yield* Effect.promise(() => expect(result.server).resolves.toEqual({ type: "success" }));
    const rows = yield* Effect.promise(() => rawDb`select body from messages where id = ${id}`);
    expect(rows).toEqual([{ body: "hello" }]);
  }),
);

it.live(
  "concurrent transactions should be resolved",
  Effect.fn(function* () {
    const z = yield* initZero;

    yield* Effect.promise(() => expect(z.mutate(mutators.concurrentTransactions()).server).resolves.toBeDefined());
  }),
);

it.live(
  "unsupported push version returns a top-level PushFailed",
  Effect.fn(function* () {
    // The push-version check runs before any DB/client logic, so dummy params + an empty batch suffice.
    const params: MutateParams = { schema: "public", appID: "zero" };
    const body: PushBody = {
      clientGroupID: nanoid(),
      mutations: [],
      pushVersion: 2,
      timestamp: Date.now(),
      requestID: nanoid(),
    };

    const result = yield* ZfxServer.handleMutate({
      transaction: serverTransaction,
      mutators: serverMutators,
      query: params,
      body,
      userId: null,
    });
    expect(result).toMatchObject({ kind: "PushFailed", origin: "server", reason: "unsupportedPushVersion" });
  }),
);

it.live(
  "already-processed mutations return an alreadyProcessed result",
  Effect.fn(function* () {
    const z = yield* initZero;

    // Establish the client's last-mutation-id row with a first successful mutation.
    yield* Effect.promise(() => z.mutate(mutators.messages.create({ id: nanoid(), body: "first" })).server);

    // Artificially advance the stored last-mutation-id so the next mutation looks already-processed.
    // NOTE: assumes the column is `zero_0.clients."lastMutationID"` — adjust to the live schema if needed.
    yield* Effect.promise(() => rawDb`update zero_0.clients set "lastMutationID" = 9999`);

    // Like the OOO case, the mutation is retried under the hood and never resolves, so inspect the last response.
    z.mutate(mutators.messages.create({ id: nanoid(), body: "second" })).server.then();
    yield* eventually(() =>
      expect(pipe(responses, Chunk.last, Option.getOrThrow)).toMatchObject({
        mutations: [{ result: { error: "alreadyProcessed" } }],
      }),
    );
  }),
);

it.live(
  "a database error surfaces as a per-mutation app error (not a top-level PushFailed)",
  Effect.fn(function* () {
    const z = yield* initZero;

    // Seed a row directly so the server-side raw insert collides on the primary key. The client mutator
    // doesn't write, so it succeeds and the mutation is still pushed to the server.
    const id = nanoid();
    yield* Effect.promise(() => rawDb`insert into messages (id, body) values (${id}, 'seed')`);

    // Our bridge converts the resulting DB error into a per-mutation app error; it never emits a top-level
    // PushFailed reason:"database" (only OutOfOrderMutation is passed through to upstream's top-level handler).
    const result = yield* Effect.promise(() => z.mutate(mutators.rawInsertDuplicate(id)).server);
    expect(result).toMatchObject({ type: "error", error: { type: "app" } });
  }),
);

it.live(
  "a mutator Zero re-runs reports how its last run ended",
  Effect.fn(function* () {
    const z = yield* initZero;

    const id = nanoid();
    const result = yield* Effect.promise(() => z.mutate(mutators.retriedInsert({ id, failingRuns: 2 })).server);
    expect(result).toEqual({ type: "success", data: 3 });
    // The override's transaction succeeded with the third run, which is the one that committed.
    expect(retriedInsertExits.at(-1)).toEqual(Exit.succeed(3));
    const rows = yield* Effect.promise(() => rawDb`select body from messages where id = ${id}`);
    expect(rows).toEqual([{ body: "run 3" }]);
  }),
);

it.live(
  "a mutator whose re-runs all fail reports its last run's error",
  Effect.fn(function* () {
    const z = yield* initZero;

    const id = nanoid();
    const result = yield* Effect.promise(() => z.mutate(mutators.retriedInsert({ id, failingRuns: 99 })).server);
    expect(result).toMatchObject({ type: "error", error: { type: "app" } });
    // Zero runs a mutator at most 5 times.
    const exit = retriedInsertExits.at(-1)!;
    expect(Exit.isFailure(exit) && Cause.squash(exit.cause)).toMatchObject({ message: "run 5 failed" });
    const rows = yield* Effect.promise(() => rawDb`select body from messages where id = ${id}`);
    expect(rows).toEqual([]);
  }),
);

it.live(
  "a transaction the database fails at COMMIT fails, though the mutator succeeded",
  Effect.fn(function* () {
    const z = yield* initZero;

    const result = yield* Effect.promise(() => z.mutate(mutators.commitFails()).server);
    expect(result).toMatchObject({ type: "error", error: { type: "app" } });
    const exit = commitFailsExits.at(-1)!;
    expect(Exit.isFailure(exit) && Cause.squash(exit.cause)).toMatchObject({ _tag: "TransactCommitError" });
  }),
);

it.live(
  "rows that didn't change keep their identity from one result to the next",
  Effect.fn(function* () {
    const z = yield* initZero;

    const value1: Message = { id: nanoid(), body: "hello world" };
    yield* Effect.promise(() => ddb.insert(messages).values(value1));

    const q = yield* messagesQuery();
    const completes = ZfxQuery.stream(z, q).pipe(
      Stream.filter((result) => Predicate.isTagged(result, "Complete")),
      Stream.map((result) => result.value),
    );
    // Inserts the second row only once the first result with rows is in, so the two arrive as separate results.
    const firstRows = yield* Latch.make();
    const fiber = yield* completes.pipe(
      Stream.filter((rows) => rows.length > 0),
      Stream.tap(() => firstRows.open),
      Stream.take(2),
      Stream.runCollect,
      Effect.forkChild({ startImmediately: true }),
    );
    yield* firstRows.await;
    yield* Effect.promise(() => ddb.insert(messages).values({ id: nanoid(), body: "hello world 2" }));
    const [first, second] = yield* fiber.pipe(Fiber.join, Effect.timeout(Duration.seconds(10)));

    expect(second).toHaveLength(2);
    expect(second!.find((row) => row.id === value1.id)).toBe(first![0]);
  }),
);

it.live(
  "Zero's logs for a push go through Effect's logger",
  Effect.fn(function* () {
    const logs: { message: unknown; annotations: Record<string, unknown> }[] = [];
    const body: PushBody = {
      clientGroupID: nanoid(),
      mutations: [
        {
          type: "custom",
          id: 1,
          clientID: nanoid(),
          name: "retriedInsert",
          args: [{ id: nanoid(), failingRuns: 1 }],
          timestamp: Date.now(),
        },
      ],
      pushVersion: 1,
      timestamp: Date.now(),
      requestID: nanoid(),
    };

    yield* ZfxServer.handleMutate({
      transaction: serverTransaction,
      mutators: serverMutators,
      query: { schema: "zero_0", appID: "zero" },
      body,
      userId: null,
    }).pipe(
      Effect.provide(
        Logger.layer([
          Logger.make(({ message, fiber }) =>
            logs.push({ message, annotations: fiber.getRef(References.CurrentLogAnnotations) }),
          ),
        ]),
      ),
    );

    // Zero warns when it re-runs a mutator.
    expect(logs).toContainEqual({
      message: expect.arrayContaining([expect.stringContaining("re-running mutator (retry 1)")]),
      annotations: expect.objectContaining({ logger: "zero" }),
    });
  }),
);

it.live(
  "ZfxClient.mutate settles the client and server outcomes independently",
  Effect.fn(function* () {
    const z = yield* initZero;

    const item: Message = { id: nanoid(), body: "independent" };
    const mutation = yield* ZfxClient.mutate(z, mutators.messages.create(item));

    // Either outcome can be awaited first, and awaiting again doesn't send the mutation again.
    yield* mutation.server;
    yield* mutation.client;
    yield* mutation.server;

    const result = yield* Effect.promise(() => ddb.select({ id: messages.id, body: messages.body }).from(messages));
    expect(result).toEqual([item]);
  }),
);

it.live(
  "ZfxClient.mutate fails both outcomes with Zero's error when the client mutator fails",
  Effect.fn(function* () {
    const z = yield* initZero;

    const mutation = yield* ZfxClient.mutate(z, mutators.clientYieldsError());

    const clientError = yield* Effect.flip(mutation.client);
    // As in Zero, the client mutator's error survives as its name in the details.
    expect(clientError).toMatchObject({
      _tag: "MutationError",
      mutator: "clientYieldsError",
      origin: "client",
      type: "app",
      details: { name: "Unauthorized" },
    });

    // The mutation was never pushed, so the server outcome reports the client's failure.
    const serverError = yield* Effect.flip(mutation.server);
    expect(serverError).toMatchObject({
      _tag: "MutationError",
      mutator: "clientYieldsError",
      origin: "client",
      type: "app",
    });
  }),
);

it.live(
  "ZfxClient.mutate fails the server outcome when the server rejects the mutation",
  Effect.fn(function* () {
    const z = yield* initZero;

    const mutation = yield* ZfxClient.mutate(z, mutators.throwsError());

    yield* mutation.client;
    const serverError = yield* Effect.flip(mutation.server);
    expect(serverError).toMatchObject({
      _tag: "MutationError",
      mutator: "throwsError",
      origin: "server",
      type: "app",
      message: "error in throwsError",
    });
  }),
);

it.live(
  "mutations are traced on the client and the server",
  Effect.fn(function* () {
    const z = yield* initZero;
    const before = recordedSpans.length;

    const item: Message = { id: nanoid(), body: "traced" };
    const mutation = yield* ZfxClient.mutate(z, mutators.messages.create(item)).pipe(Effect.withSpan("test.caller"));
    yield* mutation.server;
    // The mutation's span ends once both outcomes are recorded, in the background.
    const parent = yield* Effect.sync(() =>
      recordedSpans.slice(before).find((span) => span.name === "zero.mutation" && span.status._tag === "Ended"),
    ).pipe(
      Effect.flatMap(Effect.fromNullishOr),
      Effect.retry(Schedule.spaced(Duration.millis(10))),
      Effect.timeout(Duration.seconds(10)),
    );

    const spans = recordedSpans.slice(before);
    const caller = spans.find((span) => span.name === "test.caller")!;
    expect(Option.getOrThrow(parent.parent)).toBe(caller);
    expect(Object.fromEntries(parent.attributes)).toMatchObject({
      "zero.mutator": "messages.create",
      "zero.clientID": z.clientID,
      "zero.clientGroupID": yield* Effect.promise(() => z.clientGroupID),
      // Whatever the connection state was when the write was sent, e.g. "connecting" for a new client.
      "zero.connection.state": expect.any(String),
    });
    if (parent.status._tag === "Ended") expect(Exit.isSuccess(parent.status.exit)).toBe(true);
    expect(spans.filter((span) => Option.getOrUndefined(span.parent) === parent).map((span) => span.name)).toEqual(
      expect.arrayContaining(["zero.mutation.client", "zero.mutation.server"]),
    );

    // The client mutator's run and the server's handling of the same write share Zero's client and mutation IDs.
    const body = spans.find(
      (span) =>
        span.name === "zero.mutator" &&
        span.attributes.get("zero.clientID") === z.clientID &&
        span.attributes.get("zero.mutation.reason") === "optimistic",
    )!;
    expect(body.attributes.get("zero.mutator")).toBe("messages.create");
    const handle = spans.find(
      (span) =>
        span.name === "zero.mutation.handle" &&
        span.attributes.get("zero.clientID") === z.clientID &&
        span.attributes.get("zero.mutationID") === body.attributes.get("zero.mutationID"),
    )!;
    expect(handle.attributes.get("zero.mutator")).toBe("messages.create");
  }, Effect.withTracer(recordingTracer)),
);

it.live(
  "queries are traced until their first complete result",
  Effect.fn(function* () {
    const z = yield* initZero;

    const item: Message = { id: nanoid(), body: "traced query" };
    yield* Effect.promise(() => ddb.insert(messages).values(item));
    yield* waitForSync(z, (rows) => rows.some(({ id }) => id === item.id));
    const before = recordedSpans.length;
    const q = yield* messageByIdQuery(item.id);
    const querySpan = () => recordedSpans.slice(before).find((span) => span.name === "zero.query");
    // Reads the span's status while the stream still runs, so this checks that the complete result ended it.
    const status = yield* ZfxQuery.stream(z, q).pipe(
      Stream.filter((result) => Predicate.isTagged(result, "Complete") && result.value?.id === item.id),
      Stream.map(() => querySpan()?.status),
      Stream.runHead,
      Effect.flatMap(Effect.fromOption),
      Effect.timeout(Duration.seconds(10)),
      Effect.withSpan("test.caller"),
    );

    const span = querySpan()!;
    const caller = recordedSpans.slice(before).find((span) => span.name === "test.caller")!;
    expect(Option.getOrThrow(span.parent)).toBe(caller);
    expect(Object.fromEntries(span.attributes)).toEqual({
      "zero.query.name": "messageById",
      "zero.query.hash": asQueryInternals(q).hash(),
      "zero.clientID": z.clientID,
    });
    expect(status).toMatchObject({ _tag: "Ended", exit: Exit.void });
    // The row is the first data, whether it came from the local store or with the server's complete result.
    expect(span.events).toEqual([
      [
        "zero.query.first_data",
        expect.any(BigInt),
        { "zero.query.result_type": expect.stringMatching(/^(unknown|complete)$/), "zero.query.rows": 1 },
      ],
    ]);
  }, Effect.withTracer(recordingTracer)),
);

it.live(
  "an aggregate's local value isn't its first data",
  Effect.fn(function* () {
    const z = yield* initZero;

    const items: Message[] = [
      { id: nanoid(), body: "counted" },
      { id: nanoid(), body: "counted" },
    ];
    yield* Effect.promise(() => ddb.insert(messages).values(items));
    yield* waitForSync(z, (rows) => rows.length === items.length);
    const before = recordedSpans.length;
    const q = yield* messageCountQuery();
    const results = yield* ZfxQuery.stream(z, q).pipe(
      Stream.takeUntil((result) => Predicate.isTagged(result, "Complete")),
      Stream.runCollect,
      Effect.timeout(Duration.seconds(10)),
    );

    // Zero doesn't count the local rows: until the server answers, the count is `0`.
    expect(results[0]).toEqual({ _tag: "Partial", value: 0, aggregate: Option.some({ fn: "count" }) });
    expect(results.at(-1)).toEqual({ _tag: "Complete", value: items.length, aggregate: Option.some({ fn: "count" }) });
    expect(ZfxQuery.initialValue(q)).toEqual({ _tag: "Partial", value: 0, aggregate: Option.some({ fn: "count" }) });
    const span = recordedSpans.slice(before).find((span) => span.name === "zero.query")!;
    expect(Object.fromEntries(span.attributes)).toEqual({
      "zero.query.name": "messageCount",
      "zero.query.hash": asQueryInternals(q).hash(),
      "zero.query.aggregate": "count",
      "zero.clientID": z.clientID,
    });
    expect(span.events).toEqual([
      [
        "zero.query.first_data",
        expect.any(BigInt),
        { "zero.query.result_type": expect.stringMatching(/^(cached|complete)$/) },
      ],
    ]);
  }, Effect.withTracer(recordingTracer)),
);

it.live(
  "a query's span is interrupted when its subscriber stops first",
  Effect.fn(function* () {
    const z = yield* initZero;
    const before = recordedSpans.length;

    // Zero answers a new list query from the local store first: `[]`, which isn't data yet.
    const q = yield* ZfxQuery.make({
      name: "noMessages",
      payload: Schema.Void,
      query: () => Effect.succeed(builder.messages.where("id", nanoid()).limit(1)),
    })();
    const first = yield* ZfxQuery.stream(z, q).pipe(Stream.runHead, Effect.flatMap(Effect.fromOption));

    const span = recordedSpans.slice(before).find((span) => span.name === "zero.query")!;
    expect(first).toMatchObject({ _tag: "Partial", value: [] });
    const exit = span.status._tag === "Ended" ? span.status.exit : undefined;
    expect(exit && Exit.isFailure(exit) && Cause.hasInterruptsOnly(exit.cause)).toBe(true);
    expect(span.events).toEqual([]);
  }, Effect.withTracer(recordingTracer)),
);

it.live(
  "a query's span fails with its error result",
  Effect.fn(function* () {
    const z = yield* initZero;
    const before = recordedSpans.length;

    // The server doesn't know this query, so it answers with an error result.
    const q = yield* ZfxQuery.make({
      name: "unknownQuery",
      payload: Schema.Void,
      query: () => Effect.succeed(builder.messages.limit(1)),
    })();
    const result = yield* ZfxQuery.stream(z, q).pipe(
      Stream.filter((result) => Predicate.isTagged(result, "Error")),
      Stream.runHead,
      Effect.flatMap(Effect.fromOption),
      Effect.timeout(Duration.seconds(10)),
    );

    const span = recordedSpans.slice(before).find((span) => span.name === "zero.query")!;
    const exit = span.status._tag === "Ended" ? span.status.exit : undefined;
    expect(exit && Exit.isFailure(exit) ? Cause.squash(exit.cause) : exit).toEqual(
      new ZfxResult.QueryError({ details: result.details }),
    );
  }, Effect.withTracer(recordingTracer)),
);

it.live(
  "clients are traced until they connect",
  Effect.fn(function* () {
    const before = recordedSpans.length;
    const z = yield* ZfxClient.make(mutators, {
      userID: null,
      server: "http://localhost:4848",
      mutateURL: "http://localhost:3000/push",
      queryURL: "http://localhost:3000/query",
    }).pipe(Effect.withSpan("test.caller"));
    // The span starts while making the client.
    expect(recordedSpans.slice(before).map((span) => span.name)).toContain("zero.client.connect");

    // The span ends once the client connects.
    const span = yield* Effect.sync(() =>
      recordedSpans.slice(before).find((span) => span.name === "zero.client.connect" && span.status._tag === "Ended"),
    ).pipe(
      Effect.flatMap(Effect.fromNullishOr),
      Effect.retry(Schedule.spaced(Duration.millis(10))),
      Effect.timeout(Duration.seconds(10)),
    );

    const caller = recordedSpans.slice(before).find((span) => span.name === "test.caller")!;
    expect(Option.getOrThrow(span.parent)).toBe(caller);
    expect(Object.fromEntries(span.attributes)).toEqual({
      "zero.clientID": z.clientID,
      "zero.connection.state": "connected",
    });
    expect(span.status).toMatchObject({ _tag: "Ended", exit: Exit.void });

    // Loading the local store is its first part, which ends when the client starts connecting.
    const initialize = recordedSpans.slice(before).find((span) => span.name === "zero.client.initialize")!;
    expect(Option.getOrThrow(initialize.parent)).toBe(span);
    expect(Object.fromEntries(initialize.attributes)).toEqual({
      "zero.clientID": z.clientID,
      "zero.connection.state": "connecting",
    });
    expect(initialize.status).toMatchObject({ _tag: "Ended", exit: Exit.void });
  }, Effect.withTracer(recordingTracer)),
);

it.live(
  "the server still runs mutations named the legacy way",
  Effect.fn(function* () {
    // Zero's legacy custom mutators are named "namespace|name", like upstream's server accepts.
    const clientID = nanoid();
    const item: Message = { id: nanoid(), body: "legacy" };
    const result = yield* ZfxServer.handleMutate({
      transaction: serverTransaction,
      mutators: serverMutators,
      query: { schema: "zero_0", appID: "zero" },
      body: {
        clientGroupID: nanoid(),
        mutations: [{ type: "custom", id: 1, clientID, name: "messages|create", args: [item], timestamp: Date.now() }],
        pushVersion: 1,
        timestamp: Date.now(),
        requestID: nanoid(),
      },
      userId: null,
    });

    expect(result).toEqual({
      kind: "MutateResponse",
      userID: null,
      mutations: [{ id: { clientID, id: 1 }, result: {} }],
    });
    const rows = yield* Effect.promise(() => rawDb`select body from messages where id = ${item.id}`);
    expect(rows).toEqual([{ body: "legacy" }]);
  }),
);

it.live(
  "synced queries should work",
  Effect.fn(function* () {
    const z = yield* initZero;

    const value: Message = { id: nanoid(), body: "Hello, world!" };
    yield* Effect.promise(() => ddb.insert(messages).values(value));

    const q = yield* messageByIdQuery(value.id);
    const stream = ZfxQuery.stream(z, q);
    const q2 = yield* messagesQuery();
    const stream2 = ZfxQuery.stream(z, q2);

    {
      const result = yield* waitForComplete(stream, (result) => result.value !== undefined);
      expect(result.value).toEqual(value);
    }

    {
      const result = yield* waitForComplete(stream2, (result) => result.value.length === 1);
      expect(result.value).toEqual([value]);
    }

    {
      const value2: Message = { id: nanoid(), body: "Hello, world!" };
      yield* Effect.promise(() => ddb.insert(messages).values(value2));

      const result = yield* waitForComplete(stream2, (result) => result.value.length === 2);
      expect(result.value).toEqual(expect.arrayContaining([value, value2]));
    }
  }),
  10000,
);

it.live(
  "transformArgsQuery should accept and passthrough encoded non-JSON args",
  Effect.fn(function* () {
    expectTypeOf<Parameters<typeof transformArgsQuery>>().toEqualTypeOf<[Date]>();

    const now = new Date();
    const query = yield* transformArgsQuery(now);
    const zero = yield* initZero;
    yield* Effect.promise(() => zero.run(query));

    expect(transformArgsQuerySpy).toHaveBeenCalledWith(now);
  }),
);

it.live(
  "Result.acceptPartialMode with 'acceptLocal' should work for singular queries",
  Effect.fn(function* () {
    const value: Message = { id: nanoid(), body: "hello world" };

    const z = yield* initZero;

    const q = yield* messageByIdQuery(value.id);
    const atom = Atom.make(ZfxQuery.stream(z, q), { initialValue: ZfxQuery.initialValue(q) }).pipe(
      Atom.map(ZfxResult.make),
      Atom.map(ZfxResult.acceptPartialMode("acceptLocal")),
    );

    yield* Effect.promise(() => ddb.insert(messages).values(value));

    {
      const changes = yield* successesUntil(atom, (row) => row?.body === value.body);

      expect(changes[changes.length - 1]).toEqual(expect.objectContaining({ _tag: "Success", value }));
    }

    const newBody = "hello world 2";
    const newValue: Message = { id: value.id, body: newBody };

    {
      // The update is made once the atom shows the current row, so it shows both. It can show the current row again
      // when the server confirms it.
      const changes = yield* successesUntil(
        atom,
        (row) => row?.body === newBody,
        Effect.promise(() => ddb.update(messages).set({ body: newBody }).where(eq(messages.id, value.id))),
      );

      expect(changes[0]).toEqual(expect.objectContaining({ _tag: "Success", value }));
      expect(changes[changes.length - 1]).toEqual(expect.objectContaining({ _tag: "Success", value: newValue }));
    }
  }, Effect.provide(AtomRegistry.layer)),
);

it.live(
  "Result.acceptPartialMode with 'acceptLocal' should work for plural queries",
  Effect.fn(function* () {
    const z = yield* initZero;

    const q = yield* messagesQuery();
    const atom = Atom.make(ZfxQuery.stream(z, q), { initialValue: ZfxQuery.initialValue(q) }).pipe(
      Atom.map(ZfxResult.make),
      Atom.map(ZfxResult.acceptPartialMode("acceptLocal")),
    );

    const values: Message[] = [
      { id: nanoid(), body: "hello world" },
      { id: nanoid(), body: "hello world 2" },
    ];
    yield* Effect.promise(() => ddb.insert(messages).values(values));

    {
      const changes = yield* successesUntil(atom, (rows) => rows.length === values.length);

      expect(changes[changes.length - 1]).toEqual(
        expect.objectContaining({ _tag: "Success", value: expect.arrayContaining(values) }),
      );
    }

    const newValue: Message = { id: nanoid(), body: "hello world 3" };

    {
      // The insert is made once the atom shows the current rows, so it shows both. It can show the current rows again
      // when the server confirms them.
      const changes = yield* successesUntil(
        atom,
        (rows) => rows.length === values.length + 1,
        Effect.promise(() => ddb.insert(messages).values(newValue)),
      );

      expect(changes[0]).toEqual(expect.objectContaining({ _tag: "Success", value: expect.arrayContaining(values) }));
      expect(changes[changes.length - 1]).toEqual(
        expect.objectContaining({ _tag: "Success", value: expect.arrayContaining([...values, newValue]) }),
      );
    }
  }, Effect.provide(AtomRegistry.layer)),
);

it.live(
  "Result.acceptPartialMode with 'waitForServer' should work for singular queries",
  Effect.fn(function* () {
    const value: Message = { id: nanoid(), body: "hello world" };

    const z = yield* initZero;

    const q = yield* messageByIdQuery(value.id);
    const atom = Atom.make(ZfxQuery.stream(z, q), { initialValue: ZfxQuery.initialValue(q) }).pipe(
      Atom.map(ZfxResult.make),
      Atom.map(ZfxResult.acceptPartialMode("waitForServer")),
    );

    yield* Effect.promise(() => ddb.insert(messages).values(value));
    yield* waitForSync(z, (rows) => rows.length === 1);

    {
      const changes = yield* successesUntil(atom, (row) => row?.body === value.body);

      expect(changes).toEqual([expect.objectContaining({ _tag: "Success", value })]);
    }

    const newBody = "hello world 2";
    const newValue: Message = { id: value.id, body: newBody };
    yield* Effect.promise(() => ddb.update(messages).set({ body: newBody }).where(eq(messages.id, value.id)));
    yield* waitForSync(z, (rows) => rows[0]?.body === newBody);

    {
      const changes = yield* successesUntil(atom, (row) => row?.body === newBody);

      expect(changes).toEqual([expect.objectContaining({ _tag: "Success", value: newValue })]);
    }
  }, Effect.provide(AtomRegistry.layer)),
);

it.live(
  "Result.acceptPartialMode with 'waitForServer' should work for plural queries",
  Effect.fn(function* () {
    const z = yield* initZero;

    const q = yield* messagesQuery();
    const atom = Atom.make(ZfxQuery.stream(z, q), { initialValue: ZfxQuery.initialValue(q) }).pipe(
      Atom.map(ZfxResult.make),
      Atom.map(ZfxResult.acceptPartialMode("waitForServer")),
    );

    const values: Message[] = [
      { id: nanoid(), body: "hello world" },
      { id: nanoid(), body: "hello world 2" },
    ];
    yield* Effect.promise(() => ddb.insert(messages).values(values));
    yield* waitForSync(z, (rows) => rows.length === values.length);

    {
      const changes = yield* successesUntil(atom, (rows) => rows.length === values.length);

      expect(changes).toEqual([expect.objectContaining({ _tag: "Success", value: expect.arrayContaining(values) })]);
    }

    const newValue: Message = { id: nanoid(), body: "hello world 3" };
    yield* Effect.promise(() => ddb.insert(messages).values(newValue));
    yield* waitForSync(z, (rows) => rows.length === values.length + 1);

    {
      const changes = yield* successesUntil(atom, (rows) => rows.length === values.length + 1);

      expect(changes).toEqual([
        expect.objectContaining({ _tag: "Success", value: expect.arrayContaining([...values, newValue]) }),
      ]);
    }
  }, Effect.provide(AtomRegistry.layer)),
);

it.live.each(["returnsSuccess", "returnsSuccessWithoutOverride"] as const)(
  "a mutator's success is what the server's transaction returned: %s",
  Effect.fn(function* (name) {
    const z = yield* initZero;

    const mutation = yield* ZfxClient.mutate(z, mutators[name](nanoid()));

    expect(yield* mutation.server).toEqual({ createdAt: DateTime.makeUnsafe("2027-01-02T12:00:00Z") });
  }),
);

it.live(
  "a transaction that returns something other than the mutator's success rolls back, without showing it to the client",
  Effect.fn(function* () {
    const z = yield* initZero;

    const mutation = yield* ZfxClient.mutate(z, mutators.returnsInvalidSuccess(nanoid()));

    const serverError = yield* Effect.flip(mutation.server);
    expect(serverError).toMatchObject({ _tag: "MutationError", type: "app", message: "Internal error" });
    expect(JSON.stringify(serverError)).not.toContain("secret");
    const exit = returnsInvalidSuccessExits.at(-1)!;
    expect(Exit.isFailure(exit) && Cause.squash(exit.cause)).toMatchObject({ _tag: "SuccessEncodeError" });
    expect(yield* Effect.promise(() => ddb.select().from(messages))).toEqual([]);
  }),
);

it.live(
  "a value the mutator doesn't declare isn't sent to the client",
  Effect.fn(function* () {
    const z = yield* initZero;

    const result = yield* Effect.promise(() => z.mutate(mutators.returnsUndeclaredValue(nanoid())).server);
    expect(result).toEqual({ type: "success" });
  }),
);

it.live(
  "a success the server didn't send fails only the server outcome, though the mutation is applied",
  Effect.fn(function* () {
    yield* initZero;

    // A newer client, whose mutator declares a success the server's doesn't.
    const newerMutators = ZfxMutator.registry(clientTransaction, {
      returnsUndeclaredValue: ZfxMutator.make({
        payload: Schema.String,
        success: Schema.String,
        mutator: (id) => insertMessage(id).pipe(Effect.as("sent")),
      }),
    });
    const z = yield* ZfxClient.make(newerMutators, {
      userID: null,
      server: "http://localhost:4848",
      mutateURL: "http://localhost:3000/push",
    });
    const id = nanoid();
    const mutation = yield* ZfxClient.mutate(z, newerMutators.returnsUndeclaredValue(id));

    yield* mutation.client;
    expect(yield* Effect.flip(mutation.server)).toMatchObject({
      _tag: "SuccessDecodeError",
      mutator: "returnsUndeclaredValue",
    });
    expect(yield* Effect.promise(() => ddb.select().from(messages))).toMatchObject([{ id }]);
  }),
);

it.live(
  "a declared error fails both outcomes as it is when the client mutator fails",
  Effect.fn(function* () {
    const z = yield* initZero;

    const mutation = yield* ZfxClient.mutate(z, mutators.clientYieldsDeclaredError(nanoid()));

    expect(yield* Effect.flip(mutation.client)).toEqual(messageLimitExceeded);
    expect(yield* Effect.flip(mutation.server)).toEqual(messageLimitExceeded);
  }),
);

it.live.each(["yieldsDeclaredError", "yieldsDeclaredErrorInsideTransaction"] as const)(
  "a declared error fails only the server outcome when the server mutator fails: %s",
  Effect.fn(function* (name) {
    const z = yield* initZero;

    const mutation = yield* ZfxClient.mutate(z, mutators[name](nanoid()));

    yield* mutation.client;
    expect(yield* Effect.flip(mutation.server)).toEqual(messageLimitExceeded);
    expect(yield* Effect.promise(() => ddb.select().from(messages))).toEqual([]);
  }),
);

it.live.each([
  "yieldsUndeclaredErrorInsideTransaction",
  "diesWithDeclaredError",
  "diesWithDeclaredErrorInsideTransaction",
] as const)(
  "an undeclared error or a defect stays a MutationError: %s",
  Effect.fn(function* (name) {
    const z = yield* initZero;

    const mutation = yield* ZfxClient.mutate(z, mutators[name](nanoid()));

    expect(yield* Effect.flip(mutation.server)).toMatchObject({ _tag: "MutationError", type: "app" });
  }),
);
