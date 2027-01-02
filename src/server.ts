import type {
  ReadonlyJSONValue,
  Schema as ZeroSchema,
  ServerTransaction as ZeroServerTransaction,
} from "@rocicorp/zero";
import { handleMutateRequest, handleQueryRequest, OutOfOrderMutation } from "@rocicorp/zero/server";
import * as Arr from "effect/Array";
import * as Cause from "effect/Cause";
import * as Data from "effect/Data";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import type { NodeInspectSymbol } from "effect/Inspectable";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Predicate from "effect/Predicate";
import * as Rec from "effect/Record";
import * as Ref from "effect/Ref";
import * as Schema from "effect/Schema";
import * as Str from "effect/String";
import type * as Unify from "effect/Unify";
import { makeApplicationError } from "./internal/application-error.js";
import * as LogSink from "./internal/log-sink.js";
import { TransactCallbackNotInvokedError, TransactCommitError, TransactInternalError } from "./internal/server.js";
import * as ServerSynchronizationContext from "./internal/server-synchronization-context.js";
import type * as Mutator from "./mutator.js";
import { type MakeQueryResult, QueryNameSymbol, RunQuerySymbol } from "./query.js";
import type * as ServerTransaction from "./server-transaction.js";
import { DatabaseSymbol, ServerTransactionCallbackSymbol } from "./server-transaction.js";
import type { TransformRequestMessage } from "./types/custom-queries.js";
import type { MutateParams } from "./types/mutate-server.js";
import type { Mutation } from "./types/mutation.js";
import type { PushBody } from "./types/push.js";

// Updated to:
// https://github.com/rocicorp/mono/blob/c22b300d15435712a4c5e61313645881942f1d3a/packages/zero-server/src/process-mutations.ts

type _NodeInspectSymbol = NodeInspectSymbol;
type _Unify = Unify.typeSymbol | Unify.unifySymbol | Unify.ignoreSymbol;

// The userId type, pulled from the upstream handlers. We read it off the response type rather than
// `Parameters<...>[0]` because the handlers are overloaded (so `Parameters` resolves to the wrong
// overload) and their argument type isn't exported.
type MutateUserId = Extract<Awaited<ReturnType<typeof handleMutateRequest>>, { kind: "MutateResponse" }>["userID"];
type QueryUserId = Extract<Awaited<ReturnType<typeof handleQueryRequest>>, { kind: "QueryResponse" }>["userID"];

/**
 * Handles Zero's push endpoint, running each mutation's server implementation: its override from
 * `ZfxMutator.server`, or else its shared body in a server transaction. Zero's logs for the push go through Effect's
 * logger.
 *
 * `userId` is the authenticated user's ID, or `null` or `undefined` for a logged-out client. zero-cache refuses the
 * connection when it doesn't match the user ID the client connected with.
 */
export const handleMutate = Effect.fn(function* <
  TSchema extends ZeroSchema,
  TTransaction,
  TMutators extends Mutator.AnyServerMutators,
>({
  transaction,
  mutators,
  query,
  body,
  userId,
}: {
  transaction: ServerTransaction.Context<TSchema, TTransaction>;
  mutators: TMutators;
  query: MutateParams;
  body: PushBody;
  userId: MutateUserId;
}) {
  const ctx =
    yield* Effect.context<
      Exclude<
        Mutator.ServerRequirements<TMutators>,
        | (typeof transaction)[typeof ServerTransactionCallbackSymbol]["Identifier"]
        | ServerSynchronizationContext.ServerSynchronizationContext
      >
    >();

  return yield* Effect.tryPromise({
    try: () =>
      handleMutateRequest({
        dbProvider: transaction[DatabaseSymbol],
        handler: (transact_, mutation) => {
          const mutator = getNodeByName(mutators.registry, mutation.name).pipe(
            Option.filter(
              (u): u is MutatorWithoutServices => Predicate.isFunction(u) && Predicate.hasProperty(u, "mutatorName"),
            ),
          );
          const { success: successSchema, error: errorSchema } = Option.getOrElse(mutator, () => ({
            success: Schema.Void,
            error: Schema.Never,
          }));
          return Effect.gen(function* () {
            const response = yield* Deferred.make<Awaited<ReturnType<typeof transact_>>>();

            const transact = Effect.fn(function* <A, E, R>(
              fn: (transaction: ZeroServerTransaction<TSchema, TTransaction>) => Effect.Effect<A, E, R>,
            ) {
              const innerCtx = yield* Effect.context<R>();
              // How the latest run of `fn` ended. Zero runs it again while a `tx.retryOn` predicate asks it to, so
              // only the last run's exit is the mutation's.
              const lastExit = yield* Ref.make(Option.none<Exit.Exit<A, E>>());

              const value = yield* Effect.tryPromise({
                try: (signal) =>
                  transact_((transaction) =>
                    fn(transaction).pipe(
                      Effect.flatMap((success) =>
                        Schema.encodeUnknownEffect(successSchema)(success).pipe(
                          Effect.catchTag("SchemaError", (e) =>
                            Effect.die(new SuccessEncodeError({ cause: Cause.fail(e) })),
                          ),
                          Effect.map((data) => ({ success, data })),
                        ),
                      ),
                      Effect.onExit((exit) => Ref.set(lastExit, Option.some(Exit.map(exit, ({ success }) => success)))),
                      Effect.map(({ data }) => data),
                      Effect.catchCause((cause) => Effect.die(makeApplicationError(cause, errorSchema))),
                      (effect) => Effect.runPromiseWith(innerCtx)(effect, { signal }),
                    ),
                  ),
                catch: (error) => new TransactInternalError({ cause: Cause.fail(error) }),
              });
              yield* Deferred.succeed(response, value);

              const exit = yield* Ref.get(lastExit).pipe(
                Effect.flatMap(Effect.fromOption(() => new TransactCallbackNotInvokedError())),
              );
              // The last run succeeded but Zero recorded an error anyway: the database failed the transaction after
              // the mutator was done with it, e.g. at `COMMIT`, and no retry was asked for or the retries ran out.
              if (Exit.isSuccess(exit) && "error" in value.result) {
                return yield* new TransactCommitError(value.result);
              }
              return yield* exit;
            }, ServerSynchronizationContext.guard);

            const exit: Exit.Exit<unknown, unknown> = yield* runMutation(
              mutator,
              mutators.overrides,
              transaction,
              mutation,
            ).pipe(
              ServerSynchronizationContext.finalize,
              Effect.provide([
                Layer.succeed(transaction[ServerTransactionCallbackSymbol], { transact }),
                ServerSynchronizationContext.layer,
              ]),
              Effect.withSpan("zero.mutation.handle", {
                attributes: {
                  "zero.mutator": mutation.name,
                  "zero.clientID": mutation.clientID,
                  "zero.mutationID": mutation.id,
                },
              }),
              Effect.exit,
            );

            return yield* Deferred.poll(response).pipe(
              Effect.flatMap(Effect.fromOption),
              Effect.catchTag("NoSuchElementError", () =>
                Effect.failCause(Exit.isFailure(exit) ? exit.cause : Cause.empty),
              ),
              Effect.flatten,
            );
          }).pipe(
            Effect.catchCause((handlerCause) => {
              const cause = handlerCause.pipe(Cause.squash, (e) =>
                TransactInternalError.is(e) ? e.cause : handlerCause,
              );
              const error = Cause.squash(cause);
              // Split out-of-order mutations from application errors, as `handleMutateRequest` expects.
              return Effect.fail(
                error instanceof OutOfOrderMutation ? error : makeApplicationError(cause, errorSchema),
              );
            }),
            Effect.provide(ctx),
            Effect.runPromise,
          );
        },
        query,
        body: body as ReadonlyJSONValue,
        userID: userId,
        logSink: LogSink.make(ctx),
      }),
    catch: (e) => new HandleMutateError({ cause: Cause.fail(e) }),
  });
});

/**
 * What a tree holds under a mutation's name. Like upstream, names are split on "." or "|" (the separator of Zero's
 * legacy custom mutators), at any depth.
 */
const getNodeByName = (tree: unknown, name: string) =>
  Arr.reduce(Str.split(name, /[.|]/), Option.some(tree), (node, key) =>
    // Only an object has keys to walk into; the callers make sure the walk ended at a mutator.
    node.pipe(Option.filter(Predicate.isObject), Option.flatMap(Rec.get(key))),
  );

/** A registered mutator, without the services it requires: `handleMutate` already requires every implementation's. */
type MutatorWithoutServices = Mutator.Mutator<unknown, unknown, unknown, unknown, never, never, unknown, unknown>;

/** Runs a mutation: its override if it has one, or else its shared body in a server transaction. */
const runMutation = Effect.fn(function* <TSchema extends ZeroSchema, TTransaction>(
  registeredMutator: Option.Option<MutatorWithoutServices>,
  overrides: unknown,
  transaction: ServerTransaction.Context<TSchema, TTransaction>,
  mutation: Mutation,
) {
  const mutator = yield* registeredMutator.pipe(
    Effect.fromOption(() => new MutatorNotFoundError({ name: mutation.name })),
  );

  const args = yield* Schema.decodeUnknownEffect(mutator.payload)(mutation.args[0]).pipe(
    Effect.catchTag("SchemaError", (e) => Effect.fail(new ServerArgsParseError({ cause: Cause.fail(e) }))),
  );

  return yield* getNodeByName(overrides, mutation.name).pipe(
    Option.filter((u): u is (args: unknown) => Effect.Effect<unknown, unknown> => Predicate.isFunction(u)),
    Option.match({
      onNone: () => transaction.execute(mutator.mutator(args)),
      onSome: (run) => run(args),
    }),
  );
});

class MutatorNotFoundError extends Data.TaggedError("MutatorNotFoundError")<{
  readonly name: string;
}> {
  override get message() {
    return `Mutator not found: ${this.name}`;
  }
}

class ServerArgsParseError extends Data.TaggedError("ServerArgsParseError")<{
  readonly cause: Cause.Cause<unknown>;
}> {}

/**
 * A mutator's transaction returned something its `success` can't encode. The message reaches the client, so it leaves
 * out the value, which the cause can hold.
 */
class SuccessEncodeError extends Data.TaggedError("SuccessEncodeError")<{
  readonly cause: Cause.Cause<unknown>;
}> {
  override get message() {
    return "Internal error";
  }
}

class HandleMutateError extends Data.TaggedError("HandleMutateError")<{ readonly cause: Cause.Cause<unknown> }> {}

/**
 * Handles Zero's query endpoint, turning each named query into its ZQL.
 *
 * `userId` is the authenticated user's ID, or `null` or `undefined` for a logged-out client; see {@link handleMutate}.
 */
export const handleQuery = Effect.fn(function* <E, R1, R2>({
  queries,
  schema,
  body,
  userId,
}: {
  queries: MakeQueryResult<E, R1, R2>[];
  schema: ZeroSchema;
  body: TransformRequestMessage;
  userId: QueryUserId;
}) {
  const ctx = yield* Effect.context<R1 | R2>();
  return yield* Effect.tryPromise({
    try: () =>
      handleQueryRequest({
        handler: (name, args) =>
          Arr.findFirst(queries, (q) => q[QueryNameSymbol] === name).pipe(
            Effect.fromOption(() => new QueryNotFound({ name })),
            Effect.flatMap((query) => query[RunQuerySymbol]({ _tag: "Encoded", args })),
            Effect.runSyncWith(ctx),
          ),
        schema,
        // `query` params are unused by the query endpoint at runtime but required by the options type.
        query: {},
        body: body as ReadonlyJSONValue,
        userID: userId,
      }),
    catch: (e) => new HandleQueryError({ cause: Cause.fail(e) }),
  });
});

class QueryNotFound extends Data.TaggedError("QueryNotFound")<{ name: string }> {
  override get message() {
    return `Query not found: ${this.name}`;
  }
}

class HandleQueryError extends Data.TaggedError("HandleQueryError")<{ cause: Cause.Cause<unknown> }> {}
