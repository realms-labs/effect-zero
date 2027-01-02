import {
  type ConnectionState,
  type MutatorResultDetails,
  type MutatorResultErrorDetails,
  type MutatorResultSuccessDetails,
  type ReadonlyJSONObject,
  type ReadonlyJSONValue,
  Zero,
  type ZeroOptions,
} from "@rocicorp/zero";
import * as Cause from "effect/Cause";
import * as Data from "effect/Data";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Fiber from "effect/Fiber";
import * as Fn from "effect/Function";
import type { NodeInspectSymbol } from "effect/Inspectable";
import * as Option from "effect/Option";
import * as Predicate from "effect/Predicate";
import * as Queue from "effect/Queue";
import * as Rec from "effect/Record";
import * as Schema from "effect/Schema";
import * as Scope from "effect/Scope";
import * as Stream from "effect/Stream";
import type * as Tracer from "effect/Tracer";
import type * as Unify from "effect/Unify";
import { type ContextSymbol, SchemaSymbol } from "./client-transaction.js";
import * as LogSink from "./internal/log-sink.js";
import * as Mutator from "./mutator.js";

type _NodeInspectSymbol = NodeInspectSymbol;
type _Unify = Unify.typeSymbol | Unify.unifySymbol | Unify.ignoreSymbol;

export type Options<TRegistry extends Mutator.AnyRegistry> = Omit<
  ZeroOptions<Mutator.ZeroSchemaOf<TRegistry>>,
  "schema" | "mutators" | "context"
>;

/**
 * Makes a Zero client that runs the registry's mutators with the services in scope here.
 * Run mutations with {@link mutate}.
 */
export const make = Effect.fn(function* <TRegistry extends Mutator.AnyRegistry>(
  mutators: TRegistry,
  options: Options<TRegistry>,
) {
  const context =
    yield* Effect.context<
      Exclude<Mutator.Requirements<TRegistry>, Mutator.Transaction<TRegistry>[typeof ContextSymbol]["Identifier"]>
    >();

  const zero = yield* Effect.acquireRelease(
    Effect.sync(
      () =>
        new Zero<Mutator.ZeroSchemaOf<TRegistry>>({
          // Zero's own logs (at its `logLevel`, "warn" by default) go through Effect's logger, unless `options` sets
          // a `logSink`.
          logSink: LogSink.make(context),
          ...options,
          schema: mutators[Mutator.RegistryTypeId].transaction[SchemaSymbol],
          mutators,
          // The mutators run with these services.
          context,
        }),
    ),
    (zero) => Effect.promise(() => zero.close()),
  );

  // The client's connection states, starting with the current one.
  const connectionStates = Stream.callback<ConnectionState>((queue) =>
    Effect.acquireRelease(
      Effect.sync(() => {
        // `subscribe` doesn't replay the current state.
        Queue.offerUnsafe(queue, zero.connection.state.current);
        return zero.connection.state.subscribe((state) => Queue.offerUnsafe(queue, state));
      }),
      (unsubscribe) => Effect.sync(unsubscribe),
    ),
  );

  // Spans the client's startup, loading its local store (`initializing`) and connecting to zero-cache (`connecting`),
  // until its first state after those: `connected`, or whichever state ended the attempt. A child span covers loading
  // the local store, which depends on the device and how much is stored rather than on the network.
  yield* Effect.gen(function* () {
    yield* connectionStates.pipe(
      Stream.filter((state) => state.name !== "initializing"),
      Stream.take(1),
      Stream.runForEach((state) => Effect.annotateCurrentSpan(connectionAttributes(state))),
      Effect.withSpan("zero.client.initialize", { attributes: { "zero.clientID": zero.clientID } }),
    );
    yield* connectionStates.pipe(
      Stream.filter((state) => state.name !== "initializing" && state.name !== "connecting"),
      Stream.take(1),
      Stream.runForEach((state) => Effect.annotateCurrentSpan(connectionAttributes(state))),
    );
  }).pipe(
    Effect.withSpan("zero.client.connect", { attributes: { "zero.clientID": zero.clientID } }),
    Effect.forkScoped({ startImmediately: true }),
  );

  return zero;
});

/** A connection state as span attributes. */
const connectionAttributes = (state: ConnectionState) => ({
  "zero.connection.state": state.name,
  ...Rec.getSomes({
    "zero.connection.reason": Option.fromNullishOr(
      Predicate.hasProperty(state, "reason") ? state.reason : undefined,
    ).pipe(Option.map((reason) => (Predicate.isString(reason) ? reason : reason.type))),
  }),
});

/** A mutation sent with {@link mutate}. Its client and server outcomes settle independently. */
export interface Mutation<Success = void, Error = never> {
  /** Completes once the mutation is applied locally; fails if Zero or the client mutator rejected it. */
  readonly client: Effect.Effect<void, Error | MutationError>;
  /** Completes with the mutator's `success` once the server applied the mutation; fails if it was rejected anywhere. */
  readonly server: Effect.Effect<Success, Error | MutationError | SuccessDecodeErrorOf<Success>>;
}

/** Only a mutator that declares a `success` can fail to decode it: `Schema.Void` accepts anything. */
// biome-ignore lint/suspicious/noConfusingVoidType: `void` means no `success` is declared
type SuccessDecodeErrorOf<Success> = [Success] extends [void] ? never : SuccessDecodeError;

/**
 * Sends a mutation with `zero.mutate(request)` and traces it. Awaiting `client` or `server` is optional; both
 * outcomes are always recorded on the `zero.mutation` span, as the `zero.mutation.client` and
 * `zero.mutation.server` child spans.
 */
export const mutate = Effect.fn(function* <Type, Success, Error>(
  // biome-ignore lint/suspicious/noExplicitAny: any Zero instance made with `make`
  zero: Zero<any, any, any>,
  request: Mutator.MutateRequest<Type, Success, Error>,
) {
  const { mutatorName: mutator, success: successSchema, error: errorSchema } = request.mutator;
  // The span outlives this call: it ends when this scope closes, once both outcomes are known.
  const scope = yield* Scope.make();
  const span = yield* Effect.makeSpanScoped("zero.mutation", {
    attributes: {
      "zero.mutator": mutator,
      "zero.clientID": zero.clientID,
      ...connectionAttributes(zero.connection.state.current),
    },
  }).pipe(Scope.provide(scope));

  const result = yield* Effect.sync(() => zero.mutate(request)).pipe(
    Effect.onError((cause) => Scope.close(scope, Exit.failCause(cause))),
  );

  const client = yield* Effect.promise(() => result.client).pipe(
    Effect.filterOrElse(isApplied, (details) => new MutationError({ mutator, origin: "client", ...details.error })),
    Effect.asVoid,
    traceOutcome({ origin: "client", parent: span, mutator }),
    Effect.forkDetach,
  );
  const server = yield* Effect.promise(() => result.server).pipe(
    Effect.filterOrElse(
      isApplied,
      Effect.fnUntraced(function* (details) {
        // A write the client rejected is never pushed; Zero reports the client's error for the server too.
        const origin = Exit.isFailure(yield* Fiber.await(client)) ? "client" : "server";
        return yield* new MutationError({ mutator, origin, ...details.error });
      }),
    ),
    Effect.map(({ data }) => data),
    traceOutcome({ origin: "server", parent: span, mutator }),
    Effect.forkDetach,
  );

  yield* Effect.gen(function* () {
    span.attribute("zero.clientGroupID", yield* Effect.promise(() => zero.clientGroupID));
    const clientExit = yield* Fiber.await(client);
    const serverExit = yield* Fiber.await(server);
    yield* Scope.close(scope, Exit.isFailure(clientExit) ? clientExit : Exit.asVoid(serverExit));
  }).pipe(Effect.forkDetach);

  // Joining a fiber never re-runs it, so either outcome can be awaited any number of times.
  return {
    client: Fiber.join(client).pipe(Effect.mapError((error) => decodeDeclaredError(errorSchema, error))),
    server: Fiber.join(server).pipe(
      Effect.mapError((error) => decodeDeclaredError(errorSchema, error)),
      Effect.flatMap((data) =>
        Schema.decodeEffect(successSchema)(data).pipe(
          Effect.mapError(
            (error) => new SuccessDecodeError({ mutator, cause: Cause.fail(error) }) as SuccessDecodeErrorOf<Success>,
          ),
        ),
      ),
    ),
  };
});

/** The mutator's declared error if `mutationError` carries it, or else `mutationError` itself. */
const decodeDeclaredError = <Error>(
  errorSchema: Schema.Codec<Error, ReadonlyJSONObject>,
  mutationError: MutationError,
) =>
  Option.fromUndefinedOr(mutationError.details).pipe(
    Option.flatMap(Schema.decodeUnknownOption(errorSchema)),
    Option.getOrElse(() => mutationError),
  );

const isApplied = (details: MutatorResultDetails): details is MutatorResultSuccessDetails => details.type === "success";

/** Runs a mutation's outcome in its `zero.mutation.client` or `zero.mutation.server` span. */
const traceOutcome: {
  (options: TraceOutcomeOptions): <A>(self: Effect.Effect<A, MutationError>) => Effect.Effect<A, MutationError>;
  <A>(self: Effect.Effect<A, MutationError>, options: TraceOutcomeOptions): Effect.Effect<A, MutationError>;
} = Fn.dual(2, <A>(self: Effect.Effect<A, MutationError>, { origin, parent, mutator }: TraceOutcomeOptions) =>
  self.pipe(
    Effect.tapError((error) =>
      Effect.annotateCurrentSpan({
        "zero.mutation.error.type": error.type,
        "zero.mutation.error.origin": error.origin,
      }),
    ),
    Effect.withSpan(`zero.mutation.${origin}`, { parent, attributes: { "zero.mutator": mutator } }),
  ),
);

interface TraceOutcomeOptions {
  readonly origin: "client" | "server";
  readonly parent: Tracer.Span;
  readonly mutator: string;
}

/**
 * Zero rejected a mutation, with Zero's own error details: `type` is `"zero"` when Zero itself refused it
 * (e.g. offline), and `"app"` when a mutator failed with an error it doesn't declare. `origin` is where it failed.
 */
export class MutationError extends Data.TaggedError("MutationError")<{
  readonly mutator: string;
  readonly origin: "client" | "server";
  readonly type: MutatorResultErrorDetails["error"]["type"];
  readonly message: string;
  readonly details?: ReadonlyJSONValue | undefined;
}> {}

/**
 * The server handled a mutation, but the client has no `success` it can decode. Zero can lose the result when it
 * reconnects, or the two run different versions.
 */
export class SuccessDecodeError extends Data.TaggedError("SuccessDecodeError")<{
  readonly mutator: string;
  readonly cause: Cause.Cause<Schema.SchemaError>;
}> {}
