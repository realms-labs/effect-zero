import type {
  AnyMutatorRegistry,
  ReadonlyJSONObject,
  ReadonlyJSONValue,
  MutateRequest as ZeroMutateRequest,
  Schema as ZeroSchema,
  Transaction as ZeroTransaction,
} from "@rocicorp/zero";
import * as Cause from "effect/Cause";
import * as Context from "effect/Context";
import * as Data from "effect/Data";
import * as Effect from "effect/Effect";
import type { NodeInspectSymbol } from "effect/Inspectable";
import * as Predicate from "effect/Predicate";
import * as Rec from "effect/Record";
import * as Schema from "effect/Schema";
import type * as Unify from "effect/Unify";
import type * as ClientTransaction from "./client-transaction.js";
import { ContextSymbol } from "./client-transaction.js";
import { makeApplicationError } from "./internal/application-error.js";
import { prefixId } from "./internal/utils.js";

type _NodeInspectSymbol = NodeInspectSymbol;
type _Unify = Unify.typeSymbol | Unify.unifySymbol | Unify.ignoreSymbol;

export const RegistryTypeId = Symbol.for(prefixId("MutatorRegistry"));

/**
 * A mutator that isn't part of a registry yet, made with {@link make}. Like `defineMutator`, it gets its name
 * from its path in the {@link registry}. `A` is what its body returns, `R` the services its body requires, `RD`
 * the services decoding its payload requires, and `Success` and `Error` what its result carries to the client.
 */
export interface Definition<Type, Encoded, A, E, R, RD = never, Success = void, Error = never> {
  readonly payload: Schema.Codec<Type, Encoded, RD>;
  // biome-ignore lint/suspicious/noConfusingVoidType: necessary to allow Schema.Void
  readonly success: Schema.Codec<Success, ReadonlyJSONValue | void>;
  readonly error: Schema.Codec<Error, ReadonlyJSONObject>;
  readonly mutator: (args: Type) => Effect.Effect<A, E, R>;
}

// biome-ignore lint/suspicious/noExplicitAny: upper bound to allow everything
export type AnyDefinition = Definition<any, any, any, any, any, any, any, any>;

export type Definitions = { readonly [key: string]: AnyDefinition | Definitions };

/**
 * A registered mutator. Calling it encodes `args` and returns a request for `ZfxClient.mutate(zero, request)`, or
 * for Zero's own `zero.mutate(request)`. It is also a Zero `Mutator`, so the registry can be passed to Zero.
 */
export interface Mutator<Type, Encoded, A, E, R, RD = never, Success = void, Error = never>
  extends Definition<Type, Encoded, A, E, R, RD, Success, Error> {
  (args: Type): MutateRequest<Type, Success, Error>;
  readonly mutatorName: string;
  /** Runs the mutator for Zero, which calls it with the transaction and the `context` from `ZfxClient.make`. */
  readonly fn: (options: {
    readonly args: unknown;
    readonly ctx: unknown;
    readonly tx: ZeroTransaction<ZeroSchema>;
  }) => Promise<void>;
  readonly "~": "Mutator";
}

// biome-ignore lint/suspicious/noExplicitAny: upper bound to allow everything
export type AnyMutator = Mutator<any, any, any, any, any, any, any, any>;

/** A request to run a mutator, for `ZfxClient.mutate` or Zero's own `zero.mutate`. */
// biome-ignore lint/suspicious/noExplicitAny: compatible with any Zero instance's `zero.mutate`
export type MutateRequest<Type, Success = void, Error = never> = ZeroMutateRequest<any, any, any, any> & {
  // biome-ignore lint/suspicious/noExplicitAny: the encoded args, what the body returns and fails with, and services don't matter
  readonly mutator: Mutator<Type, any, any, any, any, any, Success, Error>;
};

type Tree<D> = {
  readonly [K in keyof D]: D[K] extends Definition<
    infer Type,
    infer Encoded,
    infer A,
    infer E,
    infer R,
    infer RD,
    infer Success,
    infer Error
  >
    ? Mutator<Type, Encoded, A, E, R, RD, Success, Error>
    : Tree<D[K]>;
};

/** A tree of registered mutators, made with {@link registry}. Pass it to `ZfxClient.make` and the server. */
export type Registry<D extends Definitions, TTransaction extends AnyClientTransaction> = Tree<D> & {
  readonly "~": AnyMutatorRegistry["~"];
  readonly [RegistryTypeId]: { readonly transaction: TTransaction };
};

// biome-ignore lint/suspicious/noExplicitAny: upper bound to allow everything
export type AnyRegistry = Registry<any, AnyClientTransaction>;

// biome-ignore lint/suspicious/noExplicitAny: any client transaction
type AnyClientTransaction = ClientTransaction.Context<any>;

type Keys<T> = Exclude<Extract<keyof T, string>, "~">;

/** The services a registry's mutators require: their bodies' and their payloads'. */
// biome-ignore lint/suspicious/noExplicitAny: matches any mutator
export type Requirements<T> = T extends Mutator<any, any, any, any, infer R, infer RD, any, any>
  ? R | RD
  : { [K in Keys<T>]: Requirements<T[K]> }[Keys<T>];

/** The client transaction a registry's mutators run in. */
export type Transaction<T extends AnyRegistry> = T[typeof RegistryTypeId]["transaction"];

/** The Zero schema a registry's mutators run against. */
export type ZeroSchemaOf<T extends AnyRegistry> = Transaction<T> extends ClientTransaction.Context<infer S> ? S : never;

/** What a mutator's body or override returns: its `success`, or anything if it declares none. */
// biome-ignore lint/suspicious/noConfusingVoidType: `void` means no `success` is declared
type Return<Success> = [Success] extends [void] ? unknown : Success;

/**
 * Defines a mutator. Its `payload` codec decodes the args on both the client and the server; it must encode without
 * services, since calling a registered mutator encodes its args synchronously.
 *
 * - `success` is what `mutation.server` succeeds with: the value the server's transaction returned. Nothing by default.
 * - `error` is an error the mutator can fail with. `mutation.client` and `mutation.server` fail with it as it is, and
 *   with a `MutationError` for any other failure. It encodes to an object, since Zero drops details like `""` or `0`.
 */
export const make = <
  Type,
  Encoded,
  RD = never,
  Success = void,
  Error = never,
  A extends Return<Success> = Return<Success>,
  E = never,
  R = never,
>(options: {
  readonly payload: Schema.Codec<Type, Encoded, RD, never>;
  // biome-ignore lint/suspicious/noConfusingVoidType: necessary to allow Schema.Void
  readonly success?: Schema.Codec<Success, ReadonlyJSONValue | void>;
  readonly error?: Schema.Codec<Error, ReadonlyJSONObject>;
  readonly mutator: (args: NoInfer<Type>) => Effect.Effect<A, E, R>;
}): Definition<Type, Encoded, A, E, R, RD, NoInfer<Success>, NoInfer<Error>> =>
  // `NoInfer` stops a registry's bound, which is all `any`, from being inferred for an omitted `success` or `error`.
  // The cast is for their defaults: omitted, `Success` is `void` and `Error` is `never`.
  ({ ...options, success: options.success ?? Schema.Void, error: options.error ?? Schema.Never }) as Definition<
    Type,
    Encoded,
    A,
    E,
    R,
    RD,
    Success,
    Error
  >;

/**
 * Registers mutators under their path, like Zero's `defineMutators`: `{ todo: { create } }` registers
 * `"todo.create"`. The result is also a Zero mutator registry, so it can be passed to `new Zero({ mutators })`.
 */
export const registry = <TTransaction extends AnyClientTransaction, const D extends Definitions>(
  transaction: TTransaction,
  definitions: D,
): Registry<D, TTransaction> => {
  const register = (definitions: Definitions, path: ReadonlyArray<string>): Record<string, unknown> =>
    Rec.map(definitions, (value, key) =>
      isDefinition(value) ? makeMutator(transaction, [...path, key].join("."), value) : register(value, [...path, key]),
    );

  // The registry's shape is only known from `D`.
  return Object.assign(register(definitions, []), {
    "~": "MutatorRegistry",
    [RegistryTypeId]: { transaction },
  }) as unknown as Registry<D, TTransaction>;
};

const isDefinition = (u: unknown): u is AnyDefinition =>
  Predicate.hasProperty(u, "payload") && Schema.isSchema(u.payload);

const makeMutator = <Type, Encoded, A, E, R, RD, Success, Error>(
  transaction: AnyClientTransaction,
  name: string,
  definition: Definition<Type, Encoded, A, E, R, RD, Success, Error>,
): Mutator<Type, Encoded, A, E, R, RD, Success, Error> => {
  const run = (args: unknown, tx: ZeroTransaction<ZeroSchema>) =>
    Schema.decodeUnknownEffect(definition.payload)(args).pipe(
      Effect.catchTag("SchemaError", (error) => new ClientArgsParseError({ cause: Cause.fail(error) })),
      Effect.flatMap(definition.mutator),
      Effect.withSpan("zero.mutator", {
        attributes: {
          "zero.mutator": name,
          "zero.clientID": tx.clientID,
          "zero.mutationID": tx.mutationID,
          "zero.mutation.reason": tx.reason,
        },
      }),
      Effect.provideService(transaction[ContextSymbol], tx),
      // Any other error is left to Zero, which puts its name in the details.
      Effect.catchIf(Schema.is(definition.error), (error) =>
        Effect.fail(makeApplicationError(Cause.fail(error), definition.error)),
      ),
      Effect.asVoid,
    );

  const mutator: Mutator<Type, Encoded, A, E, R, RD, Success, Error> = Object.assign(
    (args: Type) =>
      // A Zero `MutateRequest`, whose brand only exists at the type level.
      ({ mutator, args: Schema.encodeSync(definition.payload)(args), "~": "MutateRequest" }) as MutateRequest<
        Type,
        Success,
        Error
      >,
    {
      ...definition,
      mutatorName: name,
      "~": "Mutator" as const,
      fn: ({
        args,
        ctx,
        tx,
      }: {
        readonly args: unknown;
        readonly ctx: unknown;
        readonly tx: ZeroTransaction<ZeroSchema>;
      }) =>
        Context.isContext(ctx)
          ? // `ZfxClient.make` passes the services it captured, which cover every mutator's requirements.
            run(args, tx).pipe(Effect.runPromiseWith(ctx as Context.Context<R | RD>))
          : Promise.reject(new MutatorContextNotFound({ mutator: name })),
    },
  );
  return mutator;
};

type Overrides<T> = {
  readonly [K in Keys<T>]?: T[K] extends Mutator<
    infer Type,
    infer _Encoded,
    infer _A,
    infer _E,
    infer _R,
    infer _RD,
    infer Success,
    infer _Error
  >
    ? // biome-ignore lint/suspicious/noExplicitAny: any server implementation
      (args: Type) => Effect.Effect<Return<Success>, any, any>
    : Overrides<T[K]>;
};

/** The server's view of a registry, made with {@link server}. */
export interface ServerMutators<TRegistry extends AnyRegistry, O> {
  readonly registry: TRegistry;
  readonly overrides: O;
}

export type AnyServerMutators = ServerMutators<AnyRegistry, unknown>;

/**
 * The registry's mutators as the server runs them, for `ZfxServer.handleMutate`. `overrides` replaces some mutators'
 * bodies, like Zero's `defineMutators(base, overrides)`; every other mutator runs its shared body in a server
 * transaction, so pass `{}` if nothing differs. An override runs outside the transaction, so it can do work before
 * and after `serverTransaction.execute`, e.g. `registry.todo.create.mutator(args).pipe(serverTransaction.execute)`.
 *
 * Zero saves a mutation's result in its transaction, so a mutator's `success` is what the effect given to `execute`
 * returns. Changing it afterwards doesn't reach the client.
 */
export const server = <TRegistry extends AnyRegistry, const O extends Overrides<TRegistry>>(
  registry: TRegistry,
  overrides: O,
): ServerMutators<TRegistry, O> => ({ registry, overrides });

// biome-ignore lint/suspicious/noExplicitAny: matches any mutator
type PayloadRequirements<T> = T extends Mutator<any, any, any, any, any, infer RD, any, any> ? RD : never;

type ServerTreeRequirements<T, O, ClientTransactionId> = {
  [K in Keys<T>]: T[K] extends AnyMutator
    ? K extends keyof O
      ? O[K] extends (args: never) => Effect.Effect<infer _A, infer _E, infer R>
        ? R | PayloadRequirements<T[K]>
        : never
      : Exclude<Requirements<T[K]>, ClientTransactionId>
    : ServerTreeRequirements<T[K], K extends keyof O ? O[K] : unknown, ClientTransactionId>;
}[Keys<T>];

/**
 * The services the server needs to run these mutators. Mutators that aren't overridden run in a server transaction,
 * which provides their client transaction. Every mutator's payload is decoded on the server, overridden or not.
 */
export type ServerRequirements<T extends AnyServerMutators> = T extends ServerMutators<infer TRegistry, infer O>
  ? ServerTreeRequirements<TRegistry, O, Transaction<TRegistry>[typeof ContextSymbol]["Identifier"]>
  : never;

export class ClientArgsParseError extends Data.TaggedError("ClientArgsParseError")<{
  readonly cause: Cause.Cause<unknown>;
}> {
  override get message() {
    const error = Cause.squash(this.cause);
    return Predicate.isError(error) && !Schema.isSchemaError(error) ? error.message : "Internal error";
  }
}

/** A mutator ran on a Zero instance that wasn't made with `ZfxClient.make`. */
export class MutatorContextNotFound extends Data.TaggedError("MutatorContextNotFound")<{
  readonly mutator: string;
}> {}
