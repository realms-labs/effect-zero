import { ApplicationError, type ReadonlyJSONObject } from "@rocicorp/zero";
import * as Cause from "effect/Cause";
import * as Option from "effect/Option";
import * as Predicate from "effect/Predicate";
import * as Schema from "effect/Schema";

/** Zero's error for a mutator's failure. If it's the mutator's `error`, Zero carries it to the client in `details`. */
export const makeApplicationError = (
  cause: Cause.Cause<unknown>,
  errorSchema: Schema.Codec<unknown, ReadonlyJSONObject>,
) => {
  const error = Cause.squash(cause);
  return new ApplicationError(Predicate.isError(error) ? error.message : "Internal error", {
    cause: error,
    // A defect isn't the mutator's `error`, even if it matches the codec.
    details: Cause.findErrorOption(cause).pipe(
      Option.flatMap(Schema.encodeUnknownOption(errorSchema)),
      Option.getOrUndefined,
    ),
  });
};
