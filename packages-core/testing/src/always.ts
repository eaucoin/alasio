/** What is so of every value of a kind, and not only of those a test thought of. */
import { Arbitrary, Data, Effect, Predicate, type Schema } from "effect";

/** A value was found of which it is not so: the smallest, and how to come by it again. */
export class NotAlways extends Data.TaggedError("NotAlways")<{
  readonly found: string;
}> {
  override get message(): string {
    return this.found;
  }
}

/**
 * Runs `body` with values of `schema`, more and larger ones in turn, which fails where it does
 * with any, as with an `expect`. Each run is the body's first: what it changes, it made itself.
 */
export const always = <S extends Schema.Constraint, E, R>(
  schema: S,
  body: (value: S["Type"]) => Effect.Effect<void, E, R>,
  options: Arbitrary.CheckOptions = {},
): Effect.Effect<void, NotAlways, R> =>
  Arbitrary.checkEffect(
    Arbitrary.schema(schema),
    (value) =>
      Effect.suspend(() => body(value)).pipe(
        Effect.as(true),
        // What `expect` throws is a defect, which is not made smaller, unless it is a failure.
        Effect.catchDefect((defect) => Effect.fail(defect)),
      ),
    options,
  ).pipe(
    Effect.flatMap((result) =>
      Predicate.isTagged(result, "Passed")
        ? Effect.void
        : new NotAlways({
            found: Arbitrary.formatCheckFailure(result) ?? "not always so",
          }),
    ),
  );
