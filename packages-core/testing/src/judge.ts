/**
 * What a test is held to besides what it expects: to end within its time, and to leave nothing
 * running.
 */
import { Data, Effect, type FileSystem, Result, type Scope } from "effect";

import { started } from "./machine.ts";

/** The longest a test may take that does not say it is slow. */
export const QUICK_MILLIS = 100;

/** How often a test may take longer before it is held to be slow, as any may once on a busy machine. */
const ATTEMPTS = 3;

/** A test took too long, each time it was run. */
export class TookTooLong extends Data.TaggedError("TookTooLong")<{
  readonly millis: ReadonlyArray<number>;
}> {
  override get message(): string {
    return `took ${this.millis.map((each) => `${Math.ceil(each)} ms`).join(", then ")}, where a test may take ${QUICK_MILLIS}: turn its clock, test less at once, or say it is slow`;
  }
}

/** A test ended, and what it started did not. */
export class LeftRunning extends Data.TaggedError("LeftRunning")<{
  readonly left: ReadonlyArray<string>;
}> {
  override get message(): string {
    return `left running: ${this.left.join(", ")}`;
  }
}

/** Runs `test`, which fails where it takes longer than a quick test may, each time it is run. */
export const quick = <A, E, R>(
  test: Effect.Effect<A, E, R>,
  millis: () => number,
): Effect.Effect<A, E | TookTooLong, R> => {
  const attempt = (
    before: ReadonlyArray<number>,
  ): Effect.Effect<A, E | TookTooLong, R> =>
    Effect.suspend(() => {
      const began = millis();
      return Effect.flatMap(
        test,
        (value): Effect.Effect<A, E | TookTooLong, R> => {
          const took = [...before, millis() - began];
          if ((took.at(-1) ?? 0) <= QUICK_MILLIS) {
            return Effect.succeed(value);
          }
          return took.length < ATTEMPTS
            ? attempt(took)
            : Effect.fail(new TookTooLong({ millis: took }));
        },
      );
    });
  return attempt([]);
};

/** Runs `test`, which fails where a process or a server it started outlives its scope. */
export const leavingNothing = <A, E, R>(
  test: Effect.Effect<A, E, R>,
): Effect.Effect<
  A,
  E | LeftRunning,
  Exclude<R, Scope.Scope> | FileSystem.FileSystem
> =>
  Effect.gen(function* () {
    const before = new Set(yield* started);
    const ended = yield* Effect.result(Effect.scoped(test));
    const left = (yield* started).filter((each) => !before.has(each));
    if (Result.isFailure(ended)) {
      return yield* Effect.fail(ended.failure);
    }
    return left.length === 0 ? ended.success : yield* new LeftRunning({ left });
  });
