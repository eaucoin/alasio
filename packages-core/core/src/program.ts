/**
 * How a program of alasio's is run: the one place that owns its process. A program is an Effect
 * that asks for what it needs of the machine; this gives it that, ends it when the process is told
 * to end, and exits with what it came to: 0 where it succeeded, 1 where it failed, 130 where it
 * was interrupted.
 */
import { BunRuntime, BunServices } from "@effect/platform-bun";
import { Cause, Console, Effect, Runtime } from "effect";

import { failureMessage } from "./failure.ts";

/**
 * `program`, saying on stderr why it failed: an expected failure by its message alone, which is
 * for whoever ran it, and a defect with all there is to find it by. An interruption says nothing,
 * nor does a failure that says it was said where it was, as a command's of how it is used.
 */
export const reported = <A, E, R>(
  program: Effect.Effect<A, E, R>,
): Effect.Effect<A, E, R> =>
  Effect.tapCause(program, (cause) => {
    if (
      Cause.hasInterruptsOnly(cause) ||
      !Runtime.getErrorReported(Cause.squash(cause))
    ) {
      return Effect.void;
    }
    return Console.error(
      Cause.hasDies(cause)
        ? Cause.pretty(cause)
        : failureMessage(Cause.squash(cause)),
    );
  });

/** Runs `program` as this process, which ends with it. */
export const runMain = <A, E>(
  program: Effect.Effect<A, E, BunServices.BunServices>,
): void => {
  BunRuntime.runMain(
    reported(program).pipe(Effect.provide(BunServices.layer)),
    { disableErrorReporting: true },
  );
};
