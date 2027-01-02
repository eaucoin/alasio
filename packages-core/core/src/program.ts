/**
 * How a program of alasio's is run: the one place that owns its process. A program is an Effect
 * that asks for what it needs of the machine; this gives it that, ends it when the process is told
 * to end, and exits with what it came to: 0 where it succeeded, 1 where it failed, 130 where it
 * was interrupted.
 */
import { BunRuntime, BunServices } from "@effect/platform-bun";
import { Cause, Console, Effect, Queue, Runtime } from "effect";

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

/** The signals that ask a process to end. */
export const ENDING = ["SIGINT", "SIGTERM", "SIGHUP"] as const;
export type Ending = (typeof ENDING)[number];

/**
 * The signals that ask this process to end, each as it comes, from now until the scope ends: they
 * are whoever asked for them's to heed, and do nothing of themselves.
 */
export const endings = Effect.gen(function* () {
  const queue = yield* Queue.unbounded<Ending>();
  for (const signal of ENDING) {
    const heed = (): void => {
      Queue.offerUnsafe(queue, signal);
    };
    yield* Effect.acquireRelease(
      Effect.sync(() => {
        // eslint-disable-next-line no-restricted-globals -- this is where the process's signals are met
        process.on(signal, heed);
      }),
      () =>
        Effect.sync(() => {
          // eslint-disable-next-line no-restricted-globals -- this is where the process's signals are met
          process.off(signal, heed);
        }),
    );
  }
  return queue satisfies Queue.Dequeue<Ending>;
});

/**
 * Runs `program` as this process, which ends with it, whatever of it is still open. A signal does
 * what it does to any process, unless the program heeds it (see `endings`).
 */
export const runUnheeding = <A, E>(
  program: Effect.Effect<A, E, BunServices.BunServices>,
): void => {
  Runtime.makeRunMain(({ fiber, teardown }) => {
    fiber.addObserver((exit) => {
      teardown(exit, (code) => {
        // eslint-disable-next-line no-restricted-globals -- this is where the process is ended
        process.exit(code);
      });
    });
  })(reported(program).pipe(Effect.provide(BunServices.layer)), {
    disableErrorReporting: true,
  });
};
