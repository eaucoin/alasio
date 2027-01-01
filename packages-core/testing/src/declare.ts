/**
 * What a test is declared with. Each is an Effect, in a scope of its own, which bun's runner lists
 * and times.
 */
import { BunServices } from "@effect/platform-bun";
// eslint-disable-next-line no-restricted-imports -- this is where bun's runner is met
import { expect, test as declared } from "bun:test";
import { Config, Effect, type Scope } from "effect";
import { TestClock, TestConsole } from "effect/testing";

import { leavingNothing, quick } from "./judge.ts";

export { expect };

/** What a test has without giving it itself: a clock it turns, and a console it can read. */
export type Given = Scope.Scope | TestClock.TestClock | TestConsole.TestConsole;

/** The longest a slow test may take, unless it says longer. */
const SLOW_MILLIS = 60_000;

/** Whether the slow tests are run: where RUN_SLOW_TESTS is set. They are always listed. */
const slowTestsRun = Config.Boolean("RUN_SLOW_TESTS").pipe(
  Config.withDefault(false),
);

// eslint-disable-next-line no-restricted-properties -- bun's runner is given promises, which this makes of every test
const run = Effect.runPromise;

const wallMillis = (): number =>
  // eslint-disable-next-line no-restricted-properties -- a test's own clock is turned by hand, and says nothing of how long it took
  performance.now();

/** A test of what asks nothing of the machine: its clock is turned by hand, and it is quick. */
export const test = <E>(
  name: string,
  effect: Effect.Effect<void, E, Given>,
): void => {
  declared(name, () =>
    run(
      quick(
        effect.pipe(
          Effect.scoped,
          Effect.provide([TestClock.layer(), TestConsole.layer]),
        ),
        wallMillis,
      ),
    ),
  );
};

/**
 * A test of what asks something of the machine, its files, processes or network, with the clock
 * the machine has: it is quick, and leaves nothing running.
 */
export const live = <E>(
  name: string,
  effect: Effect.Effect<void, E, Scope.Scope | BunServices.BunServices>,
): void => {
  declared(name, () =>
    run(
      leavingNothing(quick(Effect.scoped(effect), wallMillis)).pipe(
        Effect.provide(BunServices.layer),
      ),
    ),
  );
};

/** A live test that is slow, and `why`: run only where the slow tests are. */
export const slow = <E>(
  name: string,
  why: string,
  effect: Effect.Effect<void, E, Scope.Scope | BunServices.BunServices>,
  { millis = SLOW_MILLIS }: { readonly millis?: number } = {},
): void => {
  // eslint-disable-next-line no-restricted-properties -- a test is declared as its file is loaded, which nothing waits for
  const skipped = !Effect.runSync(slowTestsRun);
  declared.skipIf(skipped)(
    `${name} (slow: ${why})`,
    () => run(leavingNothing(effect).pipe(Effect.provide(BunServices.layer))),
    millis,
  );
};
