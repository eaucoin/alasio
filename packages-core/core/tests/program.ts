/** A program that holds something, and ends as its argument says. */
import { runMain } from "@alasio/core";
import { Console, Data, Effect, Stdio } from "effect";

class NoRoom extends Data.TaggedError("NoRoom") {
  override readonly message = "no room";
}

const ENDINGS = {
  succeed: Effect.void,
  fail: Effect.fail(new NoRoom()),
  wait: Effect.andThen(Console.log("waiting"), Effect.never),
};

runMain(
  Effect.scoped(
    Effect.gen(function* () {
      yield* Effect.addFinalizer(() => Console.log("let go"));
      const stdio = yield* Stdio.Stdio;
      const [how] = yield* stdio.args;
      yield* ENDINGS[how === "fail" || how === "wait" ? how : "succeed"];
    }),
  ),
);
