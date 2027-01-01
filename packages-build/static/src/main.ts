/** `bun run static`, and `bun run static:quick`, which leaves the slow tests out. */
import { runMain } from "@alasio/core";
import { Console, Effect, Path, Schema } from "effect";
import { Command, Flag } from "effect/cli";

import { checksOf, describe, runChecks } from "./checks.ts";

/** Something is wrong, and has been said. */
class SomethingWrong extends Schema.TaggedError<SomethingWrong>()(
  "SomethingWrong",
  { checks: Schema.Array(Schema.String) },
) {
  override get message(): string {
    return `failed: ${this.checks.join(", ")}`;
  }
}

const main = Command.make(
  "static",
  {
    quick: Flag.Boolean("quick").pipe(
      Flag.withDescription("Leave the slow tests out"),
      Flag.withDefault(false),
    ),
  },
  Effect.fnUntraced(function* ({ quick }) {
    const path = yield* Path.Path;
    const here = yield* path.fromFileUrl(new URL("../../..", import.meta.url));
    const checked = yield* runChecks(checksOf(here, { quick }));
    yield* Console.log(describe(checked));
    const failed = checked.flatMap(({ name, problems }) =>
      problems.length === 0 ? [] : [name],
    );
    yield* failed.length > 0
      ? new SomethingWrong({ checks: failed })
      : Effect.void;
  }),
);

runMain(Command.run(main, { version: "1" }));
