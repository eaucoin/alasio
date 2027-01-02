/** `bun run generate`, which writes what is generated here. */
import { runMain } from "@alasio/core";
import { Console, Effect, Path } from "effect";
import { Command, Flag } from "effect/cli";
import { FetchHttpClient } from "effect/http";

import { describeAgain, write } from "./generated.ts";
import { GENERATED } from "./packages.ts";

const main = Command.make(
  "generate",
  {
    describe: Flag.Boolean("describe").pipe(
      Flag.withDescription("Take each description from its source again first"),
      Flag.withDefault(false),
    ),
  },
  Effect.fnUntraced(function* ({ describe }) {
    const path = yield* Path.Path;
    const root = yield* path.fromFileUrl(new URL("../../..", import.meta.url));
    for (const each of GENERATED) {
      yield* describe ? describeAgain(root, each) : Effect.void;
      yield* write(root, each);
      yield* Console.log(`wrote ${each.directory}`);
    }
  }, Effect.provide(FetchHttpClient.layer)),
);

runMain(Command.run(main, { version: "1" }));
