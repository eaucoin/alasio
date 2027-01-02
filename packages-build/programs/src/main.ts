/**
 * `bun packages-build/programs/src/main.ts pack <version> <directory>`: alasio's package, built and
 * packed into the directory and tried as npx has it, its tarball's path printed.
 */
import { runMain } from "@alasio/core";
import { Console, Effect } from "effect";
import { Argument, Command } from "effect/cli";

import { packCommand, tryCommand } from "./command.ts";

const pack = Command.make(
  "pack",
  {
    version: Argument.String("version").pipe(
      Argument.withDescription("The version it is to say it is"),
    ),
    directory: Argument.String("directory").pipe(
      Argument.withDescription("Where its tarball goes"),
    ),
  },
  Effect.fnUntraced(function* ({ version, directory }) {
    const tarball = yield* packCommand(directory);
    yield* tryCommand(tarball, version);
    yield* Console.log(tarball);
  }),
);

runMain(
  Command.run(Command.make("programs").pipe(Command.withSubcommands([pack])), {
    version: "1",
  }),
);
