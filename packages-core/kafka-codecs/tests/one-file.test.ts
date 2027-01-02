/** The Kafka client in a program of one file, as alasio's are. */
import { expect, slow } from "@alasio/testing";
import { Effect, FileSystem } from "effect";
import { ChildProcess, ChildProcessSpawner } from "effect/process";

const PROGRAM = Bun.fileURLToPath(new URL("program.ts", import.meta.url));

/** It has the client, and says a checksum as the client makes them. */
const SOURCE = `import { Producer } from "@platformatic/kafka";
import { crc32c } from "../src/index.ts";
if (Producer.name !== "") console.log(crc32c(Buffer.from("123456789")).toString(16));`;

slow(
  "the Kafka client loads in a program of one file, and checks what it sends",
  "it bundles the client whole",
  Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const spawner = yield* ChildProcessSpawner.ChildProcessSpawner;
    const directory = yield* fs.makeTempDirectoryScoped();
    const program = `${directory}/program.js`;
    const built = yield* Effect.promise(() =>
      Bun.build({
        entrypoints: [PROGRAM],
        files: { [PROGRAM]: SOURCE },
        target: "node",
      }),
    );
    const [only] = built.outputs;
    yield* fs.writeFileString(
      program,
      yield* Effect.promise(async () => (await only?.text()) ?? ""),
    );
    const said = yield* spawner.string(
      ChildProcess.make("bun", [program], { cwd: directory }),
    );
    // CRC-32C's check value, as its catalogues have it.
    expect(said).toBe("e3069283\n");
  }),
);
