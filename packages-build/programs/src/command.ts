/**
 * alasio's command line as npm has it: a program compiled for Linux on x86-64, where alasio runs;
 * the same as JavaScript, for Node to run where no program of it does, as from a machine that
 * reaches a cluster elsewhere; and the shell script that runs the one or the other. Nothing is
 * installed beside them.
 */
import { Effect, FileSystem, Path, Schema } from "effect";

import { printed } from "./run.ts";

/** The command line's own package in this repository. */
const SOURCE = "cli";
const PROGRAM = "linux-x64/alasio";
const SCRIPT = "alasio.mjs";

/** What the package holds, and nothing else. */
export const FILES: ReadonlyArray<string> = [
  SCRIPT,
  "bin/alasio",
  PROGRAM,
  "package.json",
];

/** What `alasio --help` is to list, at least. */
const COMMANDS = [
  "init",
  "up",
  "status",
  "logs",
  "restart",
  "upgrade",
  "login",
  "lake",
  "down",
  "uninstall",
] as const;

/** The package is not what it is to be. */
export class NotAsItShouldBe extends Schema.TaggedError<NotAsItShouldBe>()(
  "NotAsItShouldBe",
  { problems: Schema.Array(Schema.String) },
) {
  override get message(): string {
    return `alasio's package is not as it should be:\n${this.problems.join("\n")}`;
  }
}

/** What is wrong with a package of `files`. */
export const problemsOf = (
  files: ReadonlyArray<string>,
): ReadonlyArray<string> => [
  ...files.flatMap((file) =>
    FILES.includes(file) ? [] : [`${file} is not of the command line`],
  ),
  ...FILES.flatMap((file) =>
    files.includes(file) ? [] : [`${file} is missing`],
  ),
];

/** What is wrong with the command line that answers `--version` and `--help` so, its release's version `version`. */
export const problemsOfAnswers = (
  version: string,
  answered: { readonly version: string; readonly help: string },
): ReadonlyArray<string> => [
  ...(answered.version.includes(version)
    ? []
    : [`alasio --version answered ${answered.version}, not ${version}`]),
  ...COMMANDS.flatMap((command) =>
    new RegExp(`^\\s+${command}\\b`, "mu").test(answered.help)
      ? []
      : [`alasio --help lists no ${command}`],
  ),
];

const Manifest = Schema.fromJsonString(
  Schema.StructWithRest(Schema.Struct({ version: Schema.String }), [
    Schema.Record(Schema.String, Schema.Json),
  ]),
);

const repository = Effect.flatMap(Path.Path, (path) =>
  Effect.orDie(path.fromFileUrl(new URL("../../..", import.meta.url))),
);

const holds = (problems: ReadonlyArray<string>) =>
  problems.length === 0
    ? Effect.void
    : Effect.fail(new NotAsItShouldBe({ problems }));

/** Builds the package in `directory`, all of it: the program, the script, and what runs them. */
const build = Effect.fn("build")(function* (directory: string) {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const root = yield* repository;
  const source = path.join(root, SOURCE);
  const entrypoint = path.join(source, "src/main.ts");
  const bun = yield* path.fromFileUrl(
    new URL(import.meta.resolve("@oven/bun-linux-x64-baseline/bin/bun")),
  );
  yield* fs.makeDirectory(path.join(directory, "bin"), { recursive: true });
  yield* fs.copyFile(
    path.join(source, "bin/alasio"),
    path.join(directory, "bin/alasio"),
  );
  const {
    devDependencies: _bundled,
    scripts: _ofTheSource,
    ...manifest
  } = yield* Effect.flatMap(
    fs.readFileString(path.join(source, "package.json")),
    Schema.decodeEffect(Manifest),
  );
  yield* fs.writeFileString(
    path.join(directory, "package.json"),
    yield* Schema.encodeEffect(Manifest)(manifest),
  );
  yield* Effect.all(
    [
      printed(
        [
          "bun",
          "compile",
          "--no-script",
          entrypoint,
          "--trim",
          "--target",
          "bun-linux-x64-baseline",
          "--compile-executable-path",
          bun,
          "--outfile",
          path.join(directory, PROGRAM),
        ],
        root,
      ),
      printed(
        [
          "bun",
          "build",
          "--target=node",
          "--format=esm",
          entrypoint,
          "--outfile",
          path.join(directory, SCRIPT),
        ],
        root,
      ),
    ],
    { concurrency: 2 },
  );
  yield* Effect.forEach(["bin/alasio", PROGRAM], (file) =>
    fs.chmod(path.join(directory, file), 0o755),
  );
});

/** Packs the package into `destination`: its tarball, which holds FILES and nothing else. */
export const packCommand = Effect.fn("packCommand")(function* (
  destination: string,
) {
  const fs = yield* FileSystem.FileSystem;
  const directory = yield* fs.makeTempDirectoryScoped();
  yield* build(directory);
  const tarball = yield* printed(
    ["bun", "pm", "pack", "--quiet", "--destination", destination],
    directory,
  );
  const listed = yield* printed(["tar", "-tzf", tarball]);
  yield* holds(
    problemsOf(
      listed.split("\n").map((file) => file.replace(/^package\//u, "")),
    ),
  );
  return tarball;
}, Effect.scoped);

/** Installs the package `spec` names, a tarball or a release npm has, into `prefix`, as npm installs a command: its `alasio`. */
const installCommand = Effect.fn("installCommand")(function* (
  spec: string,
  prefix: string,
) {
  const path = yield* Path.Path;
  yield* printed([
    "npm",
    "install",
    "--global",
    "--prefix",
    prefix,
    "--no-audit",
    "--no-fund",
    spec,
  ]);
  return path.join(prefix, "bin", "alasio");
});

/** Fails unless the command line in `tarball`, installed as npx does, answers as one of `version`, its program and its script alike. */
export const tryCommand = Effect.fn("tryCommand")(function* (
  tarball: string,
  version: string,
) {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const prefix = yield* fs.makeTempDirectoryScoped();
  const alasio = yield* installCommand(tarball, prefix);
  const script = path.join(prefix, "lib/node_modules/alasio", SCRIPT);
  yield* Effect.forEach(
    [[alasio], ["node", script]] as const,
    Effect.fnUntraced(function* (command) {
      yield* holds(
        problemsOfAnswers(version, {
          version: yield* printed([...command, "--version"]),
          help: yield* printed([...command, "--help"]),
        }),
      );
    }),
  );
}, Effect.scoped);
