/**
 * The checks `bun run static` runs, and the run of them: side by side, each to its end, whatever
 * the others come to, so that one run says everything there is to fix.
 */
import { generatedProblems } from "@alasio/generate";
import {
  Clock,
  Effect,
  FileSystem,
  Option,
  Path,
  Schema,
  Stream,
} from "effect";
import { ChildProcess, ChildProcessSpawner } from "effect/process";

import { catalogProblems } from "./catalog.ts";
import { layoutProblems, type Package, TIERS } from "./layout.ts";
import { MOVING, movingProblems } from "./moving.ts";
import { PINNED, versionProblems } from "./versions.ts";

/** What a check came to: what is wrong, nothing where it passed. */
export interface Checked {
  readonly name: string;
  readonly millis: number;
  readonly problems: ReadonlyArray<string>;
}

/** A check, by what it asks of the machine. */
export interface Check<R> {
  readonly name: string;
  /** Whether it is made once the others are, as what it times would be slow beside them. */
  readonly after?: true;
  readonly problems: Effect.Effect<ReadonlyArray<string>, never, R>;
}

/** A check could not be made at all. */
export class CheckFailed extends Schema.TaggedError<CheckFailed>()(
  "CheckFailed",
  { doing: Schema.String, cause: Schema.Defect() },
) {}

type Machine =
  ChildProcessSpawner.ChildProcessSpawner | FileSystem.FileSystem | Path.Path;

/** A program of the toolchain, its output what is wrong where it fails. */
const program = (
  name: string,
  root: string,
  args: ReadonlyArray<string>,
  env: Readonly<Record<string, string>> = {},
): Check<ChildProcessSpawner.ChildProcessSpawner> => ({
  name,
  problems: Effect.scoped(
    Effect.gen(function* () {
      const spawner = yield* ChildProcessSpawner.ChildProcessSpawner;
      const child = yield* spawner.spawn(
        ChildProcess.make("bun", args, {
          cwd: root,
          stdin: "ignore",
          env,
          extendEnv: true,
        }),
      );
      const [output, code] = yield* Effect.all(
        [Stream.mkString(Stream.decodeText(child.all)), child.exitCode],
        { concurrency: 2 },
      );
      return code === 0
        ? []
        : [
            output.trim() === ""
              ? `bun ${args.join(" ")} exited with ${code}`
              : output.trim(),
          ];
    }),
  ).pipe(
    Effect.catch((error) =>
      Effect.succeed([`bun ${args.join(" ")} did not run: ${error.message}`]),
    ),
  ),
});

const Manifest = Schema.fromJsonString(
  Schema.Struct({
    name: Schema.String,
    dependencies: Schema.optionalKey(
      Schema.Record(Schema.String, Schema.String),
    ),
    devDependencies: Schema.optionalKey(
      Schema.Record(Schema.String, Schema.String),
    ),
  }),
);

/** Reads what a check needs of the repository, what could not be read being what is wrong. */
const reading = <R>(
  name: string,
  read: Effect.Effect<ReadonlyArray<string>, { readonly message: string }, R>,
): Check<R> => ({
  name,
  problems: Effect.catch(read, (error) => Effect.succeed([error.message])),
});

/** The packages in the directories named for a tier. */
const packagesIn = Effect.fn("packagesIn")(function* (root: string) {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const tiers = (yield* fs.readDirectory(root))
    .filter((name) => name.startsWith("packages-"))
    .toSorted();
  const directories = yield* Effect.forEach(tiers, (tier) =>
    Effect.map(fs.readDirectory(path.join(root, tier)), (names) =>
      names
        .toSorted()
        .map((name) => ({ tier, directory: path.join(tier, name) })),
    ),
  );
  return yield* Effect.forEach(
    directories.flat(),
    Effect.fnUntraced(function* ({ tier, directory }) {
      const manifest = yield* Effect.flatMap(
        fs.readFileString(path.join(root, directory, "package.json")),
        Schema.decodeUnknownEffect(Manifest),
      );
      const index = yield* Effect.option(
        fs.readFileString(path.join(root, directory, "src", "index.ts")),
      );
      return {
        name: manifest.name,
        tier,
        directory,
        dependencies: [
          ...Object.keys(manifest.dependencies ?? {}),
          ...Object.keys(manifest.devDependencies ?? {}),
        ],
        described: Option.isSome(index) && index.value.startsWith("/**"),
      } satisfies Package;
    }),
    { concurrency: 8 },
  );
});

const Root = Schema.fromJsonString(
  Schema.Struct({
    workspaces: Schema.Struct({
      packages: Schema.Array(Schema.String),
      catalog: Schema.Record(Schema.String, Schema.String),
    }),
  }),
);

/** The manifests of every package of the workspace, and the catalog they ask of. */
const catalogIn = Effect.fn("catalogIn")(function* (root: string) {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const { workspaces } = yield* Effect.flatMap(
    fs.readFileString(path.join(root, "package.json")),
    Schema.decodeUnknownEffect(Root),
  );
  const packages = yield* packagesIn(root);
  const files = [
    "package.json",
    ...workspaces.packages.flatMap((each) =>
      each.includes("*") ? [] : [path.join(each, "package.json")],
    ),
    ...packages.map(({ directory }) => path.join(directory, "package.json")),
  ];
  const manifests = yield* Effect.forEach(files, (file) =>
    Effect.map(
      Effect.flatMap(
        fs.readFileString(path.join(root, file)),
        Schema.decodeUnknownEffect(Manifest),
      ),
      ({ dependencies, devDependencies }) => ({
        file,
        dependencies: { ...dependencies, ...devDependencies },
      }),
    ),
  );
  return catalogProblems(workspaces.catalog, manifests);
});

/** How many lines of TypeScript `folder` holds, what is installed or built apart. */
const linesIn = Effect.fn("linesIn")(function* (root: string, folder: string) {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const names = (yield* fs.readDirectory(path.join(root, folder), {
    recursive: true,
  })).filter(
    (name) =>
      /\.tsx?$/u.test(name) &&
      !/(?:^|\/)(?:node_modules|dist|target)\//u.test(name),
  );
  const lines = yield* Effect.forEach(
    names,
    (name) =>
      Effect.map(
        fs.readFileString(path.join(root, folder, name)),
        (text) => text.split("\n").length - 1,
      ),
    { concurrency: 16 },
  );
  return lines.reduce((sum, each) => sum + each, 0);
});

/** The packages every rule holds for, wherever they are. */
const HELD = TIERS.map((tier) => `${tier}/`);

/** Every check of the repository at `root`, the slow tests among them unless it is to be `quick`. */
export const checksOf = (
  root: string,
  { quick }: { readonly quick: boolean },
): ReadonlyArray<Check<Machine>> => [
  program("types", root, ["check", "--no-script", "-p", "tsconfig.json"]),
  program("types of packages-*", root, [
    "check",
    "--no-script",
    "-p",
    "tsconfig.packages.json",
  ]),
  program("lint", root, ["lint", "--no-script", "."]),
  program("format", root, ["fmt", "--no-script", "--check"]),
  {
    ...program(
      "tests of packages-*",
      root,
      ["test", ...HELD],
      quick ? {} : { RUN_SLOW_TESTS: "true" },
    ),
    after: true,
  },
  reading("packages-generated", generatedProblems(root)),
  reading("layout", Effect.map(packagesIn(root), layoutProblems)),
  reading("catalog", catalogIn(root)),
  reading(
    "folders moved out of",
    Effect.map(
      Effect.forEach(Object.keys(MOVING), (folder) =>
        Effect.map(
          linesIn(root, folder),
          (lines): readonly [string, number] => [folder, lines],
        ),
      ),
      (counted) => movingProblems(Object.fromEntries(counted)),
    ),
  ),
  reading(
    "versions",
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const path = yield* Path.Path;
      const pinned = Object.values(PINNED);
      const named = [...new Set(pinned.flat().map(({ file }) => file))];
      const contents = yield* Effect.forEach(named, (file) =>
        Effect.map(
          fs.readFileString(path.join(root, file)),
          (text): readonly [string, string] => [file, text],
        ),
      );
      return pinned.flatMap((namings) =>
        versionProblems(namings, new Map(contents)),
      );
    }),
  ),
];

const sideBySide = <R>(
  checks: ReadonlyArray<Check<R>>,
): Effect.Effect<ReadonlyArray<Checked>, never, R> =>
  Effect.forEach(
    checks,
    Effect.fnUntraced(function* (check) {
      const began = yield* Clock.currentTimeMillis;
      const problems = yield* check.problems;
      return {
        name: check.name,
        millis: (yield* Clock.currentTimeMillis) - began,
        problems,
      };
    }),
    { concurrency: "unbounded" },
  );

/**
 * Runs `checks` side by side, those to be made after the others then, each to its end: what each
 * came to, the later last.
 */
export const runChecks = <R>(
  checks: ReadonlyArray<Check<R>>,
): Effect.Effect<ReadonlyArray<Checked>, never, R> =>
  Effect.map(
    Effect.forEach(
      [
        checks.filter(({ after }) => after === undefined),
        checks.filter(({ after }) => after === true),
      ],
      sideBySide,
    ),
    (checked) => checked.flat(),
  );

/** What `checked` reads as: a line for each check, then all that is wrong. */
export const describe = (checked: ReadonlyArray<Checked>): string => {
  const width = Math.max(...checked.map(({ name }) => name.length));
  const lines = checked.map(
    ({ name, millis, problems }) =>
      `${problems.length === 0 ? "ok  " : "FAIL"}  ${name.padEnd(width)}  ${(millis / 1000).toFixed(1)} s`,
  );
  const wrong = checked.flatMap(({ name, problems }) =>
    problems.length === 0 ? [] : [`\n${name}:\n${problems.join("\n")}`],
  );
  return [...lines, ...wrong].join("\n");
};
