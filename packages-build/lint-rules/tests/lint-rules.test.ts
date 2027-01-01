/** Each rule, run by `bun lint` as the repository runs it, over code it refuses and code it lets be. */
import { expect, slow } from "@alasio/testing";
import { Effect, FileSystem, Path, Stream } from "effect";
import { ChildProcess, ChildProcessSpawner } from "effect/process";

/** Of each rule, the lines it refuses, and lines like them it does not. */
const EXAMPLES = {
  "directive-reason": {
    refuses: [
      "// eslint-disable-next-line no-var",
      "/* oxlint-disable no-var -- */",
    ],
    allows: [
      "// eslint-disable-next-line no-var -- as the example says",
      "// a comment of eslint-disable",
    ],
  },
  "no-chained-assertion": {
    refuses: ["export const a = 1 as unknown as string;"],
    allows: [
      "export const a = [1] as const as readonly number[];",
      "export const b = 1 as unknown;",
    ],
  },
  "no-conditional-empty-spread": {
    refuses: [
      "export const a = (b: boolean) => ({ ...(b ? { c: 1 } : {}) });",
      "export const a = (b: boolean) => ({ ...(b ? {} : { c: 1 }) });",
    ],
    allows: [
      "export const a = (b: boolean) => ({ ...(b ? { c: 1 } : { c: 2 }) });",
    ],
  },
  "no-filter-then-map": {
    refuses: ["export const a = [1].filter(Boolean).map(String);"],
    allows: [
      "export const a = [1].map(String).filter(Boolean);",
      "export const b = [1].filter(Boolean);",
    ],
  },
  "no-known-value-widening": {
    refuses: [
      "export const a: unknown = { b: 1 };",
      "export const a: object = [1];",
    ],
    allows: [
      "export const a = { b: 1 };",
      "export const b: unknown = globalThis.name;",
    ],
  },
  "no-object-parameter": {
    refuses: [
      "export const a = (b: object) => b;",
      "export function a(b: object) { return b; }",
    ],
    allows: ["export const a = (b: { c: number }) => b;"],
  },
  "no-unknown-dictionary": {
    refuses: [
      "export type A = Record<string, unknown>;",
      "export type A = Record<string, any>;",
    ],
    allows: [
      'export type A = Record<"b", unknown>;',
      "export type B = Record<string, number>;",
    ],
  },
  "no-unknown-return": {
    refuses: [
      "export const a = (): unknown => 1;",
      "export async function a(): Promise<unknown> { return 1; }",
    ],
    allows: [
      "export const a = (): number => 1;",
      "export const b = (c: () => unknown) => c;",
    ],
  },
} as const;

const plugin = new URL("../src/index.ts", import.meta.url);
const rules = Object.entries(EXAMPLES);

/** Every line the plugin refuses in `files`, as `file:rule`, all of them linted at once. */
const refusedIn = (
  files: ReadonlyArray<readonly [name: string, text: string]>,
) =>
  Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const spawner = yield* ChildProcessSpawner.ChildProcessSpawner;
    const directory = yield* fs.makeTempDirectoryScoped();
    yield* Effect.forEach(files, ([name, text]) =>
      fs.writeFileString(path.join(directory, name), `${text}\n`),
    );
    const own = rules.map(([name]) => `"alasio/${name}" = "error"`).join("\n");
    yield* fs.writeFileString(
      path.join(directory, "bunfig.toml"),
      `[lint]\nplugins = [${JSON.stringify(yield* path.fromFileUrl(plugin))}]\n[lint.rules]\n${own}\n`,
    );
    const child = yield* spawner.spawn(
      ChildProcess.make("bun", ["lint", "--no-script", "-f", "unix", "."], {
        cwd: directory,
        stdin: "ignore",
      }),
    );
    const [output] = yield* Effect.all(
      [Stream.mkString(Stream.decodeText(child.stdout)), child.exitCode],
      { concurrency: 2 },
    );
    return Array.from(
      output.matchAll(/([^/\s]+\.ts):\d+:\d+: .*\[Error\/alasio\/([\w-]+)\]/gu),
      ([, file, name]) => `${file}:${name}`,
    );
  });

slow(
  "each rule refuses what it is for, and nothing like it",
  "the linter is started",
  Effect.gen(function* () {
    const files = rules.flatMap(([name, { refuses, allows }]) => [
      ...refuses.map((text, at): readonly [string, string] => [
        `${name}-refused-${at}.ts`,
        text,
      ]),
      ...allows.map((text, at): readonly [string, string] => [
        `${name}-allowed-${at}.ts`,
        text,
      ]),
    ]);
    const expected = rules.flatMap(([name, { refuses }]) =>
      refuses.map((_, at) => `${name}-refused-${at}.ts:${name}`),
    );
    expect((yield* refusedIn(files)).toSorted()).toEqual(expected.toSorted());
  }),
);
