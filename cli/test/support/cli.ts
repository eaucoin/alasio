/**
 * alasio's command line, run in a test as the operator runs it: its arguments parsed by
 * the `alasio` command, in an environment the test gives (its home, its XDG directories,
 * the Docker and Telegram it reaches, the machine's kind, files and systemd, what it does
 * to the machine as root, and the releases of k3s and gVisor it downloads), at a terminal
 * that types the test's answers. What it prints, logs and exits with is kept.
 */
import { NodeServices } from "@effect/platform-node";
import { ConfigProvider, Effect, type Exit, Fiber, Layer, Logger, Sink, Stdio, Stream, type Terminal } from "effect";
import { Command } from "effect/cli";
import { TestConsole } from "effect/testing";

import { Machine } from "../../src/cluster/machine.ts";
import { Root } from "../../src/cluster/root.ts";
import { alasio } from "../../src/commands.ts";
import { TelegramBotApi } from "../../src/telegram.ts";
import type { FakeMachine } from "./fake-machine.ts";
import { RegistryFetch } from "../../src/registry.ts";
import { fakeReleases, type FakeReleases } from "./fake-releases.ts";
import { fakeTerminal } from "./fake-terminal.ts";

/** What a run came to. */
export interface CliRun {
  readonly exit: Exit.Exit<void, unknown>;
  /** What it printed with Console.log, a line each. */
  readonly printed: readonly string[];
  /** What it wrote to stdout and stderr as streams (logs, the lake's answers). */
  readonly stdout: string;
  readonly stderr: string;
  /** What it said it was doing. */
  readonly progress: readonly string[];
  /** What its prompts displayed. */
  readonly prompts: string;
  /** The answers no prompt read. */
  readonly unread: number;
}

/** A machine a cluster here runs on, as Node names it. */
const FIT_MACHINE = { platform: "linux", arch: "x64" } as const;

/** Registries that say each image has no layers, and no labels. */
const EMPTY_REGISTRY = (async (input: string | URL | Request) => Response.json(String(input).includes("/blobs/") ? { config: {} } : { config: { digest: "sha256:0" }, layers: [] })) as typeof fetch;

/**
 * Runs `alasio ...args` with the environment `env`, on `machine`, of the kind `kind`,
 * where k3s and gVisor are `releases`, and a terminal that answers `answers`, or stdin
 * that reads `stdin`; interrupted, as by Ctrl-C, once `until` resolves, if given; each line
 * it prints with Console.log told to `printing`, if given, as the run goes, within 20 ms.
 */
export async function runAlasio(
  args: readonly string[],
  { env, machine, kind = FIT_MACHINE, releases = fakeReleases(), registry = EMPTY_REGISTRY, answers = [], stdin, until, printing }: {
    readonly env: Readonly<Record<string, string>>;
    readonly machine: FakeMachine;
    readonly kind?: { readonly platform: string; readonly arch: string };
    readonly releases?: FakeReleases;
    /** How images' registries answer; each image of no layers, unless given. */
    readonly registry?: typeof fetch;
    readonly answers?: ReadonlyArray<readonly Terminal.UserInput[]>;
    readonly stdin?: string;
    readonly until?: Promise<void>;
    readonly printing?: (line: string) => void;
  },
): Promise<CliRun> {
  const terminal = fakeTerminal(answers);
  const progress: string[] = [];
  let stdout = "";
  let stderr = "";
  const writer = (write: (text: string) => void) => () => Sink.forEach((chunk: string | Uint8Array) => Effect.sync(() => write(typeof chunk === "string" ? chunk : Buffer.from(chunk).toString("utf8"))));
  const config = ConfigProvider.layer(ConfigProvider.fromEnv({ env }));
  const { exit, printed } = await Effect.runPromise(
    Effect.gen(function*() {
      const run = Command.runWith(alasio, { version: "9.9.9", renderErrors: false })(args);
      // What it prints, told as it goes, for a test that acts on it while the command runs.
      let told = 0;
      const tell = Effect.gen(function*() {
        const lines = yield* TestConsole.logLines;
        for (const line of lines.slice(told)) printing?.(String(line));
        told = lines.length;
      });
      const telling = printing === undefined ? null : yield* Effect.forkChild(Effect.forever(Effect.andThen(tell, Effect.sleep("20 millis"))));
      const exit = yield* Effect.exit(until === undefined ? run : Effect.raceFirst(run, Effect.andThen(Effect.promise(() => until), Effect.interrupt)));
      if (telling !== null) yield* Fiber.interrupt(telling);
      const printed = (yield* TestConsole.logLines).map(String);
      return { exit, printed };
    }).pipe(
      Effect.provide(
        Layer.mergeAll(
          TestConsole.layer,
          terminal.layer,
          Stdio.layerTest({
            stdout: writer((text) => (stdout += text)),
            stderr: writer((text) => (stderr += text)),
            ...(stdin === undefined ? {} : { stdin: Stream.make(new TextEncoder().encode(stdin)) }),
          }),
          Logger.layer([Logger.make(({ message }) => void progress.push((Array.isArray(message) ? message : [message]).map(String).join(" ")))]),
          Layer.provideMerge(TelegramBotApi.layer, config),
          Root.inProcess.pipe(Layer.provideMerge(Layer.mergeAll(Layer.succeed(Machine, { ...kind, root: machine.root }), machine.layer))),
          machine.systemd,
          releases.layer,
          Layer.succeed(RegistryFetch, registry),
        ),
      ),
      Effect.provide(NodeServices.layer),
    ),
  );
  return { exit, printed, stdout, stderr, progress, prompts: terminal.displayed(), unread: terminal.unread() };
}
