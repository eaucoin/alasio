/** A program run to its success, for what it printed. */
import { Effect, Schema, Stream } from "effect";
import { ChildProcess, ChildProcessSpawner } from "effect/process";

/** A program did not do what it was run for. */
export class RunFailed extends Schema.TaggedError<RunFailed>()("RunFailed", {
  command: Schema.Array(Schema.String),
  reason: Schema.String,
}) {
  override get message(): string {
    return `${this.command.join(" ")}: ${this.reason}`;
  }
}

/** What `command` printed, run in `cwd` to its success. */
export const printed = (
  command: readonly [string, ...Array<string>],
  cwd?: string,
) =>
  Effect.gen(function* () {
    const [program, ...args] = command;
    const spawner = yield* ChildProcessSpawner.ChildProcessSpawner;
    const child = yield* spawner.spawn(
      ChildProcess.make(program, args, {
        stdin: "ignore",
        ...(cwd !== undefined && { cwd }),
      }),
    );
    const [stdout, stderr, code] = yield* Effect.all(
      [
        Stream.mkString(Stream.decodeText(child.stdout)),
        Stream.mkString(Stream.decodeText(child.stderr)),
        child.exitCode,
      ],
      { concurrency: "unbounded" },
    );
    if (code !== 0) {
      yield* new RunFailed({
        command,
        reason: `exited with ${code}:\n${stderr}${stdout}`,
      });
    }
    return stdout.trim();
  }).pipe(
    Effect.scoped,
    Effect.catchTag("PlatformError", ({ message }) =>
      Effect.fail(new RunFailed({ command, reason: message })),
    ),
    Effect.withSpan("printed", { attributes: { program: command[0] } }),
  );
