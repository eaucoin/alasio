/** What a failure reads as, and what a program ends with. */
import { expect, slow, test } from "@alasio/testing";
import { Cause, Data, Effect, Fiber, Path, Runtime, Stream } from "effect";
import { ChildProcess, ChildProcessSpawner } from "effect/process";
import { TestConsole } from "effect/testing";

import {
  aggregateFailure,
  describeFailure,
  failureDetail,
  failureMessage,
  reported,
} from "../src/index.ts";

const plain = new Error("no room");
const stackless = Object.assign(new Error("no room"), { stack: "" });
const circular = new AggregateError([plain], "both");
circular.errors.push(circular);

for (const [name, failure, expected] of [
  ["an error, by its name", new TypeError("no"), "TypeError: no"],
  ["what is no error, as text", 7, "7"],
  ["nothing", undefined, "undefined"],
  [
    "one that gathers others, with them",
    new AggregateError([plain, "why"], "both"),
    "both: Error: no room; why",
  ],
  [
    "one whose message says them, once",
    aggregateFailure("both", [plain, "why"]),
    "both: Error: no room; why",
  ],
  ["one that gathers none", new AggregateError([], "none"), "none"],
  [
    "one within one",
    new AggregateError([new AggregateError([plain], "inner")], "outer"),
    "outer: inner: Error: no room",
  ],
  [
    "one within itself, where it ends",
    circular,
    "both: Error: no room; AggregateError: circular aggregate cause",
  ],
] as const) {
  test(
    `described: ${name}`,
    Effect.sync(() => {
      expect(describeFailure(failure)).toBe(expected);
    }),
  );
}

test(
  "a failure's detail is its stack, or what it has instead, and its message that alone",
  Effect.sync(() => {
    expect(failureDetail(plain)).toBe(plain.stack ?? "");
    expect(failureDetail(stackless)).toBe("no room");
    expect(failureDetail("why")).toBe("why");
    expect(failureMessage(plain)).toBe("no room");
    expect(failureMessage("why")).toBe("why");
  }),
);

test(
  "gathering nothing adds nothing to the message",
  Effect.sync(() => {
    expect(aggregateFailure("none", []).message).toBe("none");
  }),
);

class NoRoom extends Data.TaggedError("NoRoom")<{ readonly needed: number }> {
  override get message(): string {
    return `no room for ${this.needed}`;
  }
}

test(
  "a failure whose stack does not say its message is told with both",
  Effect.sync(() => {
    const failure = new NoRoom({ needed: 7 });
    const [first, ...frames] = failureDetail(failure).split("\n");
    expect(first).toEndWith("no room for 7");
    expect(frames).not.toBeEmpty();
  }),
);

/** What is said on stderr of `program` as it ends. */
const saidOf = <E>(program: Effect.Effect<void, E>) =>
  Effect.gen(function* () {
    yield* Effect.exit(reported(program));
    return yield* TestConsole.errorLines;
  });

test(
  "a program that fails says why, one that is interrupted or succeeds nothing",
  Effect.gen(function* () {
    expect(yield* saidOf(Effect.void)).toEqual([]);
    expect(yield* saidOf(Effect.interrupt)).toEqual([]);
    expect(yield* saidOf(Effect.fail(new NoRoom({ needed: 3 })))).toEqual([
      "no room for 3",
    ]);
  }),
);

test(
  "nor does one whose failure was said already",
  Effect.gen(function* () {
    const said = Object.assign(new NoRoom({ needed: 3 }), {
      [Runtime.errorReported]: false,
    });
    expect(yield* saidOf(Effect.fail(said))).toEqual([]);
  }),
);

test(
  "a defect is said with where it was",
  Effect.gen(function* () {
    const defect = new Error("a bug");
    expect(yield* saidOf(Effect.die(defect))).toEqual([
      Cause.pretty(Cause.die(defect)),
    ]);
  }),
);

slow(
  "a program exits with 0, 1 or 130, having let go of what it held",
  "three programs are started",
  Effect.gen(function* () {
    const path = yield* Path.Path;
    const spawner = yield* ChildProcessSpawner.ChildProcessSpawner;
    const program = yield* path.fromFileUrl(
      new URL("program.ts", import.meta.url),
    );
    const ended = Effect.fnUntraced(function* (how: string) {
      const child = yield* spawner.spawn(
        ChildProcess.make("bun", [program, how], { stdin: "ignore" }),
      );
      const said = yield* Effect.forkChild(
        Stream.mkString(Stream.decodeText(child.stderr)),
      );
      // It holds something once it says so, and only then is it told to end.
      const lines = child.stdout.pipe(
        Stream.decodeText,
        Stream.splitLines,
        Stream.tap((line) =>
          line === "waiting"
            ? child.kill({ killSignal: "SIGTERM" })
            : Effect.void,
        ),
      );
      const out = yield* Stream.runCollect(lines);
      return [Number(yield* child.exitCode), [...out], yield* Fiber.join(said)];
    });
    expect(
      yield* Effect.forEach(["succeed", "fail", "wait"], ended, {
        concurrency: 3,
      }),
    ).toEqual([
      [0, ["let go"], ""],
      [1, ["let go"], "no room\n"],
      [130, ["waiting", "let go"], ""],
    ]);
  }),
);
