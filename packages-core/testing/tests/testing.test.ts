/** What a test is held to, each shown by a test that is not. */
import { Console, Effect, Exit, Scope } from "effect";
import { HttpServer, HttpServerResponse } from "effect/http";
import { BunHttpServer } from "@effect/platform-bun";
import { ChildProcess, ChildProcessSpawner } from "effect/process";
import { TestClock, TestConsole } from "effect/testing";

import {
  expect,
  leavingNothing,
  listeningIn,
  live,
  quick,
  test,
} from "../src/index.ts";

/** A clock that says each of `times` in turn. */
const saying = (...times: ReadonlyArray<number>) => {
  const left = times.values();
  return () => left.next().value ?? 0;
};

for (const [name, times, expected] of [
  ["one that is quick is run once", [0, 100], { runs: 1 }],
  [
    "one that took long once is run again, and is quick",
    [0, 101, 0, 20],
    { runs: 2 },
  ],
  [
    "one that took long each time is slow",
    [0, 101, 0, 300, 0, 120.5],
    {
      runs: 3,
      problem:
        "took 101 ms, then 300 ms, then 121 ms, where a test may take 100: turn its clock, test less at once, or say it is slow",
    },
  ],
] as const) {
  test(
    `quick: ${name}`,
    Effect.gen(function* () {
      let runs = 0;
      const ended = yield* quick(
        Effect.sync(() => {
          runs += 1;
        }),
        saying(...times),
      ).pipe(
        Effect.match({
          onFailure: ({ message }) => ({ runs, problem: message }),
          onSuccess: () => ({ runs }),
        }),
      );
      expect(ended).toEqual(expected);
    }),
  );
}

test(
  "a test's time is turned by hand, and what it says is read",
  Effect.gen(function* () {
    yield* Effect.forkScoped(
      Effect.delay(Console.log("an hour later"), "1 hour"),
    );
    yield* TestClock.adjust("1 hour");
    expect(yield* TestConsole.logLines).toEqual(["an hour later"]);
  }),
);

// @ts-expect-error -- it asks for a machine, which a test of this kind is not given
const wantsMachine: Parameters<typeof test>[1] =
  ChildProcessSpawner.ChildProcessSpawner;

test(
  "one that asks something of the machine is a live one's to ask, which the types say",
  Effect.sync(() => {
    expect(wantsMachine).toBeDefined();
  }),
);

/** What `start` leaves running, given a scope that outlives the test it is in, once closed after. */
const leftBy = <E, R>(start: Effect.Effect<void, E, R | Scope.Scope>) =>
  Effect.gen(function* () {
    const outliving = yield* Scope.make();
    const ended = yield* leavingNothing(
      Effect.provideService(start, Scope.Scope, outliving),
    ).pipe(
      Effect.match({
        onFailure: String,
        onSuccess: () => "nothing",
      }),
    );
    yield* Scope.close(outliving, Exit.void);
    return ended.replaceAll(/\d{2,}/gu, "<number>");
  });

live(
  "a process that outlives its test is one left running",
  Effect.gen(function* () {
    const spawner = yield* ChildProcessSpawner.ChildProcessSpawner;
    const sleeping = spawner.spawn(ChildProcess.make("sleep", ["60"]));
    expect(yield* leftBy(Effect.asVoid(sleeping))).toBe(
      "LeftRunning: left running: sleep (process <number>)",
    );
    expect(yield* leftBy(Effect.scoped(Effect.asVoid(sleeping)))).toBe(
      "nothing",
    );
  }),
);

live(
  "and so is a server",
  Effect.gen(function* () {
    const serving = HttpServer.serveEffect(
      Effect.succeed(HttpServerResponse.empty()),
    ).pipe(Effect.provide(BunHttpServer.layer({ port: 0 })));
    expect(yield* leftBy(Effect.scoped(serving))).toBe("nothing");
  }),
);

test(
  "the sockets that listen are told from those that do not, and where",
  Effect.sync(() => {
    expect(
      listeningIn({
        tcp: `  sl  local_address rem_address   st tx_queue rx_queue tr tm->when retrnsmt   uid  timeout inode
   0: 0100007F:1F90 00000000:0000 0A 00000000:00000000 00:00000000 00000000  1000        0 11 1
   1: 0100007F:1F91 0100007F:1F90 01 00000000:00000000 00:00000000 00000000  1000        0 12 1`,
        unix: `Num       RefCount Protocol Flags    Type St Inode Path
ffff: 00000002 00000000 00010000 0001 01 21 /run/a.sock
ffff: 00000003 00000000 00000000 0001 03 22`,
      }),
    ).toEqual(
      new Map([
        ["11", "a server on port 8080"],
        ["21", "a server on /run/a.sock"],
      ]),
    );
  }),
);
