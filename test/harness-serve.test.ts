/**
 * The harness host's interface as alasio harness serves it (src/harness/serve.ts): what
 * lasts says so often enough for a client, or a proxy between, that gives up on a quiet
 * connection; a turn asked for again is its host's to answer (test/harness-host.test.ts).
 */
import assert from "node:assert/strict";
import { request } from "node:http";
import { test } from "node:test";

import { Effect, Exit, Option, Scope } from "effect";

import { HarnessHost } from "../src/harness/host.ts";
import type { TurnResult } from "../src/harness/index.ts";
import { CODEX_HARNESS } from "../src/harness/names.ts";
import { serveHost } from "../src/harness/serve.ts";
import { HOST_PATHS } from "../src/harness/wire.ts";

const CONVERSATION = "telegram:41";

/** A host whose turns take `turnMs`, counted in `started`, and whose reservations say nothing. */
function slowHost(turnMs: number, started: { count: number }): HarnessHost["Service"] {
  const result: TurnResult = { blockSequence: [], sessionId: "thread-1", pendingResponseId: "pending-1", interrupted: false, responseCompleted: true };
  return HarnessHost.of({
    reserve: () => Effect.succeed(true),
    startTurn: () => Effect.sync(() => void (started.count += 1)).pipe(Effect.andThen(Effect.sleep(turnMs)), Effect.as(result)),
    attach: () => Effect.succeed({ _tag: "Unknown" } as const),
    steer: () => Effect.succeedNone,
    interrupt: () => Effect.succeed(false),
    status: () => Effect.succeed({ busy: false, running: false, cliInitiated: false, held: false, idleSince: 0 }),
    backgroundWork: () => Effect.succeed(false),
    drain: () => Effect.succeed(true),
    renewCodexLogin: () => Effect.void,
    startFreshSession: () => Effect.succeed("thread-2"),
    forkSession: () => Effect.succeed(null),
    goals: () => ({ read: () => Effect.succeed(null), set: () => Effect.succeed(null), clear: () => Effect.succeed({ cleared: false }), waitForTurnId: () => Effect.succeed(null) }),
  });
}

/**
 * What a call to `path` with `body` answered, as a client that gives up on a connection
 * quiet for `quietMs` reads it: its lines, until the answer ended or `untilMs` passed; or
 * that it gave up.
 */
function called(port: number, path: string, body: object | null, quietMs: number, untilMs: number): Promise<{ readonly lines: unknown[]; readonly gaveUp: boolean }> {
  return new Promise((resolve, reject) => {
    const lines: unknown[] = [];
    let text = "";
    const sent = request({ host: "127.0.0.1", port, path, method: body === null ? "GET" : "POST", headers: { authorization: "Bearer host-token", "content-type": "application/json" }, timeout: quietMs }, (answer) => {
      answer.setEncoding("utf8");
      answer.on("data", (chunk: string) => {
        text += chunk;
        for (let end = text.indexOf("\n"); end >= 0; end = text.indexOf("\n")) {
          lines.push(JSON.parse(text.slice(0, end)));
          text = text.slice(end + 1);
        }
      });
      answer.on("end", () => resolve({ lines, gaveUp: false }));
    });
    sent.on("timeout", () => {
      sent.destroy();
      resolve({ lines, gaveUp: true });
    });
    sent.on("error", (error) => (sent.destroyed ? undefined : reject(error)));
    setTimeout(() => {
      sent.destroy();
      resolve({ lines, gaveUp: false });
    }, untilMs);
    sent.end(body === null ? undefined : JSON.stringify(body));
  });
}

/** The pending response of a turn's answer among `lines`, whatever keeps it alive about it. */
const answerOf = (lines: readonly unknown[]): string | undefined =>
  lines.map((line) => (line as { readonly answer?: { readonly pendingResponseId?: string } }).answer?.pendingResponseId).find((id) => id !== undefined);

const START = {
  conversationId: CONVERSATION,
  chatId: "41",
  messageId: "10",
  harness: CODEX_HARNESS,
  workingDirectory: "/work",
  prompt: "go",
  fileIds: [],
  resumeSession: null,
  modelChoice: null,
  epoch: 3,
  jobId: null,
  attachedTurn: null,
  bayma: { endpoint: null, notice: "this test brings up no bayma" },
  codex: null,
};

/** Runs `use` with `host` served, its calls that last kept alive every `keepAliveMs`, on the port given it. */
async function serving<A>(host: HarnessHost["Service"], keepAliveMs: number, use: (port: number) => Promise<A>): Promise<A> {
  const scope = Effect.runSync(Scope.make());
  try {
    const { port } = await Effect.runPromise(Scope.provide(Effect.provideService(serveHost({ port: 0, host: "127.0.0.1", conversationId: CONVERSATION, token: "host-token", keepAliveMs }), HarnessHost, host), scope));
    return await use(port);
  } finally {
    await Effect.runPromise(Scope.close(scope, Exit.void));
  }
}

test("a turn longer than a client waits on a quiet connection is answered, kept alive meanwhile, as one not kept alive is not", { timeout: 30_000 }, async () => {
  const started = { count: 0 };
  // Kept alive every 100 ms, a turn of 1.5 s reaches a client that gives up after 500 ms quiet.
  const kept = await serving(slowHost(1_500, started), 100, (port) => called(port, HOST_PATHS.turns, START, 500, 5_000));
  assert.equal(kept.gaveUp, false);
  assert.ok(kept.lines.filter((line) => JSON.stringify(line) === JSON.stringify({ alive: true })).length >= 5);
  assert.deepEqual(answerOf(kept.lines), "pending-1");
  // Kept alive less often than the client waits, it is given up on.
  const quiet = await serving(slowHost(1_500, started), 5_000, (port) => called(port, HOST_PATHS.turns, START, 500, 5_000));
  assert.equal(quiet.gaveUp, true);
});

test("a host says it serves to anyone, as a pool's pod is ready only once it is bound, and nothing else but to its token's bearer", async () => {
  await serving(slowHost(0, { count: 0 }), 100, async (port) => {
    const health = await fetch(`http://127.0.0.1:${port}/healthz`);
    assert.deepEqual([health.status, await health.json()], [200, { ok: true }]);
    const status = await fetch(`http://127.0.0.1:${port}${HOST_PATHS.status}`, { method: "POST", body: JSON.stringify({ conversationId: CONVERSATION }) });
    assert.equal(status.status, 401);
  });
});

test("a reservation, quiet for longer than a client waits, is kept alive", { timeout: 30_000 }, async () => {
  await serving(slowHost(0, { count: 0 }), 100, async (port) => {
    const held = await called(port, HOST_PATHS.reserve, { conversationId: CONVERSATION }, 500, 1_500);
    assert.equal(held.gaveUp, false);
    assert.ok(held.lines.some((line) => (line as { readonly held?: boolean }).held === true));
    assert.ok(held.lines.filter((line) => (line as { readonly alive?: boolean }).alive === true).length >= 5);
  });
});

test("a call whose work never ends is interrupted as the host stops, which waits for it no longer", { timeout: 30_000 }, async () => {
  let asked: () => void = () => {};
  const reached = new Promise<void>((resolve) => (asked = resolve));
  const host = HarnessHost.of({ ...slowHost(0, { count: 0 }), status: () => Effect.sync(() => asked()).pipe(Effect.andThen(Effect.never)) });
  const scope = Effect.runSync(Scope.make());
  const { port } = await Effect.runPromise(Scope.provide(Effect.provideService(serveHost({ port: 0, host: "127.0.0.1", conversationId: CONVERSATION, token: "host-token" }), HarnessHost, host), scope));
  const call = fetch(`http://127.0.0.1:${port}${HOST_PATHS.status}`, {
    method: "POST",
    headers: { authorization: "Bearer host-token", "content-type": "application/json" },
    body: JSON.stringify({ conversationId: CONVERSATION }),
  }).catch(() => null);
  await reached;
  const stoppedAt = Date.now();
  const stopped = await Promise.race([Effect.runPromise(Scope.close(scope, Exit.void)).then(() => true), new Promise<false>((resolve) => setTimeout(() => resolve(false), 5_000))]);
  assert.ok(stopped, "the host did not stop within 5 s");
  assert.ok(Date.now() - stoppedAt < 3_000, `the host stopped ${Date.now() - stoppedAt} ms after it was told`);
  await call;
});

/** A call to `path` with `body` whose answer streams: `begun` once its first line has come, `ended` once its connection has closed. */
function streamed(port: number, path: string, body: object): { readonly begun: Promise<void>; readonly ended: Promise<void> } {
  let begin: () => void = () => {};
  const begun = new Promise<void>((resolve) => (begin = resolve));
  const ended = new Promise<void>((resolve) => {
    const sent = request({ host: "127.0.0.1", port, path, method: "POST", headers: { authorization: "Bearer host-token", "content-type": "application/json" } }, (answer) => {
      answer.once("data", () => begin());
      answer.on("error", () => {});
      answer.once("close", () => resolve());
    });
    sent.on("error", () => resolve());
    sent.end(JSON.stringify(body));
  });
  return { begun, ended };
}

test("a reservation and a turn whose answers stream as the host stops are ended at once, the stop waiting for neither", { timeout: 30_000 }, async () => {
  const scope = Effect.runSync(Scope.make());
  const served = serveHost({ port: 0, host: "127.0.0.1", conversationId: CONVERSATION, token: "host-token", keepAliveMs: 100, stopWaitMs: 10_000 });
  const { port } = await Effect.runPromise(Scope.provide(Effect.provideService(served, HarnessHost, slowHost(60_000, { count: 0 })), scope));
  const reservation = streamed(port, HOST_PATHS.reserve, { conversationId: CONVERSATION });
  const turn = streamed(port, HOST_PATHS.turns, START);
  await Promise.all([reservation.begun, turn.begun]);
  // Their handlers have answered: what is left of each its answer's writing, which the stop ends as it begins.
  const stoppedAt = Date.now();
  await Effect.runPromise(Scope.close(scope, Exit.void));
  assert.ok(Date.now() - stoppedAt < 2_000, `the host stopped ${Date.now() - stoppedAt} ms after it was told`);
  await Promise.all([reservation.ended, turn.ended]);
});

test("a call that changes something, as a steer, runs to its end though its caller goes away", { timeout: 30_000 }, async () => {
  let begun: () => void = () => {};
  const asked = new Promise<void>((resolve) => (begun = resolve));
  const steered: string[] = [];
  const host = HarnessHost.of({
    ...slowHost(0, { count: 0 }),
    steer: (_conversationId, prompt) => Effect.sync(() => begun()).pipe(Effect.andThen(Effect.sleep("500 millis")), Effect.andThen(Effect.sync(() => steered.push(prompt))), Effect.as(Option.some(true))),
  });
  await serving(host, 100, async (port) => {
    const going = new AbortController();
    void fetch(`http://127.0.0.1:${port}${HOST_PATHS.steer}`, {
      method: "POST",
      headers: { authorization: "Bearer host-token", "content-type": "application/json" },
      body: JSON.stringify({ conversationId: CONVERSATION, prompt: "this way", fileIds: [] }),
      signal: going.signal,
    }).catch(() => null);
    await asked;
    going.abort();
    await new Promise((resolve) => setTimeout(resolve, 1_000));
    assert.deepEqual(steered, ["this way"]);
  });
});
