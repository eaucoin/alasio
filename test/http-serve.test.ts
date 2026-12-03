/**
 * The HTTP server every one of alasio's Effect servers serves through (src/shared/http-serve.ts):
 * each request interruptible, so that what bounds it ends it, and a stop that interrupts the
 * requests under way and waits for them for its bound at most, saying any it leaves.
 */
import assert from "node:assert/strict";
import { createServer } from "node:http";
import { test } from "node:test";

import { Deferred, Effect, Exit, Logger, Scope } from "effect";
import { HttpServerResponse } from "effect/http";

import { serveInterruptibly } from "../src/shared/http-serve.ts";

/** What `answered` resolves to within 5 s of real time, or null. */
const within = <A>(answered: Promise<A>): Promise<A | null> => Promise.race([answered, new Promise<null>((resolve) => setTimeout(() => resolve(null), 5_000))]);

test("a request whose work never ends is ended as what bounds it fails, as its handler can be interrupted", async () => {
  await Effect.runPromise(Effect.scoped(Effect.gen(function*() {
    // Its work never ends, beside a bound of 300 ms that fails, which ends it, answering 504, as a resume's wait for its
    // pod's addresses ends as its wait for its pod fails.
    const never = yield* Deferred.make<void>();
    const handle = Effect.all([Effect.fail("too long").pipe(Effect.delay("300 millis")), Deferred.await(never)], { concurrency: 2 }).pipe(
      Effect.as(HttpServerResponse.text("done")),
      Effect.catch(() => Effect.succeed(HttpServerResponse.text("too long", { status: 504 }))),
    );
    const { port } = yield* serveInterruptibly(handle, { server: () => createServer(), port: 0, host: "127.0.0.1", name: "the test's server" });
    const status = yield* Effect.promise(() => within(fetch(`http://127.0.0.1:${port}/`).then((response) => response.status)));
    assert.equal(status, 504);
  })));
});

/**
 * How long, in milliseconds, a server of `work` (given what it says once it is under way) took to stop once a
 * request of it was under way, its bound 1 s.
 */
const stopTime = (work: (reached: Deferred.Deferred<void>) => Effect.Effect<HttpServerResponse.HttpServerResponse>) =>
  Effect.gen(function*() {
    const reached = yield* Deferred.make<void>();
    const scope = yield* Scope.make();
    const { port } = yield* serveInterruptibly(work(reached), { server: () => createServer(), port: 0, host: "127.0.0.1", name: "the test's server", stopWaitMs: 1_000 }).pipe(
      Scope.provide(scope),
    );
    void fetch(`http://127.0.0.1:${port}/held`, { method: "POST" }).catch(() => null);
    yield* Deferred.await(reached);
    const stoppedAt = Date.now();
    yield* Scope.close(scope, Exit.void);
    return Date.now() - stoppedAt;
  });

test("a server's stop interrupts the requests under way at once, and leaves one its interruption cannot reach once its bound has passed, saying its route and age", async () => {
  const logged: string[] = [];
  const [interrupted, held] = await Effect.runPromise(Effect.all([
    stopTime((reached) => Deferred.succeed(reached, undefined).pipe(Effect.andThen(Effect.never))),
    stopTime((reached) => Deferred.succeed(reached, undefined).pipe(Effect.andThen(Effect.never), Effect.uninterruptible)),
  ]).pipe(Effect.provide(Logger.layer([Logger.make(({ message }) => void logged.push([message].flat().join(" ")))]))));
  assert.ok(interrupted < 1_000, `the server stopped ${interrupted} ms after it was told`);
  assert.ok(held >= 1_000 && held < 3_000, `the server stopped ${held} ms after it was told, not after its bound of 1 s`);
  assert.equal(logged.filter((line) => line.includes("stopped without")).length, 1);
  assert.match(logged.join("\n"), /the test's server stopped without its requests under way, which it waited 1 s for once interrupted: POST \/held, under way for \d+ s/u);
});
