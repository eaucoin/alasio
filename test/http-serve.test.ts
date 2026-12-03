/**
 * The HTTP server every one of alasio's Effect servers serves through (src/shared/http-serve.ts):
 * a request that waits can be interrupted, so that what bounds it ends it; one that changes
 * something runs to its end, its client going away or not, within its bound; and a stop that
 * interrupts the waits under way at once, waits for the changes for their bounds, and says any
 * request it leaves.
 */
import assert from "node:assert/strict";
import { createServer } from "node:http";
import { test } from "node:test";

import { Deferred, Effect, Exit, Fiber, Logger, Scope } from "effect";
import { HttpServerResponse } from "effect/http";

import { changes, type RequestKind, serveBounded, WAITS } from "../src/shared/http-serve.ts";

/** What `answered` resolves to within 5 s of real time, or null. */
const within = async <A>(answered: Promise<A>): Promise<A | null> => {
  let bound: NodeJS.Timeout | undefined;
  try {
    return await Promise.race([answered, new Promise<null>((resolve) => (bound = setTimeout(() => resolve(null), 5_000)))]);
  } finally {
    clearTimeout(bound);
  }
};

/**
 * Serves `handle` in a scope of its own, as the tests' server, the requests of a path starting `/change` changing
 * something within `boundMs`, every other waiting, its stop waiting `boundMs` for its waits too: its port, and what stops it.
 */
const serving = (handle: Effect.Effect<HttpServerResponse.HttpServerResponse>, boundMs = 1_000) =>
  Effect.gen(function*() {
    const scope = yield* Scope.make();
    const kindOf = (_method: string, url: string): RequestKind => (url.startsWith("/change") ? changes(boundMs) : WAITS);
    const { port } = yield* serveBounded(handle, { server: () => createServer(), port: 0, host: "127.0.0.1", name: "the test's server", kindOf, stopWaitMs: boundMs }).pipe(
      Scope.provide(scope),
    );
    return { port, stop: Scope.close(scope, Exit.void) };
  });

test("a request that waits on what never comes is ended as what bounds it fails, as it can be interrupted", async () => {
  await Effect.runPromise(Effect.gen(function*() {
    // Its wait never ends, beside a bound of 300 ms that fails, which ends it, answering 504, as a resume's wait for its
    // pod's addresses ends as its wait for its pod fails.
    const never = yield* Deferred.make<void>();
    const handle = Effect.all([Effect.fail("too long").pipe(Effect.delay("300 millis")), Deferred.await(never)], { concurrency: 2 }).pipe(
      Effect.as(HttpServerResponse.text("done")),
      Effect.catch(() => Effect.succeed(HttpServerResponse.text("too long", { status: 504 }))),
    );
    const { port, stop } = yield* serving(handle);
    const status = yield* Effect.promise(() => within(fetch(`http://127.0.0.1:${port}/wait`).then((response) => response.status)));
    assert.equal(status, 504);
    yield* stop;
  }));
});

test("a request that changes something runs to its end though its client goes away", async () => {
  await Effect.runPromise(Effect.gen(function*() {
    const begun = yield* Deferred.make<void>();
    const ended = yield* Deferred.make<void>();
    const handle = Deferred.succeed(begun, undefined).pipe(
      Effect.andThen(Effect.sleep("500 millis")),
      Effect.andThen(Deferred.succeed(ended, undefined)),
      Effect.as(HttpServerResponse.text("changed")),
    );
    const { port, stop } = yield* serving(handle);
    const going = new AbortController();
    void fetch(`http://127.0.0.1:${port}/change`, { method: "POST", signal: going.signal }).catch(() => null);
    yield* Deferred.await(begun);
    going.abort();
    assert.notEqual(yield* Effect.promise(() => within(Effect.runPromise(Deferred.await(ended)))), null, "the change did not run to its end");
    yield* stop;
  }));
});

test("a server's stop interrupts the waits under way, waits for a change under way until it ends, and leaves one past its bound, saying its route and age", async (t) => {
  const logged: string[] = [];
  // Its calls given up as the test ends, as a stop that leaves a request leaves its connection open.
  const calls = new AbortController();
  t.after(() => calls.abort());
  await Effect.runPromise(Effect.gen(function*() {
    // A wait that never ends: interrupted, the stop ending though its bound is far off, nothing said.
    const waiting = yield* Deferred.make<void>();
    const wait = yield* serving(Deferred.succeed(waiting, undefined).pipe(Effect.andThen(Effect.never)), 60_000);
    void fetch(`http://127.0.0.1:${wait.port}/wait`, { signal: calls.signal }).catch(() => null);
    yield* Deferred.await(waiting);
    yield* wait.stop;
    assert.deepEqual(logged, []);

    // A change under way until let go, its bound far off: the stop ends only once it has, its end before the stop's.
    const changing = yield* Deferred.make<void>();
    const letGo = yield* Deferred.make<void>();
    const changed = yield* Deferred.make<void>();
    const change = yield* serving(
      Deferred.succeed(changing, undefined).pipe(
        Effect.andThen(Deferred.await(letGo)),
        Effect.andThen(Deferred.succeed(changed, undefined)),
        Effect.as(HttpServerResponse.text("changed")),
      ),
      60_000,
    );
    void fetch(`http://127.0.0.1:${change.port}/change`, { method: "POST", signal: calls.signal }).catch(() => null);
    yield* Deferred.await(changing);
    const stopping = yield* Effect.forkChild(change.stop);
    yield* Effect.promise(() => new Promise((resolve) => setTimeout(resolve, 300)));
    assert.equal(stopping.pollUnsafe(), undefined, "the stop ended before the change under way");
    yield* Deferred.succeed(letGo, undefined);
    yield* Fiber.join(stopping);
    assert.ok(yield* Deferred.isDone(changed), "the stop ended before the change under way");
    assert.deepEqual(logged, []);

    // A change that never ends, its bound short: the stop ends all the same, saying it left it.
    const stuck = yield* Deferred.make<void>();
    const past = yield* serving(Deferred.succeed(stuck, undefined).pipe(Effect.andThen(Effect.never)), 100);
    void fetch(`http://127.0.0.1:${past.port}/change`, { method: "POST", signal: calls.signal }).catch(() => null);
    yield* Deferred.await(stuck);
    yield* past.stop;
  }).pipe(Effect.provide(Logger.layer([Logger.make(({ message }) => void logged.push([message].flat().join(" ")))]))));
  assert.equal(logged.length, 1, logged.join(" | "));
  assert.match(logged[0] ?? "", /the test's server stopped without its requests under way, which it waited for their bounds: POST \/change, a change bound to 0\.1 s, under way for \d+ s/u);
});

test("a server's stop that leaves a request closes its idle connections no more once it has, holding the process open by nothing of its own", async (t) => {
  const calls = new AbortController();
  t.after(() => calls.abort());
  // The node server, counting each time its idle connections are closed.
  let closes = 0;
  const server = () => {
    const made = createServer();
    const close = made.closeIdleConnections.bind(made);
    made.closeIdleConnections = () => {
      closes += 1;
      close();
    };
    return made;
  };
  await Effect.runPromise(Effect.gen(function*() {
    const scope = yield* Scope.make();
    const stuck = yield* Deferred.make<void>();
    const handle = Deferred.succeed(stuck, undefined).pipe(Effect.andThen(Effect.never));
    const { port } = yield* serveBounded(handle, { server, port: 0, host: "127.0.0.1", name: "the test's server", kindOf: () => changes(500), stopWaitMs: 100 }).pipe(
      Scope.provide(scope),
      Effect.provide(Logger.layer([])),
    );
    void fetch(`http://127.0.0.1:${port}/change`, { method: "POST", signal: calls.signal }).catch(() => null);
    yield* Deferred.await(stuck);
    yield* Scope.close(scope, Exit.void);
    // Its connections closed while it waited, and no more after.
    assert.ok(closes > 0, "the stop closed no idle connection as it waited");
    const left = closes;
    yield* Effect.promise(() => new Promise((resolve) => setTimeout(resolve, 500)));
    assert.equal(closes, left, "the stop went on closing idle connections after it left the request");
  }));
});
