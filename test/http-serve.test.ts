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

import { Deferred, Effect, Exit, Logger, Scope } from "effect";
import { HttpServerResponse } from "effect/http";

import { changes, type RequestKind, serveBounded, WAITS } from "../src/shared/http-serve.ts";

/** What `answered` resolves to within 5 s of real time, or null. */
const within = <A>(answered: Promise<A>): Promise<A | null> => Promise.race([answered, new Promise<null>((resolve) => setTimeout(() => resolve(null), 5_000))]);

/** The requests of a path starting `/change` change something within 1 s; every other waits. */
const kindOf = (_method: string, url: string): RequestKind => (url.startsWith("/change") ? changes(1_000) : WAITS);

/** Serves `handle` in a scope of its own, as the tests' server: its port, and what stops it, saying how long that took. */
const serving = (handle: Effect.Effect<HttpServerResponse.HttpServerResponse>) =>
  Effect.gen(function*() {
    const scope = yield* Scope.make();
    const { port } = yield* serveBounded(handle, { server: () => createServer(), port: 0, host: "127.0.0.1", name: "the test's server", kindOf, stopWaitMs: 1_000 }).pipe(
      Scope.provide(scope),
    );
    const stop = Effect.suspend(() => {
      const stoppedAt = Date.now();
      return Scope.close(scope, Exit.void).pipe(Effect.map(() => Date.now() - stoppedAt));
    });
    return { port, stop };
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

test("a server's stop interrupts the waits under way at once, waits for a change under way until it ends within its bound, and leaves one past its bound, saying its route and age", async () => {
  const logged: string[] = [];
  await Effect.runPromise(Effect.gen(function*() {
    // A wait that never ends: interrupted at once.
    const waiting = yield* Deferred.make<void>();
    const wait = yield* serving(Deferred.succeed(waiting, undefined).pipe(Effect.andThen(Effect.never)));
    void fetch(`http://127.0.0.1:${wait.port}/wait`).catch(() => null);
    yield* Deferred.await(waiting);
    const waitStop = yield* wait.stop;
    assert.ok(waitStop < 500, `the server stopped ${waitStop} ms after it was told`);

    // A change that ends within its bound: waited for, its end reached before the stop ends.
    const changing = yield* Deferred.make<void>();
    const changed = yield* Deferred.make<void>();
    const change = yield* serving(Deferred.succeed(changing, undefined).pipe(
      Effect.andThen(Effect.sleep("400 millis")),
      Effect.andThen(Deferred.succeed(changed, undefined)),
      Effect.as(HttpServerResponse.text("changed")),
    ));
    void fetch(`http://127.0.0.1:${change.port}/change`, { method: "POST" }).catch(() => null);
    yield* Deferred.await(changing);
    yield* change.stop;
    assert.ok(yield* Deferred.isDone(changed), "the stop did not wait for the change under way");

    // A change that never ends: waited for until its bound of 1 s, then left, said.
    const stuck = yield* Deferred.make<void>();
    const past = yield* serving(Deferred.succeed(stuck, undefined).pipe(Effect.andThen(Effect.never)));
    void fetch(`http://127.0.0.1:${past.port}/change`, { method: "POST" }).catch(() => null);
    yield* Deferred.await(stuck);
    const pastStop = yield* past.stop;
    assert.ok(pastStop >= 900 && pastStop < 3_000, `the server stopped ${pastStop} ms after it was told, not at its change's bound of 1 s`);
  }).pipe(Effect.provide(Logger.layer([Logger.make(({ message }) => void logged.push([message].flat().join(" ")))]))));
  assert.equal(logged.filter((line) => line.includes("stopped without")).length, 1, logged.join(" | "));
  assert.match(logged.join("\n"), /the test's server stopped without its requests under way, which it waited for their bounds: POST \/change, a change bound to 1 s, under way for \d+ s/u);
});
