/**
 * An HTTP server of Effect's, as every one of alasio's serves: each request interruptible, and
 * a stop that interrupts the requests under way and waits for them for a bound, saying any it
 * leaves.
 *
 * Effect's server runs each request's handler uninterruptibly (effect/http HttpEffect
 * toHandled), and what a handler forks inherits that: nothing then interrupts what a request
 * waits on, not what bounds its waits (Effect.timeout, Effect.all, a race), not its client going
 * away, not the server's stop, which waits for the requests under way, for ever where one waits
 * on something that never comes. Each request is made interruptible here, before its handler
 * runs; and the stop interrupts those under way at once, rather than once the server has waited
 * for their connections to end, then waits for them `stopWaitMs` at most: one still under way
 * then is said, by its route and how long it has run, and left, so that the process stops within
 * its grace rather than at its end.
 */
import type { Server } from "node:http";
import * as NodeHttpServer from "@effect/platform-node/NodeHttpServer";
import { Effect, Fiber, Scope } from "effect";
import { type HttpServerError, HttpServerRequest, type HttpServerResponse } from "effect/http";

/** How long a server's stop waits, once it has interrupted the requests under way, for them to end. */
export const HTTP_STOP_WAIT_MS = 10_000;

export interface ServeOptions {
  /** What makes the node server, configured as the caller needs. */
  readonly server: () => Server;
  readonly port: number;
  readonly host: string;
  /** What the server is, as its stop's warning names it: "the node agent's API". */
  readonly name: string;
  /** How long its stop waits for the requests it interrupted: HTTP_STOP_WAIT_MS, but for tests. */
  readonly stopWaitMs?: number;
  /** What its stop does first, before it interrupts the requests under way. */
  readonly stopping?: Effect.Effect<void>;
  /** Whether its stop cuts every connection once it has interrupted the requests, as a server of long-held requests does. */
  readonly cutConnections?: boolean;
}

/** Serves `handle` as the module says, until the scope closes: the port it listens on. */
export const serveInterruptibly = <E, R>(
  handle: Effect.Effect<HttpServerResponse.HttpServerResponse, E, R | HttpServerRequest.HttpServerRequest>,
  { server: make, port, host, name, stopWaitMs = HTTP_STOP_WAIT_MS, stopping = Effect.void, cutConnections = false }: ServeOptions,
): Effect.Effect<{ readonly port: number }, HttpServerError.ServeError, Scope.Scope | Exclude<Exclude<R, HttpServerRequest.HttpServerRequest>, Scope.Scope>> =>
  Effect.gen(function*() {
    /** The requests under way, by their route and start, and the fiber each runs in. */
    const underWay = new Map<number, { readonly route: string; readonly at: number; readonly fiber: Fiber.Fiber<unknown, unknown> }>();
    let requests = 0;
    const tracked = Effect.flatMap(HttpServerRequest.HttpServerRequest, (request) =>
      Effect.withFiber((fiber) => {
        const id = ++requests;
        underWay.set(id, { route: `${request.method} ${request.url}`, at: Date.now(), fiber });
        return handle.pipe(Effect.interruptible, Effect.ensuring(Effect.sync(() => underWay.delete(id))));
      })
    );
    const listening = make();
    // The server in a scope of its own, closed as the outer one is, within the bound.
    const serving = yield* Scope.make();
    yield* Effect.addFinalizer((exit) =>
      Effect.gen(function*() {
        yield* stopping;
        yield* Effect.forkDetach(Fiber.interruptAll([...underWay.values()].map(({ fiber }) => fiber)));
        if (cutConnections) {
          listening.close();
          listening.closeAllConnections();
        }
        const closing = yield* Effect.forkDetach(Scope.close(serving, exit));
        const stopped = yield* Effect.callback<boolean>((resume) => {
          const timer = setTimeout(() => resume(Effect.succeed(false)), stopWaitMs);
          const unobserved = closing.addObserver(() => {
            clearTimeout(timer);
            resume(Effect.succeed(true));
          });
          return Effect.sync(() => {
            clearTimeout(timer);
            unobserved();
          });
        });
        if (stopped) return;
        const now = Date.now();
        const left = [...underWay.values()].map(({ route, at }) => `${route}, under way for ${Math.round((now - at) / 1000)} s`);
        yield* Effect.logWarning(
          `${name} stopped without its requests under way, which it waited ${stopWaitMs / 1000} s for once interrupted: ${left.join("; ") || "none, its connections still open"}`,
        );
      })
    );
    const server = yield* NodeHttpServer.make(() => listening, { port, host }).pipe(Scope.provide(serving));
    yield* server.serve(tracked).pipe(Scope.provide(serving));
    // Listening on a TCP port, its address is an internet one.
    return { port: server.address._tag === "UnixPathAddress" ? port : server.address.port };
  });
