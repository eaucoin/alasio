/**
 * An HTTP server of Effect's, as every one of alasio's serves: each request either waits, and
 * can be interrupted, or changes something, and runs to its end, within a bound it states; and a
 * stop that interrupts the waits under way at once, waits for the changes under way for their
 * bounds, and says any request it leaves.
 *
 * Effect's server runs each request's handler uninterruptibly (effect/http HttpEffect
 * toHandled), and what a handler forks inherits that: nothing then interrupts what a request
 * waits on, not what bounds its waits (Effect.timeout, Effect.all, a race), not its client going
 * away, not the server's stop, which waits for the requests under way, for ever where one waits
 * on something that never comes. So each request is classed as it comes (ServeOptions kindOf):
 *
 * - one that waits (a long poll, a wait for a pod, a read) is made interruptible, which its
 *   bounds, its client going away and the stop then end;
 * - one that changes something runs uninterruptibly, as the server runs it, to its end, its
 *   client going away or not, so that it leaves no half of a change behind: its kind states
 *   the most it takes, its bound.
 *
 * The stop interrupts the waits under way at once, rather than once the server has waited for
 * their connections to end, and waits for the changes under way until each has run its bound,
 * and for the waits `stopWaitMs` at most: one still under way then is said, by its route and how
 * long it has run, and left, so that the process stops within its grace rather than at its end.
 */
import type { Server } from "node:http";
import * as NodeHttpServer from "@effect/platform-node/NodeHttpServer";
import { Effect, Fiber, Scope } from "effect";
import { type HttpServerError, HttpServerRequest, type HttpServerResponse } from "effect/http";

/** How long a server's stop waits, once it has interrupted the waits under way, for them to end. */
export const HTTP_STOP_WAIT_MS = 10_000;

/** How often a stop closes the connections whose requests it has answered. */
const IDLE_CLOSE_MS = 100;

/** What a request is: one that waits, and can be interrupted; or one that changes something, running to its end within `boundMs`. */
export type RequestKind = { readonly waits: true } | { readonly waits: false; readonly boundMs: number };

/** A request that waits. */
export const WAITS: RequestKind = { waits: true };

/** A request that changes something, running to its end within `boundMs`. */
export const changes = (boundMs: number): RequestKind => ({ waits: false, boundMs });

export interface ServeOptions {
  /** What makes the node server, configured as the caller needs. */
  readonly server: () => Server;
  readonly port: number;
  readonly host: string;
  /** What the server is, as its stop's warning names it: "the node agent's API". */
  readonly name: string;
  /** What each request is, by its method and its path (`url`, its query with it). */
  readonly kindOf: (method: string, url: string) => RequestKind;
  /** How long its stop waits for the waits it interrupted: HTTP_STOP_WAIT_MS, but for tests. */
  readonly stopWaitMs?: number;
  /** What its stop does first, before it interrupts the waits under way. */
  readonly stopping?: Effect.Effect<void>;
}

/** Serves `handle` as the module says, until the scope closes: the port it listens on. */
export const serveBounded = <E, R>(
  handle: Effect.Effect<HttpServerResponse.HttpServerResponse, E, R | HttpServerRequest.HttpServerRequest>,
  { server: make, port, host, name, kindOf, stopWaitMs = HTTP_STOP_WAIT_MS, stopping = Effect.void }: ServeOptions,
): Effect.Effect<{ readonly port: number }, HttpServerError.ServeError, Scope.Scope | Exclude<Exclude<R, HttpServerRequest.HttpServerRequest>, Scope.Scope>> =>
  Effect.gen(function*() {
    /** The requests under way, by their route, kind and start, and the fiber each runs in. */
    const underWay = new Map<number, { readonly route: string; readonly kind: RequestKind; readonly at: number; readonly fiber: Fiber.Fiber<unknown, unknown> }>();
    let requests = 0;
    const tracked = Effect.flatMap(HttpServerRequest.HttpServerRequest, (request) =>
      Effect.withFiber((fiber) => {
        const id = ++requests;
        const kind = kindOf(request.method, request.url);
        underWay.set(id, { route: `${request.method} ${request.url}`, kind, at: Date.now(), fiber });
        return (kind.waits ? Effect.interruptible(handle) : handle).pipe(Effect.ensuring(Effect.sync(() => underWay.delete(id))));
      })
    );
    const listening = make();
    // The server in a scope of its own, closed as the outer one is, within the bounds.
    const serving = yield* Scope.make();
    yield* Effect.addFinalizer((exit) =>
      Effect.gen(function*() {
        yield* stopping;
        const now = Date.now();
        const waits = [...underWay.values()].filter(({ kind }) => kind.waits);
        yield* Effect.forkDetach(Fiber.interruptAll(waits.map(({ fiber }) => fiber)));
        // Until the waits have had stopWaitMs to end, and each change its bound.
        const until = Math.max(now + stopWaitMs, ...[...underWay.values()].map(({ kind, at }) => (kind.waits ? 0 : at + kind.boundMs)));
        const closing = yield* Effect.forkDetach(Scope.close(serving, exit));
        const stopped = yield* Effect.callback<boolean>((resume) => {
          const timer = setTimeout(() => {
            // Given up on, what it leaves left as it is: its connections closed by it no more.
            clearInterval(idle);
            unobserved();
            resume(Effect.succeed(false));
          }, Math.max(0, until - Date.now()));
          // A connection whose request has been answered closed as soon, which the server's own stop, closing those idle
          // as it begins, does not do of one idle after.
          const idle = setInterval(() => listening.closeIdleConnections(), IDLE_CLOSE_MS);
          const unobserved = closing.addObserver(() => {
            clearTimeout(timer);
            clearInterval(idle);
            resume(Effect.succeed(true));
          });
          return Effect.sync(() => {
            clearTimeout(timer);
            clearInterval(idle);
            unobserved();
          });
        });
        if (stopped) return;
        const left = [...underWay.values()].map(({ route, kind, at }) =>
          `${route}, ${kind.waits ? "a wait" : `a change bound to ${kind.boundMs / 1000} s`}, under way for ${Math.round((Date.now() - at) / 1000)} s`
        );
        yield* Effect.logWarning(`${name} stopped without its requests under way, which it waited for their bounds: ${left.join("; ") || "none, its connections still open"}`);
      })
    );
    const server = yield* NodeHttpServer.make(() => listening, { port, host }).pipe(Scope.provide(serving));
    yield* server.serve(tracked).pipe(Scope.provide(serving));
    // Listening on a TCP port, its address is an internet one.
    return { port: server.address._tag === "UnixPathAddress" ? port : server.address.port };
  });
