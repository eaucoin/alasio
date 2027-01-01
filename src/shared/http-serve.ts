/**
 * An HTTP server of Effect's, as every one of alasio's serves: each request either waits, and
 * can be interrupted, or changes something, and runs to its end, within a bound it states; and a
 * stop that ends the waits under way at once, waits for the changes under way for their bounds,
 * and says any request it leaves.
 *
 * Effect's server runs each request's handler uninterruptibly (effect/http HttpEffect
 * toHandled), and the fibers a handler forks, Effect.all's and Effect.forEach's members
 * among them, inherit that. A race's racers alone are forked interruptible, so that a race, a
 * timeout among them, ends as its winner does; but Effect.all, as one of its members fails,
 * waits for the others to end, so that a member waiting on what never comes holds it, and the
 * request, for ever; its client going away interrupts nothing; and the server's stop waits for
 * every request under way. So each request is classed as it comes (ServeOptions kindOf):
 *
 * - one that waits (a long poll, a wait for a pod, a read) is made interruptible, which its
 *   bounds, its client going away and the stop then end;
 * - one that changes something runs uninterruptibly, as the server runs it, to its end, its
 *   client going away or not, so that it leaves no half of a change behind: its kind states
 *   the most its handler takes from its start, its bound.
 *
 * A request is under way until its handler has ended, and its answer has been written whole or
 * its connection has closed: one whose answer streams (a long-lived line of JSON) is under way
 * after its handler has returned it, and changes nothing more as it is written. The stop
 * interrupts the waits under way at once, each answering as it ends, and closes the connections
 * of the answers that stream, which ends those; it waits for each change its handler runs until
 * it has run its bound from its start, and for the rest `stopWaitMs` at most: a request still
 * under way then is said, by its route and how long it has run, and left, so that the process
 * stops within its grace rather than at its end.
 */
import type { Server } from "node:http";
import * as NodeHttpServer from "@effect/platform-node/NodeHttpServer";
import * as NodeHttpServerRequest from "@effect/platform-node/NodeHttpServerRequest";
import { Effect, Fiber, Scope } from "effect";
import { type HttpServerError, HttpServerRequest, type HttpServerResponse } from "effect/http";

/** How long a server's stop waits, once it has ended the waits and the answers that stream under way, for them to end. */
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
  /** How long its stop waits for the waits and the answers that stream it ended: HTTP_STOP_WAIT_MS, but for tests. */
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
    /**
     * The requests under way, by their route, kind and start, the fiber each runs in and its answer, whether its handler has
     * ended, and whether it answered with an answer that streams, what is left of it its writing, which ends as its
     * connection does.
     */
    const underWay = new Map<
      number,
      {
        readonly route: string;
        readonly kind: RequestKind;
        readonly at: number;
        readonly fiber: Fiber.Fiber<unknown, unknown>;
        readonly response: ReturnType<typeof NodeHttpServerRequest.toServerResponse>;
        handled: boolean;
        streams: boolean;
      }
    >();
    let requests = 0;
    /** Whether the server's stop has begun ending what is under way. */
    let ended = false;
    const tracked = Effect.flatMap(HttpServerRequest.HttpServerRequest, (request) =>
      Effect.withFiber((fiber) => {
        const id = ++requests;
        const kind = kindOf(request.method, request.url);
        const response = NodeHttpServerRequest.toServerResponse(request);
        const entry = { route: `${request.method} ${request.url}`, kind, at: Date.now(), fiber, response, handled: false, streams: false };
        underWay.set(id, entry);
        // Under way until its handler has ended, and its answer has been written whole or its connection has closed: one
        // it streams is written after its handler, and one whose connection closed may run on, uninterruptible.
        const closed = () => response.destroyed || response.writableFinished;
        if (!closed()) response.once("close", () => void (entry.handled && underWay.delete(id)));
        return (kind.waits ? Effect.interruptible(handle) : handle).pipe(
          Effect.tap((answer) =>
            Effect.sync(() => {
              entry.streams = answer.body._tag === "Stream";
              // Answered so as the server stops: ended as those under way as it began were.
              if (entry.streams && ended) response.destroy();
            })
          ),
          Effect.ensuring(Effect.sync(() => {
            entry.handled = true;
            if (closed()) underWay.delete(id);
          })),
        );
      })
    );
    const listening = make();
    // The server in a scope of its own, closed as the outer one is, within the bounds.
    const serving = yield* Scope.make();
    yield* Effect.addFinalizer((exit) =>
      Effect.gen(function*() {
        yield* stopping;
        const now = Date.now();
        ended = true;
        // The waits interrupted, each answering as it ends, and the answers that stream past their handlers, a change's
        // among them, which change nothing more, ended: their connections closed, as such an answer ends as its connection
        // does.
        const ending = [...underWay.values()].filter(({ kind, streams }) => kind.waits || streams);
        yield* Effect.forkDetach(Fiber.interruptAll(ending.map(({ fiber }) => fiber)));
        for (const { response, streams } of ending) if (streams) response.destroy();
        // Until those have had stopWaitMs to end, and each change its handler runs its bound.
        const until = Math.max(now + stopWaitMs, ...[...underWay.values()].map(({ kind, at, streams }) => (kind.waits || streams ? 0 : at + kind.boundMs)));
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
        const left = [...underWay.values()].map(({ route, kind, at, streams }) =>
          `${route}, ${streams ? "its answer streaming" : kind.waits ? "a wait" : `a change bound to ${kind.boundMs / 1000} s`}, under way for ${Math.round((Date.now() - at) / 1000)} s`
        );
        yield* Effect.logWarning(`${name} stopped without its requests under way, which it waited for their bounds: ${left.join("; ") || "none, its connections still open"}`);
      })
    );
    const server = yield* NodeHttpServer.make(() => listening, { port, host }).pipe(Scope.provide(serving));
    yield* server.serve(tracked).pipe(Scope.provide(serving));
    // Listening on a TCP port, its address is an internet one.
    return { port: server.address._tag === "UnixPathAddress" ? port : server.address.port };
  });
