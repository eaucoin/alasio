/**
 * What the API server holds of a kind in one namespace, by a label selector, as a watch keeps it:
 * every object there is, listed by the watch's first events, then each change as it comes, with
 * no call to the API server per look. A watch that ends, as the API server ends one now and then
 * or its connection is lost, is watched again from the last version it saw, so it misses no change
 * between, and listed anew only where the API server keeps no change from that far back (410).
 * What it holds is said only once its first list has sent every object there was, and only while
 * it has heard something, a change or a bookmark, within `knownForMs`: otherwise null, for its
 * caller to ask the API server itself.
 */
import type { KubernetesObject } from "@kubernetes/client-node";
import { Cause, Clock, Effect, type Scope, Stream } from "effect";

import { hasStatus, INITIAL_EVENTS_END, type KubeClient, WATCH_SILENCE_MS } from "./client.ts";

/** How long a watch that failed waits before it watches again. */
const RETRY_MS = 1_000;

/** What a watch of a kind keeps, as the module says. */
export interface Watched<T extends KubernetesObject> {
  /** Every object there is now, as the watch says it; null where it cannot say. */
  readonly current: Effect.Effect<readonly T[] | null>;
  /** The object `name`, as the watch says it: undefined where there is none; null where it cannot say. */
  readonly named: (name: string) => Effect.Effect<T | undefined | null>;
}

/** The objects `plural` of `apiVersion` in `namespace` that `labelSelector` selects, watched as the module says while the scope lasts. */
export const watchedList = <T extends KubernetesObject>(
  kube: KubeClient["Service"],
  { apiVersion, plural, namespace, labelSelector, knownForMs = WATCH_SILENCE_MS }: {
    readonly apiVersion: string;
    readonly plural: string;
    readonly namespace: string;
    readonly labelSelector: string;
    readonly knownForMs?: number;
  },
): Effect.Effect<Watched<T>, never, Scope.Scope> =>
  Effect.gen(function*() {
    // What the watch holds once its first list has sent it all, by name; and when it last heard anything.
    let held: Map<string, T> | null = null;
    let heard = 0;
    // The last version it saw of what it holds, to be watched again from; none until a list has sent every object there was.
    let from: string | undefined;
    const once = Effect.suspend(() => {
      const listing = from === undefined;
      const objects = listing ? new Map<string, T>() : held ?? new Map<string, T>();
      let caughtUp = !listing;
      return kube.watch(apiVersion, plural, namespace, labelSelector, from).pipe(
        Stream.runForEach(({ type, object }) =>
          Effect.gen(function*() {
            const now = yield* Clock.currentTimeMillis;
            if (type === "BOOKMARK") {
              if (listing && object.metadata?.annotations?.[INITIAL_EVENTS_END] === "true") {
                caughtUp = true;
                held = objects;
              }
            } else if (type === "DELETED") objects.delete(object.metadata?.name ?? "");
            else objects.set(object.metadata?.name ?? "", object as T);
            if (!caughtUp) return;
            from = object.metadata?.resourceVersion ?? from;
            heard = now;
          })
        ),
        Effect.catchIf(hasStatus(410), () => Effect.sync(() => void (from = undefined))),
        // Whatever ends it, but its scope's end, watched again after a while.
        Effect.catchCause((cause) => Effect.logWarning(`watching the ${plural} of ${namespace} failed: ${Cause.pretty(cause)}`).pipe(Effect.andThen(Effect.sleep(RETRY_MS)))),
      );
    });
    yield* Effect.forkScoped(Effect.forever(once));
    const fresh = Effect.map(Clock.currentTimeMillis, (now) => (held !== null && now - heard < knownForMs ? held : null));
    return {
      current: Effect.map(fresh, (known) => (known === null ? null : [...known.values()])),
      named: (name) => Effect.map(fresh, (known) => (known === null ? null : known.get(name))),
    };
  });
