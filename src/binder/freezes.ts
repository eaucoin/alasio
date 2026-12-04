/**
 * The freezes of bound pods, as the front passes requests to them: what keeps a request from
 * reaching a pod frozen, or one being frozen, where nothing would answer it until the pod was
 * thawed. Each binding, by its pool's namespace and its key, is running, freezing, frozen or
 * thawing, as this replica froze and thawed it; one it knows nothing of runs.
 *
 * - A freeze (freezing) runs while no other freeze or thaw of the binding does, the binding
 *   freezing meanwhile: frozen after where it says it froze its pod, running where it did not,
 *   and frozen, so the next request binds it again, which thaws it, where it failed, as it may
 *   have paused its pod. It is told whether a request of the binding came since it began, or is
 *   under way (FreezeWindow): one that comes wakes its settle at once, so a freeze is given up
 *   rather than waited out; one that comes as it pauses the pod waits for it, and finds it
 *   thawed at once.
 * - A thaw (thawing) waits for a freeze under way, the binding thawing meanwhile, and leaves it
 *   running; a freeze in its settle is told of it as of a request, and given up.
 * - A request, before it is passed (entering), waits for a freeze or thaw under way, and is told
 *   whether the binding is frozen: one frozen is passed only once a bind of it, which thaws it,
 *   is through (ran). One passed is under way until it has its answer, or its stream has
 *   started (left), and a freeze is given up while it is.
 *
 * Another replica's requests are not seen here: the binding's Lease says it is frozen as a
 * freeze begins (./bindings.ts TIER_ANNOTATION), which the bindings' watch tells every replica
 * of (./live.ts), and its active stamp, which a freeze reads before and after it pauses the pod.
 */
import { Deferred, Effect, Exit, Semaphore } from "effect";

import type { Pool } from "./names.ts";

/** Whether a binding runs, is being frozen, is frozen, or is being thawed, as the module says. */
export type FreezeState = "running" | "freezing" | "frozen" | "thawing";

/** What a freeze is told of the requests of its binding while it runs, as the module says. */
export interface FreezeWindow {
  /** Waits `ms`, or less where a request of the binding, or a thaw, comes meanwhile: whether none came, nor is any under way. */
  readonly settle: (ms: number) => Effect.Effect<boolean>;
  /** Whether no request of the binding, nor a thaw, has come since the freeze began, and none is under way. */
  readonly quiet: Effect.Effect<boolean>;
}

/** The freezes of bound pods, as the module says. */
export interface Freezes {
  /** Runs `freeze` of the binding of `key` in `pool`, as the module says, which says whether it left its pod frozen or running. */
  readonly freezing: <E, R>(pool: Pool, key: string, freeze: (window: FreezeWindow) => Effect.Effect<"frozen" | "running", E, R>) => Effect.Effect<"frozen" | "running", E, R>;
  /** Runs `thaw` of the binding of `key` in `pool`, as the module says. */
  readonly thawing: <A, E, R>(pool: Pool, key: string, thaw: Effect.Effect<A, E, R>) => Effect.Effect<A, E, R>;
  /** A request of `key` in `pool` to be passed to its pod, as the module says: `frozen`, to be bound again first, or `running`, under way until `left`. */
  readonly entering: (pool: Pool, key: string) => Effect.Effect<"running" | "frozen">;
  /** The request of `key` in `pool` that `entering` let through has its answer, or its stream has started. */
  readonly left: (pool: Pool, key: string) => Effect.Effect<void>;
  /** A bind of `key` in `pool` is through, its binding serving: running, as another replica's thaw leaves it, unless a freeze or thaw of it runs here. */
  readonly ran: (pool: Pool, key: string) => Effect.Effect<void>;
  /** What the binding of `key` in `pool` is now, as the module says. */
  readonly stateOf: (pool: Pool, key: string) => FreezeState;
}

/** What is kept of a binding while it is not simply running with no request under way. */
interface Entry {
  state: FreezeState;
  /** How many requests and thaws of it have come, ever, and how many requests are under way. */
  seen: number;
  underWay: number;
  /** How many freezes, thaws and requests hold its lock, or wait for it. */
  holding: number;
  readonly lock: Semaphore.Semaphore;
  /** What wakes the settle of a freeze under way, as a request or a thaw comes. */
  woken: Deferred.Deferred<void> | null;
}

/** The freezes of this replica's bound pods, as the module says. */
export const makeFreezes = (): Freezes => {
  const entries = new Map<string, Entry>();
  const slot = (pool: Pool, key: string) => `${pool.namespace}/${key}`;
  const entryOf = (pool: Pool, key: string): Entry => {
    const known = entries.get(slot(pool, key));
    if (known) return known;
    const made: Entry = { state: "running", seen: 0, underWay: 0, holding: 0, lock: Semaphore.makeUnsafe(1), woken: null };
    entries.set(slot(pool, key), made);
    return made;
  };
  /** Forgets `entry` of `key` in `pool` where it runs and nothing holds it: a binding known of no more runs. */
  const forget = (pool: Pool, key: string, entry: Entry): void => {
    if (entry.state === "running" && entry.underWay === 0 && entry.holding === 0 && entries.get(slot(pool, key)) === entry) entries.delete(slot(pool, key));
  };
  /** A request or a thaw of `entry` came: seen, and a freeze's settle woken. */
  const came = (entry: Entry): void => {
    entry.seen += 1;
    if (entry.woken) Deferred.doneUnsafe(entry.woken, Exit.void);
  };
  /** `effect` run under `entry`'s lock, held meanwhile, `entry` forgotten after where nothing else holds it. */
  const held = <A, E, R>(pool: Pool, key: string, entry: Entry, effect: Effect.Effect<A, E, R>): Effect.Effect<A, E, R> =>
    Effect.suspend(() => {
      entry.holding += 1;
      return Semaphore.withPermit(entry.lock)(effect).pipe(Effect.ensuring(Effect.sync(() => {
        entry.holding -= 1;
        forget(pool, key, entry);
      })));
    });

  return {
    freezing: (pool, key, freeze) =>
      Effect.suspend(() => {
        const entry = entryOf(pool, key);
        return held(pool, key, entry, Effect.suspend(() => {
          entry.state = "freezing";
          const woken = Deferred.makeUnsafe<void>();
          entry.woken = woken;
          const since = entry.seen;
          const quiet = Effect.sync(() => entry.seen === since && entry.underWay === 0);
          const settle = (ms: number) => Effect.raceFirst(Effect.sleep(ms), Deferred.await(woken)).pipe(Effect.andThen(quiet));
          return freeze({ settle, quiet }).pipe(
            Effect.onExit((exit) => Effect.sync(() => {
              entry.woken = null;
              // Failed, it may have paused its pod: frozen, so a request binds it again, which thaws it.
              entry.state = Exit.isSuccess(exit) ? exit.value : "frozen";
            })),
          );
        }));
      }),
    thawing: (pool, key, thaw) =>
      Effect.suspend(() => {
        const entry = entryOf(pool, key);
        came(entry);
        return held(pool, key, entry, Effect.suspend(() => {
          entry.state = "thawing";
          return thaw.pipe(Effect.onExit((exit) => Effect.sync(() => void (entry.state = Exit.isSuccess(exit) ? "running" : "frozen"))));
        }));
      }),
    entering: (pool, key) =>
      Effect.suspend(() => {
        const entry = entryOf(pool, key);
        came(entry);
        // A freeze or thaw under way waited for, as its lock is free once it is through.
        const waited = entry.state === "freezing" || entry.state === "thawing" ? held(pool, key, entry, Effect.void) : Effect.void;
        return waited.pipe(Effect.andThen(Effect.sync(() => {
          if (entry.state === "frozen") return "frozen" as const;
          entry.underWay += 1;
          return "running" as const;
        })));
      }),
    left: (pool, key) =>
      Effect.sync(() => {
        const entry = entries.get(slot(pool, key));
        if (!entry) return;
        entry.underWay = Math.max(0, entry.underWay - 1);
        came(entry);
        forget(pool, key, entry);
      }),
    ran: (pool, key) =>
      Effect.sync(() => {
        const entry = entries.get(slot(pool, key));
        if (!entry || entry.state !== "frozen" || entry.holding > 0) return;
        entry.state = "running";
        forget(pool, key, entry);
      }),
    stateOf: (pool, key) => entries.get(slot(pool, key))?.state ?? "running",
  };
};
