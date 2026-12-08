/**
 * The node agent's freezes of its node's sandboxes: a bound session's pod frozen as it idles,
 * kept with all it holds and its pod, and thawed as its session is asked of again, in the time
 * a resume takes rather than a restore's.
 *
 * A freeze pauses the task of each container of the pod's sandbox through containerd's task API
 * (./containerd.ts), which its gVisor shim does as runsc pauses the sandbox, so containerd and
 * runsc both call it paused, and waits for the `/tasks/paused` event of each, which says it is.
 * Kubelet still calls the pod running and Ready, as its probe passes on gVisor's netstack: what
 * binds a session is told it is frozen by its binding's Lease, which the gateway writes. A thaw
 * resumes each task the freeze paused, and is through as containerd answers each resume, which it
 * does once its shim has resumed it, as long as that took recorded (alasio.node_agent.thaw, its
 * span, `alasio.node_agent.thaw_ms`); its `/tasks/resumed` events are heard in the background,
 * for the count alone, as a request waits on the thaw. An event that does not come within
 * EVENT_WAIT_MS is said and counted, the call through all the same; a freeze, off any request's
 * path, waits for its events.
 *
 * What it freezes the agent records on the node (`<dir>/<namespace>_<pod>.json`), before it
 * pauses anything: the containers it is to pause, `freezing`, then `frozen` once all of them are.
 * So a sandbox it paused always has its record, and one paused with none, as a restore's is until
 * its resume, is never thawed or counted as frozen by it (frozenOf). A freeze that does not end
 * frozen, whatever ends it, its pause refused, timed out or interrupted, as its caller gives up,
 * resumes every container it was to pause, the one whose pause failed among them, as containerd
 * may have paused it all the same; its record is kept, `freezing`, for its sweep. Only a pod
 * each of whose containers runs is frozen; one frozen already is left so, and one not frozen
 * thawed as it is, so each is asked again safely. A freeze or thaw of one pod waits for any other
 * of it under way. Where its gateway gives one, a freeze is of the binding's Lease at its version
 * alone, and refused where it moved, as another binder's bind of it moves it, read under the same
 * lock its thaws take.
 *
 * Its sweep (sweep), every SWEEP_MS, takes up what no caller will: a record of a pod the node has
 * no more is removed; one frozen whose pod kubelet is ending, as its eviction ends a pod and sets
 * no deletion, is ended outright at once; a pod whose freeze was cut short, as an agent that ended mid-freeze leaves
 * it, `freezing` for STALE_MS, is thawed; and so is one frozen for STALE_MS whose binding's Lease
 * says it runs, or holds it no more, as a gateway that counted its freeze failed leaves it. One
 * frozen whose pod has been deleting for STALE_MS, no gateway having thawed it to save it, as one
 * away does, is ended outright, its sandbox killed (`end`), never thawed: a frozen session's state
 * is its save as it idled, which nothing has run since to change, while a sandbox thawed only to
 * stop would run its bayma's stop, whose writes to its workspace would leave that save restoring
 * no more; and so its pod ends within its grace whatever kubelet makes of a paused sandbox. An
 * agent that starts again does nothing more at once: what the one before froze its sweep and its
 * callers find by its records.
 *
 * Each freeze and thaw is counted (FREEZES), by what it did and whether its events came.
 */
import { mkdir, readdir, readFile, rm, writeFile } from "node:fs/promises";
import { join } from "node:path";

import { Clock, Effect, Exit, Schema, Scope, Semaphore } from "effect";

import { meter, withAlasioSpan } from "../telemetry/index.ts";
import type { ContainerdError, ContainerdTasks } from "./containerd.ts";
import { PAUSED_TOPIC, RESUMED_TOPIC } from "./names.ts";
import type { ListedContainer, Runsc, RunscError } from "./runsc.ts";

/** How long a freeze or thaw waits for the event of each task it paused or resumed. */
export const EVENT_WAIT_MS = 2_000;

/** How often the agent's sweep looks at what it recorded, as the module says. */
export const SWEEP_MS = 10_000;

/**
 * How long a record is left to its freeze's caller before the sweep takes it up: past the
 * longest a gateway's freeze runs on once its pause is answered, its Lease read again and a thaw
 * asked where it moved, and past a pause containerd answered late.
 */
export const STALE_MS = 30_000;
/** How many times a thaw tries to resume a sandbox's other containers, after its own, before it ends the sandbox; and how long it waits between tries. */
export const RESUME_TRIES = 3;
const RESUME_RETRY_MS = 200;

/** The binding's Lease a freeze is of: its name, and the version its gateway marked it frozen at. */
const FreezeLease = Schema.Struct({ name: Schema.NonEmptyString, version: Schema.NonEmptyString });

/** What `POST /freeze` and `POST /thaw` are given: the pod, by its namespace and name; and, of a freeze, its binding's Lease where its gateway gives it. */
export const FreezeRequest = Schema.Struct({ namespace: Schema.NonEmptyString, pod: Schema.NonEmptyString, lease: Schema.optional(FreezeLease) });
export type FreezeRequest = typeof FreezeRequest.Type;

/** No sandbox of the pod runs on this node. */
export class NoSandbox extends Schema.TaggedError<NoSandbox>()("NoSandbox", { namespace: Schema.String, pod: Schema.String }) {
  override get message(): string {
    return `no sandbox of ${this.namespace}/${this.pod} runs on this node`;
  }
}

/** The pod's sandbox is not one to freeze now: why. */
export class NotFreezable extends Schema.TaggedError<NotFreezable>()("NotFreezable", { namespace: Schema.String, pod: Schema.String, reason: Schema.String }) {
  override get message(): string {
    return `the sandbox of ${this.namespace}/${this.pod} is not frozen: ${this.reason}`;
  }
}

/** The count of freezes and thaws, as the module says. */
export const FREEZES = "alasio.node_agent.freezes";
const freezes = meter.createCounter(FREEZES, {
  description: "The node agent's freezes and thaws of its node's sandboxes, by what each did (freeze, thaw) and whether containerd's events of each task came within their wait (seen, unseen)",
});

/** The pod a container is of, as its spec's annotations name it. */
const POD_NAMESPACE = "io.kubernetes.cri.sandbox-namespace";
const POD_NAME = "io.kubernetes.cri.sandbox-name";
/** The annotation containerd gives a container of a pod, `sandbox` of the pod's own, its pause container. */
const CONTAINER_TYPE = "io.kubernetes.cri.container-type";

/** What a freeze recorded of a pod: the containers it pauses, whether it is under way or through, and since when. */
const Frozen = Schema.Struct({
  containers: Schema.Array(Schema.NonEmptyString),
  state: Schema.Literals(["freezing", "frozen"]),
  at: Schema.Number,
  /** The sandbox's own container, its pause container, which a thaw resumes first: gVisor resumes the whole sandbox with it. */
  root: Schema.optional(Schema.NonEmptyString),
});
type Frozen = typeof Frozen.Type;
const decodeFrozen = Schema.decodeUnknownOption(Schema.fromJsonString(Frozen));

/** What a binding's Lease says, as the sweep and a freeze read it: its name, its version, the pod it holds, and whether it says it is frozen. */
export interface LeaseOfPod {
  readonly name: string;
  readonly version: string;
  readonly holder: string | null;
  readonly frozen: boolean;
}

/** What the cluster says of the agent's pods, as its sweep and its freezes read it; none read where not given. */
export interface FreezesCluster {
  /** The binding Leases of `namespace`; null where they cannot be read. */
  readonly leases: (namespace: string) => Effect.Effect<readonly LeaseOfPod[] | null>;
  /**
   * Since when the pod `pod` of `namespace` has been deleting, in ms; `evicted` where kubelet is ending it, as its eviction does,
   * which sets no deletion (its DisruptionTarget condition, or its phase Failed); `running` where neither; `gone` where it is
   * gone; null where that cannot be read.
   */
  readonly deleting: (namespace: string, pod: string) => Effect.Effect<number | "evicted" | "running" | "gone" | null>;
  /** Ends the sandbox of the pod `pod` of `namespace` outright, every process of it killed, as an abandoned restore's is. */
  readonly end: (namespace: string, pod: string) => Effect.Effect<void, { readonly message: string }>;
}

/** Whether kubelet is ending `pod`, as its eviction does, which sets no deletion: its DisruptionTarget condition, or its phase Failed. */
export const evicting = (pod: { readonly status?: { readonly phase?: string; readonly conditions?: readonly { readonly type: string; readonly status: string }[] } }): boolean =>
  pod.status?.phase === "Failed" || (pod.status?.conditions ?? []).some(({ type, status }) => type === "DisruptionTarget" && status === "True");

/**
 * When the deletion of `pod` began, in ms, as its deletionTimestamp, the end of the grace its deletion was given, says it:
 * that grace its deletion's own (deletionGracePeriodSeconds), as a delete or an eviction asked with a shorter one gives it,
 * else its spec's, else the API server's default of 30 s; null where it is not being deleted.
 */
export const deletionBeganAt = (pod: { readonly metadata?: { readonly deletionTimestamp?: Date | string; readonly deletionGracePeriodSeconds?: number }; readonly spec?: { readonly terminationGracePeriodSeconds?: number } }): number | null => {
  const ends = pod.metadata?.deletionTimestamp;
  if (ends === undefined) return null;
  return new Date(ends).getTime() - (pod.metadata?.deletionGracePeriodSeconds ?? pod.spec?.terminationGracePeriodSeconds ?? 30) * 1000;
};

/** The node agent's freezes; see makeFreezes. */
export interface Freezes {
  /** Freezes the pod's sandbox, as the module says. */
  readonly freeze: (asked: FreezeRequest) => Effect.Effect<void, NoSandbox | NotFreezable | ContainerdError | RunscError>;
  /** Thaws the pod's sandbox, as the module says. */
  readonly thaw: (asked: FreezeRequest) => Effect.Effect<void, ContainerdError | RunscError>;
  /** Looks once at what the agent recorded, as the module says: the pods it thawed, those it ended, and those whose records it removed. */
  readonly sweep: Effect.Effect<{ readonly thawed: readonly string[]; readonly ended: readonly string[]; readonly removed: readonly string[] }>;
  /** Whether it freezes: false of an agent that freezes none, which resumes alone what an earlier agent froze (makeFreezes resumes). */
  readonly freezing: boolean;
}

/** Where the agent records what it froze of the pod `pod` of `namespace`, under `dir`. */
const recordOf = (dir: string, namespace: string, pod: string): string => join(dir, `${namespace}_${pod}.json`);

/** What the agent recorded of the pod `pod` of `namespace` under `dir`; null where it recorded nothing. */
async function recordedOf(dir: string, namespace: string, pod: string): Promise<Frozen | null> {
  const text = await readFile(recordOf(dir, namespace, pod), "utf8").catch(() => null);
  if (text === null) return null;
  const read = decodeFrozen(text);
  return read._tag === "Some" ? read.value : null;
}

/**
 * The containers the agent froze, or is freezing, of the pod `pod` of `namespace`, as it records
 * them under `dir`: none where it froze none of it.
 */
export async function frozenOf(dir: string, namespace: string, pod: string): Promise<readonly string[]> {
  return (await recordedOf(dir, namespace, pod))?.containers ?? [];
}

/**
 * The node agent's freezes, through containerd's `tasks`, of the sandboxes runsc lists, what it froze recorded under `dir`;
 * its freezes of the binding's Lease, and its sweep, as `cluster` says, where it is given.
 */
export const makeFreezes = ({ runsc, tasks, dir, cluster, resumes = false, eventWaitMs = EVENT_WAIT_MS, staleMs = STALE_MS }: {
  readonly runsc: Pick<Runsc, "containers">;
  readonly tasks: ContainerdTasks;
  readonly dir: string;
  readonly cluster?: FreezesCluster | undefined;
  /**
   * Of an agent that freezes none, started where an earlier one, which froze, left what it froze recorded, as its installation
   * froze sessions and freezes none since: each recorded pod's sandbox resumed by the sweep, whatever its binding's Lease says,
   * and its record removed, as nothing holds it frozen any more; a thaw asked of it does so at once. It freezes none.
   */
  readonly resumes?: boolean;
  readonly eventWaitMs?: number;
  readonly staleMs?: number;
}): Freezes => {
  const locks = new Map<string, { readonly lock: Semaphore.Semaphore; holding: number }>();
  /** The lock of the pod `key`, counted held until `let go`. */
  const lockOf = (key: string) => {
    let entry = locks.get(key);
    if (entry === undefined) {
      entry = { lock: Semaphore.makeUnsafe(1), holding: 0 };
      locks.set(key, entry);
    }
    entry.holding += 1;
    const held = entry;
    return {
      lock: held.lock,
      letGo: Effect.sync(() => {
        held.holding -= 1;
        if (held.holding === 0 && locks.get(key) === held) locks.delete(key);
      }),
    };
  };
  /** `effect` run while no other freeze or thaw of the pod `key` is. */
  const locked = <A, E>(key: string, effect: Effect.Effect<A, E>): Effect.Effect<A, E> =>
    Effect.suspend(() => {
      const { lock, letGo } = lockOf(key);
      return Semaphore.withPermit(lock)(effect).pipe(Effect.ensuring(letGo));
    });
  /**
   * `effect` run while no other freeze or thaw of the pod `key` is; and what it leaves to run after it, where it leaves any,
   * run in the background, the lock held still until it is through, so nothing else of the pod runs before it is.
   */
  const lockedThen = <E>(key: string, effect: Effect.Effect<Effect.Effect<void> | null, E>): Effect.Effect<void, E> =>
    Effect.suspend(() => {
      const { lock, letGo } = lockOf(key);
      const freed = Effect.andThen(Semaphore.release(lock, 1), letGo);
      return Effect.uninterruptibleMask((restore) =>
        Effect.gen(function*() {
          yield* restore(Semaphore.take(lock, 1)).pipe(Effect.onInterrupt(() => letGo));
          const done = yield* Effect.exit(restore(effect));
          if (done._tag === "Success" && done.value !== null) yield* Effect.forkDetach(Effect.ensuring(done.value, freed));
          else yield* freed;
          return yield* Effect.asVoid(done);
        })
      );
    });
  const record = (namespace: string, pod: string, recorded: Frozen | null) =>
    Effect.promise(async () => {
      await mkdir(dir, { recursive: true });
      if (recorded === null) await rm(recordOf(dir, namespace, pod), { force: true });
      else await writeFile(recordOf(dir, namespace, pod), JSON.stringify(recorded));
    });
  const ofPod = (namespace: string, pod: string) =>
    Effect.map(runsc.containers, (listed) => listed.filter(({ annotations }) => annotations[POD_NAMESPACE] === namespace && annotations[POD_NAME] === pod));
  /** Counts what was done, and says where events did not come; on its span, where `annotated`. */
  const counted = (action: "freeze" | "thaw", namespace: string, pod: string, seen: readonly boolean[], annotated = true) =>
    Effect.gen(function*() {
      const unseen = seen.filter((each) => !each).length;
      freezes.add(1, { "alasio.node_agent.freeze.action": action, "alasio.node_agent.freeze.events": unseen === 0 ? "seen" : "unseen" });
      if (annotated) yield* Effect.annotateCurrentSpan({ "alasio.node_agent.freeze.tasks": seen.length, "alasio.node_agent.freeze.events_unseen": unseen });
      if (unseen > 0) yield* Effect.logWarning(`containerd told no event of ${unseen} of the ${seen.length} task(s) of ${namespace}/${pod} within ${eventWaitMs} ms of its ${action}, which it answered done`);
    });

  /**
   * Resumes each of `containers` of the pod `pod` of `namespace`, as a freeze that did not end frozen does, whatever it
   * paused: each asked, as one whose pause failed may be paused all the same, what fails of it said. Its record is kept,
   * `freezing`, for the sweep, which takes it up once it is stale.
   */
  const undone = (namespace: string, pod: string, containers: readonly string[]) =>
    Effect.gen(function*() {
      for (const id of containers.toReversed()) {
        yield* tasks.resume(id).pipe(Effect.catch((error) => Effect.logDebug(`resuming ${id} of ${namespace}/${pod}, whose freeze did not end frozen: ${error.message}`)));
      }
    });

  /**
   * Whether containerd's resume of the container `id` of the pod `pod` of `namespace` was through: true; or, where it was
   * refused, false where runsc holds it paused no more, gone or running since, as one a freeze cut short never paused is,
   * which no resume is owed; and the refusal where runsc holds it paused still.
   */
  const resumedOf = (namespace: string, pod: string, id: string) =>
    tasks.resume(id).pipe(
      Effect.as(true),
      Effect.catch((refused) => Effect.flatMap(ofPod(namespace, pod), (listed) => (listed.some((each) => each.id === id && each.status === "paused") ? Effect.fail(refused) : Effect.succeed(false)))),
    );

  /**
   * Resumes each of `ids` of the pod `pod` of `namespace`, all at once, as gVisor's tasks of one sandbox resume as one, each
   * through a process of runsc's of its own: those containerd resumed, and how long it took to answer each, in ms.
   */
  const resumedAll = (namespace: string, pod: string, ids: readonly string[]) =>
    Effect.gen(function*() {
      const resumed: string[] = [];
      const tookMs: number[] = [];
      yield* Effect.forEach(ids, (id) =>
        Effect.gen(function*() {
          const asked = yield* Clock.currentTimeMillis;
          if (yield* resumedOf(namespace, pod, id)) resumed.push(id);
          tookMs.push((yield* Clock.currentTimeMillis) - asked);
        }), { concurrency: "unbounded", discard: true });
      return { resumed, tookMs };
    });

  /**
   * Thaws the pod `pod` of `namespace` whose record is `recorded`, under its lock: each container it froze resumed, then its
   * record removed, and the thaw logged with how long its resumes took. Each is resumed straight away, runsc asked of none
   * unless containerd refuses one (resumedOf): listing runsc's containers takes a process of runsc's, tens of ms a thaw
   * would otherwise wait on before its first resume. Where `rest` is `after` and the record names its sandbox's own
   * container (root), that alone is resumed before the thaw is through, as gVisor resumes the whole sandbox with it: the
   * others are left to the effect it returns, which its caller runs after it, its lock still held (lockedThen). That
   * resumes them, RESUME_TRIES times at most; where they are not resumed even so, the sandbox is ended outright, as its
   * containers are not to be left some paused and some running, and its gateway releases its binding as one whose pod ended.
   * Its record is removed only once every container is resumed, or its sandbox ended.
   */
  const thawRecorded = (namespace: string, pod: string, recorded: Frozen, rest: "now" | "after" = "now"): Effect.Effect<Effect.Effect<void> | null, ContainerdError | RunscError> =>
    Effect.gen(function*() {
      const began = yield* Clock.currentTimeMillis;
      // Its resumes' events heard in the background, for the count and the log alone: the thaw is through as containerd
      // answers each resume, which it does once the shim has resumed the task, so a request waiting on it waits on no event.
      const listening = yield* Scope.make();
      const events = yield* tasks.events([RESUMED_TOPIC]).pipe(Scope.provide(listening));
      const closing = Scope.close(listening, Exit.void);
      const subscribed = yield* Clock.currentTimeMillis;
      const root = recorded.root !== undefined && recorded.containers.includes(recorded.root) ? recorded.root : undefined;
      const [first, later] = rest === "after" && root !== undefined
        ? [[root], recorded.containers.filter((id) => id !== root).toReversed()]
        : [recorded.containers.toReversed(), []];
      const done = yield* resumedAll(namespace, pod, first).pipe(Effect.onExit((exit) => (Exit.isSuccess(exit) ? Effect.void : closing)));
      const resumedAt = yield* Clock.currentTimeMillis;
      /** Its resumes' events counted, as they come, of `resumed`. */
      const heard = (resumed: readonly string[]) =>
        Effect.forkDetach(
          Effect.forEach(resumed, (id) => events.seen(RESUMED_TOPIC, id, eventWaitMs), { concurrency: "unbounded" }).pipe(
            Effect.flatMap((seen) => counted("thaw", namespace, pod, seen, false)),
            Effect.ensuring(closing),
          ),
        );
      const said = `thawed ${namespace}/${pod}, frozen ${Math.round((began - recorded.at) / 1000)} s: ${done.resumed.length} task(s) resumed in ${resumedAt - subscribed} ms ` +
        `(${done.tookMs.join(" and ")} ms each)`;
      if (later.length === 0) {
        yield* record(namespace, pod, null).pipe(Effect.onExit((exit) => (Exit.isSuccess(exit) ? Effect.void : closing)));
        const thawMs = (yield* Clock.currentTimeMillis) - began;
        yield* Effect.annotateCurrentSpan({ "alasio.node_agent.thaw_ms": thawMs, "alasio.node_agent.thaw.resume_ms": resumedAt - subscribed, "alasio.node_agent.freeze.tasks": done.resumed.length });
        yield* Effect.logInfo(`${said}, ${thawMs} ms in all, its events subscribed to in ${subscribed - began} ms`);
        yield* heard(done.resumed);
        return null;
      }
      const thawMs = (yield* Clock.currentTimeMillis) - began;
      yield* Effect.annotateCurrentSpan({ "alasio.node_agent.thaw_ms": thawMs, "alasio.node_agent.thaw.resume_ms": resumedAt - subscribed, "alasio.node_agent.freeze.tasks": done.resumed.length });
      yield* Effect.logInfo(`${said}, its sandbox's own first, ${thawMs} ms in all, its events subscribed to in ${subscribed - began} ms; its other ${later.length} after`);
      // Its others, after the thaw is through: resumed, tried again, or its sandbox ended, never left half paused.
      return Effect.gen(function*() {
        let tried = 0;
        for (;;) {
          tried += 1;
          const after = yield* Effect.result(resumedAll(namespace, pod, later));
          if (after._tag === "Success") {
            yield* record(namespace, pod, null);
            yield* heard([...done.resumed, ...after.success.resumed]);
            return;
          }
          if (tried >= RESUME_TRIES) {
            yield* Effect.logWarning(`${namespace}/${pod}'s other containers could not be resumed after its sandbox's own, ${tried} times: ${after.failure.message}`);
            if (!cluster) return yield* closing;
            yield* Effect.logWarning(`ending ${namespace}/${pod}'s sandbox, its containers not all resumed: its gateway releases its binding as one whose pod ended`);
            yield* cluster.end(namespace, pod).pipe(Effect.catch((error) => Effect.logWarning(`ending ${namespace}/${pod}'s sandbox failed: ${error.message}`)));
            yield* record(namespace, pod, null);
            return yield* closing;
          }
          yield* Effect.sleep(RESUME_RETRY_MS);
        }
      });
    });

  const freeze = ({ namespace, pod, lease }: FreezeRequest) =>
    locked(`${namespace}/${pod}`, Effect.gen(function*() {
      const recorded = yield* Effect.promise(() => recordedOf(dir, namespace, pod));
      if (recorded?.state === "frozen") return;
      // A freeze of it cut short before, its record left: undone first.
      if (recorded) yield* thawRecorded(namespace, pod, recorded);
      const containers: readonly ListedContainer[] = yield* ofPod(namespace, pod);
      if (containers.length === 0) return yield* new NoSandbox({ namespace, pod });
      const notRunning = containers.find(({ status }) => status !== "running");
      if (notRunning) return yield* new NotFreezable({ namespace, pod, reason: `its container ${notRunning.id} is ${notRunning.status}, not running` });
      // Of its binding's Lease as its gateway marked it, where it says one: refused where it moved since, as a bind of it moves it.
      if (lease && cluster) {
        const now = (yield* cluster.leases(namespace))?.find(({ name }) => name === lease.name);
        if (!now || now.version !== lease.version || !now.frozen) {
          return yield* new NotFreezable({ namespace, pod, reason: `its binding's Lease ${lease.name} is ${now ? `at version ${now.version}${now.frozen ? "" : ", running"}` : "gone"}, not frozen at version ${lease.version} as its freeze was asked` });
        }
      }
      const events = yield* tasks.events([PAUSED_TOPIC]);
      const ids = containers.map(({ id }) => id);
      const root = containers.find(({ annotations }) => annotations[CONTAINER_TYPE] === "sandbox")?.id;
      const at = yield* Clock.currentTimeMillis;
      // Recorded before any is paused, so none is ever paused by it with no record of it.
      yield* record(namespace, pod, { containers: ids, state: "freezing", at, ...(root === undefined ? {} : { root }) });
      yield* Effect.gen(function*() {
        for (const id of ids) yield* tasks.pause(id);
        const seen = yield* Effect.forEach(ids, (id) => events.seen(PAUSED_TOPIC, id, eventWaitMs), { concurrency: "unbounded" });
        yield* record(namespace, pod, { containers: ids, state: "frozen", at, ...(root === undefined ? {} : { root }) });
        yield* counted("freeze", namespace, pod, seen);
      }).pipe(
        // However it ends but frozen, every container it was to pause resumed: failed, timed out, or interrupted as its caller gave up.
        Effect.onExit((exit) => (Exit.isSuccess(exit) ? Effect.void : undone(namespace, pod, ids))),
      );
    }).pipe(Effect.scoped, withAlasioSpan("alasio.node_agent.freeze", { attributes: { "k8s.namespace.name": namespace, "k8s.pod.name": pod } })));

  const thaw = ({ namespace, pod }: FreezeRequest) =>
    lockedThen(`${namespace}/${pod}`, Effect.gen(function*() {
      const recorded = yield* Effect.promise(() => recordedOf(dir, namespace, pod));
      return recorded ? yield* thawRecorded(namespace, pod, recorded, "after") : null;
    }).pipe(withAlasioSpan("alasio.node_agent.thaw", { attributes: { "k8s.namespace.name": namespace, "k8s.pod.name": pod } })));

  /** What the sweep does of the pod `pod` of `namespace`, recorded as `recorded` at `now`, as the module says: why it thaws it, ends it, or removes its record; null where none. */
  const sweptOf = (namespace: string, pod: string, recorded: Frozen, now: number) =>
    Effect.gen(function*() {
      if ((yield* ofPod(namespace, pod)).length === 0) return { remove: "its pod's sandbox runs here no more" } as const;
      if (resumes) return { thaw: "this node agent freezes none, so what an earlier one froze is resumed" } as const;
      const stale = now - recorded.at >= staleMs;
      if (recorded.state === "freezing") return stale ? ({ thaw: "its freeze was cut short" } as const) : null;
      if (!cluster) return null;
      const deleting = yield* cluster.deleting(namespace, pod);
      // Being evicted by kubelet, which thaws nothing: ended at once, as it is to end, its state its last save's.
      if (deleting === "evicted") return { end: "kubelet is ending its pod, as its eviction does" } as const;
      if (typeof deleting === "number") return now - deleting >= staleMs ? ({ end: `its pod has been deleting for ${Math.round((now - deleting) / 1000)} s, no gateway thawing it to save it` } as const) : null;
      if (!stale || deleting === "gone") return null;
      const leases = yield* cluster.leases(namespace);
      if (leases === null) return null;
      const holding = leases.find(({ holder }) => holder === pod);
      if (!holding) return { thaw: "no binding's Lease holds its pod" } as const;
      if (!holding.frozen) return { thaw: `its binding's Lease ${holding.name} says it runs, at version ${holding.version}` } as const;
      return null;
    });

  const sweep = Effect.gen(function*() {
    const thawed: string[] = [];
    const ended: string[] = [];
    const removed: string[] = [];
    const files = yield* Effect.promise(() => readdir(dir).catch(() => [] as string[]));
    for (const file of files.filter((name) => name.endsWith(".json"))) {
      const [namespace = "", pod = ""] = file.slice(0, -".json".length).split("_");
      const key = `${namespace}/${pod}`;
      // One under way is its caller's.
      if ((locks.get(key)?.holding ?? 0) > 0) continue;
      yield* locked(key, Effect.gen(function*() {
        const recorded = yield* Effect.promise(() => recordedOf(dir, namespace, pod));
        if (!recorded) return;
        const swept = yield* sweptOf(namespace, pod, recorded, yield* Clock.currentTimeMillis);
        if (swept === null) return;
        if ("remove" in swept) {
          yield* record(namespace, pod, null);
          removed.push(key);
          return yield* Effect.logInfo(`removed the record of ${key}'s freeze, as ${swept.remove}`);
        }
        if ("end" in swept && cluster) {
          yield* Effect.logWarning(`ending ${key}'s sandbox, frozen, never thawed, as ${swept.end}: its state is its last save's`);
          yield* cluster.end(namespace, pod);
          yield* record(namespace, pod, null);
          ended.push(key);
          return;
        }
        if (!("thaw" in swept)) return;
        yield* Effect.logWarning(`thawing ${key}, as ${swept.thaw}`);
        yield* thawRecorded(namespace, pod, recorded).pipe(withAlasioSpan("alasio.node_agent.thaw", { attributes: { "k8s.namespace.name": namespace, "k8s.pod.name": pod } }));
        thawed.push(key);
      }).pipe(Effect.catch((error) => Effect.logWarning(`the sweep of ${key}'s freeze failed, so it is looked at again: ${error.message}`))));
    }
    return { thawed, ended, removed };
  });

  return { freeze, thaw, sweep, freezing: !resumes };
};
