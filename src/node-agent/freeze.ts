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
 *
 * What a reclaim moved of a sandbox to the swap is read back from the moment its thaw resumed it,
 * in the background (./read-back.ts), until it is frozen again.
 */
import { readdirSync, readFileSync } from "node:fs";
import { mkdir, readdir, readFile, rm, writeFile } from "node:fs/promises";
import { basename, join, relative } from "node:path";

import { Clock, Effect, Exit, Schema, Scope, Semaphore } from "effect";

import { meter, withAlasioSpan } from "../telemetry/index.ts";
import type { ContainerdError, ContainerdTasks } from "./containerd.ts";
import type { HostCommands } from "./host.ts";
import { podCgroup } from "./memory.ts";
import { PAUSED_TOPIC, RECLAIM_KEEP_BYTES, RESUMED_TOPIC } from "./names.ts";
import { askReclaim, blockDevice, RECLAIM_CHUNK_BYTES, RECLAIM_CHUNK_MS, RECLAIM_SHORT_CHUNKS, RECLAIM_SHORT_PART, swapRefusal } from "./reclaim.ts";
import { readBack } from "./read-back.ts";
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

/** The reclaims of frozen sandboxes, by outcome, as the module says. */
export const RECLAIMS = "alasio.node_agent.reclaims";
const reclaimsCounted = meter.createCounter(RECLAIMS, {
  description: "The node agent's reclaims of its node's frozen sandboxes to its swap, by outcome: reclaimed, partial (the kernel took less than was asked of it), thawed (thawed as it ran), refused, failed, or closed (its cgroups closed to swap again, frozen, as its node no longer held what a reclaim needs)",
});
const reclaimedBytes = meter.createHistogram("alasio.node_agent.reclaim.bytes", {
  description: "What a reclaim moved of a frozen sandbox's memory to its node's swap",
  unit: "By",
});
const reclaimedSandboxes = meter.createObservableGauge("alasio.node_agent.sandboxes.reclaimed", {
  description: "The node's frozen sandboxes reclaimed to its swap, as the agent recorded them, by state: reclaimed, partial (the kernel took less than was asked of it), reclaiming",
  unit: "{sandbox}",
});
const reclaimedMemory = meter.createObservableGauge("alasio.node_agent.sandboxes.reclaimed.memory", {
  description: "What the node's swap holds of its reclaimed sandboxes, as their reclaims said it",
  unit: "By",
});

/** The gauges of the node's reclaimed sandboxes, read from what the agent recorded under `dir` as metrics are exported. */
export const observeReclaims = (dir: string): void => {
  const recorded = () =>
    (() => {
      try {
        return readdirSync(dir).filter((name) => name.endsWith(".json"));
      } catch {
        return [];
      }
    })().flatMap((file) => {
      const read = decodeFrozen((() => {
        try {
          return readFileSync(join(dir, file), "utf8");
        } catch {
          return "";
        }
      })());
      return read._tag === "Some" && read.value.reclaim ? [read.value.reclaim] : [];
    });
  reclaimedSandboxes.addCallback((result) => {
    const all = recorded();
    for (const state of ["reclaimed", "partial", "reclaiming"] as const) result.observe(all.filter((each) => each.state === state).length, { "alasio.node_agent.reclaim.state": state });
  });
  reclaimedMemory.addCallback((result) => {
    const all = recorded();
    result.observe(all.reduce((sum, { movedBytes }) => sum + (movedBytes ?? 0), 0));
  });
};

/** The pod's sandbox is not one to reclaim now: why. Nothing of it was opened. */
export class NotReclaimable extends Schema.TaggedError<NotReclaimable>()("NotReclaimable", { namespace: Schema.String, pod: Schema.String, reason: Schema.String }) {
  override get message(): string {
    return `the sandbox of ${this.namespace}/${this.pod} is not reclaimed: ${this.reason}`;
  }
}

/** What a reclaim came to: through, or short; and what it asked of the kernel and what the swap holds of it, in bytes. */
export interface ReclaimOutcome {
  readonly outcome: "reclaimed" | "partial" | "thawed";
  readonly requestedBytes: number;
  readonly movedBytes: number;
}

/** The pod a container is of, as its spec's annotations name it. */
const POD_NAMESPACE = "io.kubernetes.cri.sandbox-namespace";
const POD_NAME = "io.kubernetes.cri.sandbox-name";
const POD_UID = "io.kubernetes.cri.sandbox-uid";
/** The annotation containerd gives a container of a pod, `sandbox` of the pod's own, its pause container. */
const CONTAINER_TYPE = "io.kubernetes.cri.container-type";

/**
 * What a reclaim recorded of a frozen pod (reclaim): under way, through, or through short of what it asked (partial); the
 * cgroups it opened to swap, each by its systemd unit and its path under the cgroup root, which a thaw closes again; what was
 * asked of the kernel; and, once through, what the swap holds of it.
 */
const Reclaimed = Schema.Struct({
  state: Schema.Literals(["reclaiming", "reclaimed", "partial"]),
  units: Schema.Array(Schema.Struct({ unit: Schema.NonEmptyString, path: Schema.NonEmptyString })),
  requestedBytes: Schema.Number,
  movedBytes: Schema.optional(Schema.Number),
  /** Why its units were closed to swap again while it stayed frozen, as its node no longer held what a reclaim needs (guard). */
  closed: Schema.optional(Schema.String),
});
type Reclaimed = typeof Reclaimed.Type;

/** What a freeze recorded of a pod: the containers it pauses, whether it is under way or through, and since when; and its reclaim, where it was reclaimed. */
const Frozen = Schema.Struct({
  containers: Schema.Array(Schema.NonEmptyString),
  state: Schema.Literals(["freezing", "frozen"]),
  at: Schema.Number,
  /** The sandbox's own container, its pause container, which a thaw resumes first: gVisor resumes the whole sandbox with it. */
  root: Schema.optional(Schema.NonEmptyString),
  reclaim: Schema.optional(Reclaimed),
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
  /**
   * Moves the frozen pod's sandbox's memory but what it used last to its node's swap: its pod's cgroup and its sandbox's opened to swap through systemd, once
   * the node is one to reclaim to (./reclaim.ts), what it holds past RECLAIM_KEEP_BYTES asked of the kernel a chunk at a time, its pod's lock let go
   * between, so a thaw preempts it; what it came to recorded beside its freeze. A thaw closes them again at once.
   */
  readonly reclaim: (asked: FreezeRequest) => Effect.Effect<ReclaimOutcome, NotReclaimable>;
  /**
   * Run once as the agent starts: of every pod recorded reclaimed, or reclaiming as an agent ended mid-reclaim, its cgroups
   * closed to swap again where reclaims are off, its reclaim forgotten; where they are on, one reclaiming closed and marked
   * partial, as its reclaim was cut short.
   */
  readonly recover: Effect.Effect<void>;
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

/** The systemd units the agent's reclaims hold open to swap, as recorded under `dir`: those its sweep of alasio's pods off swap leaves be (./swap.ts). */
export async function openedUnits(dir: string): Promise<ReadonlySet<string>> {
  const opened = new Set<string>();
  for (const file of (await readdir(dir).catch(() => [] as string[])).filter((name) => name.endsWith(".json"))) {
    const read = decodeFrozen(await readFile(join(dir, file), "utf8").catch(() => ""));
    if (read._tag === "Some") for (const { unit } of read.value.reclaim?.units ?? []) opened.add(unit);
  }
  return opened;
}

/** Whether the pod `pod` of `namespace` is reclaimed, as the agent recorded under `dir`: its reclaim through, or through short. */
export async function reclaimedOf(dir: string, namespace: string, pod: string): Promise<boolean> {
  const state = (await recordedOf(dir, namespace, pod))?.reclaim?.state;
  return state === "reclaimed" || state === "partial";
}

/**
 * The node agent's freezes, through containerd's `tasks`, of the sandboxes runsc lists, what it froze recorded under `dir`;
 * its freezes of the binding's Lease, and its sweep, as `cluster` says, where it is given.
 */
export const makeFreezes = ({ runsc, tasks, dir, cluster, resumes = false, eventWaitMs = EVENT_WAIT_MS, staleMs = STALE_MS, reclaims }: {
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
  /**
   * Of an agent that reclaims frozen sandboxes (`enabled`), where its node is at `nodeRoot` and its commands run by `host`,
   * each chunk of a reclaim `chunkBytes`; one given none, or not enabled, reclaims none, and closes what an earlier one opened.
   */
  readonly reclaims?: {
    readonly enabled: boolean;
    readonly nodeRoot: string;
    readonly host: HostCommands;
    readonly chunkBytes?: number;
    /** What a reclaim leaves in memory: RECLAIM_KEEP_BYTES unless given. */
    readonly keepBytes?: number;
    /** How long the kernel may take over one: RECLAIM_CHUNK_MS unless given. */
    readonly chunkMs?: number;
    /** The major:minor of a block device of the node's, as ./reclaim.ts blockDevice reads it unless given. */
    readonly deviceOf?: (path: string) => Promise<string | null>;
    /** Asks the kernel to take `bytes` of the cgroup whose memory.reclaim is at `path`, until `signal` stops it: ./reclaim.ts askReclaim unless given. */
    readonly reclaimOf?: (path: string, bytes: number, signal: AbortSignal) => Promise<void>;
  } | undefined;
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
   * The cgroups `reclaimed` opened to swap closed again through systemd, as a thaw does: nothing more of them is swapped, and
   * what the swap holds of them comes back as it is touched. One that cannot be is said, and alasio's sweep of its pods off swap
   * (./swap.ts) closes it, as no record holds it open any more.
   */
  const closed = (namespace: string, pod: string, reclaimed: Reclaimed): Effect.Effect<void> =>
    Effect.gen(function*() {
      if (!reclaims) return yield* Effect.logWarning(`${namespace}/${pod}'s cgroups are left to the sweep of alasio's pods off swap to close, as this node agent runs no command on its node`);
      for (const { unit } of reclaimed.units) {
        const ran = yield* reclaims.host.run(["systemctl", "set-property", "--runtime", unit, "MemorySwapMax=0"]).pipe(
          Effect.catch((error) => Effect.succeed({ exitCode: -1, stdout: "", stderr: error.message })),
        );
        if (ran.exitCode !== 0) yield* Effect.logWarning(`could not close ${unit}, ${namespace}/${pod}'s, to swap again (${ran.stderr.trim()}): the sweep of alasio's pods off swap closes it`);
      }
    });

  /** What stops the reading back of a pod thawed, by the pod: a freeze of it does. */
  const reading = new Map<string, AbortController>();
  /** Reads what the swap holds of a thawed pod back (./read-back.ts), as `reclaimed` says its cgroups, saying what came of it. */
  const readingBack = (namespace: string, pod: string, { units: [slice, scope] }: Reclaimed): Effect.Effect<void> =>
    Effect.gen(function*() {
      if (!reclaims || !slice || !scope) return;
      const key = `${namespace}/${pod}`;
      const cgroups = join(reclaims.nodeRoot, "sys", "fs", "cgroup");
      const stopped = new AbortController();
      reading.set(key, stopped);
      const began = yield* Clock.currentTimeMillis;
      yield* Effect.tryPromise({
        try: () => readBack({ slice: join(cgroups, slice.path), scope: join(cgroups, scope.path), proc: join(reclaims.nodeRoot, "proc"), signal: stopped.signal }),
        catch: (cause) => (cause instanceof Error ? cause.message : String(cause)),
      }).pipe(
        Effect.flatMap((bytes) => Effect.flatMap(Clock.currentTimeMillis, (now) => Effect.logInfo(`read ${bytes} bytes of ${key}, thawed, back from the swap in ${now - began} ms${stopped.signal.aborted ? ", stopped as it is frozen again" : ""}`))),
        // Gone meanwhile, or one that cannot be read: what is left comes back as it is touched.
        Effect.catch((reason) => Effect.logDebug(`what the swap holds of ${key}, thawed, was not all read back, and comes back as it is touched: ${reason}`)),
        Effect.ensuring(Effect.sync(() => {
          if (reading.get(key) === stopped) reading.delete(key);
        })),
      );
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
        `(${done.tookMs.join(" and ")} ms each)${recorded.reclaim ? `, reclaimed ${recorded.reclaim.movedBytes ?? 0} bytes to the swap, read back from now on` : ""}`;
      if (recorded.reclaim) yield* Effect.forkDetach(readingBack(namespace, pod, recorded.reclaim));
      // Its cgroups closed to swap again, after the thaw is through, its lock held still, where it was reclaimed.
      const reclaimClosed = recorded.reclaim ? closed(namespace, pod, recorded.reclaim) : null;
      if (recorded.reclaim) yield* Effect.annotateCurrentSpan({ "alasio.node_agent.thaw.reclaimed_bytes": recorded.reclaim.movedBytes ?? 0 });
      if (later.length === 0) {
        yield* record(namespace, pod, null).pipe(Effect.onExit((exit) => (Exit.isSuccess(exit) ? Effect.void : closing)));
        const thawMs = (yield* Clock.currentTimeMillis) - began;
        yield* Effect.annotateCurrentSpan({ "alasio.node_agent.thaw_ms": thawMs, "alasio.node_agent.thaw.resume_ms": resumedAt - subscribed, "alasio.node_agent.freeze.tasks": done.resumed.length });
        yield* Effect.logInfo(`${said}, ${thawMs} ms in all, its events subscribed to in ${subscribed - began} ms`);
        yield* heard(done.resumed);
        return reclaimClosed;
      }
      const thawMs = (yield* Clock.currentTimeMillis) - began;
      yield* Effect.annotateCurrentSpan({ "alasio.node_agent.thaw_ms": thawMs, "alasio.node_agent.thaw.resume_ms": resumedAt - subscribed, "alasio.node_agent.freeze.tasks": done.resumed.length });
      yield* Effect.logInfo(`${said}, its sandbox's own first, ${thawMs} ms in all, its events subscribed to in ${subscribed - began} ms; its other ${later.length} after`);
      // Its others, after the thaw is through: resumed, tried again, or its sandbox ended, never left half paused.
      return Effect.gen(function*() {
        if (reclaimClosed) yield* reclaimClosed;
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
      if (recorded) {
        const after = yield* thawRecorded(namespace, pod, recorded);
        if (after) yield* after;
      }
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
      reading.get(`${namespace}/${pod}`)?.abort();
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

  /** The pods a thaw waits to take the lock of, which a reclaim under way gives up for, so the thaw comes first. */
  const thawing = new Map<string, number>();
  /** What stops the chunk a reclaim of a pod has the kernel at, by the pod: a thaw of it does as it comes. */
  const asking = new Map<string, AbortController>();
  const thaw = ({ namespace, pod }: FreezeRequest) =>
    Effect.acquireUseRelease(
      Effect.sync(() => {
        thawing.set(`${namespace}/${pod}`, (thawing.get(`${namespace}/${pod}`) ?? 0) + 1);
        asking.get(`${namespace}/${pod}`)?.abort();
      }),
      () => thawLocked({ namespace, pod }),
      () =>
        Effect.sync(() => {
          const left = (thawing.get(`${namespace}/${pod}`) ?? 1) - 1;
          if (left === 0) thawing.delete(`${namespace}/${pod}`);
          else thawing.set(`${namespace}/${pod}`, left);
        }),
    );
  const thawLocked = ({ namespace, pod }: Pick<FreezeRequest, "namespace" | "pod">) =>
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

  /**
   * While any reclaim holds its units open, what a reclaim needs of the node checked again (./reclaim.ts swapRefusal): alasio's
   * swap the only one, over its loop by direct I/O. Pages may go to another swap once there is one, so where any of it no
   * longer holds, every opened unit is closed to swap again (MemorySwapMax=0), counted (closed) and said, and its record
   * keeps that it was closed: what the swap holds of it stays there, and comes back as the sandbox is thawed. A reclaim
   * under way stops at its next chunk.
   */
  const guard = Effect.gen(function*() {
    if (!reclaims?.enabled) return;
    const open: [string, string][] = [];
    for (const file of (yield* Effect.promise(() => readdir(dir).catch(() => [] as string[]))).filter((name) => name.endsWith(".json"))) {
      const [namespace = "", pod = ""] = file.slice(0, -".json".length).split("_");
      const recorded = yield* Effect.promise(() => recordedOf(dir, namespace, pod));
      if (recorded?.reclaim && recorded.reclaim.units.length > 0) open.push([namespace, pod]);
    }
    if (open.length === 0) return;
    const refusal = yield* Effect.promise(() => swapRefusal(reclaims.nodeRoot, reclaims.deviceOf ?? blockDevice));
    if (refusal === null) return;
    for (const [namespace, pod] of open) {
      yield* locked(`${namespace}/${pod}`, Effect.gen(function*() {
        const recorded = yield* Effect.promise(() => recordedOf(dir, namespace, pod));
        if (!recorded?.reclaim || recorded.reclaim.units.length === 0) return;
        yield* closed(namespace, pod, recorded.reclaim);
        const state = recorded.reclaim.state === "reclaiming" ? "partial" : recorded.reclaim.state;
        yield* record(namespace, pod, { ...recorded, reclaim: { ...recorded.reclaim, state, units: [], closed: refusal } });
        reclaimsCounted.add(1, { "alasio.node_agent.reclaim.outcome": "closed" });
        yield* Effect.logWarning(`closed ${namespace}/${pod}'s cgroups to swap again, frozen and reclaimed, as ${refusal}: what the swap holds of it stays there, and comes back as it is thawed`);
      }));
    }
  });

  const sweep = Effect.gen(function*() {
    yield* guard;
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
        const after = yield* thawRecorded(namespace, pod, recorded).pipe(withAlasioSpan("alasio.node_agent.thaw", { attributes: { "k8s.namespace.name": namespace, "k8s.pod.name": pod } }));
        if (after) yield* after;
        thawed.push(key);
      }).pipe(Effect.catch((error) => Effect.logWarning(`the sweep of ${key}'s freeze failed, so it is looked at again: ${error.message}`))));
    }
    return { thawed, ended, removed };
  });

  /** A reclaim refused, nothing opened, counted and said. */
  const refuse = (namespace: string, pod: string, reason: string) =>
    Effect.sync(() => reclaimsCounted.add(1, { "alasio.node_agent.reclaim.outcome": "refused" })).pipe(Effect.andThen(Effect.fail(new NotReclaimable({ namespace, pod, reason }))));

  const reclaim = ({ namespace, pod }: FreezeRequest): Effect.Effect<ReclaimOutcome, NotReclaimable> =>
    Effect.gen(function*() {
      if (!reclaims?.enabled) return yield* refuse(namespace, pod, "this node agent reclaims none (sessions.reclaim is off)");
      const { nodeRoot, host, chunkBytes = RECLAIM_CHUNK_BYTES, chunkMs = RECLAIM_CHUNK_MS, keepBytes = RECLAIM_KEEP_BYTES, deviceOf = blockDevice, reclaimOf = askReclaim } = reclaims;
      const key = `${namespace}/${pod}`;
      const cgroups = join(nodeRoot, "sys", "fs", "cgroup");
      // Read and opened under its lock, its record written before anything is opened.
      const opened = yield* locked(key, Effect.gen(function*() {
        const recorded = yield* Effect.promise(() => recordedOf(dir, namespace, pod));
        if (recorded?.state !== "frozen") return yield* refuse(namespace, pod, "this node agent has not frozen it");
        if (recorded.reclaim) return yield* refuse(namespace, pod, `it is ${recorded.reclaim.state} already`);
        if (recorded.root === undefined) return yield* refuse(namespace, pod, "its record names no sandbox's own container");
        const refusal = yield* Effect.promise(() => swapRefusal(nodeRoot, deviceOf));
        if (refusal !== null) return yield* refuse(namespace, pod, refusal);
        const uid = (yield* ofPod(namespace, pod).pipe(Effect.orElseSucceed(() => [] as readonly ListedContainer[]))).map(({ annotations }) => annotations[POD_UID]).find(Boolean);
        const podPath = uid === undefined ? null : yield* Effect.promise(() => podCgroup(cgroups, uid));
        if (podPath === null) return yield* refuse(namespace, pod, "its pod's cgroup is not found");
        const slice = relative(cgroups, podPath);
        if (!slice.startsWith("kubepods.slice/")) return yield* refuse(namespace, pod, `its pod's cgroup, ${slice}, is no unit of systemd's`);
        const scope = join(slice, `cri-containerd-${recorded.root}.scope`);
        const units = [{ unit: basename(slice), path: slice }, { unit: basename(scope), path: scope }];
        const heldBytes = Number((yield* Effect.promise(() => readFile(join(cgroups, slice, "memory.current"), "utf8").catch(() => "0"))).trim());
        const requestedBytes = heldBytes - keepBytes;
        if (requestedBytes <= 0) return yield* refuse(namespace, pod, `it holds ${heldBytes} bytes, no more than the ${keepBytes} a reclaim leaves in memory`);
        yield* record(namespace, pod, { ...recorded, reclaim: { state: "reclaiming", units, requestedBytes } });
        for (const { unit, path } of units) {
          const ran = yield* host.run(["systemctl", "set-property", "--runtime", unit, "MemorySwapMax=infinity"]).pipe(
            Effect.catch((error) => Effect.succeed({ exitCode: -1, stdout: "", stderr: error.message })),
          );
          const read = yield* Effect.promise(() => readFile(join(cgroups, path, "memory.swap.max"), "utf8").then((value) => value.trim(), () => ""));
          if (ran.exitCode !== 0 || read !== "max") {
            yield* closed(namespace, pod, { state: "reclaiming", units, requestedBytes });
            yield* record(namespace, pod, recorded);
            return yield* refuse(namespace, pod, `${unit} could not be opened to swap (${ran.stderr.trim() || `its memory.swap.max reads ${read}`})`);
          }
        }
        return { units, requestedBytes, slice };
      }));
      // What it holds past what is kept asked of the kernel a chunk at a time, its lock let go between, as a thaw may come. A
      // chunk the kernel takes less of (EAGAIN), as where the swap is full, counts for what it moved alone; stopped where
      // RECLAIM_SHORT_CHUNKS in a row moved next to none (RECLAIM_SHORT_PART), where one took longer than chunkMs, where the
      // write failed otherwise, or where it was thawed, which stops the chunk under way. Never more counted than was asked, in all.
      // What was moved is the cgroup's own count of its swap (memory.swap.current).
      const swappedNow = Effect.promise(() => readFile(join(cgroups, opened.slice, "memory.swap.current"), "utf8").then(Number, () => 0));
      let swapped = yield* swappedNow;
      const chunks: number[] = [];
      let asked = 0;
      let short: string | null = null;
      let shortInARow = 0;
      let preempted = false;
      while (asked < opened.requestedBytes) {
        // A thaw waiting for its lock comes first: the reclaim ends here, the thaw closing what it opened.
        if (thawing.has(key)) {
          preempted = true;
          break;
        }
        const went = yield* locked(key, Effect.gen(function*() {
          const now = (yield* Effect.promise(() => recordedOf(dir, namespace, pod)))?.reclaim;
          if (now?.closed !== undefined) return { closed: now.closed } as const;
          if (now?.state !== "reclaiming") return "thawed";
          const chunk = Math.min(chunkBytes, opened.requestedBytes - asked);
          const stopped = new AbortController();
          const late = AbortSignal.timeout(chunkMs);
          asking.set(key, stopped);
          // A thaw that came since the look above, before it could stop this one.
          if (thawing.has(key)) stopped.abort();
          return yield* Effect.promise(() =>
            reclaimOf(join(cgroups, opened.slice, "memory.reclaim"), chunk, AbortSignal.any([stopped.signal, late])).then(
              () => ({ taken: true }) as const,
              (cause: unknown) =>
                ({
                  taken: false,
                  again: (cause as NodeJS.ErrnoException | null)?.code === "EAGAIN",
                  said: late.aborted ? `it was at one chunk for more than ${chunkMs / 1000} s` : cause instanceof Error ? cause.message : String(cause),
                }) as const,
            )
          ).pipe(Effect.ensuring(Effect.sync(() => asking.delete(key))));
        }));
        if (went === "thawed") {
          preempted = true;
          break;
        }
        if ("closed" in went) {
          short = `its cgroups were closed to swap again, as ${went.closed}`;
          break;
        }
        const after = yield* swappedNow;
        const moved = Math.min(chunkBytes, Math.max(0, after - swapped));
        swapped = after;
        chunks.push(moved);
        asked += went.taken ? chunkBytes : moved;
        if (went.taken) {
          shortInARow = 0;
          continue;
        }
        short = went.said;
        shortInARow = moved >= chunkBytes * RECLAIM_SHORT_PART ? 0 : shortInARow + 1;
        if (!went.again || shortInARow >= RECLAIM_SHORT_CHUNKS) break;
      }
      // What it came to, recorded, under its lock: a pod thawed meanwhile, its record gone, came to nothing more.
      const outcome = yield* locked(key, Effect.gen(function*() {
        const recorded = yield* Effect.promise(() => recordedOf(dir, namespace, pod));
        if (preempted || !recorded?.reclaim || (recorded.reclaim.state !== "reclaiming" && recorded.reclaim.closed === undefined)) return { outcome: "thawed", requestedBytes: opened.requestedBytes, movedBytes: 0 } as const;
        const movedBytes = yield* swappedNow;
        const state = short === null ? "reclaimed" : "partial";
        yield* record(namespace, pod, { ...recorded, reclaim: { ...recorded.reclaim, state, movedBytes } });
        return { outcome: state, requestedBytes: opened.requestedBytes, movedBytes } as const;
      }));
      reclaimsCounted.add(1, { "alasio.node_agent.reclaim.outcome": outcome.outcome });
      if (outcome.outcome !== "thawed") reclaimedBytes.record(outcome.movedBytes);
      yield* Effect.annotateCurrentSpan({ "alasio.node_agent.reclaim.outcome": outcome.outcome, "alasio.node_agent.reclaim.moved_bytes": outcome.movedBytes });
      yield* Effect.logInfo(
        outcome.outcome === "thawed"
          ? `the reclaim of ${key} ended as it was thawed`
          : `reclaimed ${key}: ${outcome.movedBytes} bytes of it on the swap, ${outcome.requestedBytes} asked of the kernel, the rest kept in memory${short === null ? "" : `; the kernel took less than asked (${chunks.join(", ")} bytes moved by the chunks asked): ${short}`}`,
      );
      return outcome;
    }).pipe(withAlasioSpan("alasio.node_agent.reclaim", { attributes: { "k8s.namespace.name": namespace, "k8s.pod.name": pod } }));

  const recover = Effect.gen(function*() {
    for (const file of (yield* Effect.promise(() => readdir(dir).catch(() => [] as string[]))).filter((name) => name.endsWith(".json"))) {
      const [namespace = "", pod = ""] = file.slice(0, -".json".length).split("_");
      yield* locked(`${namespace}/${pod}`, Effect.gen(function*() {
        const recorded = yield* Effect.promise(() => recordedOf(dir, namespace, pod));
        if (!recorded?.reclaim) return;
        if (reclaims?.enabled && recorded.reclaim.state !== "reclaiming") return;
        yield* closed(namespace, pod, recorded.reclaim);
        if (reclaims?.enabled) {
          yield* record(namespace, pod, { ...recorded, reclaim: { ...recorded.reclaim, state: "partial" } });
          return yield* Effect.logWarning(`closed ${namespace}/${pod}'s cgroups to swap, its reclaim cut short as an agent before ended: what the swap holds of it comes back as it is thawed`);
        }
        const { reclaim: _reclaim, ...rest } = recorded;
        yield* record(namespace, pod, rest);
        yield* Effect.logInfo(`closed ${namespace}/${pod}'s cgroups to swap, as this node agent reclaims none: what the swap holds of it comes back as it is thawed`);
      }));
    }
  });

  return { freeze, thaw, sweep, freezing: !resumes, reclaim, recover };
};
