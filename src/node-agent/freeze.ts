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
 * resumes each task the freeze paused, and waits for their `/tasks/resumed` events, as long as
 * that took recorded (alasio.node_agent.thaw, its span, `alasio.node_agent.thaw_ms`). An event
 * that does not come within EVENT_WAIT_MS is said and counted, the call through all the same:
 * containerd answers a pause or resume once its shim has done it.
 *
 * What it froze the agent records on the node (`<dir>/<namespace>_<pod>.json`, the containers it
 * paused), so an agent that starts again thaws what the one before froze, and tells a sandbox it
 * froze from one paused as a restore's is until its resume (frozenOf), which it never thaws.
 * Only a pod each of whose containers runs is frozen; one frozen already is left so, and one not
 * frozen thawed as it is, so each is asked again safely. A freeze or thaw of one pod waits for any
 * other of it under way. A freeze whose pause of a container fails resumes those it paused.
 *
 * Each freeze and thaw is counted (FREEZES), by what it did and whether its events came.
 */
import { mkdir, readFile, rm, writeFile } from "node:fs/promises";
import { join } from "node:path";

import { Clock, Effect, Schema, Semaphore } from "effect";

import { meter, withAlasioSpan } from "../telemetry/index.ts";
import { type ContainerdError, type ContainerdTasks, PAUSED_TOPIC, RESUMED_TOPIC } from "./containerd.ts";
import type { ListedContainer, Runsc, RunscError } from "./runsc.ts";

/** How long a freeze or thaw waits for the event of each task it paused or resumed. */
export const EVENT_WAIT_MS = 2_000;

/** What `POST /freeze` and `POST /thaw` are given: the pod, by its namespace and name. */
export const FreezeRequest = Schema.Struct({ namespace: Schema.NonEmptyString, pod: Schema.NonEmptyString });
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

/** What a freeze recorded of a pod: the containers it paused. */
const Frozen = Schema.Struct({ containers: Schema.Array(Schema.NonEmptyString) });
const decodeFrozen = Schema.decodeUnknownOption(Schema.fromJsonString(Frozen));

/** The node agent's freezes; see makeFreezes. */
export interface Freezes {
  /** Freezes the pod's sandbox, as the module says. */
  readonly freeze: (asked: FreezeRequest) => Effect.Effect<void, NoSandbox | NotFreezable | ContainerdError | RunscError>;
  /** Thaws the pod's sandbox, as the module says. */
  readonly thaw: (asked: FreezeRequest) => Effect.Effect<void, ContainerdError | RunscError>;
}

/** Where the agent records what it froze of the pod `pod` of `namespace`, under `dir`. */
const recordOf = (dir: string, namespace: string, pod: string): string => join(dir, `${namespace}_${pod}.json`);

/**
 * The containers the agent froze of the pod `pod` of `namespace`, as it records them under
 * `dir`: none where it froze none of it.
 */
export async function frozenOf(dir: string, namespace: string, pod: string): Promise<readonly string[]> {
  const text = await readFile(recordOf(dir, namespace, pod), "utf8").catch(() => null);
  if (text === null) return [];
  const read = decodeFrozen(text);
  return read._tag === "Some" ? read.value.containers : [];
}

/** The node agent's freezes, through containerd's `tasks`, of the sandboxes runsc lists, what it froze recorded under `dir`. */
export const makeFreezes = ({ runsc, tasks, dir, eventWaitMs = EVENT_WAIT_MS }: { readonly runsc: Pick<Runsc, "containers">; readonly tasks: ContainerdTasks; readonly dir: string; readonly eventWaitMs?: number }): Freezes => {
  const locks = new Map<string, Semaphore.Semaphore>();
  /** `effect` run while no other freeze or thaw of the pod `key` is. */
  const locked = <A, E>(key: string, effect: Effect.Effect<A, E>): Effect.Effect<A, E> =>
    Effect.suspend(() => {
      let lock = locks.get(key);
      if (lock === undefined) {
        lock = Semaphore.makeUnsafe(1);
        locks.set(key, lock);
      }
      return Semaphore.withPermit(lock)(effect);
    });
  const record = (namespace: string, pod: string, containers: readonly string[]) =>
    Effect.promise(async () => {
      await mkdir(dir, { recursive: true });
      if (containers.length === 0) await rm(recordOf(dir, namespace, pod), { force: true });
      else await writeFile(recordOf(dir, namespace, pod), JSON.stringify({ containers }));
    });
  const ofPod = (namespace: string, pod: string) =>
    Effect.map(runsc.containers, (listed) => listed.filter(({ annotations }) => annotations[POD_NAMESPACE] === namespace && annotations[POD_NAME] === pod));
  /** Counts what was done, and says where events did not come. */
  const counted = (action: "freeze" | "thaw", namespace: string, pod: string, seen: readonly boolean[]) =>
    Effect.gen(function*() {
      const unseen = seen.filter((each) => !each).length;
      freezes.add(1, { "alasio.node_agent.freeze.action": action, "alasio.node_agent.freeze.events": unseen === 0 ? "seen" : "unseen" });
      yield* Effect.annotateCurrentSpan({ "alasio.node_agent.freeze.tasks": seen.length, "alasio.node_agent.freeze.events_unseen": unseen });
      if (unseen > 0) yield* Effect.logWarning(`containerd told no event of ${unseen} of the ${seen.length} task(s) of ${namespace}/${pod} within ${eventWaitMs} ms of its ${action}, which it answered done`);
    });

  const freeze = ({ namespace, pod }: FreezeRequest) =>
    locked(`${namespace}/${pod}`, Effect.gen(function*() {
      if ((yield* Effect.promise(() => frozenOf(dir, namespace, pod))).length > 0) return;
      const containers: readonly ListedContainer[] = yield* ofPod(namespace, pod);
      if (containers.length === 0) return yield* new NoSandbox({ namespace, pod });
      const notRunning = containers.find(({ status }) => status !== "running");
      if (notRunning) return yield* new NotFreezable({ namespace, pod, reason: `its container ${notRunning.id} is ${notRunning.status}, not running` });
      const events = yield* tasks.events([PAUSED_TOPIC]);
      const paused: string[] = [];
      for (const { id } of containers) {
        yield* tasks.pause(id).pipe(
          // Those paused resumed, as none is frozen.
          Effect.tapError(() => Effect.andThen(Effect.forEach(paused.toReversed(), (each) => Effect.ignore(tasks.resume(each)), { discard: true }), record(namespace, pod, []))),
        );
        paused.push(id);
        yield* record(namespace, pod, paused);
      }
      const seen = yield* Effect.forEach(paused, (id) => events.seen(PAUSED_TOPIC, id, eventWaitMs), { concurrency: "unbounded" });
      yield* counted("freeze", namespace, pod, seen);
    }).pipe(Effect.scoped, withAlasioSpan("alasio.node_agent.freeze", { attributes: { "k8s.namespace.name": namespace, "k8s.pod.name": pod } })));

  const thaw = ({ namespace, pod }: FreezeRequest) =>
    locked(`${namespace}/${pod}`, Effect.gen(function*() {
      const frozen = yield* Effect.promise(() => frozenOf(dir, namespace, pod));
      if (frozen.length === 0) return;
      const began = yield* Clock.currentTimeMillis;
      // Of those it paused, those runsc holds paused still: one gone since is resumed by none.
      const held = new Set((yield* ofPod(namespace, pod)).filter(({ status }) => status === "paused").map(({ id }) => id));
      const events = yield* tasks.events([RESUMED_TOPIC]);
      const resumed: string[] = [];
      for (const id of frozen.toReversed()) {
        if (!held.has(id)) continue;
        yield* tasks.resume(id);
        resumed.push(id);
      }
      const seen = yield* Effect.forEach(resumed, (id) => events.seen(RESUMED_TOPIC, id, eventWaitMs), { concurrency: "unbounded" });
      yield* record(namespace, pod, []);
      yield* Effect.annotateCurrentSpan({ "alasio.node_agent.thaw_ms": (yield* Clock.currentTimeMillis) - began });
      yield* counted("thaw", namespace, pod, seen);
    }).pipe(Effect.scoped, withAlasioSpan("alasio.node_agent.thaw", { attributes: { "k8s.namespace.name": namespace, "k8s.pod.name": pod } })));

  return { freeze, thaw };
};
