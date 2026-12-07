/**
 * Room for the platform's pods on the node their claims hold them to. None of the platform's
 * pods takes another pod's place to be scheduled (cli/src/manifests/priorities.ts), so one made
 * again (a rollout, a drain, a restore, its StatefulSet scaled back up) whose claim a local
 * disk binds to its node, and whose room there was taken meanwhile, would wait for good. The
 * gateway makes that room itself, every ROOM_MS, of what on that node is cheapest to make
 * again, in this order, deleting no more than the pod lacks:
 *
 * 1. its pools' pods there that hold no session: free pods and standbys, which their pools
 *    make again;
 * 2. sessions frozen there, saved and released, by what FrozenSessions gives it (none yet);
 * 3. a component of the floor that runs in alasio's namespace and may run on another node, its
 *    Deployment's, of no claim, deleted only where another node has room for it as it asks, of
 *    its node selector, its affinity and its node's taints, so it is scheduled there at once.
 *
 * A pool's pod or a component is deleted only where it says it may be, by MOVABLE_LABEL, which
 * alasio up gives the pools' pods and the components cheap to make again, and none else: not
 * the gateway's own replicas, whose relayed requests would be cut, nor main's database, whose
 * every connection would be. The admission policy of what the gateway deletes holds it to the
 * same (cli/src/manifests/admission.ts harnessPodPolicy). And of the gateway's replicas, the
 * one that holds the Lease RoomOptions names alone makes room (../kube/leader.ts): two would
 * each free for the same pod, and say each wait twice.
 *
 * It never deletes a bound session's pod, a pod that runs turns, nor one of the platform's. A
 * pod whose node is cordoned or not Ready, not of its node selector or affinity, or of a taint
 * it does not tolerate, has nothing freed for it, as it would not be scheduled there; one
 * whose node has room for it, or will once the pods ending there have ended, is left to the
 * scheduler, which places the platform's before every lower pod as room frees; so each pod has
 * one round of deletions at a time. Where nothing on its node frees enough, nothing is deleted,
 * and the pod waits: the gateway logs why, as the reason changes, and gives the pod an event
 * that says it (WAITS_FOR_ROOM_REASON), which `alasio status` shows. What it frees is logged,
 * and given the pod as an event too (FREED_ROOM_REASON).
 */
import type { CoreV1Event, V1Node, V1NodeSelectorTerm, V1Pod, V1PersistentVolume, V1PersistentVolumeClaim, V1Taint, V1Toleration } from "@kubernetes/client-node";
import { Effect } from "effect";

import { BINDING_LABEL, FREE_LABEL, KEY_ANNOTATION, type Pool, POOL_LABEL } from "../binder/names.ts";
import { BUSY_LABEL } from "../kube/busy-label.ts";
import { hasStatus, type KubeApiError, KubeClient } from "../kube/client.ts";
import { millisOf, quantityOf } from "../kube/quantity.ts";
import { STANDBY_LABEL } from "../kube/sandbox-shape.ts";
import { withLogScope } from "../shared/log.ts";
import { FREED_ROOM_REASON, MOVABLE_LABEL, WAITS_FOR_ROOM_REASON } from "./names.ts";

/** How often the platform's pods waiting for room are looked at. */
export const ROOM_MS = 10_000;

/** How long the Lease of the replica that makes room holds after it renews it, each round: three rounds, so one slow round loses it to no other. */
export const ROOM_LEASE_MS = 3 * ROOM_MS;

/** How often the event of a pod that still waits, for the same reason, is said again, so it outlives the cluster's hour of events. */
export const WAIT_EVENT_EVERY_MS = 10 * 60_000;

/** What a pod asks of its node, or a node has for pods: millicores of CPU, and bytes of memory. */
export interface Resources {
  readonly cpu: number;
  readonly memory: number;
}

const NONE: Resources = { cpu: 0, memory: 0 };
const plus = (a: Resources, b: Resources): Resources => ({ cpu: a.cpu + b.cpu, memory: a.memory + b.memory });
const minus = (a: Resources, b: Resources): Resources => ({ cpu: a.cpu - b.cpu, memory: a.memory - b.memory });
const sum = (all: readonly Resources[]): Resources => all.reduce(plus, NONE);
/** Whether `room` holds `ask`. */
const holds = (room: Resources, ask: Resources): boolean => room.cpu >= ask.cpu && room.memory >= ask.memory;
const finite = (value: number): number => (Number.isFinite(value) ? value : 0);

/** What `pod` asks of its node, as the scheduler counts it: its containers' requests, or an init container's where more, and its runtime's overhead. */
export function requestsOf(pod: V1Pod): Resources {
  const of = (resources: Readonly<Record<string, string>> | undefined): Resources => ({ cpu: finite(millisOf(resources?.["cpu"] ?? "0")), memory: finite(quantityOf(resources?.["memory"] ?? "0")) });
  const containers = sum((pod.spec?.containers ?? []).map(({ resources }) => of(resources?.requests)));
  const init = (pod.spec?.initContainers ?? []).map(({ resources }) => of(resources?.requests));
  return plus(
    { cpu: Math.max(containers.cpu, ...init.map(({ cpu }) => cpu)), memory: Math.max(containers.memory, ...init.map(({ memory }) => memory)) },
    of(pod.spec?.overhead),
  );
}

/** What `node` has for pods. */
const allocatableOf = (node: V1Node): Resources => ({ cpu: finite(millisOf(node.status?.allocatable?.["cpu"] ?? "0")), memory: finite(quantityOf(node.status?.allocatable?.["memory"] ?? "0")) });

/** What `resources` is, for a log. */
const describe = ({ cpu, memory }: Resources): string =>
  [...(cpu > 0 ? [`${Math.ceil(cpu)}m of CPU`] : []), ...(memory > 0 ? [`${Math.ceil(memory / 1024 ** 2)} MiB of memory`] : [])].join(" and ");

const nameOf = (pod: V1Pod): string => `${pod.metadata?.namespace}/${pod.metadata?.name}`;

/** Whether `node` matches `term`: each of its expressions, of the node's labels, and each of its fields, of its name. */
function matchesTerm(node: V1Node, { matchExpressions = [], matchFields = [] }: V1NodeSelectorTerm): boolean {
  const labels = node.metadata?.labels ?? {};
  const fields: Readonly<Record<string, string>> = { "metadata.name": node.metadata?.name ?? "" };
  const matches = (of: Readonly<Record<string, string>>) => ({ key, operator, values = [] }: { key: string; operator: string; values?: string[] }) => {
    const value = of[key];
    switch (operator) {
      case "In":
        return value !== undefined && values.includes(value);
      case "NotIn":
        return value === undefined || !values.includes(value);
      case "Exists":
        return value !== undefined;
      case "DoesNotExist":
        return value === undefined;
      case "Gt":
        return value !== undefined && Number(value) > Number(values[0]);
      case "Lt":
        return value !== undefined && Number(value) < Number(values[0]);
      default:
        return false;
    }
  };
  return matchExpressions.every(matches(labels)) && matchFields.every(matches(fields));
}

/** Whether `node` matches any of `terms`, as a node affinity's required terms are read. */
const matchesAny = (node: V1Node, terms: readonly V1NodeSelectorTerm[]): boolean => terms.some((term) => matchesTerm(node, term));

/** Whether `tolerations` tolerate `taint`. */
const tolerated = (tolerations: readonly V1Toleration[], taint: V1Taint): boolean =>
  tolerations.some(({ key, operator, value, effect }) =>
    (effect === undefined || effect === "" || effect === taint.effect) &&
    (operator === "Exists" ? key === undefined || key === "" || key === taint.key : key === taint.key && (value ?? "") === (taint.value ?? ""))
  );

/** What a taint is, for a log: `key=value:Effect`. */
const describeTaint = ({ key, value, effect }: V1Taint): string => `${key}${value ? `=${value}` : ""}:${effect}`;

/**
 * Why `pod` may not be scheduled onto `node` as the node is, for a log: cordoned, not Ready, not
 * of its node selector or its required node affinity, or of a taint it does not tolerate; null
 * where it may.
 */
function barred(node: V1Node, pod: V1Pod): string | null {
  if (node.spec?.unschedulable === true) return "which is cordoned";
  if (node.status?.conditions?.find(({ type }) => type === "Ready")?.status !== "True") return "which is not Ready";
  const labels = node.metadata?.labels ?? {};
  if (!Object.entries(pod.spec?.nodeSelector ?? {}).every(([key, value]) => labels[key] === value)) return "which is not of its node selector";
  const required = pod.spec?.affinity?.nodeAffinity?.requiredDuringSchedulingIgnoredDuringExecution?.nodeSelectorTerms;
  if (required && !matchesAny(node, required)) return "which is not of its node affinity";
  const untolerated = (node.spec?.taints ?? []).find((taint) => (taint.effect === "NoSchedule" || taint.effect === "NoExecute") && !tolerated(pod.spec?.tolerations ?? [], taint));
  return untolerated ? `whose taint ${describeTaint(untolerated)} it does not tolerate` : null;
}

/** Whether `pod` may be scheduled onto `node` as the node is: Ready, not cordoned, of its node selector, its required node affinity, and its taints. */
export const takes = (node: V1Node, pod: V1Pod): boolean => barred(node, pod) === null;

/** Whether `pod` is ending: deleted, and not yet gone. */
const ending = (pod: V1Pod): boolean => pod.metadata?.deletionTimestamp !== undefined;

/** Whether `pod` holds a session or runs a turn: bound, as its labels or annotations say, or busy. */
const holdsWork = (pod: V1Pod): boolean =>
  pod.metadata?.labels?.[BINDING_LABEL] !== undefined || pod.metadata?.annotations?.[KEY_ANNOTATION] !== undefined || pod.metadata?.labels?.[BUSY_LABEL] === "true";

/** What the gateway makes room for, and of: as the module says. */
export interface RoomView {
  /** The cluster's nodes, and its pods that have not ended, of every namespace. */
  readonly nodes: readonly V1Node[];
  readonly pods: readonly V1Pod[];
  /** The gateway's pools, of every environment, by `namespace/name`. */
  readonly pools: ReadonlySet<string>;
  /** The namespace of the platform's pods and of the floor's components, and the floor's PriorityClass, by its name. */
  readonly namespace: string;
  readonly floorClass: string;
  /** The gateway's own pod, by its name, which it never deletes; null where it is not told it. */
  readonly own: string | null;
}

/** A pod deleted to make room: a pool's free pod or standby, a frozen session's, or a component of the floor, and the node it may move to. */
export type Freed =
  | { readonly as: "free" | "frozen"; readonly pod: V1Pod }
  | { readonly as: "component"; readonly pod: V1Pod; readonly to: string };

/** What freeing `freed` did, for a log. */
const describeFreed = (freed: Freed): string => {
  switch (freed.as) {
    case "free":
      return `deleted the free pool pod ${nameOf(freed.pod)}`;
    case "frozen":
      return `saved and released the frozen session of ${nameOf(freed.pod)}`;
    case "component":
      return `deleted ${nameOf(freed.pod)} of the floor, to run again on ${freed.to}`;
  }
};

/** What a pod waiting for room on its node comes to: room there, or ending there (left to the scheduler); pods to delete; or why it waits. */
export type RoomPlan =
  | { readonly _tag: "Fits" }
  | { readonly _tag: "Free"; readonly freed: readonly Freed[] }
  | { readonly _tag: "Waits"; readonly reason: string };

/** Whether `pod` says it may be deleted to make room, by MOVABLE_LABEL. */
const saysMovable = (pod: V1Pod): boolean => pod.metadata?.labels?.[MOVABLE_LABEL] === "true";

/** Whether `pod` is one of the gateway's pools' that holds no session and says it may be deleted to make room: a free pod, or a standby. */
const freePoolPod = (pod: V1Pod, pools: ReadonlySet<string>): boolean => {
  const labels = pod.metadata?.labels ?? {};
  return saysMovable(pod) && !holdsWork(pod) && pools.has(`${pod.metadata?.namespace}/${labels[POOL_LABEL]}`) &&
    (labels[FREE_LABEL] === "true" || labels[STANDBY_LABEL] !== undefined);
};

/** Whether `pod` is a component of the floor that says it may move to another node: a Deployment's, in alasio's namespace, of no claim, and not the gateway's own. */
const movable = (pod: V1Pod, view: RoomView): boolean =>
  saysMovable(pod) && !holdsWork(pod) && pod.metadata?.namespace === view.namespace && pod.metadata.name !== view.own && pod.spec?.priorityClassName === view.floorClass &&
  (pod.metadata.ownerReferences ?? []).some(({ kind, controller }) => kind === "ReplicaSet" && controller === true) &&
  !(pod.spec.volumes ?? []).some(({ persistentVolumeClaim }) => persistentVolumeClaim !== undefined);

/** How much of `short` `freed` makes up, as a share of each resource it lacks: what candidates are ordered by. */
const share = (freed: Resources, short: Resources): number =>
  (short.cpu > 0 ? Math.min(freed.cpu, short.cpu) / short.cpu : 0) + (short.memory > 0 ? Math.min(freed.memory, short.memory) / short.memory : 0);

/** When `pod` was made, in milliseconds. */
const madeAt = (pod: V1Pod): number => Date.parse(String(pod.metadata?.creationTimestamp ?? "")) || 0;

/** `pods` in the order they are taken: those that make up most of `short` first, then the newest, then by name. */
const ordered = (pods: readonly V1Pod[], short: Resources): V1Pod[] =>
  pods.toSorted((a, b) => share(requestsOf(b), short) - share(requestsOf(a), short) || madeAt(b) - madeAt(a) || nameOf(a).localeCompare(nameOf(b)));

/**
 * What makes room for `pending` on `node`, the node its claims hold it to, as the module says:
 * of `view`, and of `frozen`, the pods of the sessions frozen on that node, oldest first. Pure, for tests.
 */
export function planRoom(pending: V1Pod, node: string, view: RoomView, frozen: readonly V1Pod[]): RoomPlan {
  const name = nameOf(pending);
  const target = view.nodes.find(({ metadata }) => metadata?.name === node);
  if (!target) return { _tag: "Waits", reason: `${name} waits for its node ${node}, which is gone` };
  // Nothing freed where the pod would not be scheduled for it, however much room there were:
  // its pool's pods would be deleted, made again there, and deleted again, each round.
  const why = barred(target, pending);
  if (why !== null) return { _tag: "Waits", reason: `${name} waits for its node ${node}, ${why}` };
  const ask = requestsOf(pending);
  const there = view.pods.filter(({ spec }) => spec?.nodeName === node);
  const room = minus(allocatableOf(target), sum(there.map(requestsOf)));
  const lacking = { cpu: Math.max(0, ask.cpu - room.cpu), memory: Math.max(0, ask.memory - room.memory) };
  if (holds(NONE, lacking)) return { _tag: "Fits" };
  // What ends there frees its room as it goes, which the scheduler gives the platform's first: nothing more deleted meanwhile.
  const short = { cpu: Math.max(0, lacking.cpu - sum(there.filter(ending).map(requestsOf)).cpu), memory: Math.max(0, lacking.memory - sum(there.filter(ending).map(requestsOf)).memory) };
  if (holds(NONE, short)) return { _tag: "Fits" };
  const standing = there.filter((pod) => !ending(pod));
  const free = ordered(standing.filter((pod) => freePoolPod(pod, view.pools)), short);
  const sessions = frozen.filter((pod) => pod.spec?.nodeName === node && !ending(pod));
  const components = ordered(standing.filter((pod) => movable(pod, view)), short);
  // Each other node's room, less what is moved there.
  const others = new Map(view.nodes.filter(({ metadata }) => metadata?.name !== node).map((other) => {
    const on = view.pods.filter(({ spec }) => spec?.nodeName === other.metadata?.name);
    return [other.metadata?.name ?? "", { node: other, room: minus(allocatableOf(other), sum(on.map(requestsOf))) }] as const;
  }));
  /** The node `pod` may move to, of the most room for its CPU, then by name; null where none has room for it. */
  const moveTo = (pod: V1Pod): string | null => {
    const asks = requestsOf(pod);
    const fit = [...others.entries()].filter(([, { node: other, room: left }]) => takes(other, pod) && holds(left, asks));
    return fit.toSorted(([a, x], [b, y]) => y.room.cpu - x.room.cpu || a.localeCompare(b))[0]?.[0] ?? null;
  };
  const chosen: Freed[] = [];
  const enough = (each: readonly Freed[]) => holds(sum(each.map(({ pod }) => requestsOf(pod))), short);
  const take = (each: Freed) => {
    chosen.push(each);
    if (each.as === "component") {
      const to = others.get(each.to);
      if (to) others.set(each.to, { ...to, room: minus(to.room, requestsOf(each.pod)) });
    }
  };
  const movingOut: V1Pod[] = [];
  for (const pod of free) if (!enough(chosen)) take({ as: "free", pod });
  for (const pod of sessions) if (!enough(chosen)) take({ as: "frozen", pod });
  for (const pod of components) {
    if (enough(chosen)) break;
    const to = moveTo(pod);
    if (to === null) continue;
    movingOut.push(pod);
    take({ as: "component", pod, to });
  }
  if (!enough(chosen)) {
    const asksMore = !holds(allocatableOf(target), ask);
    const said = asksMore
      ? `it asks ${describe(ask)}, more than the node has for pods`
      : [
        free.length === 0 ? "no free pool pod" : `its ${free.length} free pool pod${free.length === 1 ? "" : "s"} too few`,
        sessions.length === 0 ? "no frozen session" : `its ${sessions.length} frozen session${sessions.length === 1 ? "" : "s"} too few`,
        movingOut.length === 0 ? "no component that can move" : `its ${movingOut.length} component${movingOut.length === 1 ? "" : "s"} that can move too few`,
      ].join(", ");
    return { _tag: "Waits", reason: `${name} waits for room on ${node}, lacking ${describe(short)}: ${said}` };
  }
  // No more than enough: each taken, the last first, left where the rest are enough without it.
  for (let index = chosen.length - 1; index >= 0; index--) {
    const without = chosen.filter((_, at) => at !== index);
    if (enough(without)) chosen.splice(index, 1);
  }
  return { _tag: "Free", freed: chosen };
}

/**
 * The node `pod`'s claims hold it to: of each of its claims bound to a volume that a node
 * affinity holds to nodes, the one node all of them match; null where none is held so (a
 * claim not yet bound, or of storage any node reaches), or where they match no node or more.
 */
export const heldToNode = (pod: V1Pod, nodes: readonly V1Node[]): Effect.Effect<string | null, KubeApiError, KubeClient> =>
  Effect.gen(function*() {
    const kube = yield* KubeClient;
    const claims = (pod.spec?.volumes ?? []).flatMap(({ persistentVolumeClaim }) => (persistentVolumeClaim ? [persistentVolumeClaim.claimName] : []));
    let matching: readonly V1Node[] | null = null;
    for (const claimName of claims) {
      const claim = (yield* kube.read("v1", "PersistentVolumeClaim", pod.metadata?.namespace ?? "", claimName)) as V1PersistentVolumeClaim | null;
      const volumeName = claim?.spec?.volumeName;
      if (!volumeName) continue;
      const volume = (yield* kube.read("v1", "PersistentVolume", "", volumeName)) as V1PersistentVolume | null;
      const terms = volume?.spec?.nodeAffinity?.required?.nodeSelectorTerms;
      if (!terms) continue;
      matching = (matching ?? nodes).filter((node) => matchesAny(node, terms));
    }
    return matching?.length === 1 ? matching[0]?.metadata?.name ?? null : null;
  });

/** Whether `pod` is one of the platform's in `namespace` that the scheduler found no room for. */
const waitingPlatformPod = (pod: V1Pod, namespace: string, platformClass: string): boolean =>
  pod.metadata?.namespace === namespace && pod.spec?.priorityClassName === platformClass && !pod.spec.nodeName && !ending(pod) &&
  pod.status?.phase === "Pending" && (pod.status.conditions ?? []).some(({ type, status, reason }) => type === "PodScheduled" && status === "False" && reason === "Unschedulable");

/**
 * The sessions frozen on a node, which may be saved and released to free its room: the pods
 * they hold there, oldest first, and how one is saved and released. None is frozen yet: the
 * gateway is given NO_FROZEN_SESSIONS.
 */
export interface FrozenSessions {
  readonly on: (node: string) => Effect.Effect<readonly V1Pod[]>;
  readonly release: (pod: V1Pod) => Effect.Effect<void, unknown>;
}

export const NO_FROZEN_SESSIONS: FrozenSessions = { on: () => Effect.succeed([]), release: () => Effect.void };

/**
 * How the gateway makes room: as `RoomView` says, of the pools `pools` gives each round, the
 * platform's class `platformClass`, and the sessions `frozen` gives; and, each round, only
 * where `leads` says this replica is the one that makes room (../kube/leader.ts).
 */
export interface RoomOptions {
  readonly namespace: string;
  readonly platformClass: string;
  readonly floorClass: string;
  readonly own: string | null;
  readonly pools: Effect.Effect<readonly Pool[]>;
  readonly leads: Effect.Effect<boolean, KubeApiError, KubeClient>;
  /** Whether this replica still holds the Lease, of its last renewal, asked before each deletion of a round, which stops where it does not. */
  readonly fresh: Effect.Effect<boolean>;
  readonly frozen?: FrozenSessions;
}

/** What a round of keepRoom did, by the pending pod's `namespace/name`: what it deleted for it, or why it waits. */
export type RoomRound = ReadonlyMap<string, { readonly freed: readonly string[] } | { readonly waits: string }>;

/**
 * The room keeper, as the module says: each round of the replica that leads lists alasio's
 * namespace's Pending pods, and, where one of the platform's waits, the nodes and pods; and,
 * for each of the platform's pods the scheduler found no room for on the node its claims hold
 * it to, one pod a node, plans the room (planRoom), deletes what it frees, each as of the
 * version it read, and says so, or says why it waits, as the reason changes and every
 * WAIT_EVENT_EVERY_MS.
 */
export const makeRoomKeeper = (options: RoomOptions) => {
  const frozen = options.frozen ?? NO_FROZEN_SESSIONS;
  /** What was last said of each pod that waits, by its uid, and when. */
  const said = new Map<string, { readonly reason: string; readonly at: number }>();

  /** Gives `pod` an event of `reason`, `type` and `message`: its own of that reason, made, or said again. */
  const tell = (pod: V1Pod, type: "Normal" | "Warning", reason: string, message: string) =>
    Effect.gen(function*() {
      const kube = yield* KubeClient;
      const namespace = pod.metadata?.namespace ?? "";
      const name = `${pod.metadata?.name}.${reason.replace(/[A-Z]/gu, (letter, at: number) => `${at === 0 ? "" : "-"}${letter.toLowerCase()}`)}`;
      const now = new Date();
      const involvedObject = { apiVersion: "v1", kind: "Pod", namespace, name: pod.metadata?.name ?? "", uid: pod.metadata?.uid ?? "" };
      const event: CoreV1Event = {
        apiVersion: "v1",
        kind: "Event",
        metadata: { name, namespace },
        involvedObject,
        type,
        reason,
        message,
        count: 1,
        firstTimestamp: now,
        lastTimestamp: now,
        source: { component: "sandbox-gateway" },
      };
      yield* kube.create(event).pipe(
        Effect.asVoid,
        Effect.catchIf(hasStatus(409), () =>
          Effect.gen(function*() {
            const before = (yield* kube.read("v1", "Event", namespace, name)) as CoreV1Event | null;
            const same = before?.involvedObject.uid === involvedObject.uid;
            yield* kube.patch("v1", "Event", namespace, name, {
              involvedObject,
              type,
              message,
              count: same ? (before?.count ?? 1) + 1 : 1,
              ...(same ? {} : { firstTimestamp: now }),
              lastTimestamp: now,
            });
          })),
        Effect.catch((error) => Effect.logWarning(`could not tell ${nameOf(pod)} ${reason}: ${error.message}`)),
      );
    });

  const round: Effect.Effect<RoomRound, KubeApiError, KubeClient> = Effect.gen(function*() {
    const kube = yield* KubeClient;
    // Another replica makes room: what this one said is forgotten, so it is said again once this one does.
    if (!(yield* options.leads)) {
      said.clear();
      return new Map();
    }
    // The platform's pods that wait, of alasio's namespace's Pending pods alone: the cluster's nodes and pods are listed only
    // where one does, as a list of every pod each round would cost the API server, and the gateway, for nothing.
    const pending = (yield* kube.list("v1", "Pod", options.namespace, "", "status.phase=Pending")) as V1Pod[];
    const waiting = pending.filter((pod) => waitingPlatformPod(pod, options.namespace, options.platformClass)).toSorted((a, b) => madeAt(a) - madeAt(b) || nameOf(a).localeCompare(nameOf(b)));
    if (waiting.length === 0) {
      said.clear();
      return new Map();
    }
    const nodes = (yield* kube.list("v1", "Node", "", "")) as V1Node[];
    const pods = (yield* kube.list("v1", "Pod", "", "", "status.phase!=Succeeded,status.phase!=Failed")) as V1Pod[];
    const pools = new Set((yield* options.pools).map(({ namespace, name }) => `${namespace}/${name}`));
    const view: RoomView = { nodes, pods, pools, namespace: options.namespace, floorClass: options.floorClass, own: options.own };
    const done = new Map<string, { readonly freed: readonly string[] } | { readonly waits: string }>();
    const planned = new Set<string>();
    const looked = new Set<string>();
    let stale = false;
    for (const pod of waiting) {
      if (stale) break;
      const uid = pod.metadata?.uid ?? "";
      looked.add(uid);
      const node = yield* heldToNode(pod, nodes);
      // One pod a node a round: the next is planned once what this one frees is seen gone.
      if (node === null || planned.has(node)) continue;
      const plan = planRoom(pod, node, view, yield* frozen.on(node));
      if (plan._tag === "Fits") {
        said.delete(uid);
        continue;
      }
      if (plan._tag === "Waits") {
        done.set(nameOf(pod), { waits: plan.reason });
        const last = said.get(uid);
        const now = Date.now();
        if (last?.reason !== plan.reason) yield* Effect.logWarning(plan.reason);
        if (last?.reason !== plan.reason || now - last.at >= WAIT_EVENT_EVERY_MS) {
          said.set(uid, { reason: plan.reason, at: now });
          yield* tell(pod, "Warning", WAITS_FOR_ROOM_REASON, plan.reason);
        }
        continue;
      }
      planned.add(node);
      said.delete(uid);
      const freed: string[] = [];
      for (const each of plan.freed) {
        // A round that has run so long another replica may have taken the Lease deletes nothing more: the next one asks again.
        if (!(yield* options.fresh)) {
          stale = true;
          break;
        }
        const deleted = each.as === "frozen"
          ? frozen.release(each.pod).pipe(Effect.as(true))
          : kube.remove("v1", "Pod", each.pod.metadata?.namespace ?? "", each.pod.metadata?.name ?? "", each.pod.metadata?.resourceVersion).pipe(Effect.as(true));
        const ok = yield* deleted.pipe(
          Effect.catch((error) => Effect.logWarning(`could not free ${nameOf(each.pod)} for ${nameOf(pod)}: ${error instanceof Error ? error.message : String(error)}`).pipe(Effect.as(false))),
        );
        if (!ok) continue;
        freed.push(describeFreed(each));
      }
      if (stale) yield* Effect.logWarning(`stopped making room for ${nameOf(pod)} midway, as this replica's hold of the room's Lease is no longer fresh`);
      if (freed.length === 0) continue;
      const message = `made room for ${nameOf(pod)} on ${node}, the node its claims hold it to: ${freed.join(", ")}`;
      done.set(nameOf(pod), { freed });
      yield* Effect.logInfo(message);
      yield* tell(pod, "Normal", FREED_ROOM_REASON, message);
    }
    for (const uid of said.keys()) if (!looked.has(uid)) said.delete(uid);
    return done;
  }).pipe(withLogScope("room"));

  return { round };
};
