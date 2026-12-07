/**
 * Whether the nodes have room for the platform's pods (../manifests/priorities.ts) as an
 * apply rolls them: none of them takes another pod's place to be scheduled, so a platform pod
 * that asks for more memory than its node has unrequested waits for room, its part of the store,
 * Neon, KEDA or the log away meanwhile. alasio up waits before it rolls them until what they ask
 * more than they hold now fits in what the nodes have unrequested beside the pods there, the
 * sessions' and harnesses' bound among them, or fails once its timeout runs out, having rolled
 * none of them. What they ask more counts the surge pods each of the platform's Deployments the
 * apply rolls makes beside its old ones (maxSurge), as an old one is held until a new one is
 * ready, and so do the surge pods of any other rolled Deployment that is not cheap to make again
 * (MOVABLE_LABEL), the sandbox gateway, Neon's proxy and the receiver among them: each rolled
 * counted once, at its peak (Asks). A Deployment cheap to make again the apply rolls keeps its
 * surge pod where the room left beside what the rest of the apply asks holds it, those asking
 * least first, and is rolled without one otherwise (maxSurge 0, maxUnavailable 1): its old pod
 * stops before its new one is made, in its place, rather than the new one waiting for room the
 * rest of the cut-over; decided as each part of the apply is applied, of the room then
 * (makeRollPlan). An apply rolls a Deployment where its pod template is not the one the last
 * apply gave it, as TEMPLATE_HASH_ANNOTATION says. The room is summed over the
 * Ready nodes that take pods, so on a single node it is that node's; it is not known, and
 * nothing is waited for, nor any surge pod given up, where this kubeconfig may not list the
 * nodes or the pods, or no node says what it has for pods. Once rolled, the sandbox gateway
 * makes room for one made again on the node its claims hold it to, or says why it waits there
 * (src/gateway/room.ts), which `alasio status` says (describeRoomWaits).
 */
import { createHash } from "node:crypto";

import type { CoreV1Event, KubernetesObject, V1Deployment, V1Node, V1Pod, V1PodSpec, V1PodTemplateSpec, V1StatefulSet } from "@kubernetes/client-node";
import { Clock, Duration, Effect, Option, Schema } from "effect";

import { MOVABLE_LABEL, WAITS_FOR_ROOM_REASON } from "../../../src/gateway/names.ts";
import { memoryBytes, memoryText } from "../capacity.ts";
import { priorityClassName } from "../manifests/priorities.ts";
import { hasStatus, kind, KubeApi, type KubeApiError } from "./api.ts";
import type { WaitOptions } from "./rollout.ts";

/** The platform's pods asked for more memory than the nodes had unrequested, until the timeout ran out. */
export class NoRoomForPlatform extends Schema.TaggedError<NoRoomForPlatform>()("NoRoomForPlatform", {
  /** What they ask more than they hold, and what the nodes have unrequested, in bytes. */
  added: Schema.Number,
  room: Schema.Number,
  /** How long it was given, in seconds. */
  within: Schema.Number,
}) {
  override get message(): string {
    return `the platform's pods ask ${memoryText(this.added)} more memory than they hold, and the nodes had ${memoryText(this.room)} unrequested ` +
      `beside the pods there, the sessions' and harnesses' bound among them, within ${this.within}s: none of the platform's was rolled, ` +
      "as none takes another pod's place; once sessions are released, or with another node, run it again";
  }
}

/** The memory the containers of `spec` request, in bytes. */
const requested = (spec: V1PodSpec | undefined): number =>
  (spec?.containers ?? []).reduce((sum, { resources }) => sum + memoryBytes(resources?.requests?.["memory"] ?? "0"), 0);

/** The annotation an apply gives each Deployment: the hash of the pod template it applied (templateHashOf), which says whether the next apply rolls it. */
export const TEMPLATE_HASH_ANNOTATION = "alasio.dev/template-hash";

/** The hash of `template`, a Deployment's pod template as an apply gives it, as TEMPLATE_HASH_ANNOTATION carries it. */
export const templateHashOf = (template: V1PodTemplateSpec | undefined): string => createHash("sha256").update(JSON.stringify(template ?? {})).digest("hex").slice(0, 16);

/** `deployment`, its TEMPLATE_HASH_ANNOTATION given it. */
export const withTemplateHash = (deployment: V1Deployment): V1Deployment => ({
  ...deployment,
  metadata: { ...deployment.metadata, annotations: { ...deployment.metadata?.annotations, [TEMPLATE_HASH_ANNOTATION]: templateHashOf(deployment.spec?.template) } },
});

/** How a Deployment is rolled without a surge pod: its old pod stopped before its new one is made, one at a time. */
export const UNSURGED = { type: "RollingUpdate", rollingUpdate: { maxSurge: 0, maxUnavailable: 1 } } as const;

/** How many pods beside its `replicas` `deployment` makes as it rolls, by its strategy: none where it is recreated, else its maxSurge, a quarter of them rounded up where it names none. */
function surgePods(deployment: V1Deployment, replicas: number): number {
  const strategy = deployment.spec?.strategy;
  if (strategy?.type === "Recreate" || replicas === 0) return 0;
  const surge = strategy?.rollingUpdate?.maxSurge ?? "25%";
  return typeof surge === "number" ? surge : Math.ceil((Number.parseFloat(surge) / 100) * replicas);
}

/** Whether `pod` holds what it requests: made, and not ended. */
const holds = (pod: V1Pod): boolean => pod.status?.phase !== "Succeeded" && pod.status?.phase !== "Failed";

/**
 * What the platform's workloads of `objects` ask more memory than their pods hold now, each
 * its replicas times what its pod requests, less what its live pods request, none less than
 * nothing; and what `nodes` have unrequested beside `pods`: null where no node says what it
 * has for pods. Pure, for tests.
 */
export function platformRoom(objects: readonly KubernetesObject[], nodes: readonly V1Node[], pods: readonly V1Pod[]): { readonly added: number; readonly room: number } | null {
  const platform = priorityClassName("platform");
  const room = roomOf(nodes, pods);
  if (room === null) return null;
  const live = pods.filter(holds);
  const added = (objects as readonly (V1Deployment | V1StatefulSet)[])
    .filter(({ kind: of, spec }) => (of === "Deployment" || of === "StatefulSet") && spec?.template.spec?.priorityClassName === platform)
    .reduce((sum, { metadata, spec }) => {
      const selector = Object.entries(spec?.selector.matchLabels ?? {});
      const held = live
        .filter((pod) => pod.metadata?.namespace === metadata?.namespace && selector.every(([key, value]) => pod.metadata?.labels?.[key] === value))
        .reduce((all, pod) => all + requested(pod.spec), 0);
      return sum + Math.max(0, (spec?.replicas ?? 1) * requested(spec?.template.spec) - held);
    }, 0);
  return { added, room };
}

/**
 * What an apply of a workload of an installation asks of the nodes, as the module says:
 * `namespace/name`; what it asks more memory at its peak than its pods hold now, which the room
 * waited for counts, of the platform's, and of another rolled with a surge pod that is not cheap
 * to make again (MOVABLE_LABEL); and, of a Deployment cheap to make again the apply rolls, what
 * its surge pods ask, which it gives up where the room left does not hold them.
 */
interface Asks {
  readonly name: string;
  readonly counted: number;
  readonly surge: number;
}

const nameOf = ({ metadata }: KubernetesObject): string => `${metadata?.namespace}/${metadata?.name}`;

/**
 * What each Deployment and StatefulSet of `objects`, each Deployment given its
 * TEMPLATE_HASH_ANNOTATION, asks, as Asks says, beside `pods`, the cluster's, and `live`,
 * the cluster's Deployments of the installation. A workload's peak is what it grows by, its
 * replicas times what its pod requests less what its live pods request; and, of a Deployment the
 * apply rolls (one the cluster has of another template's hash, or of none), as its old pods are
 * held until each new one is ready, its surge pods' and its growth at once where it is greater:
 * of replicas r, s surge pods, each new pod asking n and each old one o, s·n + (r − s)·(n − o)
 * where n is more than o, s·n otherwise, or its growth where that is more.
 */
function asksOf(objects: readonly KubernetesObject[], pods: readonly V1Pod[], live: readonly KubernetesObject[]): Asks[] {
  const platform = priorityClassName("platform");
  const running = new Map(live.filter(({ kind: of }) => of === "Deployment").map((deployment) => [nameOf(deployment), deployment as V1Deployment]));
  const held = pods.filter(holds);
  return (objects as readonly (V1Deployment | V1StatefulSet)[]).filter(({ kind: of }) => of === "Deployment" || of === "StatefulSet").map((workload) => {
    const { metadata, spec } = workload;
    const selector = Object.entries(spec?.selector.matchLabels ?? {});
    const own = held.filter((pod) => pod.metadata?.namespace === metadata?.namespace && selector.every(([key, value]) => pod.metadata?.labels?.[key] === value));
    const holding = own.reduce((all, pod) => all + requested(pod.spec), 0);
    const each = requested(spec?.template.spec);
    const replicas = spec?.replicas ?? 1;
    const growth = Math.max(0, replicas * each - holding);
    const was = workload.kind === "Deployment" ? running.get(nameOf(workload)) : undefined;
    const hash = metadata?.annotations?.[TEMPLATE_HASH_ANNOTATION];
    const rolled = was !== undefined && (hash === undefined || was.metadata?.annotations?.[TEMPLATE_HASH_ANNOTATION] !== hash);
    const surging = rolled ? surgePods(workload as V1Deployment, was?.spec?.replicas ?? replicas) : 0;
    const old = own.length > 0 ? holding / own.length : each;
    const peak = Math.max(growth, surging * each + Math.max(0, replicas - surging) * Math.max(0, each - old));
    const movable = spec?.template.metadata?.labels?.[MOVABLE_LABEL] === "true";
    const ofPlatform = spec?.template.spec?.priorityClassName === platform;
    return {
      name: nameOf(workload),
      counted: ofPlatform || (surging > 0 && !movable) ? peak : 0,
      surge: movable && !ofPlatform ? surging * each : 0,
    };
  });
}

/** What the Ready nodes that take pods of `nodes` have unrequested beside `pods`, in bytes; null where none says what it has for pods. */
function roomOf(nodes: readonly V1Node[], pods: readonly V1Pod[]): number | null {
  const taking = nodes.filter(({ spec, status }) =>
    !spec?.unschedulable && status?.allocatable?.["memory"] !== undefined && status.conditions?.some(({ type, status: is }) => type === "Ready" && is === "True")
  );
  if (taking.length === 0) return null;
  const names = new Set(taking.map(({ metadata }) => metadata?.name));
  return taking.reduce((sum, { status }) => sum + memoryBytes(status?.allocatable?.["memory"] ?? "0"), 0) -
    pods.filter(holds).filter(({ spec }) => names.has(spec?.nodeName)).reduce((sum, { spec }) => sum + requested(spec), 0);
}

/** Of `asks`, the Deployments whose surge pods `left` does not hold, those asking least kept first: `namespace/name`. */
function unsurgedOf(asks: readonly Asks[], left: number): string[] {
  const unsurged: string[] = [];
  let room = left;
  for (const { name, surge } of asks.filter((each) => each.surge > 0).toSorted((a, b) => a.surge - b.surge || a.name.localeCompare(b.name))) {
    if (surge <= room) room -= surge;
    else unsurged.push(name);
  }
  return unsurged;
}

/**
 * The room for an apply of `objects`, as the module says, beside `pods` and `live`: what its
 * workloads ask that the room waited for counts (Asks), what `nodes` have unrequested beside
 * `pods`, and the Deployments cheap to make again, `namespace/name`, whose surge pods what is
 * left would not hold; null where no node says what it has for pods. Pure, for tests.
 */
export function rollRoom(objects: readonly KubernetesObject[], nodes: readonly V1Node[], pods: readonly V1Pod[], live: readonly KubernetesObject[]): { readonly added: number; readonly room: number; readonly unsurged: readonly string[] } | null {
  const room = roomOf(nodes, pods);
  if (room === null) return null;
  const asks = asksOf(objects, pods, live);
  const added = asks.reduce((sum, { counted }) => sum + counted, 0);
  return { added, room, unsurged: unsurgedOf(asks, room - added) };
}

/** The nodes and pods, as `KubeApi` lists them; none where this kubeconfig may not list them. */
const measured: Effect.Effect<{ readonly nodes: readonly V1Node[]; readonly pods: readonly V1Pod[] } | null, KubeApiError, KubeApi> = Effect.gen(function*() {
  const kube = yield* KubeApi;
  const seen = <A>(look: Effect.Effect<A, KubeApiError>) => look.pipe(Effect.map(Option.some), Effect.catchIf(hasStatus(403), () => Effect.succeedNone));
  const nodes = yield* seen(kube.list<V1Node>(kind("Node")));
  const pods = yield* seen(kube.list<V1Pod>(kind("Pod")));
  return Option.isSome(nodes) && Option.isSome(pods) ? { nodes: nodes.value, pods: pods.value } : null;
});

/**
 * Waits, as the module says, until the nodes have room for what the workloads of `objects` ask
 * that it counts (Asks), of `live`, the cluster's Deployments of the installation, within
 * `options`' timeout, asked every `options.poll`.
 */
export const awaitPlatformRoom = Effect.fnUntraced(function*(
  objects: readonly KubernetesObject[],
  live: readonly KubernetesObject[],
  options: WaitOptions,
): Effect.fn.Return<void, KubeApiError | NoRoomForPlatform, KubeApi> {
  const timeout = Duration.toMillis(Duration.fromInputUnsafe(options.timeout));
  const until = (options.since ?? (yield* Clock.currentTimeMillis)) + timeout;
  let said = false;
  for (;;) {
    const seen = yield* measured;
    const room = seen === null ? null : rollRoom(objects, seen.nodes, seen.pods, live);
    if (room === null || room.added <= room.room) return;
    if (!said) {
      said = true;
      yield* Effect.logWarning(
        `the platform's pods ask ${memoryText(room.added)} more memory than they hold, with the surge pods of what else rolls, and the nodes have ${memoryText(room.room)} unrequested beside the pods there, ` +
          "the sessions' and harnesses' bound among them: waiting for room before rolling them, as none takes another pod's place",
      );
    }
    if ((yield* Clock.currentTimeMillis) >= until) return yield* new NoRoomForPlatform({ added: room.added, room: room.room, within: Math.round(timeout / 1000) });
    yield* Effect.sleep(options.poll);
  }
});

/**
 * How the Deployments of `batch`, an apply's workloads, are rolled, each decided as it is
 * applied, of the room then (`plan`, given each part of the batch just before it is applied): a
 * Deployment cheap to make again the apply rolls keeps its surge pod where what the nodes have
 * unrequested, less what the workloads of the batch not yet applied ask that the room counts
 * (Asks), holds it, and is rolled without one otherwise (UNSURGED), as it says; any other as
 * its manifest has it. A part applied later, as one held for others to be ready or to roll,
 * is decided of the room as those have left it.
 */
export const makeRollPlan = (batch: readonly KubernetesObject[], live: readonly KubernetesObject[]) => {
  const pending = new Set(batch.filter(({ kind: of }) => of === "Deployment" || of === "StatefulSet").map(nameOf));
  const plan = (part: readonly KubernetesObject[]): Effect.Effect<readonly KubernetesObject[], KubeApiError, KubeApi> =>
    Effect.gen(function*() {
      const names = part.map(nameOf);
      const seen = yield* measured;
      const room = seen === null ? null : roomOf(seen.nodes, seen.pods);
      if (seen === null || room === null) {
        for (const name of names) pending.delete(name);
        return part;
      }
      const asks = asksOf(batch, seen.pods, live).filter(({ name }) => pending.has(name));
      const reserved = asks.reduce((sum, { counted }) => sum + counted, 0);
      const unsurged = new Set(unsurgedOf(asks.filter(({ name }) => names.includes(name)), room - reserved));
      for (const name of names) pending.delete(name);
      for (const name of unsurged) {
        yield* Effect.logInfo(`rolling ${name} without a surge pod, its old pod stopped before its new one is made, as the nodes have no room for both beside what else the apply asks`);
      }
      return part.map((object) => (object.kind === "Deployment" && unsurged.has(nameOf(object)) ? { ...object, spec: { ...(object as V1Deployment).spec, strategy: UNSURGED } } as KubernetesObject : object));
    });
  return { plan };
};

/** When `event` was last said, in milliseconds. */
const lastSaid = ({ lastTimestamp, eventTime, firstTimestamp }: CoreV1Event): number => Date.parse(String(lastTimestamp ?? eventTime ?? firstTimestamp ?? "")) || 0;

/**
 * What `alasio status` says of the platform's pods that wait for room on the node their claims
 * hold them to: of each of `pods` not yet scheduled, why it waits, as the sandbox gateway last
 * said it in `events` (WAITS_FOR_ROOM_REASON), of that pod and not of one before it of its name.
 * Pure, for tests.
 */
export function describeRoomWaits(pods: readonly V1Pod[], events: readonly CoreV1Event[]): string[] {
  const unscheduled = new Set(pods.filter(({ spec, status }) => !spec?.nodeName && status?.phase === "Pending").map(({ metadata }) => metadata?.uid));
  const last = new Map<string, CoreV1Event>();
  for (const event of events) {
    const uid = event.involvedObject.uid;
    if (event.reason !== WAITS_FOR_ROOM_REASON || uid === undefined || !unscheduled.has(uid)) continue;
    const before = last.get(uid);
    if (!before || lastSaid(event) > lastSaid(before)) last.set(uid, event);
  }
  return [...last.values()].map(({ message }) => message ?? "").filter((message) => message !== "").sort();
}
