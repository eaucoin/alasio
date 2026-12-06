/**
 * Whether the nodes have room for the platform's pods (../manifests/priorities.ts) as an
 * apply rolls them: none of them takes another pod's place to be scheduled, so a platform pod
 * that asks for more memory than its node has unrequested waits for room, its part of the store,
 * Neon, KEDA or the log away meanwhile. alasio up waits before it rolls them until what they ask
 * more than they hold now fits in what the nodes have unrequested beside the pods there, the
 * sessions' and harnesses' bound among them, or fails once its timeout runs out, having rolled
 * none of them. What they ask more counts the surge pod each of the platform's Deployments the
 * apply rolls makes beside its old one (maxSurge), as the old one is held until the new one is
 * ready. A Deployment of any other class the apply rolls keeps its surge pod where the room
 * left beside the platform's holds it, those asking least first, and is rolled without one
 * otherwise (maxSurge 0, maxUnavailable 1): its old pod stops before its new one is made, in
 * its place, rather than the new one waiting for room the rest of the cut-over; decided anew
 * each apply, of the room then. An apply rolls a Deployment where its pod template is not the
 * one the last apply gave it, as TEMPLATE_HASH_ANNOTATION says. The room is summed over the
 * Ready nodes that take pods, so on a single node it is that node's; it is not known, and
 * nothing is waited for, nor any surge pod given up, where this kubeconfig may not list the
 * nodes or the pods, or no node says what it has for pods. Once rolled, the sandbox gateway
 * makes room for one made again on the node its claims hold it to, or says why it waits there
 * (src/gateway/room.ts), which `alasio status` says (describeRoomWaits).
 */
import { createHash } from "node:crypto";

import type { CoreV1Event, KubernetesObject, V1Deployment, V1Node, V1Pod, V1PodSpec, V1PodTemplateSpec, V1StatefulSet } from "@kubernetes/client-node";
import { Clock, Duration, Effect, Option, Schema } from "effect";

import { WAITS_FOR_ROOM_REASON } from "../../../src/gateway/names.ts";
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
  const taking = nodes.filter(({ spec, status }) =>
    !spec?.unschedulable && status?.allocatable?.["memory"] !== undefined && status.conditions?.some(({ type, status: is }) => type === "Ready" && is === "True")
  );
  if (taking.length === 0) return null;
  const names = new Set(taking.map(({ metadata }) => metadata?.name));
  const live = pods.filter(holds);
  const room = taking.reduce((sum, { status }) => sum + memoryBytes(status?.allocatable?.["memory"] ?? "0"), 0) -
    live.filter(({ spec }) => names.has(spec?.nodeName)).reduce((sum, { spec }) => sum + requested(spec), 0);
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

/** A Deployment an apply rolls: `namespace/name`, whether it is the platform's, and the memory its surge pods ask, in bytes. */
interface Rolled {
  readonly name: string;
  readonly platform: boolean;
  readonly surge: number;
}

/**
 * Of the Deployments of `objects`, each given its TEMPLATE_HASH_ANNOTATION, those the apply
 * rolls, as `live`, the cluster's Deployments of the installation, say: those the cluster has
 * of another template's hash, or of none; with the memory each one's surge pods ask, of its
 * replicas as the cluster runs them.
 */
function rolledOf(objects: readonly KubernetesObject[], live: readonly KubernetesObject[]): Rolled[] {
  const platform = priorityClassName("platform");
  const nameOf = ({ metadata }: KubernetesObject) => `${metadata?.namespace}/${metadata?.name}`;
  const running = new Map(live.filter(({ kind: of }) => of === "Deployment").map((deployment) => [nameOf(deployment), deployment as V1Deployment]));
  return (objects.filter(({ kind: of }) => of === "Deployment") as V1Deployment[]).flatMap((deployment) => {
    const was = running.get(nameOf(deployment));
    const hash = deployment.metadata?.annotations?.[TEMPLATE_HASH_ANNOTATION];
    if (!was || (hash !== undefined && was.metadata?.annotations?.[TEMPLATE_HASH_ANNOTATION] === hash)) return [];
    const surge = surgePods(deployment, was.spec?.replicas ?? deployment.spec?.replicas ?? 1) * requested(deployment.spec?.template.spec);
    return surge > 0 ? [{ name: nameOf(deployment), platform: deployment.spec?.template.spec?.priorityClassName === platform, surge }] : [];
  });
}

/**
 * The room for an apply of `objects`, as the module says: what the platform's workloads ask more
 * than they hold, its rolling Deployments' surge pods among it, what `nodes` have unrequested
 * beside `pods`, and the Deployments of other classes, `namespace/name`, rolled without a surge
 * pod as what is left beside the platform's does not hold theirs; null where no node says what it
 * has for pods. Pure, for tests.
 */
export function rollRoom(objects: readonly KubernetesObject[], nodes: readonly V1Node[], pods: readonly V1Pod[], live: readonly KubernetesObject[]): { readonly added: number; readonly room: number; readonly unsurged: readonly string[] } | null {
  const platform = platformRoom(objects, nodes, pods);
  if (platform === null) return null;
  const rolled = rolledOf(objects, live);
  const added = platform.added + rolled.filter((each) => each.platform).reduce((sum, { surge }) => sum + surge, 0);
  let left = platform.room - added;
  const unsurged: string[] = [];
  for (const { name, surge } of rolled.filter((each) => !each.platform).toSorted((a, b) => a.surge - b.surge || a.name.localeCompare(b.name))) {
    if (surge <= left) left -= surge;
    else unsurged.push(name);
  }
  return { added, room: platform.room, unsurged };
}

/**
 * Waits, as the module says, until the nodes have room for what the platform's workloads of
 * `objects` ask more than they hold, their rolling Deployments' surge pods among it, of `live`,
 * the cluster's Deployments of the installation, within `options`' timeout, asked every
 * `options.poll`: `objects`, each Deployment of another class whose surge pod the room left
 * does not hold rolled without one (UNSURGED), as it says.
 */
export const awaitPlatformRoom = Effect.fnUntraced(function*(
  objects: readonly KubernetesObject[],
  live: readonly KubernetesObject[],
  options: WaitOptions,
): Effect.fn.Return<readonly KubernetesObject[], KubeApiError | NoRoomForPlatform, KubeApi> {
  const kube = yield* KubeApi;
  const seen = <A>(look: Effect.Effect<A, KubeApiError>) => look.pipe(Effect.map(Option.some), Effect.catchIf(hasStatus(403), () => Effect.succeedNone));
  const measure = Effect.gen(function*() {
    const nodes = yield* seen(kube.list<V1Node>(kind("Node")));
    const pods = yield* seen(kube.list<V1Pod>(kind("Pod")));
    return Option.isSome(nodes) && Option.isSome(pods) ? rollRoom(objects, nodes.value, pods.value, live) : null;
  });
  const timeout = Duration.toMillis(Duration.fromInputUnsafe(options.timeout));
  const until = (options.since ?? (yield* Clock.currentTimeMillis)) + timeout;
  let said = false;
  for (;;) {
    const measured = yield* measure;
    if (measured === null) return objects;
    if (measured.added <= measured.room) {
      const unsurged = new Set(measured.unsurged);
      for (const name of measured.unsurged) {
        yield* Effect.logInfo(`rolling ${name} without a surge pod, its old pod stopped before its new one is made, as the nodes have no room for both beside what the platform's pods ask`);
      }
      return objects.map((object) =>
        object.kind === "Deployment" && unsurged.has(`${object.metadata?.namespace}/${object.metadata?.name}`)
          ? { ...object, spec: { ...(object as V1Deployment).spec, strategy: UNSURGED } } as KubernetesObject
          : object
      );
    }
    if (!said) {
      said = true;
      yield* Effect.logWarning(
        `the platform's pods ask ${memoryText(measured.added)} more memory than they hold, and the nodes have ${memoryText(measured.room)} unrequested beside the pods there, ` +
          "the sessions' and harnesses' bound among them: waiting for room before rolling them, as none takes another pod's place",
      );
    }
    if ((yield* Clock.currentTimeMillis) >= until) return yield* new NoRoomForPlatform({ added: measured.added, room: measured.room, within: Math.round(timeout / 1000) });
    yield* Effect.sleep(options.poll);
  }
});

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
