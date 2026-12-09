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
 * counted once, at its peak (Asks), each new pod at what it will request: where VPA sizes the
 * workload's pods as they are made, its recommendation, or what the live pods request now, rather
 * than the template's (newPodRequest). A Deployment cheap to make again the apply rolls keeps its
 * surge pod where the room left beside what the rest of the apply asks holds it, those asking
 * least first, and is rolled without one otherwise (maxSurge 0, maxUnavailable 1): its old pod
 * stops before its new one is made, in its place, rather than the new one waiting for room the
 * rest of the cut-over; decided as each part of the apply is applied, of the room then
 * (makeRollPlan). Where the room is short as the apply begins to roll them, the Deployments that
 * say an apply short of room may let them go (LET_GO_FOR_ROOM_ANNOTATION), Grafana and the lake's
 * readers, are applied of no replicas first, their pods waited for until gone, and put back once
 * the rest have rolled (../kube/apply.ts), as the plan says (letGoForRoomOf). An apply rolls a Deployment where its pod template is not the one the last
 * apply gave it, as TEMPLATE_HASH_ANNOTATION says. The room is summed over the
 * Ready nodes that take pods, so on a single node it is that node's; it is not known, and
 * nothing is waited for, nor any surge pod given up, where this kubeconfig may not list the
 * nodes or the pods, or no node says what it has for pods. Once rolled, the sandbox gateway
 * makes room for one made again on the node its claims hold it to, or says why it waits there
 * (src/gateway/room.ts), which `alasio status` says (describeRoomWaits).
 */
import { createHash } from "node:crypto";

import type { CoreV1Event, KubernetesObject, V1DaemonSet, V1Deployment, V1Node, V1Pod, V1PodSpec, V1PodTemplateSpec, V1StatefulSet } from "@kubernetes/client-node";
import { Clock, Duration, Effect, Option, Schema } from "effect";

import { MOVABLE_LABEL, WAITS_FOR_ROOM_REASON } from "../../../src/gateway/names.ts";
import { daemonTakes } from "../../../src/kube/schedulable.ts";
import { memoryBytes, memoryText } from "../capacity.ts";
import { LET_GO_FOR_ROOM_ANNOTATION } from "../manifests/common.ts";
import { priorityClassName } from "../manifests/priorities.ts";
import type { VerticalPodAutoscaler } from "../manifests/sizing.ts";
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

/**
 * The workloads an upgrade would roll ask more memory than the nodes have unrequested, as its room
 * plan says (describeRoomPlan), weighed before anything is changed: it changes nothing.
 */
export class NoRoomForUpgrade extends Schema.TaggedError<NoRoomForUpgrade>()("NoRoomForUpgrade", {
  /** What they ask that the room counts, and what the nodes have unrequested, in bytes. */
  added: Schema.Number,
  room: Schema.Number,
}) {
  override get message(): string {
    return `the upgrade's workloads ask ${memoryText(this.added)} more memory than they hold, their surge pods among it, and the nodes have ${memoryText(this.room)} unrequested: ` +
      `${memoryText(this.added - this.room)} short, as the plan above says, so nothing was changed; free that much, as by letting sessions go, and upgrade again`;
  }
}

/** The memory the containers of `spec` request, in bytes. */
const requested = (spec: V1PodSpec | undefined): number =>
  (spec?.containers ?? []).reduce((sum, { resources }) => sum + memoryBytes(resources?.requests?.["memory"] ?? "0"), 0);

/**
 * What memory the container `name` of `pod` requests now, in bytes: the more of what its spec
 * asks and what its node has given it, as an in-place resize under way has the one before the
 * other; none where it has no such container.
 */
const requestedNow = (pod: V1Pod, name: string): number | undefined => {
  const container = pod.spec?.containers?.find((each) => each.name === name);
  if (container === undefined) return undefined;
  const given = pod.status?.containerStatuses?.find((each) => each.name === name)?.resources?.requests?.["memory"];
  return Math.max(memoryBytes(container.resources?.requests?.["memory"] ?? "0"), memoryBytes(given ?? "0"));
};

/** A container's policy of a VerticalPodAutoscaler, as far as the room reads it. */
interface ContainerPolicy {
  readonly containerName?: string;
  readonly mode?: string;
  readonly controlledResources?: readonly string[];
}

/**
 * Whether `sizer`, a VerticalPodAutoscaler, sizes the memory of the container `name` of the pods it
 * targets as they are made: its update mode any but Off, which its admission controller writes its
 * recommendation into a pod by as the pod is made (../manifests/sizing.ts), and the container's
 * policy, or the one of every container (`*`), neither turned off nor of other resources than memory.
 */
function sizesMemory(sizer: VerticalPodAutoscaler, name: string): boolean {
  if ((sizer.spec.updatePolicy?.updateMode ?? "Auto") === "Off") return false;
  const policies = (sizer.spec.resourcePolicy?.containerPolicies ?? []) as readonly ContainerPolicy[];
  const policy = policies.find(({ containerName }) => containerName === name) ?? policies.find(({ containerName }) => containerName === "*");
  return policy?.mode !== "Off" && (policy?.controlledResources === undefined || policy.controlledResources.includes("memory"));
}

/**
 * What memory a pod `workload` makes now requests, in bytes, beside its live pods `own`, and
 * whether VPA sizes any of it: of each container, where a VerticalPodAutoscaler of `sizers`
 * targets the workload and sizes that container's memory (sizesMemory), what its admission
 * controller writes into the pod, its recommendation's target, which its policy's bounds hold
 * already; where it recommends nothing yet, what the live pods request of it now, the most of
 * them, as VPA sized them as they were made or has resized them in place since; where there are
 * none either, the template's, as of any container VPA does not size.
 */
function newPodRequest(workload: Workload, own: readonly V1Pod[], sizers: readonly VerticalPodAutoscaler[]): { readonly bytes: number; readonly sized: boolean } {
  const sizer = sizers.find(({ metadata, spec }) =>
    metadata?.namespace === workload.metadata?.namespace && spec.targetRef.kind === workload.kind && spec.targetRef.name === workload.metadata?.name
  );
  let sized = false;
  const bytes = (workload.spec?.template.spec?.containers ?? []).reduce((sum, { name, resources }) => {
    const template = memoryBytes(resources?.requests?.["memory"] ?? "0");
    if (sizer === undefined || !sizesMemory(sizer, name)) return sum + template;
    const target = sizer.status?.recommendation?.containerRecommendations?.find(({ containerName }) => containerName === name)?.target?.["memory"];
    const live = own.map((pod) => requestedNow(pod, name)).filter((each) => each !== undefined);
    const now = target !== undefined ? memoryBytes(target) : live.length > 0 ? Math.max(...live) : undefined;
    if (now === undefined) return sum + template;
    sized = true;
    return sum + now;
  }, 0);
  return { bytes, sized };
}

/** The annotation an apply gives each Deployment: the hash of the pod template it applied (templateHashOf), which says whether the next apply rolls it. */
export const TEMPLATE_HASH_ANNOTATION = "alasio.dev/template-hash";

/** The hash of `template`, a Deployment's pod template as an apply gives it, as TEMPLATE_HASH_ANNOTATION carries it. */
export const templateHashOf = (template: V1PodTemplateSpec | undefined): string => createHash("sha256").update(JSON.stringify(template ?? {})).digest("hex").slice(0, 16);

/** `workload`, a Deployment or a DaemonSet, its TEMPLATE_HASH_ANNOTATION given it. */
export const withTemplateHash = <W extends V1Deployment | V1DaemonSet>(workload: W): W => ({
  ...workload,
  metadata: { ...workload.metadata, annotations: { ...workload.metadata?.annotations, [TEMPLATE_HASH_ANNOTATION]: templateHashOf(workload.spec?.template) } },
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
 * What an apply of a workload of an installation asks of the nodes, as the module says: its kind
 * and `namespace/name`; what each of its pods requests; whether the apply rolls it, and with how
 * many surge pods; what it grows by; what it asks more memory at its peak than its pods hold now,
 * which the room waited for counts, of the platform's, of a DaemonSet, whose pods may run on no
 * other node, and of another rolled with a surge pod that is not cheap to make again (MOVABLE_LABEL); and, of a Deployment cheap to make again the apply
 * rolls, what its surge pods ask, which it gives up where the room left does not hold them.
 */
export interface Asks {
  readonly kind: string;
  readonly name: string;
  readonly each: number;
  /** Whether VPA sizes what each new pod requests (newPodRequest), rather than its template alone. */
  readonly sized: boolean;
  readonly rolls: boolean;
  readonly surging: number;
  readonly growth: number;
  readonly counted: number;
  readonly surge: number;
}

const nameOf = ({ metadata }: KubernetesObject): string => `${metadata?.namespace}/${metadata?.name}`;

/** A workload alasio applies, as its room is weighed: a Deployment, a StatefulSet or a DaemonSet. */
type Workload = V1Deployment | V1StatefulSet | V1DaemonSet;

/** The kinds of the workloads whose pod templates an apply stamps with TEMPLATE_HASH_ANNOTATION, so whether it rolls them is known. */
export const STAMPED = ["Deployment", "DaemonSet"] as const;

/** How many pods beside its `replicas` `workload` makes as it rolls, by its strategy: of a Deployment as surgePods says; of a DaemonSet its maxSurge, none where it names none, as its controller has it. */
function surgingOf(workload: Workload, replicas: number): number {
  if (workload.kind === "Deployment") return surgePods(workload as V1Deployment, replicas);
  if (workload.kind !== "DaemonSet") return 0;
  const strategy = (workload as V1DaemonSet).spec?.updateStrategy;
  if (strategy?.type === "OnDelete" || replicas === 0) return 0;
  const surge = strategy?.rollingUpdate?.maxSurge ?? 0;
  return typeof surge === "number" ? surge : Math.ceil((Number.parseFloat(surge) / 100) * replicas);
}

/**
 * What each Deployment, StatefulSet and DaemonSet of `objects`, each Deployment and DaemonSet
 * given its TEMPLATE_HASH_ANNOTATION, asks, as Asks says, beside `pods`, the cluster's, on
 * `nodes`, `live`, the cluster's Deployments and DaemonSets of the installation, and `sizers`,
 * its VerticalPodAutoscalers, which size what each new pod requests (newPodRequest). A
 * workload's replicas are its own; a DaemonSet's, the pods it runs, one a node, or, where it runs
 * none yet, the nodes its controller would run one on (daemonTakes). Its peak is what it grows by, its replicas times what its
 * pod requests less what its live pods request; and, of one the apply rolls (one the cluster has
 * of another template's hash, or of none), as its old pods are held until each new one is ready,
 * its surge pods' and its growth at once where it is greater: of replicas r, s surge pods, each
 * new pod asking n and each old one o, s·n + (r − s)·(n − o) where n is more than o, s·n
 * otherwise, or its growth where that is more.
 */
function asksOf(objects: readonly KubernetesObject[], nodes: readonly V1Node[], pods: readonly V1Pod[], live: readonly KubernetesObject[], sizers: readonly VerticalPodAutoscaler[]): Asks[] {
  const platform = priorityClassName("platform");
  const running = new Map(live.filter(({ kind: of }) => (STAMPED as readonly string[]).includes(of ?? "")).map((workload) => [`${workload.kind}/${nameOf(workload)}`, workload as Workload]));
  const held = pods.filter(holds);
  return (objects as readonly Workload[]).filter(({ kind: of }) => of === "Deployment" || of === "StatefulSet" || of === "DaemonSet").map((workload) => {
    const { metadata, spec } = workload;
    const selector = Object.entries(spec?.selector.matchLabels ?? {});
    const own = held.filter((pod) => pod.metadata?.namespace === metadata?.namespace && selector.every(([key, value]) => pod.metadata?.labels?.[key] === value));
    const holding = own.reduce((all, pod) => all + requested(pod.spec), 0);
    const { bytes: each, sized } = newPodRequest(workload, own, sizers);
    const replicas = workload.kind === "DaemonSet"
      ? own.length > 0 ? own.length : nodes.filter((node) => daemonTakes(node, spec?.template.spec ?? { containers: [] })).length
      : (workload as V1Deployment | V1StatefulSet).spec?.replicas ?? 1;
    const growth = Math.max(0, replicas * each - holding);
    const was = running.get(`${workload.kind}/${nameOf(workload)}`);
    const hash = metadata?.annotations?.[TEMPLATE_HASH_ANNOTATION];
    const rolls = was !== undefined && (hash === undefined || was.metadata?.annotations?.[TEMPLATE_HASH_ANNOTATION] !== hash);
    // Of none, as one let go for room is applied (letGoForRoomOf), it makes no pod as it rolls.
    const surging = rolls && replicas > 0 ? surgingOf(workload, workload.kind === "DaemonSet" ? replicas : (was as V1Deployment | undefined)?.spec?.replicas ?? replicas) : 0;
    const old = own.length > 0 ? holding / own.length : each;
    const peak = Math.max(growth, surging * each + Math.max(0, replicas - surging) * Math.max(0, each - old));
    const movable = spec?.template.metadata?.labels?.[MOVABLE_LABEL] === "true";
    const ofPlatform = spec?.template.spec?.priorityClassName === platform;
    return {
      kind: workload.kind ?? "",
      name: nameOf(workload),
      each,
      sized,
      rolls,
      surging,
      growth,
      // A DaemonSet's pods, one a node, may run on no other node: what it asks there is counted, whatever its class.
      counted: ofPlatform || workload.kind === "DaemonSet" || (surging > 0 && !movable) ? peak : 0,
      surge: movable && !ofPlatform && workload.kind === "Deployment" ? surging * each : 0,
    };
  });
}

/** The Ready nodes of `nodes` that take pods and say what memory they have for them. */
const takingOf = (nodes: readonly V1Node[]): V1Node[] =>
  nodes.filter(({ spec, status }) =>
    !spec?.unschedulable && status?.allocatable?.["memory"] !== undefined && status.conditions?.some(({ type, status: is }) => type === "Ready" && is === "True")
  );

/** What the Ready nodes that take pods of `nodes` have unrequested beside `pods`, in bytes; null where none says what it has for pods. */
function roomOf(nodes: readonly V1Node[], pods: readonly V1Pod[]): number | null {
  const taking = takingOf(nodes);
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
 * The room for an apply, as rollRoom weighs it: the nodes that take pods, what they have for pods
 * and unrequested, what the apply's workloads ask (Asks), what of it the room waited for counts,
 * and the Deployments cheap to make again rolled without a surge pod, as the room left holds not
 * theirs; and the pods the apply lets go before it rolls them, as an upgrade lets the folder
 * instances go where their template changes, how many and what they request, counted
 * unrequested; and, where the room is short without them, the Deployments it lets go for room
 * (letGoForRoomOf), applied of no replicas before the rest roll and put back once they have, and
 * how many pods of theirs that lets go and what they request, counted unrequested.
 */
export interface RoomPlan {
  readonly nodes: readonly string[];
  readonly allocatable: number;
  readonly room: number;
  readonly added: number;
  readonly asks: readonly Asks[];
  readonly unsurged: readonly string[];
  readonly letGo: { readonly pods: number; readonly bytes: number };
  readonly forRoom: { readonly names: readonly string[]; readonly pods: number; readonly bytes: number } | null;
}

/**
 * Of `objects`, the Deployments an apply short of room lets go before it rolls the workloads
 * (LET_GO_FOR_ROOM_ANNOTATION), each of replicas to let go. Pure, for tests.
 */
export function letGoForRoomOf(objects: readonly KubernetesObject[]): V1Deployment[] {
  return (objects as readonly V1Deployment[]).filter(({ kind: of, metadata, spec }) => of === "Deployment" && metadata?.annotations?.[LET_GO_FOR_ROOM_ANNOTATION] === "true" && (spec?.replicas ?? 1) > 0);
}

/** `objects`, each of `letGone`, Deployments, of no replicas, as an apply short of room applies them before the rest roll. */
export const atNone = (objects: readonly KubernetesObject[], letGone: readonly KubernetesObject[]): KubernetesObject[] => {
  const names = new Set(letGone.map(nameOf));
  return objects.map((object) => (object.kind === "Deployment" && names.has(nameOf(object)) ? { ...object, spec: { ...(object as V1Deployment).spec, replicas: 0 } } as KubernetesObject : object));
};

/** Whether `pod` is one of the pods of the workload `workload`, by its namespace and its selector. */
const podOf = (workload: Workload) => (pod: V1Pod): boolean =>
  pod.metadata?.namespace === workload.metadata?.namespace && Object.entries(workload.spec?.selector.matchLabels ?? {}).every(([key, value]) => pod.metadata?.labels?.[key] === value);

/**
 * The room for an apply of `objects`, as the module says, beside `pods` and `live`, on `nodes`,
 * each new pod sized as `sizers`, the cluster's VerticalPodAutoscalers, size it; those of `pods`
 * `letGo` says the apply lets go before it rolls the workloads counted as gone; and, where that is
 * short, the Deployments it lets go for room (letGoForRoomOf) of no replicas, their pods counted as
 * gone, as the apply then lets them go: a RoomPlan; null where no node says what it has for pods.
 * Pure, for tests.
 */
export function rollRoom(
  objects: readonly KubernetesObject[],
  nodes: readonly V1Node[],
  pods: readonly V1Pod[],
  live: readonly KubernetesObject[],
  { sizers = [], letGo = () => false }: { readonly sizers?: readonly VerticalPodAutoscaler[]; readonly letGo?: (pod: V1Pod) => boolean } = {},
): RoomPlan | null {
  const taking = takingOf(nodes);
  const names = new Set(taking.map(({ metadata }) => metadata?.name));
  const weighed = (of: readonly KubernetesObject[], forRoom: readonly V1Deployment[]): RoomPlan | null => {
    const gone = pods.filter((pod) => holds(pod) && letGo(pod) && names.has(pod.spec?.nodeName));
    const freed = pods.filter((pod) => holds(pod) && !gone.includes(pod) && forRoom.some((workload) => podOf(workload)(pod)) && names.has(pod.spec?.nodeName));
    const kept = pods.filter((pod) => !gone.includes(pod) && !freed.includes(pod));
    const room = roomOf(nodes, kept);
    if (room === null) return null;
    const asks = asksOf(of, nodes, kept, live, sizers);
    const added = asks.reduce((sum, { counted }) => sum + counted, 0);
    return {
      nodes: taking.map(({ metadata }) => metadata?.name ?? ""),
      allocatable: taking.reduce((sum, { status }) => sum + memoryBytes(status?.allocatable?.["memory"] ?? "0"), 0),
      room,
      added,
      asks,
      unsurged: unsurgedOf(asks, room - added),
      letGo: { pods: gone.length, bytes: gone.reduce((sum, { spec }) => sum + requested(spec), 0) },
      forRoom: forRoom.length === 0 ? null : { names: forRoom.map(nameOf), pods: freed.length, bytes: freed.reduce((sum, { spec }) => sum + requested(spec), 0) },
    };
  };
  const plan = weighed(objects, []);
  const forRoom = letGoForRoomOf(objects);
  if (plan === null || plan.added <= plan.room || forRoom.length === 0) return plan;
  return weighed(atNone(objects, forRoom), forRoom);
}

/**
 * `bytes` in MiB, exactly, to a tenth where it is not whole, as the plan says every amount so the
 * room a cut-over makes may be sized from it.
 */
export const mibText = (bytes: number): string => {
  const mib = Math.round((bytes / 2 ** 20) * 10) / 10;
  return `${Number.isInteger(mib) ? mib : mib.toFixed(1)} MiB`;
};

/** `bytes` of room as people read it: unrequested, or short where it is less than none. */
const leftText = (bytes: number): string => (bytes >= 0 ? `${mibText(bytes)} unrequested` : `${mibText(-bytes)} short`);

/**
 * What `plan` is, as `alasio upgrade --check` prints it and an apply logs it, a line each, in a
 * form a script may read: the nodes and their room; then each workload the room waited for counts,
 * in the apply's order, and each Deployment cheap to make again with a surge pod to keep or give
 * up, those asking least first, each with what it asks and the room before and after it; then
 * whether it fits, and by how much. Every amount in MiB, exactly (mibText); what each new pod
 * requests as VPA sizes it, where it does, said so.
 */
export function describeRoomPlan(plan: RoomPlan): string[] {
  const lines = [`room on ${plan.nodes.join(", ")}: ${mibText(plan.allocatable)} for pods, ${mibText(plan.allocatable - plan.room)} requested, ${mibText(plan.room)} unrequested`];
  if (plan.letGo.pods > 0) {
    lines.push(`  the folder instances let go before the workloads roll: ${plan.letGo.pods} pod${plan.letGo.pods === 1 ? "" : "s"}, ${mibText(plan.letGo.bytes)} requested, counted unrequested`);
  }
  if (plan.forRoom !== null) {
    const { names, pods: count, bytes } = plan.forRoom;
    lines.push(`  ${names.join(", ")} let go before the workloads roll, as the room is short without them, and put back once they have: ${count} pod${count === 1 ? "" : "s"}, ${mibText(bytes)} requested, counted unrequested`);
  }
  let left = plan.room;
  const pods = (count: number) => `${count} surge pod${count === 1 ? "" : "s"}`;
  const sized = (asks: Asks) => (asks.sized ? ", as VPA sizes them" : "");
  for (const asks of plan.asks.filter(({ counted }) => counted > 0)) {
    const what = asks.rolls
      ? asks.surging > 0 ? `rolls with ${pods(asks.surging)} of ${mibText(asks.each)} each${sized(asks)}` : `rolls without a surge pod, of ${mibText(asks.each)} each${sized(asks)}`
      : `grows by ${mibText(asks.growth)}, of ${mibText(asks.each)} a pod${sized(asks)}`;
    lines.push(`  ${asks.kind} ${asks.name}: ${what}, asking ${mibText(asks.counted)} at its peak: ${leftText(left)} → ${leftText(left - asks.counted)}`);
    left -= asks.counted;
  }
  const unsurged = new Set(plan.unsurged);
  for (const asks of plan.asks.filter(({ surge }) => surge > 0).toSorted((a, b) => a.surge - b.surge || a.name.localeCompare(b.name))) {
    if (unsurged.has(asks.name)) {
      lines.push(`  ${asks.kind} ${asks.name}: rolls without a surge pod, cheap to make again, as there is no room for its ${mibText(asks.surge)}: ${leftText(left)} → ${leftText(left)}`);
    } else {
      lines.push(`  ${asks.kind} ${asks.name}: rolls with ${pods(asks.surging)} of ${mibText(asks.each)} each${sized(asks)}, cheap to make again, asking ${mibText(asks.surge)}: ${leftText(left)} → ${leftText(left - asks.surge)}`);
      left -= asks.surge;
    }
  }
  lines.push(plan.added <= plan.room
    ? `fits: asks ${mibText(plan.added)} of ${mibText(plan.room)} unrequested, ${mibText(plan.room - plan.added)} left`
    : `short: asks ${mibText(plan.added)} of ${mibText(plan.room)} unrequested, ${mibText(plan.added - plan.room)} short`);
  return lines;
}

/**
 * The nodes and pods, as `KubeApi` lists them, and the VerticalPodAutoscalers, which size new pods;
 * none where this kubeconfig may not list the nodes or the pods, and no VerticalPodAutoscaler where
 * it may not list them or the cluster has no VPA.
 */
const measured: Effect.Effect<{ readonly nodes: readonly V1Node[]; readonly pods: readonly V1Pod[]; readonly sizers: readonly VerticalPodAutoscaler[] } | null, KubeApiError, KubeApi> = Effect.gen(function*() {
  const kube = yield* KubeApi;
  const seen = <A>(look: Effect.Effect<A, KubeApiError>) => look.pipe(Effect.map(Option.some), Effect.catchIf(hasStatus(403), () => Effect.succeedNone));
  const nodes = yield* seen(kube.list<V1Node>(kind("Node")));
  const pods = yield* seen(kube.list<V1Pod>(kind("Pod")));
  const sizers = yield* kube.list<VerticalPodAutoscaler>(kind("VerticalPodAutoscaler")).pipe(Effect.catchIf((error) => error.status === 403 || error.status === 404, () => Effect.succeed([])));
  return Option.isSome(nodes) && Option.isSome(pods) ? { nodes: nodes.value, pods: pods.value, sizers } : null;
});

/**
 * The room for an apply of `objects`, of `live`, as the cluster is now (rollRoom), the pods
 * `letGo` says the apply lets go first counted as gone; null where it is not known.
 */
export const roomPlanOf = (objects: readonly KubernetesObject[], live: readonly KubernetesObject[], letGo?: (pod: V1Pod) => boolean): Effect.Effect<RoomPlan | null, KubeApiError, KubeApi> =>
  Effect.map(measured, (seen) => (seen === null ? null : rollRoom(objects, seen.nodes, seen.pods, live, { sizers: seen.sizers, ...(letGo ? { letGo } : {}) })));

/**
 * Waits, as the module says, until the nodes have room for what the workloads of `objects` ask
 * that it counts (Asks), of `live`, the cluster's Deployments and DaemonSets of the
 * installation, within `options`' timeout, asked every `options.poll`; the plan logged, as
 * describeRoomPlan says it, as the wait begins.
 */
export const awaitPlatformRoom = Effect.fnUntraced(function*(
  objects: readonly KubernetesObject[],
  live: readonly KubernetesObject[],
  options: WaitOptions,
): Effect.fn.Return<void, KubeApiError | NoRoomForPlatform, KubeApi> {
  const timeout = Duration.toMillis(Duration.fromInputUnsafe(options.timeout));
  const until = (options.since ?? (yield* Clock.currentTimeMillis)) + timeout;
  let said = false;
  for (let first = true;; first = false) {
    const plan = yield* roomPlanOf(objects, live);
    if (first && plan !== null) for (const line of describeRoomPlan(plan)) yield* Effect.logInfo(line);
    if (plan === null || plan.added <= plan.room) return;
    if (!said) {
      said = true;
      yield* Effect.logWarning(
        `the platform's pods ask ${memoryText(plan.added)} more memory than they hold, with the surge pods of what else rolls, and the nodes have ${memoryText(plan.room)} unrequested beside the pods there, ` +
          "the sessions' and harnesses' bound among them: waiting for room before rolling them, as none takes another pod's place",
      );
    }
    if ((yield* Clock.currentTimeMillis) >= until) return yield* new NoRoomForPlatform({ added: plan.added, room: plan.room, within: Math.round(timeout / 1000) });
    yield* Effect.sleep(options.poll);
  }
});

/**
 * How the Deployments of `batch`, an apply's workloads, are rolled, each decided as it is
 * applied, of the room then (`plan`, given each part of the batch just before it is applied): a
 * Deployment cheap to make again the apply rolls keeps its surge pod where what the nodes have
 * unrequested, less what the room waited for counts of the workloads of the batch not yet applied
 * (Asks), and less what each part applied before asks and has no pod of yet, holds it, and is
 * rolled without one otherwise (UNSURGED), as it says; any other as its manifest has it. Each
 * part's own surge pods and peak are held for it until the cluster has a pod of it made since it
 * was decided, so two parts decided at once, before either's pods are made, are decided against
 * each other, not of the same room. A part applied later, as one held for others to be ready or
 * to roll, is decided of the room as those have left it.
 */
export const makeRollPlan = (batch: readonly KubernetesObject[], live: readonly KubernetesObject[]) => {
  const workloads = new Map((batch as readonly Workload[]).filter(({ kind: of }) => of === "Deployment" || of === "StatefulSet" || of === "DaemonSet").map((workload) => [nameOf(workload), workload]));
  const pending = new Set(workloads.keys());
  /** What each part decided asks, held until a pod of it made since appears: its bytes, and the uids of its pods as it was decided. */
  const held = new Map<string, { readonly bytes: number; readonly known: ReadonlySet<string> }>();
  /** The pods of the workload `name`, of `pods`. */
  const podsOf = (name: string, pods: readonly V1Pod[]) => {
    const workload = workloads.get(name);
    const selector = Object.entries(workload?.spec?.selector.matchLabels ?? {});
    return pods.filter((pod) => pod.metadata?.namespace === workload?.metadata?.namespace && selector.every(([key, value]) => pod.metadata?.labels?.[key] === value));
  };
  const plan = (part: readonly KubernetesObject[]): Effect.Effect<readonly KubernetesObject[], KubeApiError, KubeApi> =>
    Effect.gen(function*() {
      const names = part.map(nameOf);
      const seen = yield* measured;
      const room = seen === null ? null : roomOf(seen.nodes, seen.pods);
      if (seen === null || room === null) {
        for (const name of names) pending.delete(name);
        return part;
      }
      // From here to the end nothing yields: the parts are decided one after another, each of what those before it hold.
      for (const [name, { known }] of [...held]) if (podsOf(name, seen.pods).some(({ metadata }) => !known.has(metadata?.uid ?? ""))) held.delete(name);
      const asks = asksOf(batch, seen.nodes, seen.pods, live, seen.sizers);
      const reserved = asks.filter(({ name }) => pending.has(name)).reduce((sum, { counted }) => sum + counted, 0) + [...held.values()].reduce((sum, { bytes }) => sum + bytes, 0);
      const mine = asks.filter(({ name }) => names.includes(name));
      const unsurged = new Set(unsurgedOf(mine, room - reserved));
      for (const { name, counted, surge } of mine) {
        held.set(name, { bytes: counted + (unsurged.has(name) ? 0 : surge), known: new Set(podsOf(name, seen.pods).map(({ metadata }) => metadata?.uid ?? "")) });
      }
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
