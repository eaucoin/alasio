/**
 * Whether the nodes have room for the platform's pods (../manifests/priorities.ts) as an
 * apply rolls them: none of them takes another pod's place to be scheduled, so a platform pod
 * that asks for more memory than its node has unrequested waits for room, its part of the store,
 * Neon, KEDA or the log away meanwhile. alasio up waits before it rolls them until what they ask
 * more than they hold now fits in what the nodes have unrequested beside the pods there, the
 * sessions' and harnesses' bound among them, or fails once its timeout runs out, having rolled
 * none of them. The room is summed over the Ready nodes that take pods, so on a single node it
 * is that node's; it is not known, and nothing is waited for, where this kubeconfig may not list
 * the nodes or the pods, or no node says what it has for pods. Once rolled, the sandbox gateway
 * makes room for one made again on the node its claims hold it to, or says why it waits there
 * (src/gateway/room.ts), which `alasio status` says (describeRoomWaits).
 */
import type { CoreV1Event, KubernetesObject, V1Deployment, V1Node, V1Pod, V1PodSpec, V1StatefulSet } from "@kubernetes/client-node";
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

/**
 * Waits, as the module says, until the nodes have room for what the platform's workloads of
 * `objects` ask more than they hold, within `options`' timeout; asked every `options.poll`.
 */
export const awaitPlatformRoom = Effect.fnUntraced(function*(objects: readonly KubernetesObject[], options: WaitOptions): Effect.fn.Return<void, KubeApiError | NoRoomForPlatform, KubeApi> {
  const kube = yield* KubeApi;
  const seen = <A>(look: Effect.Effect<A, KubeApiError>) => look.pipe(Effect.map(Option.some), Effect.catchIf(hasStatus(403), () => Effect.succeedNone));
  const measure = Effect.gen(function*() {
    const nodes = yield* seen(kube.list<V1Node>(kind("Node")));
    const pods = yield* seen(kube.list<V1Pod>(kind("Pod")));
    return Option.isSome(nodes) && Option.isSome(pods) ? platformRoom(objects, nodes.value, pods.value) : null;
  });
  const timeout = Duration.toMillis(Duration.fromInputUnsafe(options.timeout));
  const until = (options.since ?? (yield* Clock.currentTimeMillis)) + timeout;
  let said = false;
  for (;;) {
    const measured = yield* measure;
    if (measured === null || measured.added <= measured.room) return;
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
