/**
 * The room a node has for a pod's memory request, as the scheduler counts it: what the node has
 * for pods (its allocatable memory) less what its pods that have not ended request. A promote
 * restores only where a sandbox's pod has room (./promotes.ts), and a bind that finds none lets
 * a frozen session go first (./sessions.ts).
 */
import type { V1Node, V1Pod, V1PodSpec } from "@kubernetes/client-node";
import { Effect } from "effect";

import type { KubeApiError, KubeClient } from "../kube/client.ts";
import { quantityOf } from "../kube/quantity.ts";

/** The memory `spec` requests of its node, as the scheduler counts it: its containers', or an init container's more, and its overhead. */
export const memoryRequestOf = (spec: V1PodSpec | undefined): number => {
  const of = (containers: readonly { readonly resources?: { readonly requests?: Record<string, unknown> } }[] | undefined) =>
    (containers ?? []).map(({ resources }) => quantityOf(resources?.requests?.["memory"] ?? "0") || 0);
  const containers = of(spec?.containers).reduce((sum, bytes) => sum + bytes, 0);
  return Math.max(containers, ...of(spec?.initContainers)) + (quantityOf(spec?.overhead?.["memory"] ?? "0") || 0);
};

/** The memory `node` has for pods less what its pods that have not ended request, in bytes; null where its Node says nothing of what it has. */
export const requestRoomOn = (kube: KubeClient["Service"], node: string): Effect.Effect<number | null, KubeApiError> =>
  Effect.gen(function*() {
    const read = (yield* kube.read("v1", "Node", "", node)) as V1Node | null;
    const allocatable = quantityOf(read?.status?.allocatable?.["memory"] ?? "");
    if (!Number.isFinite(allocatable)) return null;
    const pods = (yield* kube.list("v1", "Pod", "", "", `spec.nodeName=${node}`)) as V1Pod[];
    const requested = pods.filter(({ status }) => status?.phase !== "Succeeded" && status?.phase !== "Failed").reduce((sum, { spec }) => sum + memoryRequestOf(spec), 0);
    return allocatable - requested;
  });
