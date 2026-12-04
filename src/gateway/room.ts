/**
 * The room a node has for a pod's memory request, as the scheduler counts it: what the node has
 * for pods (its allocatable memory) less what its pods that have not ended request. A promote
 * restores only where a sandbox's pod has room to spare (./promotes.ts), and a bind that finds
 * none, or a pod Pending for want of memory, lets a frozen session go first (./sessions.ts).
 *
 * The gateway reads the pods of alasio's own namespaces alone, those it may read already: its
 * own, which main's harnesses' pools are in, and each environment's and its sessions'. What the
 * rest of a node's pods request, k3s's own in kube-system on alasio's own nodes, it counts as a
 * reserve its installation says (sessions.otherPodsReserve, OTHER_PODS_REQUEST_BYTES unless given),
 * so it lists no pod of any other namespace, and holds no right to: on a cluster whose nodes run
 * other pods, the reserve is to cover what they request.
 */
import type { V1Node, V1Pod, V1PodSpec } from "@kubernetes/client-node";
import { Effect } from "effect";

import type { KubeApiError, KubeClient } from "../kube/client.ts";
import { quantityOf } from "../kube/quantity.ts";

/**
 * What the pods of a node outside alasio's namespaces request of its memory, as the gateway counts it without reading them,
 * unless its installation says another: k3s's own in kube-system, CoreDNS's and metrics-server's 70 MiB each, with room.
 */
export const OTHER_PODS_REQUEST_BYTES = 256 * 1024 ** 2;

/**
 * The memory `spec` requests of its node, as the scheduler counts it: its containers', or an init container's more, and its
 * overhead; of a container that says a limit and no request, its limit, as the API server defaults its request to it, so a
 * template's is its pods'.
 */
export const memoryRequestOf = (spec: V1PodSpec | undefined): number => {
  const of = (containers: readonly { readonly resources?: { readonly requests?: Record<string, unknown>; readonly limits?: Record<string, unknown> } }[] | undefined) =>
    (containers ?? []).map(({ resources }) => quantityOf(resources?.requests?.["memory"] ?? resources?.limits?.["memory"] ?? "0") || 0);
  const containers = of(spec?.containers).reduce((sum, bytes) => sum + bytes, 0);
  return Math.max(containers, ...of(spec?.initContainers)) + (quantityOf(spec?.overhead?.["memory"] ?? "0") || 0);
};

/** Whether `pod` has not ended, so its request holds its node's room. */
const holding = ({ status }: V1Pod): boolean => status?.phase !== "Succeeded" && status?.phase !== "Failed";

/**
 * The memory `node` has for pods less what its pods of `namespaces` that have not ended request, and `reserveBytes` for the
 * rest, in bytes; null where its Node says nothing of what it has.
 */
export const requestRoomOn = (kube: KubeClient["Service"], node: string, namespaces: readonly string[], reserveBytes = OTHER_PODS_REQUEST_BYTES): Effect.Effect<number | null, KubeApiError> =>
  Effect.gen(function*() {
    const read = (yield* kube.read("v1", "Node", "", node)) as V1Node | null;
    const allocatable = quantityOf(read?.status?.allocatable?.["memory"] ?? "");
    if (!Number.isFinite(allocatable)) return null;
    const pods = yield* Effect.forEach(namespaces, (namespace) => Effect.map(kube.list("v1", "Pod", namespace, "", `spec.nodeName=${node}`), (listed) => listed as V1Pod[]), { concurrency: "unbounded" });
    const requested = pods.flat().filter(holding).reduce((sum, { spec }) => sum + memoryRequestOf(spec), 0);
    return allocatable - requested - reserveBytes;
  });

/**
 * A pod the scheduler could not place for want of memory on any node: its namespace, name, spec and request; its binding's
 * key, where it is a binding's; and whether it wants CPU too, which no frozen session's release gives it.
 */
export interface WantingRoom {
  readonly namespace: string;
  readonly name: string;
  readonly spec: V1PodSpec | undefined;
  readonly requestBytes: number;
  readonly key: string | null;
  readonly cpuToo: boolean;
}

/**
 * The pods of `namespaces` Pending for want of memory, as the scheduler says of each it could not place (PodScheduled False,
 * Unschedulable, "Insufficient memory"): a harness's, a pool's free pod, or a restore's alike, of whatever its `keyOf` says.
 */
export const wantingRoom = (kube: KubeClient["Service"], namespaces: readonly string[], keyOf: (pod: V1Pod) => string | null): Effect.Effect<readonly WantingRoom[], KubeApiError> =>
  Effect.gen(function*() {
    const pods = yield* Effect.forEach(namespaces, (namespace) => Effect.map(kube.list("v1", "Pod", namespace, "", "status.phase=Pending"), (listed) => listed as V1Pod[]), { concurrency: "unbounded" });
    return pods.flat().flatMap((pod) => {
      const scheduled = pod.status?.conditions?.find(({ type }) => type === "PodScheduled");
      const wanting = !pod.spec?.nodeName && scheduled?.status === "False" && scheduled.reason === "Unschedulable" && /Insufficient memory/u.test(scheduled.message ?? "");
      return wanting && pod.metadata?.deletionTimestamp === undefined
        ? [{ namespace: pod.metadata?.namespace ?? "", name: pod.metadata?.name ?? "", spec: pod.spec, requestBytes: memoryRequestOf(pod.spec), key: keyOf(pod), cpuToo: /Insufficient cpu/u.test(scheduled.message ?? "") }]
        : [];
    });
  });

/** Whether a node's `labels` and its name `name` meet the node selector requirement `requirement`. */
const meets = (value: string | undefined, { operator, values = [] }: { readonly operator: string; readonly values?: readonly string[] }): boolean => {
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

/**
 * Whether a pod of `spec` may be scheduled onto `node`, as its node selector and its required node affinity say: its taints
 * and the pod's tolerations, and its resources, are not looked at.
 */
export const mayRunOn = (spec: V1PodSpec | undefined, node: V1Node): boolean => {
  const labels = node.metadata?.labels ?? {};
  if (!Object.entries(spec?.nodeSelector ?? {}).every(([label, value]) => labels[label] === value)) return false;
  const terms = spec?.affinity?.nodeAffinity?.requiredDuringSchedulingIgnoredDuringExecution?.nodeSelectorTerms;
  if (!terms || terms.length === 0) return true;
  return terms.some(({ matchExpressions = [], matchFields = [] }) =>
    matchExpressions.every((requirement) => meets(labels[requirement.key], requirement))
    && matchFields.every((requirement) => meets(requirement.key === "metadata.name" ? node.metadata?.name : undefined, requirement))
  );
};
