/**
 * Quantities of CPU and memory, as alasio reads and says them; and what `alasio status`
 * says of how alasio's workloads are scaled and sized, and of the cluster's memory: each
 * workload's replicas, and its scale where KEDA moves it; its pods' requests, and VPA's
 * recommendation beside them; the memory pods request and use against what the nodes
 * have for pods; and a node short of it, with the pods kubelet evicted for it. Pure, for
 * tests; ./commands/status.ts reads the cluster.
 */
import type { KubernetesObject, V1Container } from "@kubernetes/client-node";

import { NODE_MEMORY_SOFT_EVICTION_BYTES } from "../../src/node-agent/names.ts";
import type { KubeletConfiguration } from "./kube/api.ts";
import type { ScaledObject } from "./manifests/scalers.ts";
import type { VerticalPodAutoscaler } from "./manifests/sizing.ts";

/** A workload as far as its scale and sizing are read: its replicas, and its pods' containers. */
export interface ScaledWorkload extends KubernetesObject {
  readonly spec?: { readonly replicas?: number; readonly template?: { readonly spec?: { readonly containers?: readonly V1Container[] } } };
}

/** A memory quantity, in bytes. */
export function memoryBytes(quantity: string): number {
  const match = /^([0-9.]+)([KMGTPE]i?|k|m)?$/u.exec(quantity.trim());
  if (!match) return 0;
  const units: Record<string, number> = { k: 1e3, K: 1e3, M: 1e6, G: 1e9, T: 1e12, P: 1e15, E: 1e18, Ki: 2 ** 10, Mi: 2 ** 20, Gi: 2 ** 30, Ti: 2 ** 40, Pi: 2 ** 50, Ei: 2 ** 60, m: 1e-3 };
  return Number(match[1]) * (match[2] ? units[match[2]] ?? 1 : 1);
}

/** `bytes`, as people read an amount of memory. */
export function memoryText(bytes: number): string {
  return bytes >= 2 ** 30 ? `${(bytes / 2 ** 30).toFixed(1)} GiB` : `${Math.round(bytes / 2 ** 20)} MiB`;
}

/** A CPU quantity, in millicores. */
export function cpuMillis(quantity: string): number {
  const match = /^([0-9.]+)(m?)$/u.exec(quantity.trim());
  if (!match) return 0;
  return match[2] ? Number(match[1]) : Number(match[1]) * 1000;
}

/** `millis` of CPU as people read it. */
export function cpuText(millis: number): string {
  return millis >= 1000 ? `${(millis / 1000).toFixed(1)} CPU` : `${Math.round(millis)}m CPU`;
}

/** What is summed of a pod's containers' quantities: its CPU and its memory. */
interface Amounts {
  readonly cpu: number;
  readonly memory: number;
}

/** `quantities` of each container, summed. */
const summed = (quantities: readonly (Readonly<Record<string, string>> | undefined)[]): Amounts => ({
  cpu: quantities.reduce((sum, each) => sum + cpuMillis(each?.["cpu"] ?? "0"), 0),
  memory: quantities.reduce((sum, each) => sum + memoryBytes(each?.["memory"] ?? "0"), 0),
});

const amountsText = ({ cpu, memory }: Amounts): string => `${cpuText(cpu)} and ${memoryText(memory)}`;

/** A workload's replicas: how many it runs, between its ScaledObject's min and max where KEDA moves it. */
export function describeScale({ spec }: ScaledWorkload, scaledObject: ScaledObject | undefined): string {
  const replicas = spec?.replicas ?? 1;
  const scale = scaledObject ? ` of ${scaledObject.spec.minReplicaCount} to ${scaledObject.spec.maxReplicaCount}, scaled by KEDA` : "";
  return `${replicas} ${replicas === 1 ? "replica" : "replicas"}${scale}`;
}

/** A pod's requests, and what VPA recommends of them, once it has. */
export function describeSizing({ spec }: ScaledWorkload, vpa: VerticalPodAutoscaler | undefined): string {
  const requests = `requests ${amountsText(summed((spec?.template?.spec?.containers ?? []).map(({ resources }) => resources?.requests)))}`;
  const recommended = vpa?.status?.recommendation?.containerRecommendations;
  return recommended ? `${requests}, VPA recommends ${amountsText(summed(recommended.map(({ target }) => target)))}` : requests;
}

/** The cluster's memory: what its pods request, and use where that is measured, of what its nodes have for pods. */
export function describeMemory({ requested, used, allocatable }: { readonly requested: number; readonly used: number | null; readonly allocatable: number }): string {
  return `memory: ${memoryText(requested)} requested${used === null ? "" : `, ${memoryText(used)} used`}, of ${memoryText(allocatable)} the nodes have for pods`;
}

/**
 * A node's memory, as kubelet weighs it to evict: whether kubelet says the node is under
 * memory pressure; what it has available, its memory less its working set, as the metrics
 * server measures it, null where none does; and the available memory below which its
 * kubelet evicts, null where that is not known.
 */
export interface NodeMemory {
  readonly name: string;
  readonly pressure: boolean;
  readonly availableBytes: number | null;
  readonly evictsBelowBytes: number | null;
}

/**
 * The available memory below which a kubelet evicts, of a node of `capacityBytes`: its soft
 * threshold of memory.available as its configuration (`config`, its /configz) says it, or else
 * its hard one, as a quantity or a percentage of the node's memory; where its configuration is
 * not read or sets neither, on a cluster alasio `made`, the soft one alasio starts its kubelets
 * with (NODE_MEMORY_SOFT_EVICTION_BYTES), and on another, null.
 */
export function evictionThresholdBytes(config: KubeletConfiguration | null, capacityBytes: number, made: boolean): number | null {
  const threshold = config?.evictionSoft?.["memory.available"] ?? config?.evictionHard?.["memory.available"];
  if (threshold === undefined) return made ? NODE_MEMORY_SOFT_EVICTION_BYTES : null;
  const percent = /^([0-9.]+)%$/u.exec(threshold.trim());
  return percent ? (Number(percent[1]) / 100) * capacityBytes : memoryBytes(threshold);
}

/**
 * Whether a node of `capacityBytes`, `pressure` as kubelet says or with `availableBytes`, may be
 * short of memory: under pressure, or with less available than any threshold of kubelet's is
 * likely to be, the larger of a tenth of its memory and 2 GiB. Only of such a node is its
 * kubelet's configuration asked.
 */
export function mayBeShort(pressure: boolean, availableBytes: number | null, capacityBytes: number): boolean {
  return pressure || (availableBytes !== null && availableBytes < Math.max(capacityBytes / 10, 2 * 2 ** 30));
}

/** The workload of the pod `name` in `namespace`, by the suffixes its controller gives a pod's name, as workloadOfPod; prefixed by its namespace where that is not alasio's (`own`). */
export function evictedWorkload(namespace: string, name: string, own: string): string {
  const workload = workloadOfPod(name);
  return namespace === own ? workload : `${namespace}/${workload}`;
}

/**
 * The workload of the pod `name`, by the suffixes its controller gives a pod's name: a
 * Deployment's ReplicaSet's hash and its own, a DaemonSet's or a Job's; then a StatefulSet's
 * ordinal, or a CronJob's Job's time; the name itself for a pod of none.
 */
export function workloadOfPod(name: string): string {
  // Kubernetes' random suffixes and template hashes, of the letters and digits it uses alone.
  const random = "[bcdfghjklmnpqrstvwxz2456789]";
  const made = [new RegExp(`-${random}{6,10}-${random}{5}$`, "u"), new RegExp(`-${random}{5}$`, "u")].find((suffix) => suffix.test(name));
  return (made ? name.replace(made, "") : name).replace(/-[0-9]+$/u, "");
}

/** What kubelet evicted of a workload in the last hour: how many times, and whether it was more, as an event that began before the hour does not tell how many of its times are within it. */
export interface Evicted {
  readonly count: number;
  readonly orMore: boolean;
}

/**
 * Of a kubelet's Evicted event of `count` times, from `first` to `last` (ms), what of it falls
 * within the hour before `now`: all of it where it began within the hour; one, or more, where
 * it began before and was last seen within; null where it was last seen before.
 */
export function evictedWithinHour(count: number, first: number, last: number, now: number): Evicted | null {
  const since = now - 60 * 60 * 1000;
  if (!(last >= since)) return null;
  return first >= since ? { count, orMore: false } : { count: 1, orMore: count > 1 };
}

const evictedText = (evicted: ReadonlyMap<string, Evicted>): string =>
  [...evicted].sort(([a, m], [b, n]) => n.count - m.count || a.localeCompare(b)).map(([workload, { count, orMore }]) => `${workload} ${count}${orMore ? " or more" : ""}`).join(", ");

/**
 * Of `nodes`, those short of memory, kubelet saying so or what it has available under what its
 * kubelet evicts below: a line each, with what its kubelet evicted for memory in the last hour,
 * by workload, most first (`evicted`, by node, "" where its event does not say the node);
 * and a line of each other node's evictions. None where every node has room and nothing was
 * evicted.
 */
export function describeMemoryPressure(nodes: readonly NodeMemory[], evicted: ReadonlyMap<string, ReadonlyMap<string, Evicted>>): string[] {
  const short = nodes.filter(({ pressure, availableBytes, evictsBelowBytes }) =>
    pressure || (availableBytes !== null && evictsBelowBytes !== null && availableBytes < evictsBelowBytes)
  );
  const lines = short.map(({ name, availableBytes, evictsBelowBytes }) => {
    const said = [
      ...(availableBytes === null ? [] : [`${memoryText(availableBytes)} available`]),
      ...(evictsBelowBytes === null ? [] : [`the kubelet evicts below ${memoryText(evictsBelowBytes)}`]),
    ];
    const its = evicted.get(name);
    return `memory pressure on ${name}${said.length > 0 ? `: ${said.join(", ")}` : ", as its kubelet says"}${its && its.size > 0 ? `; evicted for memory in the last hour: ${evictedText(its)}` : ""}`;
  });
  const others = [...evicted].filter(([node, its]) => its.size > 0 && !short.some(({ name }) => name === node)).sort(([a], [b]) => a.localeCompare(b));
  return [...lines, ...others.map(([node, its]) => `evicted for memory in the last hour ${node ? `on ${node}` : "on a node its events do not say"}: ${evictedText(its)}`)];
}
