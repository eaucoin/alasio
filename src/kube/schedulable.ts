/**
 * Whether a pod may be scheduled onto a node as the node is, as the scheduler reads it: Ready,
 * not cordoned, of the pod's node selector and required node affinity, and of no taint that takes
 * effect on a pod (NoSchedule, NoExecute) the pod does not tolerate; and why not; and whether a
 * DaemonSet's controller runs a pod of its own on a node, as it places them. Of the
 * Kubernetes client's types alone, so the command line, which weighs the room of its pods as the
 * gateway does, takes it without the gateway's.
 */
import type { V1Node, V1NodeSelectorTerm, V1Pod, V1PodSpec, V1Taint, V1Toleration } from "@kubernetes/client-node";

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
export const matchesAny = (node: V1Node, terms: readonly V1NodeSelectorTerm[]): boolean => terms.some((term) => matchesTerm(node, term));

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
export function barred(node: V1Node, pod: V1Pod): string | null {
  if (node.spec?.unschedulable === true) return "which is cordoned";
  if (node.status?.conditions?.find(({ type }) => type === "Ready")?.status !== "True") return "which is not Ready";
  return placementBarred(node, pod);
}

/** Why `pod` may not be placed on `node` by what it says of nodes, whatever the node's state: not of its node selector or its required node affinity, or of a taint it does not tolerate; null where it may. */
function placementBarred(node: V1Node, pod: V1Pod): string | null {
  const labels = node.metadata?.labels ?? {};
  if (!Object.entries(pod.spec?.nodeSelector ?? {}).every(([key, value]) => labels[key] === value)) return "which is not of its node selector";
  const required = pod.spec?.affinity?.nodeAffinity?.requiredDuringSchedulingIgnoredDuringExecution?.nodeSelectorTerms;
  if (required && !matchesAny(node, required)) return "which is not of its node affinity";
  const untolerated = (node.spec?.taints ?? []).find((taint) => (taint.effect === "NoSchedule" || taint.effect === "NoExecute") && !tolerated(pod.spec?.tolerations ?? [], taint));
  return untolerated ? `whose taint ${describeTaint(untolerated)} it does not tolerate` : null;
}

/** Whether `pod` may be scheduled onto `node` as the node is: Ready, not cordoned, of its node selector, its required node affinity, and its taints. */
export const takes = (node: V1Node, pod: V1Pod): boolean => barred(node, pod) === null;

/**
 * The tolerations a DaemonSet's controller gives each pod of its own, beside the pod's: of a node
 * not Ready or unreachable, under pressure of its disk, memory or processes, or cordoned; and,
 * of a pod on the node's network, of one whose network is not set up yet.
 */
const daemonTolerations = (hostNetwork: boolean): V1Toleration[] => [
  { key: "node.kubernetes.io/not-ready", operator: "Exists", effect: "NoExecute" },
  { key: "node.kubernetes.io/unreachable", operator: "Exists", effect: "NoExecute" },
  { key: "node.kubernetes.io/disk-pressure", operator: "Exists", effect: "NoSchedule" },
  { key: "node.kubernetes.io/memory-pressure", operator: "Exists", effect: "NoSchedule" },
  { key: "node.kubernetes.io/pid-pressure", operator: "Exists", effect: "NoSchedule" },
  { key: "node.kubernetes.io/unschedulable", operator: "Exists", effect: "NoSchedule" },
  ...(hostNetwork ? [{ key: "node.kubernetes.io/network-unavailable", operator: "Exists", effect: "NoSchedule" }] : []),
];

/**
 * Whether a DaemonSet of the pod template `spec` runs a pod on `node`, as its controller places
 * them: of its node selector, its required node affinity, and the node's taints, with the
 * tolerations the controller adds (daemonTolerations); whether the node is cordoned or Ready aside,
 * as the controller runs one on it either way.
 */
export const daemonTakes = (node: V1Node, spec: V1PodSpec): boolean =>
  placementBarred(node, { spec: { ...spec, tolerations: [...(spec.tolerations ?? []), ...daemonTolerations(spec.hostNetwork === true)] } }) === null;
