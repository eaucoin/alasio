/**
 * The PriorityClasses every pod of alasio's runs under. Highest, the platform: what holds
 * alasio's state and what the rest cannot run without a moment, never sleeping (the object
 * store's masters, volume servers, filers, filer store and gateways; the Valkeys, the filer
 * store's and alasio's; Neon's safekeepers, pageserver, storage broker, storage controller
 * and its database; KEDA's operator and metrics API server; and the log). Then, two classes
 * of one value: the rest of the floor, what never sleeps (Neon's proxy and neon-control, and
 * main's compute while it runs, each node's mount of workspace storage, main's lake,
 * Grafana, the collector, the sandbox service, the other controllers, and the Jobs applying
 * alasio waits for, which alasio up fails without); and the pods that run turns, alasio's
 * own, sessions' and folder workspaces' bayma, and conversations' harnesses. Of one value,
 * neither takes the other's place: no Grafana scaled up, nor a pod of the floor recreated,
 * ends a turn. Just below the turns, where chats' sessions are promoted (sessions.promote), a
 * promote's restore of a session ahead of its turn (src/gateway/promotes.ts): a turn's pod is
 * placed before it where both wait for room, and takes its place where preemption allows, and
 * it takes no other's. Then alasio's other components, which sleep or run once (branch environments'
 * computes and lakes, the Jobs of schedules and of alasio's other commands); and last the
 * headroom's placeholders, which take no pod's place and any pod takes theirs.
 *
 * Kubelet, short of memory, evicts first the pods that use more than they request, the
 * lowest of those first, then the rest, the lowest first: the platform's pods request what
 * they use (./config.ts), so it evicts them last, after every session and harness.
 *
 * A pod of a class above another's takes its place to be scheduled where there is no
 * room for it (autoscaling.preemption), alasio's and, where alasio shares the cluster,
 * its other pods', of priority 0 unless their class says; or, where it may not, waits
 * for room. But the platform's: its value is what ranks it last to be evicted, and none of
 * its pods takes another's place, as that would end a turn bound where the room is. One
 * that finds no room waits for it, scheduled before every lower pod as room frees; on the
 * node its claims hold it to, the sandbox gateway frees room for it, of what is cheapest to
 * make again there, its pools' free pods first, a component of the floor that another node
 * has room for last, never a turn's pod (../../../src/gateway/room.ts); alasio up waits,
 * before it rolls them, until the nodes have room for what they ask more (../kube/room.ts).
 */
import type { V1PriorityClass } from "@kubernetes/client-node";

import { labels, RELEASE } from "./common.ts";
import type { InstallConfig } from "./config.ts";

/** What a pod is to the stack, which its priority follows. */
export type Tier = "platform" | "floor" | "turn" | "promote" | "component" | "headroom";

/** Each tier's class's value, highest first, and what its pods are. */
const TIERS: Readonly<Record<Tier, { readonly value: number; readonly description: string }>> = {
  platform: { value: 200_000, description: "alasio's platform: its stores and what the rest cannot run without, given up after every turn" },
  floor: { value: 100_000, description: "alasio's floor: what never sleeps, given up last" },
  turn: { value: 100_000, description: "alasio's pods that run turns: its own, sessions' and folder workspaces' bayma, given up last" },
  // One below the turns, above all else that sleeps: a tier added above the floor's or between it and the turns keeps it so,
  // by its value, one below the turns' whatever theirs is.
  promote: { value: 99_999, description: "alasio's promotes' restores of sessions ahead of their turns: placed after a turn's pod, and given up before it" },
  component: { value: 10_000, description: "alasio's components that sleep or run once" },
  headroom: { value: -1, description: "alasio's headroom: placeholders any other pod takes the place of" },
};

/** The PriorityClass of `tier`'s pods, by its name. */
export function priorityClassName(tier: Tier): string {
  return `${RELEASE}-${tier}`;
}

/** What a pod of `tier` has in its spec: its class. */
export function priority(tier: Tier): { priorityClassName: string } {
  return { priorityClassName: priorityClassName(tier) };
}

/** The classes, which are the cluster's. */
export function priorityClassObjects(config: InstallConfig): V1PriorityClass[] {
  // A promote's class where chats' sessions are promoted alone.
  return Object.entries(TIERS).filter(([tier]) => tier !== "promote" || config.sessions.promote).map(([tier, { value, description }]) => ({
    apiVersion: "scheduling.k8s.io/v1",
    kind: "PriorityClass",
    metadata: { name: priorityClassName(tier as Tier), labels: labels("priorities") },
    value,
    globalDefault: false,
    // A placeholder of the headroom never takes another pod's place, nor does a pod of the platform, nor a promote, a head
    // start alone.
    preemptionPolicy: config.autoscaling.preemption && tier !== "headroom" && tier !== "platform" && tier !== "promote" ? "PreemptLowerPriority" : "Never",
    description,
  }));
}
