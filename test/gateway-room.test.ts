/**
 * The room the sandbox gateway makes for the platform's pods on the node their claims hold them
 * to (src/gateway/room.ts): of the pools' free pods and standbys there first, then of frozen
 * sessions, then of a component of the floor that another node has room for, deleting no more
 * than enough, and never a bound session's pod, a turn's or the platform's; nothing where nothing
 * frees enough, the pod's wait then logged and told it as an event, which `alasio status` says
 * (cli/src/kube/room.ts describeRoomWaits).
 */
import assert from "node:assert/strict";
import { test } from "node:test";

import type { CoreV1Event, KubernetesObject, V1Node, V1Pod, V1PodSpec } from "@kubernetes/client-node";
import { Effect, Layer, Logger } from "effect";

import { describeRoomWaits } from "../cli/src/kube/room.ts";
import { BINDING_LABEL, FREE_LABEL, KEY_ANNOTATION, POOL_LABEL } from "../src/binder/names.ts";
import { FREED_ROOM_REASON, WAITS_FOR_ROOM_REASON } from "../src/gateway/names.ts";
import { type Freed, heldToNode, makeRoomKeeper, planRoom, type RoomPlan, type RoomView } from "../src/gateway/room.ts";
import { BUSY_LABEL } from "../src/kube/busy-label.ts";
import { KubeApiError, KubeClient } from "../src/kube/client.ts";
import { STANDBY_LABEL } from "../src/kube/sandbox-shape.ts";

const PLATFORM = "alasio-platform";
const FLOOR = "alasio-floor";
const TURN = "alasio-turn";

/** A Ready node `name` of `cpu` millicores and `memoryMi` MiB for pods, labelled and tainted as given. */
const nodeOf = (name: string, cpu: number, memoryMi = 16_384, { labels = {}, taints = [], unschedulable = false }: { labels?: Record<string, string>; taints?: { key: string; effect: string; value?: string }[]; unschedulable?: boolean } = {}): V1Node => ({
  apiVersion: "v1",
  kind: "Node",
  metadata: { name, labels: { "kubernetes.io/hostname": name, ...labels } },
  spec: { unschedulable, taints },
  status: { allocatable: { cpu: `${cpu}m`, memory: `${memoryMi}Mi` }, conditions: [{ type: "Ready", status: "True" }] },
});

let made = 0;
interface PodOptions {
  readonly namespace?: string;
  readonly node?: string;
  readonly cpu?: number;
  readonly memoryMi?: number;
  readonly labels?: Record<string, string>;
  readonly annotations?: Record<string, string>;
  readonly priorityClassName?: string;
  readonly owner?: string;
  readonly spec?: Partial<V1PodSpec>;
  readonly deleting?: boolean;
}

/** A pod `name`, as `options` say; each made a second after the one before. */
const podOf = (name: string, { namespace = "alasio", node, cpu = 0, memoryMi = 0, labels = {}, annotations = {}, priorityClassName, owner, spec = {}, deleting = false }: PodOptions = {}): V1Pod => ({
  apiVersion: "v1",
  kind: "Pod",
  metadata: {
    name,
    namespace,
    uid: `uid-${name}`,
    resourceVersion: "7",
    creationTimestamp: new Date(Date.UTC(2026, 11, 1) + (made += 1) * 1000),
    labels,
    annotations,
    ...(owner ? { ownerReferences: [{ apiVersion: "apps/v1", kind: owner, name: `${name}-owner`, uid: `owner-${name}`, controller: true }] } : {}),
    ...(deleting ? { deletionTimestamp: new Date() } : {}),
  },
  spec: { ...(node ? { nodeName: node } : {}), ...(priorityClassName ? { priorityClassName } : {}), containers: [{ name: "main", resources: { requests: { cpu: `${cpu}m`, memory: `${memoryMi}Mi` } } }], ...spec },
  status: { phase: node ? "Running" : "Pending" },
});

/** A free pod of the pool `pool` of the sessions' namespace, on `node`. */
const freePod = (name: string, node: string, cpu: number, pool = "sandboxes-none") => podOf(name, { namespace: "alasio-sessions", node, cpu, labels: { [POOL_LABEL]: pool, [FREE_LABEL]: "true" }, priorityClassName: TURN, owner: "ReplicaSet" });

/** A component of the floor, of a Deployment, on `node`. */
const component = (name: string, node: string, cpu: number, options: PodOptions = {}) => podOf(name, { node, cpu, priorityClassName: FLOOR, owner: "ReplicaSet", ...options });

/** A platform's pod the scheduler found no room for, of a claim. */
const waiting = (name: string, cpu: number, memoryMi = 0): V1Pod => {
  const pod = podOf(name, { cpu, memoryMi, priorityClassName: PLATFORM, owner: "StatefulSet", spec: { volumes: [{ name: "data", persistentVolumeClaim: { claimName: `data-${name}` } }] } });
  return { ...pod, status: { phase: "Pending", conditions: [{ type: "PodScheduled", status: "False", reason: "Unschedulable" }] } };
};

const POOLS = new Set(["alasio-sessions/sandboxes-none", "alasio/harness-codex"]);
const view = (nodes: readonly V1Node[], pods: readonly V1Pod[], own: string | null = null): RoomView => ({ nodes, pods, pools: POOLS, namespace: "alasio", floorClass: FLOOR, own });
const freedOf = (plan: RoomPlan): string[] => (plan._tag === "Free" ? plan.freed.map(({ as, pod, ...to }: Freed) => `${as}:${pod.metadata?.name}${"to" in to ? `->${to.to}` : ""}`) : [plan._tag]);

test("the pools' free pods and standbys on the node are freed first, enough and no more, those that make up most of what it lacks first, then the newest", () => {
  const node = nodeOf("node-1", 4000);
  const base = podOf("base", { node: "node-1", cpu: 2500, priorityClassName: TURN });
  const older = freePod("free-older", "node-1", 500);
  const newer = freePod("free-newer", "node-1", 500);
  const standby = podOf("standby", { namespace: "alasio-sessions", node: "node-1", cpu: 200, labels: { [POOL_LABEL]: "sandboxes-none", [STANDBY_LABEL]: "node-1" } });
  const harness = podOf("harness-free", { node: "node-1", cpu: 100, labels: { [POOL_LABEL]: "harness-codex", [FREE_LABEL]: "true" }, owner: "ReplicaSet" });
  const pods = [base, older, newer, standby, harness];
  // 4000m less 3800m held: 200m. Asked 500m, it lacks 300m: one 500m pod, the newest of the two, and nothing more.
  assert.deepEqual(freedOf(planRoom(waiting("safekeeper", 500), "node-1", view([node], pods), [])), ["free:free-newer"]);
  // Asked 1100m, it lacks 900m: both 500m pods; not the standby, nor the harness's free pod.
  assert.deepEqual(freedOf(planRoom(waiting("safekeeper", 1100), "node-1", view([node], pods), [])), ["free:free-newer", "free:free-older"]);
  // Asked 1450m, it lacks 1250m: both, the standby and the harness's free pod, all of them needed.
  assert.deepEqual(freedOf(planRoom(waiting("safekeeper", 1450), "node-1", view([node], pods), [])).toSorted(), ["free:free-newer", "free:free-older", "free:harness-free", "free:standby"]);
  // Asked 400m, it lacks 200m, which the standby and either 500m pod each make up alone: the newest of them, and one is enough.
  assert.deepEqual(freedOf(planRoom(waiting("safekeeper", 400), "node-1", view([node], pods), [])), ["free:standby"]);
});

test("a bound session's pod, a turn's, the platform's, a pool's not the gateway's and a pod on another node are never freed", () => {
  const node = nodeOf("node-1", 4000);
  const pods = [
    podOf("bound", { namespace: "alasio-sessions", node: "node-1", cpu: 1000, labels: { [POOL_LABEL]: "sandboxes-none", [BINDING_LABEL]: "a".repeat(40) }, annotations: { [KEY_ANNOTATION]: "session:1" }, priorityClassName: TURN, owner: "ReplicaSet" }),
    // Free by its label, but bound by its annotation, as a claim relabels it.
    podOf("claimed", { namespace: "alasio-sessions", node: "node-1", cpu: 1000, labels: { [POOL_LABEL]: "sandboxes-none", [FREE_LABEL]: "true" }, annotations: { [KEY_ANNOTATION]: "session:2" }, priorityClassName: TURN, owner: "ReplicaSet" }),
    podOf("busy", { namespace: "alasio-sessions", node: "node-1", cpu: 500, labels: { [POOL_LABEL]: "sandboxes-none", [FREE_LABEL]: "true", [BUSY_LABEL]: "true" }, priorityClassName: TURN, owner: "ReplicaSet" }),
    podOf("alasio", { node: "node-1", cpu: 500, priorityClassName: TURN, owner: "ReplicaSet" }),
    podOf("pageserver", { node: "node-1", cpu: 500, priorityClassName: PLATFORM, owner: "StatefulSet" }),
    freePod("unknown-pool", "node-1", 500, "someone-elses"),
  ];
  const elsewhere = freePod("free-elsewhere", "node-2", 2000);
  const plan = planRoom(waiting("safekeeper", 500), "node-1", view([node, nodeOf("node-2", 4000)], [...pods, elsewhere]), []);
  assert.equal(plan._tag, "Waits");
  assert.equal(plan._tag === "Waits" && plan.reason, "alasio/safekeeper waits for room on node-1, lacking 500m of CPU: no free pool pod, no frozen session, no component that can move");
});

test("with two nodes, a component of the floor moves to the node with room for it; with one, or with no other node that takes it, it does not, and the pod waits", () => {
  const one = nodeOf("node-1", 2000);
  const grafana = component("grafana", "node-1", 1000);
  const collector = component("collector", "node-1", 1000);
  const pods = [grafana, collector];
  const pending = waiting("safekeeper", 800);
  // One node: nowhere to move to.
  const alone = planRoom(pending, "node-1", view([one], pods), []);
  assert.equal(alone._tag === "Waits" && alone.reason, "alasio/safekeeper waits for room on node-1, lacking 800m of CPU: no free pool pod, no frozen session, no component that can move");
  // Another node with room for one: the newest moves there, the other stays.
  assert.deepEqual(freedOf(planRoom(pending, "node-1", view([one, nodeOf("node-2", 4000)], pods), [])), ["component:collector->node-2"]);
  // Of two others, the one of the most room.
  assert.deepEqual(freedOf(planRoom(pending, "node-1", view([one, nodeOf("node-2", 1500), nodeOf("node-3", 3000)], pods), [])), ["component:collector->node-3"]);
  // Another node without room for it, as its pods hold it: it would wait there, so nothing moves.
  const full = nodeOf("node-2", 4000);
  const there = podOf("there", { node: "node-2", cpu: 3500, priorityClassName: TURN });
  assert.equal(planRoom(pending, "node-1", view([one, full], [...pods, there]), [])._tag, "Waits");
  // Nor to a node cordoned, not Ready, of a taint it does not tolerate, or not of its node selector or its affinity.
  const notReady = { ...nodeOf("node-2", 4000), status: { ...nodeOf("node-2", 4000).status, conditions: [{ type: "Ready", status: "False" }] } };
  for (const [what, other, pod] of [
    ["cordoned", nodeOf("node-2", 4000, 16_384, { unschedulable: true }), null],
    ["not Ready", notReady, null],
    ["tainted", nodeOf("node-2", 4000, 16_384, { taints: [{ key: "dedicated", value: "gpu", effect: "NoSchedule" }] }), null],
    ["of another selector", nodeOf("node-2", 4000), { nodeSelector: { pool: "big" } }],
    ["of another affinity", nodeOf("node-2", 4000), { affinity: { nodeAffinity: { requiredDuringSchedulingIgnoredDuringExecution: { nodeSelectorTerms: [{ matchExpressions: [{ key: "zone", operator: "In", values: ["a"] }] }] } } } }],
  ] as const) {
    const held = pod ? pods.map((each) => ({ ...each, spec: { ...each.spec, ...pod } }) as V1Pod) : pods;
    assert.equal(planRoom(pending, "node-1", view([one, other as V1Node], held), [])._tag, "Waits", what);
  }
  // Tolerated, or of its selector, it moves.
  const tolerating = pods.map((each) => ({ ...each, spec: { ...each.spec, nodeSelector: { pool: "big" }, tolerations: [{ key: "dedicated", operator: "Exists" }] } }) as V1Pod);
  const fitting = nodeOf("node-2", 4000, 16_384, { labels: { pool: "big" }, taints: [{ key: "dedicated", value: "gpu", effect: "NoSchedule" }] });
  assert.deepEqual(freedOf(planRoom(pending, "node-1", view([one, fitting], tolerating), [])), ["component:collector->node-2"]);
});

test("a component of the floor moves only of a Deployment, of no claim, not the gateway's own, and only where the free pods are not enough", () => {
  const one = nodeOf("node-1", 2000);
  const two = nodeOf("node-2", 4000);
  const pending = waiting("safekeeper", 800);
  const stateful = component("lake", "node-1", 1000, { owner: "StatefulSet" });
  const claimed = component("grafana", "node-1", 1000, { spec: { volumes: [{ name: "data", persistentVolumeClaim: { claimName: "grafana" } }] } });
  assert.equal(planRoom(pending, "node-1", view([one, two], [stateful, claimed]), [])._tag, "Waits");
  const gateway = component("gateway", "node-1", 1000);
  const other = component("collector", "node-1", 1000);
  assert.deepEqual(freedOf(planRoom(pending, "node-1", view([one, two], [gateway, other], "gateway"), [])), ["component:collector->node-2"]);
  // A free pod there that is enough: freed rather than a component moved.
  const free = freePod("free", "node-1", 500);
  const small = component("small", "node-1", 1000);
  assert.deepEqual(freedOf(planRoom(waiting("safekeeper", 900), "node-1", view([one, two], [small, free]), [])), ["free:free"]);
  // Not enough alone: the component that is enough moves, and the free pod, which adds nothing needed, is kept.
  assert.deepEqual(freedOf(planRoom(waiting("safekeeper", 1200), "node-1", view([one, two], [small, free]), [])), ["component:small->node-2"]);
});

test("frozen sessions on the node are freed after the free pods and before a component, as the sessions given are", () => {
  const one = nodeOf("node-1", 2000);
  const two = nodeOf("node-2", 4000);
  const frozen = podOf("frozen", { namespace: "alasio-sessions", node: "node-1", cpu: 1000, labels: { [POOL_LABEL]: "sandboxes-none", [BINDING_LABEL]: "f".repeat(40) }, priorityClassName: TURN, owner: "ReplicaSet" });
  const collector = component("collector", "node-1", 1000);
  const plan = planRoom(waiting("safekeeper", 800), "node-1", view([one, two], [frozen, collector]), [frozen]);
  assert.deepEqual(freedOf(plan), ["frozen:frozen"]);
});

test("a pod its node has room for, or will once what ends there has ended, is left to the scheduler: one round of deletions at a time; one whose node is cordoned or not Ready, or that asks more than its node has, waits", () => {
  const node = nodeOf("node-1", 2000);
  assert.equal(planRoom(waiting("safekeeper", 500), "node-1", view([node], [podOf("base", { node: "node-1", cpu: 1000 })]), [])._tag, "Fits");
  // A free pod deleted for it, still ending: nothing more deleted.
  const ending = { ...freePod("ending", "node-1", 600), metadata: { ...freePod("ending", "node-1", 600).metadata, deletionTimestamp: new Date() } } as V1Pod;
  const pods = [podOf("base", { node: "node-1", cpu: 1000 }), ending, freePod("other", "node-1", 400)];
  assert.equal(planRoom(waiting("safekeeper", 500), "node-1", view([node], pods), [])._tag, "Fits");
  // Short by more than what ends: the rest of it, of what is not ending.
  assert.deepEqual(freedOf(planRoom(waiting("safekeeper", 900), "node-1", view([node], pods), [])), ["free:other"]);
  // Nothing freed on a node cordoned or not Ready, where it would not be scheduled.
  const cordoned = planRoom(waiting("safekeeper", 900), "node-1", view([nodeOf("node-1", 2000, 16_384, { unschedulable: true })], pods), []);
  assert.equal(cordoned._tag === "Waits" && cordoned.reason, "alasio/safekeeper waits for its node node-1, which is cordoned");
  const notReady = planRoom(waiting("safekeeper", 900), "node-1", view([{ ...node, status: { ...node.status, conditions: [{ type: "Ready", status: "Unknown" }] } }], pods), []);
  assert.equal(notReady._tag === "Waits" && notReady.reason, "alasio/safekeeper waits for its node node-1, which is not Ready");
  const big = planRoom(waiting("safekeeper", 3000), "node-1", view([node], [freePod("free", "node-1", 2000)]), []);
  assert.equal(big._tag === "Waits" && big.reason, "alasio/safekeeper waits for room on node-1, lacking 3000m of CPU: it asks 3000m of CPU, more than the node has for pods");
  // Of memory too.
  const memory = planRoom(waiting("safekeeper", 0, 1024), "node-1", view([nodeOf("node-1", 2000, 2048)], [podOf("base", { node: "node-1", memoryMi: 1536 }), freePod("free", "node-1", 0)]), []);
  assert.equal(memory._tag === "Waits" && memory.reason, "alasio/safekeeper waits for room on node-1, lacking 512 MiB of memory: its 1 free pool pod too few, no frozen session, no component that can move");
});

test("nothing is freed for a pod on a node of a taint it does not tolerate, or not of its node selector, however much a free pod there would free; tolerated, it is", () => {
  const tainted = nodeOf("node-1", 2000, 16_384, { taints: [{ key: "dedicated", value: "gpu", effect: "NoSchedule" }] });
  const pods = [podOf("base", { node: "node-1", cpu: 1000 }), freePod("free", "node-1", 500)];
  const plan = planRoom(waiting("safekeeper", 900), "node-1", view([tainted], pods), []);
  assert.equal(plan._tag === "Waits" && plan.reason, "alasio/safekeeper waits for its node node-1, whose taint dedicated=gpu:NoSchedule it does not tolerate");
  // A taint that only prefers other pods elsewhere bars nothing.
  const preferring = nodeOf("node-1", 2000, 16_384, { taints: [{ key: "dedicated", value: "gpu", effect: "PreferNoSchedule" }] });
  assert.deepEqual(freedOf(planRoom(waiting("safekeeper", 900), "node-1", view([preferring], pods), [])), ["free:free"]);
  const tolerating = { ...waiting("safekeeper", 900), spec: { ...waiting("safekeeper", 900).spec, tolerations: [{ key: "dedicated", operator: "Equal", value: "gpu", effect: "NoSchedule" }] } } as V1Pod;
  assert.deepEqual(freedOf(planRoom(tolerating, "node-1", view([tainted], pods), [])), ["free:free"]);
  const selecting = { ...waiting("safekeeper", 900), spec: { ...waiting("safekeeper", 900).spec, nodeSelector: { pool: "big" } } } as V1Pod;
  const other = planRoom(selecting, "node-1", view([nodeOf("node-1", 2000)], pods), []);
  assert.equal(other._tag === "Waits" && other.reason, "alasio/safekeeper waits for its node node-1, which is not of its node selector");
});

/** The API server as the room keeper calls it: its nodes, pods, claims, volumes and events; what it deletes, and the events it is given. */
function fakeKube(nodes: readonly V1Node[], pods: V1Pod[], objects: readonly KubernetesObject[]) {
  const state = { pods, removed: [] as string[], events: new Map<string, CoreV1Event>() };
  const key = (kind: string, namespace: string, name: string) => `${kind}/${namespace}/${name}`;
  const stored = new Map(objects.map((object) => [key(object.kind ?? "", object.metadata?.namespace ?? "", object.metadata?.name ?? ""), object]));
  const kube = KubeClient.of({
    read: (_apiVersion, kind, namespace, name) => Effect.sync(() => (kind === "Event" ? state.events.get(name) ?? null : stored.get(key(kind, namespace, name)) ?? null)),
    list: (_apiVersion, kind) => Effect.sync(() => (kind === "Node" ? structuredClone(nodes) : structuredClone(state.pods.filter(({ status }) => status?.phase !== "Succeeded" && status?.phase !== "Failed")))),
    create: <T extends KubernetesObject>(object: T) =>
      Effect.suspend(() => {
        if (state.events.has(object.metadata?.name ?? "")) return Effect.fail(new KubeApiError({ status: 409, cause: new Error("exists") }));
        state.events.set(object.metadata?.name ?? "", structuredClone(object) as unknown as CoreV1Event);
        return Effect.succeed(object);
      }),
    patch: (_apiVersion, _kind, _namespace, name, patch) =>
      Effect.sync(() => {
        const event = { ...state.events.get(name), ...patch } as CoreV1Event;
        state.events.set(name, event);
        return event as KubernetesObject;
      }),
    remove: (_apiVersion, _kind, namespace, name, resourceVersion) =>
      Effect.sync(() => {
        state.removed.push(`${namespace}/${name}@${resourceVersion}`);
        state.pods = state.pods.map((pod) => (pod.metadata?.name === name ? { ...pod, metadata: { ...pod.metadata, deletionTimestamp: new Date() } } : pod));
      }),
    replace: () => Effect.die("not asked"),
    patchPodStatus: () => Effect.die("not asked"),
    watch: () => Effect.die("not asked") as never,
    exec: () => Effect.die("not asked"),
  });
  return { state, layer: Layer.succeed(KubeClient, kube) };
}

/** The claim `data-<name>` of alasio's namespace, bound to a volume a node affinity holds to `node`, or to none where null. */
const claimOn = (name: string, node: string | null): KubernetesObject[] => [
  { apiVersion: "v1", kind: "PersistentVolumeClaim", metadata: { name: `data-${name}`, namespace: "alasio" }, spec: { volumeName: `pv-${name}` } } as KubernetesObject,
  {
    apiVersion: "v1",
    kind: "PersistentVolume",
    metadata: { name: `pv-${name}`, namespace: "" },
    spec: node === null ? {} : { nodeAffinity: { required: { nodeSelectorTerms: [{ matchExpressions: [{ key: "kubernetes.io/hostname", operator: "In", values: [node] }] }] } } },
  } as KubernetesObject,
];

const keeper = () => makeRoomKeeper({ namespace: "alasio", platformClass: PLATFORM, floorClass: FLOOR, own: null, pools: Effect.succeed([{ namespace: "alasio-sessions", name: "sandboxes-none" }]) });

/** Runs `round` on `layer`, what it logs kept in `logged`. */
const runRound = <A>(round: Effect.Effect<A, KubeApiError, KubeClient>, layer: Layer.Layer<KubeClient>, logged: string[]) =>
  Effect.runPromise(round.pipe(Effect.provide(layer), Effect.provide(Logger.layer([Logger.make(({ message }) => void logged.push(String(message)))]))));

test("the node a pod's claims hold it to is the one node its bound volumes' affinity matches; none where a claim is unbound or of storage any node reaches", async () => {
  const nodes = [nodeOf("node-1", 1000), nodeOf("node-2", 1000)];
  const read = (objects: readonly KubernetesObject[]) => Effect.runPromise(heldToNode(waiting("safekeeper", 100), nodes).pipe(Effect.provide(fakeKube(nodes, [], objects).layer)));
  assert.equal(await read(claimOn("safekeeper", "node-2")), "node-2");
  assert.equal(await read(claimOn("safekeeper", null)), null);
  assert.equal(await read([]), null);
  assert.equal(await read([{ apiVersion: "v1", kind: "PersistentVolumeClaim", metadata: { name: "data-safekeeper", namespace: "alasio" }, spec: {} } as KubernetesObject]), null);
});

test("a round deletes what frees enough for a waiting platform's pod, as of the version it read, logs it and tells the pod, and deletes nothing more while that ends", async () => {
  const node = nodeOf("node-1", 2000);
  const pending = waiting("safekeeper", 500);
  const { state, layer } = fakeKube([node], [podOf("base", { node: "node-1", cpu: 1000, priorityClassName: TURN }), freePod("free-a", "node-1", 500), freePod("free-b", "node-1", 500), pending], claimOn("safekeeper", "node-1"));
  const room = keeper();
  const logged: string[] = [];
  const done = await runRound(room.round, layer, logged);
  assert.deepEqual(state.removed, ["alasio-sessions/free-b@7"]);
  assert.deepEqual([...done.entries()], [["alasio/safekeeper", { freed: ["deleted the free pool pod alasio-sessions/free-b"] }]]);
  assert.deepEqual(logged, ["made room for alasio/safekeeper on node-1, the node its claims hold it to: deleted the free pool pod alasio-sessions/free-b"]);
  const event = state.events.get("safekeeper.freed-room");
  assert.equal(event?.reason, FREED_ROOM_REASON);
  assert.equal(event?.type, "Normal");
  assert.equal(event?.involvedObject.uid, "uid-safekeeper");
  // The next round, free-b still ending: nothing more deleted.
  await runRound(room.round, layer, logged);
  assert.deepEqual(state.removed, ["alasio-sessions/free-b@7"]);
});

test("on a single node with only components of the floor left, a round deletes nothing, and the wait is logged and told the pod, which alasio status says, each again only as the reason changes", async () => {
  const node = nodeOf("node-1", 2000);
  const pending = waiting("safekeeper", 500);
  const pods = [component("grafana", "node-1", 1000), component("collector", "node-1", 1000), pending];
  const { state, layer } = fakeKube([node], pods, claimOn("safekeeper", "node-1"));
  const room = keeper();
  const logged: string[] = [];
  const reason = "alasio/safekeeper waits for room on node-1, lacking 500m of CPU: no free pool pod, no frozen session, no component that can move";
  const done = await runRound(room.round, layer, logged);
  assert.deepEqual(state.removed, []);
  assert.deepEqual([...done.entries()], [["alasio/safekeeper", { waits: reason }]]);
  assert.deepEqual(logged, [reason]);
  const event = state.events.get("safekeeper.waits-for-room");
  assert.equal(event?.reason, WAITS_FOR_ROOM_REASON);
  assert.equal(event?.type, "Warning");
  assert.equal(event?.message, reason);
  // Said again in no log, nor event, while the reason holds.
  await runRound(room.round, layer, logged);
  assert.deepEqual(logged, [reason]);
  assert.equal(state.events.get("safekeeper.waits-for-room")?.count, 1);
  // What alasio status says of it: the pod's own last event, not one of a pod of its name before it, nor of a pod scheduled since.
  assert.deepEqual(describeRoomWaits(state.pods, [...state.events.values()]), [reason]);
  const before = { ...event, involvedObject: { ...event?.involvedObject, uid: "uid-before" }, message: "an old wait" } as CoreV1Event;
  assert.deepEqual(describeRoomWaits(state.pods, [...state.events.values(), before]), [reason]);
  const scheduled = state.pods.map((pod) => (pod.metadata?.name === "safekeeper" ? { ...pod, spec: { ...pod.spec, nodeName: "node-1" } as V1PodSpec, status: { phase: "Running" } } : pod));
  assert.deepEqual(describeRoomWaits(scheduled, [...state.events.values()]), []);
});

test("a round leaves a platform's pod its claims hold to no node, and a pod of no platform's class, alone", async () => {
  const loose = waiting("loose", 500);
  const turn = { ...waiting("turn", 500), spec: { ...waiting("turn", 500).spec, priorityClassName: TURN } } as V1Pod;
  const pods = [component("grafana", "node-1", 1000), freePod("free", "node-1", 0), loose, turn];
  const { state, layer } = fakeKube([nodeOf("node-1", 1000), nodeOf("node-2", 4000)], pods, [...claimOn("loose", null), ...claimOn("turn", "node-1")]);
  const logged: string[] = [];
  const done = await runRound(keeper().round, layer, logged);
  assert.equal(done.size, 0);
  assert.deepEqual(state.removed, []);
  assert.deepEqual(logged, []);
});
