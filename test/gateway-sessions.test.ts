import assert from "node:assert/strict";
import { randomBytes } from "node:crypto";
import { lookup } from "node:dns/promises";
import { once } from "node:events";
import { createServer } from "node:http";
import type { AddressInfo } from "node:net";
import { afterEach, before, test } from "node:test";

import { type V1Deployment, type V1Node, type V1Pod, type V1PodSpec, type V1PodTemplateSpec } from "@kubernetes/client-node";
import { Array as Arr, Clock, Deferred, Effect, Exit, Fiber, Layer, Logger, Schedule, Scope } from "effect";
import { TestClock } from "effect/testing";

import { coreApi } from "./support/core-api.ts";
import { added, collected } from "./support/metrics.ts";
import { childrenOf, ended, endedLater, endedSpan } from "./support/spans.ts";
import { Binder } from "../src/binder/binder.ts";
import { activeAt, type BindingLease, markReclaimed, markReleasing, markTier, readLease, reconcile, releaseLease, takeLease, TIER_ANNOTATION, touchLease } from "../src/binder/bindings.ts";
import { makeFreezes } from "../src/binder/freezes.ts";
import { freeLabels, KEY_ANNOTATION, leaseName, type Pool } from "../src/binder/names.ts";
import { verifyToken } from "../src/binder/tokens.ts";
import type { Environments, SessionsEnvironment } from "../src/gateway/environments.ts";
import { RELEASES } from "../src/gateway/releases.ts";
import { ATTACH_DURATION, DETACH_DURATION, FREEZES, makeSessions, type SessionsOptions, STATUS_POLL } from "../src/gateway/sessions.ts";
import { TIER_DECISIONS, TRIGGER_BYTES } from "../src/gateway/tiers.ts";
import { makeStandbys, STANDBY_MEMORY_BYTES, type Standbys } from "../src/gateway/standbys.ts";
import { KubeApiError, KubeClient } from "../src/kube/client.ts";
import type { CheckpointRequest, Manifest } from "../src/node-agent/agent.ts";
import type { Released } from "../src/node-agent/workspaces.ts";
import { DEFER_FOR_MS, SNAPSHOT_NOT_AS_TAKEN } from "../src/gateway/snapshots.ts";
import { type AttachRequest, type MemoryBudget, NodeAgentError, type NodeAgents } from "../src/sandbox/node-agents.ts";
import { sessionKey } from "../src/sandbox/names.ts";
import { currentTraceparent, TracingLayer } from "../src/telemetry/index.ts";
import { startKubeApiServer } from "./support/kube-apiserver.ts";
import { eventually } from "./support/wait.ts";

// The gateway's session workspaces on a real API server, each pool's pods at the loopback's
// address, where a stand-in for bayma answers /status as the test says, and the node
// agents a stand-in recording what they are asked.

const bindingKey = randomBytes(32);

const withKube = <A, E>(use: (kube: KubeClient["Service"]) => Effect.Effect<A, E>): Effect.Effect<A, E, KubeClient> => Effect.flatMap(KubeClient, use);

const run = <A, E>(effect: Effect.Effect<A, E, KubeClient>): Promise<A> => Effect.runPromise(Effect.provide(effect, Layer.fresh(KubeClient.layer)));

/**
 * The Node `name`, Ready, as its kubelet says it is, its not-ready taint off, which the API server gives a Node it admits
 * and the node lifecycle controller takes off once it is Ready.
 */
async function readyNode(name: string): Promise<void> {
  await coreApi().createNode({ body: { apiVersion: "v1", kind: "Node", metadata: { name } } });
  const node = await coreApi().replaceNode({ name, body: { ...(await coreApi().readNode({ name })), spec: { taints: [] } } });
  await coreApi().replaceNodeStatus({ name, body: { ...node, status: { conditions: [{ type: "Ready", status: "True", reason: "KubeletReady", message: "" }] } } });
}

before(async () => {
  process.env["KUBECONFIG"] = (await startKubeApiServer()).kubeconfig;
  // The RuntimeClass gVisor pods name, as the API server admits no pod of one there is not.
  await run(withKube((kube) => kube.create({ apiVersion: "node.k8s.io/v1", kind: "RuntimeClass", metadata: { name: "gvisor" }, handler: "runsc" } as never)));
  // The node the pools' pods run on, Ready, as a node standbys are kept on is.
  await readyNode("node-a");
});

let namespaces = 0;

/** A pool pod's bayma, as its template runs it, with the state directory its hook is told. */
const BAYMA_SPEC = {
  containers: [{
    name: "bayma",
    image: "agent",
    command: ["/usr/bin/tini", "-s", "--", "node", "--no-memory-reducer", "--expose-gc", "/opt/bayma/bayma.js"],
    args: ["mcp-http", "--state-dir", "/attach/ws/home/.bayma"],
    env: [{ name: "POD_NAME", valueFrom: { fieldRef: { fieldPath: "metadata.name" } } }],
    // Its own directory on its node, as a pool's template mounts it.
    volumeMounts: [{ name: "attach", mountPath: "/attach", subPathExpr: "$(POD_NAME)", mountPropagation: "HostToContainer" }],
  }],
  volumes: [{ name: "attach", hostPath: { path: "/var/lib/alasio/attach", type: "DirectoryOrCreate" } }],
};

/** A stand-in for bayma's /status, answering what `status` says now, its state generation 1 where it says none, and the bearers it was asked with. */
async function bayma(): Promise<{ port: number; status: { execsRunning: number; execsQueued: number; idleSinceMs: number | null }; asked: string[]; close: () => void }> {
  const asked: string[] = [];
  const stand = { status: { execsRunning: 0, execsQueued: 0, idleSinceMs: 0 as number | null } };
  const server = createServer((incoming, outgoing) => {
    asked.push(String(incoming.headers.authorization));
    // Its state generation, as bayma's of 0.14 says it, unless the test says another.
    outgoing.writeHead(200, { "content-type": "application/json" }).end(JSON.stringify({ generation: 1, ...stand.status }));
  });
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  return { port: (server.address() as AddressInfo).port, get status() { return stand.status; }, set status(value) { stand.status = value; }, asked, close: () => server.close() };
}

/**
 * Node agents that record what they are asked, in order; a checkpoint does what `checkpoint`
 * says to the pod it saves: ends it saved, fails ending it, or fails leaving it running.
 */
function agents(checkpoint: "saves" | "fails, ending it" | "fails" | "outlasts alasio's wait" | "is deferred" | "is aborted" | "unsaveable" = "saves"): { agents: NodeAgents; attached: (AttachRequest & { node: string })[]; detached: string[]; asked: string[]; saved: CheckpointRequest[] } {
  const attached: (AttachRequest & { node: string })[] = [];
  const detached: string[] = [];
  const asked: string[] = [];
  const saved: CheckpointRequest[] = [];
  const unused = () => Effect.die("not asked");
  const end = (request: CheckpointRequest) =>
    run(withKube((kube) => kube.patchPodStatus(request.namespace, request.pod, { status: { containerStatuses: [{ name: "bayma", image: "agent", imageID: "", ready: false, restartCount: 0, containerID: `containerd://${request.containerId}`, state: { terminated: { exitCode: 0 } } }] } })));
  return {
    attached,
    detached,
    asked,
    saved,
    agents: {
      nodes: Effect.succeed(["node-a"]),
      releaseNodes: Effect.succeed({ nodes: ["node-a"], others: [], unready: [], unseen: 0 }),
      // No workspace of theirs has a snapshot to restore, nor a record of a release, unless a test gives it one.
      current: () => Effect.succeed(null),
      released: () => Effect.succeed(null),
      // No save of theirs runs, unless a test says otherwise.
      saved: () => Effect.void,
      // What is attached on its node is reachable, unless a test says otherwise.
      attachments: () => Effect.succeed([]),
      // What of a workspace's snapshots is forgotten, in the bucket and in a node's cache.
      forget: (ref) => Effect.sync(() => void asked.push(`forget ${ref.environment}/${ref.workspace}`)),
      discard: (node, ref, keep) => Effect.sync(() => (asked.push(`discard ${node} ${ref.environment}/${ref.workspace} keeping ${keep.join(",") || "none"}`), true)),
      prepare: unused, copy: unused, resume: unused, holdings: unused, workspaces: unused,
      // What its node holds: no release's images, nor any workspace's, unless a test says otherwise.
      held: (node) => Effect.succeed({ node, releases: [], cached: [] }), spend: unused, collect: unused, abandon: unused, restoreStandby: unused,
      // Each node's memory budget for what is held ahead has room, unless a test says otherwise.
      memoryBudget: () => Effect.succeed({ budgetBytes: 4 * 1024 ** 3, budgetedBytes: 0 }),
      // Each node's memory has room to spare, unless a test says otherwise.
      availableMemory: () => Effect.succeed(8 * 1024 ** 3),
      // And what it holds: room to spare, unless a test says otherwise.
      memory: () => Effect.succeed({ availableBytes: 8 * 1024 ** 3, budgetBytes: 4 * 1024 ** 3, budgetedBytes: 0, sandboxes: [] }),
      // The guard of each node's memory did nothing of its sandboxes, unless a test says otherwise.
      guarded: () => Effect.succeed([]),
      // bayma's state generation, that of every snapshot taken live here unless a test says another.
      readFile: () => Effect.succeed(new TextEncoder().encode(JSON.stringify({ schemaVersion: 1, generation: 1 }))),
      writeFile: unused, createWorkspace: unused, cloneWorkspace: unused, removeWorkspace: unused, listWorkspaces: unused, listEnvironments: unused(), quota: unused, sync: unused, bindFree: unused,
      // A sandbox frozen and thawed by its node's agent.
      freeze: (node, namespace, pod) => Effect.sync(() => void asked.push(`freeze ${node} ${namespace}/${pod}`)),
      thaw: (node, namespace, pod) => Effect.sync(() => void asked.push(`thaw ${node} ${namespace}/${pod}`)),
      abortRelease: (node, request) => Effect.sync(() => (asked.push(`abort ${node} ${request.pod}`), true)),
      // And a 512 MiB sandbox's memory moved to its node's swap.
      reclaim: (node, namespace, pod) => Effect.sync(() => (asked.push(`reclaim ${node} ${namespace}/${pod}`), { outcome: "reclaimed" as const, requestedBytes: 512 * 1024 ** 2, movedBytes: 512 * 1024 ** 2 })),
      checkpoint: (node, request) =>
        Effect.gen(function*() {
          asked.push(`checkpoint ${node} ${request.pod}${request.live ? " live" : ""}`);
          saved.push(request);
          // Taken live, its sandbox runs on, at bayma's generation 1, in the store.
          if (request.live) return { snapshot: "s-live", release: "r1", durability: "store", live: { stateDir: request.live.stateDir, generation: 1, running: [] } } as unknown as Manifest;
          if (checkpoint === "unsaveable") return yield* new NodeAgentError({ node, call: "snapshot", status: 410, reason: "its restore from the bucket failed to read some of its pages" });
          // A save that waits for pages its sandbox's restore cannot read, its store away, which runsc goes on with, the sandbox in it.
          if (checkpoint === "outlasts alasio's wait") return yield* new NodeAgentError({ node, call: "snapshot", reason: "it had not ended within 900 seconds" });
          // A save whose wait for pages its sandbox's restore has not loaded yet expired: what runsc wrote is unstaged, and the sandbox runs on.
          // A copy-on-write release that a bind of its session aborted: its sandbox runs on.
          if (checkpoint === "is aborted") {
            return yield* new NodeAgentError({ node, call: "snapshot", status: 424, reason: "the release of main/fs-abc123 was aborted, and its sandbox runs on: its image committed as the snapshot s-2, as a live save's" });
          }
          if (checkpoint === "is deferred") {
            return yield* new NodeAgentError({ node, call: "snapshot", status: 503, retryAfter: "5", reason: "the save of main/fs-abc123 is deferred, the pages it saves still loading from the bucket past its wait: checkpoint failed: save waited 5m0s for 45056 bytes of pages still loading: the save's load wait expired; its snapshot is kept, and its sandbox runs on" });
          }
          if (checkpoint !== "fails") yield* Effect.promise(() => end(request));
          if (checkpoint !== "saves") return yield* new NodeAgentError({ node, call: "snapshot", status: 500, reason: "runsc checkpoint failed" });
          return { snapshot: "s-1" } as unknown as Manifest;
        }),
      attach: (node, request) => Effect.sync(() => void attached.push({ node, ...request })),
      setReleased: (ref, into) => Effect.sync(() => void asked.push(`record ${ref.environment}/${ref.workspace} released into ${into?.snapshot ?? "none"}${into?.memoryLimit === undefined ? "" : `, out of ${into.memoryLimit}`}`)),
      // Its bayma, told to go on with its stop, ends.
      stop: (node, request) =>
        Effect.sync(() => void asked.push(`stop ${node} ${request.pod} ${request.hook.join(" ")}`)).pipe(
          Effect.andThen(Effect.promise(() => end({ namespace: request.namespace, pod: request.pod, containerId: request.containerId } as CheckpointRequest))),
        ),
      detach: (node, namespace, pod, containerIds) =>
        Effect.sync(() => {
          asked.push(`detach ${node} ${namespace}/${pod}`);
          detached.push(`${node} ${pod} ${containerIds.join(",")}`);
        }),
    },
  };
}

/** An environment of the test's own, its pools' namespace, with `count` free pods of the `none` pool on `node`, node-a unless given, serving at the loopback, their bayma limited to `memoryLimit` where given. */
async function environment(count: number, { gvisor = false, holdsStop = false, stopWaitSeconds = 60, memoryLimit = undefined as string | undefined, node = "node-a" } = {}): Promise<SessionsEnvironment & { none: Pool; template: V1PodTemplateSpec }> {
  const namespace = `sessions-${(namespaces += 1)}`;
  const none: Pool = { name: "sandboxes-none", namespace };
  let template: V1PodTemplateSpec = {};
  await run(withKube((kube) =>
    Effect.gen(function*() {
      yield* kube.create({ apiVersion: "v1", kind: "Namespace", metadata: { name: namespace } });
      // The pool's template, as its snapshots record it.
      // Its bayma holding its stop for a save, where it is told to, for `stopWaitSeconds`, as a pool's of snapshotted sessions
      // does, its grace that and its bayma's own stop's 30 s.
      const held = holdsStop
        ? {
          terminationGracePeriodSeconds: stopWaitSeconds + 30,
          volumes: BAYMA_SPEC.volumes,
          containers: BAYMA_SPEC.containers.map((container) => ({ ...container, args: [...container.args, "--stop-wait-ms", String(stopWaitSeconds * 1000)] })),
        }
        : BAYMA_SPEC;
      const spec = memoryLimit === undefined ? held : { ...held, containers: held.containers.map((container) => ({ ...container, resources: { limits: { memory: memoryLimit } } })) };
      template = { metadata: { labels: { ...freeLabels(none) }, annotations: { "alasio.dev/session-template": "t-current" } }, spec: { ...spec, ...(gvisor ? { runtimeClassName: "gvisor" } : {}) } };
      yield* kube.create<V1Deployment>({ apiVersion: "apps/v1", kind: "Deployment", metadata: { name: none.name, namespace }, spec: { replicas: 0, selector: { matchLabels: { ...freeLabels(none) } }, template } });
      for (let n = 0; n < count; n += 1) {
        const name = `none-${n}`;
        yield* kube.create<V1Pod>({ apiVersion: "v1", kind: "Pod", metadata: { name, namespace, labels: { ...freeLabels(none) }, annotations: { ...template.metadata?.annotations } }, spec: { nodeName: node, ...template.spec } as V1PodSpec });
        yield* kube.patchPodStatus(namespace, name, {
          status: { phase: "Running", podIP: "127.0.0.1", conditions: [{ type: "Ready", status: "True" }], containerStatuses: [{ name: "bayma", image: "agent", imageID: "", ready: true, restartCount: 0, containerID: `containerd://c-${n}`, state: { running: {} } }] },
        });
      }
    })
  ));
  return { name: `env-${namespaces}`, namespace, parent: null, none, template };
}

/** The environments `list`, as found: those alone. */
const found = (list: readonly SessionsEnvironment[]): Environments => ({
  current: Effect.succeed(list),
  named: (name) => Effect.succeed(list.find((each) => each.name === name) ?? null),
  ofNamespace: (namespace) => Effect.succeed(list.find((each) => each.namespace === namespace) ?? null),
});

/** How many of `namespace`'s bindings, of any of its pools, the gateway has counted released for `reason`, since the test process started. */
const releasedFor = async (namespace: string, reason: string): Promise<number> =>
  (await collected(RELEASES))
    .filter(({ attributes }) => {
      const of = new Set(attributes.split(","));
      return of.has(`k8s.namespace.name=${namespace}`) && of.has(`alasio.gateway.release.reason=${reason}`);
    })
    .reduce((sum, { value }) => sum + value, 0);

/**
 * Waits until the gateway has counted one more of `namespace`'s bindings released for `reason` than `before`, within ten
 * seconds: a release is counted once it is through, which lets its binding go first.
 */
const countedReleased = async (namespace: string, reason: string, before: number): Promise<void> => {
  for (const deadline = Date.now() + 10_000; (await releasedFor(namespace, reason)) === before; await new Promise((resolve) => setTimeout(resolve, 50))) {
    assert.ok(Date.now() < deadline, `no release for ${reason} was counted`);
  }
  assert.equal(await releasedFor(namespace, reason), before + 1);
};

/**
 * `key`'s binding's Lease in `pool` once `done` holds of it, as what comes after a release runs
 * on once the release is through: within ten seconds, `what` said where it does not.
 */
const leaseOnce = async (pool: Pool, key: string, done: (lease: BindingLease | null) => boolean, what: string): Promise<BindingLease | null> => {
  for (const deadline = Date.now() + 10_000;; await new Promise((resolve) => setTimeout(resolve, 50))) {
    const lease = await run(readLease(pool, key));
    if (done(lease)) return lease;
    assert.ok(Date.now() < deadline, what);
  }
};
/** Once `key`'s binding in `pool` is let go. */
const letGo = (pool: Pool, key: string) => leaseOnce(pool, key, (lease) => lease === null, `${key}'s binding was not let go`);
/** `key`'s binding in `pool`, kept once its release's end failed, marked releasing no more. */
const keptAfter = (pool: Pool, key: string) => leaseOnce(pool, key, (lease) => lease?.metadata?.annotations?.["alasio.dev/releasing"] === undefined, `${key}'s binding stayed marked releasing`);

/** The gateway's sessions' options, of the environment `env`, main, whose sessions are snapshotted under the release `r1`, onto its pool's template. */
const options = (env: SessionsEnvironment & { template?: V1PodTemplateSpec }, podPort: number): SessionsOptions => ({
  environments: found([env]),
  mainNamespace: env.namespace,
  snapshots: {
    liveEverySeconds: 600,
    releases: [{ release: "r1", runtimeClassName: "gvisor-r1", gofer: { transport: "socket", pagesRetry: true }, standby: true }],
    templates: { none: { current: { ...env.template }, previous: null }, full: { current: { ...env.template }, previous: null } },
  },
  pools: { none: "sandboxes-none", full: "sandboxes-full" },
  releaseAfterMs: 60_000,
  // Each bound pod's bayma asked how it stands at each look, as the tests look when they will, but where a test says otherwise.
  statusPoll: { firstMs: 0, mostMs: 0 },
  podPort,
  quotaBytes: 2 * 1024 ** 3,
  bindingKey,
});

/** The scopes of the sessions the running test made, each closed as the test ends. */
const sessionScopes: Scope.Closeable[] = [];

afterEach(() => Effect.runPromise(Effect.forEach(sessionScopes.splice(0), (scope) => Scope.close(scope, Exit.void), { discard: true })));

/**
 * The gateway's sessions of `opts`, on `nodeAgents`, and its Binder, on clients of their own, what the sessions run in the
 * background running until the test ends, their KubeClient as `kubeOf` makes it of the API server's.
 */
const sessionsOf = (opts: SessionsOptions, nodeAgents: NodeAgents, kubeOf: (kube: KubeClient["Service"]) => KubeClient["Service"] = (kube) => kube) =>
  Effect.runPromise(Effect.provide(Effect.gen(function*() {
    const binder = yield* Binder;
    const scope = yield* Scope.make();
    sessionScopes.push(scope);
    return { binder, sessions: yield* makeSessions(opts, nodeAgents, binder).pipe(Scope.provide(scope), Effect.updateService(KubeClient, kubeOf)) };
  }), Layer.provideMerge(Binder.layer({ waitMs: 5_000 }), Layer.fresh(KubeClient.layer))));

test("a session's workspace is placed in its environment's pool of its internet, and readied by its node's agent attaching it with its binding's token", async () => {
  const env = await environment(1);
  const recorded = agents();
  const telemetry = { host: "localhost", port: 4318, env: { OTEL_TRACES_EXPORTER: "otlp" } };
  const { binder, sessions } = await sessionsOf({ ...options(env, 7290), telemetry }, recorded.agents);
  const key = sessionKey("fs-abc123");
  for (const [said, why] of [
    [{ environment: env.name, mode: "none" }, null],
    [{ environment: "elsewhere", mode: "none" }, "there is no environment elsewhere of sessions"],
    [{ environment: env.name, mode: "some" }, "a session's internet is none or full, not some"],
  ] as const) {
    const placed = await Effect.runPromise(Effect.result(sessions.place(key, said)));
    assert.equal(placed._tag === "Failure" ? placed.failure.message : null, why);
  }
  assert.equal((await Effect.runPromise(Effect.flip(sessions.place("folder:claude:conversation", { environment: env.name, mode: "none" })))).message, "folder:claude:conversation is no session workspace's");
  const placement = await Effect.runPromise(sessions.place(key, { environment: env.name, mode: "none" }));
  assert.deepEqual(placement.pool, env.none);
  const bound = await Effect.runPromise(binder.bind(placement.pool, key, placement));
  const [attach] = recorded.attached;
  assert.deepEqual([attach?.node, attach?.environment, attach?.workspace, attach?.pod], ["node-a", env.namespace, "fs-abc123", bound.pod]);
  assert.deepEqual(verifyToken(bindingKey, attach?.token ?? "", Date.now()), { key, binding: bound.binding, namespace: env.namespace });
  // Its bayma exports to the receiver by its address, as a session with no internet resolves no name.
  assert.deepEqual(attach?.env, { OTEL_TRACES_EXPORTER: "otlp", OTEL_EXPORTER_OTLP_ENDPOINT: `http://${(await lookup("localhost")).address}:4318` });
});

test("a pod whose readying failed, its workspace not attached, is detached once its binder deleted it and its containers stopped, its directory on its node with it", async () => {
  const env = await environment(2);
  const recorded = agents();
  let fails = true;
  const failing: NodeAgents = {
    ...recorded.agents,
    attach: (node, request) => (fails ? ((fails = false), Effect.fail(new NodeAgentError({ node, call: "attach", status: 503, reason: "workspace storage is not mounted" }))) : recorded.agents.attach(node, request)),
  };
  const { binder, sessions } = await sessionsOf(options(env, 7290), failing);
  const key = sessionKey("fs-unready");
  const placement = await Effect.runPromise(sessions.place(key, { environment: env.name, mode: "none" }));
  const failed = await Effect.runPromise(Effect.result(binder.bind(placement.pool, key, placement)));
  assert.equal(failed._tag, "Failure");
  // Deleted by its binder, it ends, as kubelet would end it.
  const [name] = ((await run(withKube((kube) => kube.list("v1", "Pod", env.namespace, "")))) as V1Pod[]).filter(({ metadata }) => metadata?.deletionTimestamp).map(({ metadata }) => metadata?.name ?? "");
  assert.ok(name, "no pod was deleted");
  await run(withKube((kube) => kube.patchPodStatus(env.namespace, name, { status: { containerStatuses: [{ name: "bayma", image: "agent", imageID: "", ready: false, restartCount: 0, containerID: "containerd://c-x", state: { terminated: { exitCode: 0 } } }] } })));
  for (const deadline = Date.now() + 10_000; !recorded.asked.includes(`detach node-a ${env.namespace}/${name}`); await new Promise((resolve) => setTimeout(resolve, 100))) assert.ok(Date.now() < deadline, recorded.asked.join("\n"));
});

test("a pod whose readying failed is waited for to stop, before its workspace is detached, for as long as its grace is, past its deletion's end no more", async () => {
  // A grace of 150 s, as a stopWait of 120 s gives one.
  const env = await environment(4, { holdsStop: true, stopWaitSeconds: 120 });
  const recorded = agents();
  let failures = 2;
  const failing: NodeAgents = {
    ...recorded.agents,
    attach: (node, request) => (failures > 0 ? ((failures -= 1), Effect.fail(new NodeAgentError({ node, call: "attach", status: 503, reason: "workspace storage is not mounted" }))) : recorded.agents.attach(node, request)),
  };
  const { binder, sessions } = await sessionsOf(options(env, 7290), failing);
  const key = sessionKey("fs-graceful");
  const placement = await Effect.runPromise(sessions.place(key, { environment: env.name, mode: "none" }));
  /** A while of the test's own, as the gateway's fibers run, whose clock is the test's. */
  const meanwhile = (ms = 200) => Effect.promise(() => new Promise((resolve) => setTimeout(resolve, ms)));
  /** The pods of the environment being deleted. */
  const deleting = Effect.promise(async () => ((await run(withKube((kube) => kube.list("v1", "Pod", env.namespace, "")))) as V1Pod[]).filter(({ metadata }) => metadata?.deletionTimestamp));
  /** Binds the key, its readying failing, and gives the pod its binder deleted, whose deletion's grace is its own. */
  const failedBind = Effect.gen(function*() {
    const before = new Set((yield* deleting).map(({ metadata }) => metadata?.name));
    assert.equal((yield* Effect.result(binder.bind(placement.pool, key, placement)))._tag, "Failure");
    const pod = (yield* deleting).find(({ metadata }) => !before.has(metadata?.name));
    assert.equal(pod?.metadata?.deletionGracePeriodSeconds, 150);
    return pod;
  });
  /** Ends `name`'s containers, as kubelet says it once its deletion ended them. */
  const ended = (name: string) =>
    Effect.promise(() => run(withKube((kube) => kube.patchPodStatus(env.namespace, name, { status: { containerStatuses: [{ name: "bayma", image: "agent", imageID: "", ready: false, restartCount: 0, containerID: "containerd://c-x", state: { terminated: { exitCode: 0 } } }] } }))));
  const detachedOf = (name: string) => recorded.asked.includes(`detach node-a ${env.namespace}/${name}`);
  await Effect.runPromise(Effect.gen(function*() {
    yield* TestClock.setTime(Date.now());
    // Its containers stop 125 s after its deletion, within its grace: its workspace detached then.
    const graceful = (yield* failedBind)?.metadata?.name ?? "";
    yield* meanwhile();
    yield* TestClock.adjust(125_000);
    yield* meanwhile();
    assert.ok(!detachedOf(graceful), recorded.asked.join("\n"));
    yield* ended(graceful);
    for (const deadline = Date.now() + 10_000; !detachedOf(graceful); yield* meanwhile(100)) {
      assert.ok(Date.now() < deadline, recorded.asked.join("\n"));
      yield* TestClock.adjust(500);
    }
    // Its containers not stopped 30 s past its deletion's end: waited for no more, its workspace not detached.
    const stuckPod = yield* failedBind;
    const stuck = stuckPod?.metadata?.name ?? "";
    const deletion = new Date(stuckPod?.metadata?.deletionTimestamp ?? 0).getTime();
    yield* meanwhile();
    yield* TestClock.setTime(deletion + 31_000);
    yield* meanwhile();
    yield* ended(stuck);
    for (let looks = 0; looks < 10; looks += 1) {
      yield* TestClock.adjust(500);
      yield* meanwhile(100);
    }
    assert.ok(!detachedOf(stuck), recorded.asked.join("\n"));
  }).pipe(Effect.provide(TestClock.layer())));
});

test("a bound pod whose bayma runs an exec is kept, and its bayma asked again only once its poll comes round, with its binding's token", async () => {
  const env = await environment(2);
  const stand = await bayma();
  const recorded = agents();
  try {
    const { binder, sessions } = await sessionsOf(options(env, stand.port), recorded.agents);
    const key = sessionKey("fs-abc123");
    const placement = await Effect.runPromise(sessions.place(key, { environment: env.name, mode: "none" }));
    const bound = await Effect.runPromise(binder.bind(placement.pool, key, placement));
    // Its bayma busy: not released, and asked no more until its poll comes round.
    stand.status = { execsRunning: 1, execsQueued: 0, idleSinceMs: null };
    assert.deepEqual(await Effect.runPromise(Effect.provide(sessions.sweep, Layer.fresh(KubeClient.layer))), []);
    assert.deepEqual(await Effect.runPromise(Effect.provide(sessions.sweep, Layer.fresh(KubeClient.layer))), []);
    assert.equal(stand.asked.length, 1);
    assert.deepEqual(verifyToken(bindingKey, stand.asked[0]?.slice("Bearer ".length) ?? "", Date.now()), { key, binding: bound.binding, namespace: env.namespace });
    assert.ok(await run(readLease(env.none, key)));
  } finally {
    stand.close();
  }
});

test("a bound pod whose bayma is idle is kept while a request of it came within the wait, and once none did, released: under a runtime that saves nothing, its pod's deletion ends it, its workspace detached once its containers stopped, then its binding gone", async () => {
  const env = await environment(1);
  const stand = await bayma();
  const recorded = agents();
  try {
    const { binder, sessions } = await sessionsOf({ ...options(env, stand.port), releaseAfterMs: 2_000, idlePollMs: 500 }, recorded.agents);
    const key = sessionKey("fs-abc123");
    const placement = await Effect.runPromise(sessions.place(key, { environment: env.name, mode: "none" }));
    const bound = await Effect.runPromise(binder.bind(placement.pool, key, placement));
    stand.status = { execsRunning: 0, execsQueued: 0, idleSinceMs: Date.now() - 600_000 };
    await run(touchLease(env.none, key, Date.now()));
    assert.deepEqual(await Effect.runPromise(Effect.provide(sessions.sweep, Layer.fresh(KubeClient.layer))), []);
    // Its wait past its last request, as kubelet stops its containers once its deletion is asked.
    await new Promise((resolve) => setTimeout(resolve, 2_100));
    const stopping = (async () => {
      for (;;) {
        const pod = await run(withKube((kube) => kube.read("v1", "Pod", env.namespace, bound.pod))) as V1Pod | null;
        if (pod?.metadata?.deletionTimestamp) {
          await run(withKube((kube) => kube.patchPodStatus(env.namespace, bound.pod, { status: { containerStatuses: [{ name: "bayma", image: "agent", imageID: "", ready: false, restartCount: 0, containerID: "containerd://c-0", state: { terminated: { exitCode: 143 } } }] } })));
          return;
        }
        await new Promise((resolve) => setTimeout(resolve, 100));
      }
    })();
    let released: readonly string[] = [];
    const counted = await added(RELEASES, async () => (released = await Effect.runPromise(Effect.provide(sessions.sweep, Layer.fresh(KubeClient.layer)))));
    await stopping;
    assert.deepEqual(released, [key]);
    assert.deepEqual(counted, { [`alasio.binder.pool=${placement.pool.name},k8s.namespace.name=${env.namespace},alasio.gateway.release.reason=idle`]: 1 });
    await letGo(env.none, key);
    assert.deepEqual(recorded.detached, [`node-a ${bound.pod} c-0`]);
  } finally {
    stand.close();
  }
});

test("a bound gVisor pod idle for its wait is saved whole by its node's agent first, which ends it, then detached, then deleted with its binding, its save not said to be of a pod that ends", async () => {
  const env = await environment(1, { gvisor: true });
  const stand = await bayma();
  const recorded = agents();
  try {
    const { binder, sessions } = await sessionsOf({ ...options(env, stand.port), releaseAfterMs: 0 }, recorded.agents);
    const key = sessionKey("fs-abc123");
    const placement = await Effect.runPromise(sessions.place(key, { environment: env.name, mode: "none" }));
    const bound = await Effect.runPromise(binder.bind(placement.pool, key, placement));
    stand.status = { execsRunning: 0, execsQueued: 0, idleSinceMs: Date.now() - 600_000 };
    assert.deepEqual(await Effect.runPromise(sessions.sweep), [key]);
    await letGo(env.none, key);
    // Its release recorded with the workspace, for its next bind, before its workspace is detached.
    assert.deepEqual(recorded.asked, [`checkpoint node-a ${bound.pod}`, `record ${env.namespace}/fs-abc123 released into s-1`, `detach node-a ${env.namespace}/${bound.pod}`]);
    const [saved] = recorded.saved;
    assert.deepEqual([saved?.environment, saved?.workspace, saved?.namespace, saved?.containerId], [env.namespace, "fs-abc123", env.namespace, "c-0"]);
    assert.deepEqual(saved?.hook, ["node", "--no-memory-reducer", "--expose-gc", "/opt/bayma/bayma.js", "sandbox-hook", "--state-dir", "/attach/ws/home/.bayma"]);
    assert.equal((saved?.podTemplate as { spec?: { runtimeClassName?: string } }).spec?.runtimeClassName, "gvisor");
    assert.equal(saved?.ending, undefined);
  } finally {
    stand.close();
  }
});

test("the front's connections kept to a bound pod are let go before its release's save is asked, as bayma ends its idle ones as it is saved", async () => {
  const env = await environment(1, { gvisor: true });
  const stand = await bayma();
  const recorded = agents();
  try {
    const beforeSave = (namespace: string, pod: string) => void recorded.asked.push(`let go ${namespace}/${pod}`);
    const { binder, sessions } = await sessionsOf({ ...options(env, stand.port), releaseAfterMs: 0, beforeSave }, recorded.agents);
    const key = sessionKey("fs-abc123");
    const placement = await Effect.runPromise(sessions.place(key, { environment: env.name, mode: "none" }));
    const bound = await Effect.runPromise(binder.bind(placement.pool, key, placement));
    stand.status = { execsRunning: 0, execsQueued: 0, idleSinceMs: Date.now() - 600_000 };
    assert.deepEqual(await Effect.runPromise(sessions.sweep), [key]);
    await letGo(env.none, key);
    assert.deepEqual(recorded.asked.slice(0, 2), [`let go ${env.namespace}/${bound.pod}`, `checkpoint node-a ${bound.pod}`]);
  } finally {
    stand.close();
  }
});

/** Has `sessions` look at their bound pods, as the gateway does every few seconds, and waits for the pod `pod` to be saved live as it idles, by `recorded`'s agent of `node`. */
const savedIdle = async (sessions: { readonly live: Effect.Effect<void, unknown> }, recorded: { readonly asked: string[] }, pod: string, node = "node-a"): Promise<void> => {
  await Effect.runPromise(Effect.provide(sessions.live, Layer.fresh(KubeClient.layer)));
  for (const deadline = Date.now() + 5_000; !recorded.asked.includes(`checkpoint ${node} ${pod} live`); await new Promise((resolve) => setTimeout(resolve, 20))) assert.ok(Date.now() < deadline, `${pod} was not saved as it idled`);
  // What it took kept, as the save's answer is.
  await new Promise((resolve) => setTimeout(resolve, 50));
};

test("where idle sessions are frozen, one idle for its wait whose save as it idled holds it is frozen rather than released, its Lease saying so before its node's agent freezes it, its bayma asked nothing while frozen; a bind of it thaws it before it serves; and, frozen past its time, it is released, thawed first so its save runs", async () => {
  const env = await environment(1, { gvisor: true });
  const stand = await bayma();
  const recorded = agents();
  try {
    const freeze = { freezes: makeFreezes(), settleMs: 50, holdMaxMs: 1_500, idleSaveAfterMs: 0 };
    const { binder, sessions } = await sessionsOf({ ...options(env, stand.port), releaseAfterMs: 0, idlePollMs: 100, freeze }, recorded.agents);
    const key = sessionKey("fs-frozen");
    const pause = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));
    const placement = await Effect.runPromise(sessions.place(key, { environment: env.name, mode: "none" }));
    const { heldAt: _heldAt, ...bound } = await Effect.runPromise(binder.bind(placement.pool, key, placement));
    stand.status = { execsRunning: 0, execsQueued: 0, idleSinceMs: Date.now() - 600_000 };
    await savedIdle(sessions, recorded, bound.pod);
    recorded.asked.splice(0);
    const sweep = () => Effect.runPromise(Effect.provide(sessions.sweep, Layer.fresh(KubeClient.layer)));
    const froze = await added(FREEZES, async () => assert.deepEqual(await sweep(), []));
    assert.deepEqual(froze, { "alasio.gateway.freeze.action=frozen": 1 });
    assert.deepEqual(recorded.asked, [`freeze node-a ${env.namespace}/${bound.pod}`]);
    assert.equal((await run(readLease(env.none, key)))?.metadata?.annotations?.[TIER_ANNOTATION], "T1");
    // Frozen, its bayma not asked whether it is idle, nor released before its time frozen.
    const asked = stand.asked.length;
    await pause(150);
    assert.deepEqual(await sweep(), []);
    assert.equal(stand.asked.length, asked);
    // Bound again: thawed before it serves, its Lease running again, then thawed once more.
    assert.deepEqual(await Effect.runPromise(binder.bind(placement.pool, key, placement)), bound);
    assert.deepEqual(recorded.asked.slice(1), [`thaw node-a ${env.namespace}/${bound.pod}`, `thaw node-a ${env.namespace}/${bound.pod}`]);
    assert.equal((await run(readLease(env.none, key)))?.metadata?.annotations?.[TIER_ANNOTATION], "T0");
    // Idle again, as it is next asked: frozen again; then, past its time frozen since its last request, released, thawed
    // before its save.
    await pause(1_600);
    assert.deepEqual(await sweep(), []);
    assert.equal(recorded.asked[3], `freeze node-a ${env.namespace}/${bound.pod}`);
    await pause(150);
    assert.deepEqual(await sweep(), [key]);
    await letGo(env.none, key);
    assert.deepEqual(recorded.asked.slice(4, 6), [`thaw node-a ${env.namespace}/${bound.pod}`, `checkpoint node-a ${bound.pod}`]);
  } finally {
    stand.close();
  }
});

test("an idle session not saved as it idled, or of a gateway that freezes none, is released as today, never frozen; and one its node's agent cannot freeze is released so too, running", async () => {
  const env = await environment(3, { gvisor: true });
  const stand = await bayma();
  const recorded = agents();
  try {
    // Of a gateway that saves idle sessions only well past their wait, or saves none, or of one whose save holds it.
    const cases = [
      ["fs-unsaved", { freezes: makeFreezes(), settleMs: 50, idleSaveAfterMs: 3_600_000 }, recorded.agents],
      ["fs-unfrozen", undefined, recorded.agents],
      ["fs-refused", { freezes: makeFreezes(), settleMs: 50, idleSaveAfterMs: 0 }, { ...recorded.agents, freeze: (node: string) => Effect.fail(new NodeAgentError({ node, call: "freeze", status: 409, reason: "its container is paused, not running" })) }],
    ] as const;
    for (const [workspace, freeze, nodeAgents] of cases) {
      const { binder, sessions } = await sessionsOf({ ...options(env, stand.port), releaseAfterMs: 0, ...(freeze ? { freeze } : {}) }, nodeAgents);
      const key = sessionKey(workspace);
      const placement = await Effect.runPromise(sessions.place(key, { environment: env.name, mode: "none" }));
      const bound = await Effect.runPromise(binder.bind(placement.pool, key, placement));
      stand.status = { execsRunning: 0, execsQueued: 0, idleSinceMs: Date.now() - 600_000 };
      await Effect.runPromise(Effect.provide(sessions.live, Layer.fresh(KubeClient.layer)));
      if (workspace === "fs-refused") await savedIdle(sessions, recorded, bound.pod);
      assert.deepEqual(await Effect.runPromise(Effect.provide(sessions.sweep, Layer.fresh(KubeClient.layer))), [key], workspace);
      await letGo(env.none, key);
      assert.ok(recorded.asked.includes(`checkpoint node-a ${bound.pod}`), workspace);
    }
    // None frozen: no freeze asked, and none thawed but by the releases where sessions are frozen, which thaw whatever their Lease
    // says, before their saves, as a freeze counted failed may yet have paused a pod.
    assert.deepEqual(recorded.asked.filter((each) => /^freeze /u.test(each)), []);
    assert.deepEqual(recorded.asked.filter((each) => /^thaw /u.test(each)).length, 2);
  } finally {
    stand.close();
  }
});

test("a gateway that freezes none, of an installation that froze sessions before, thaws one its Lease says is frozen before it saves it to release it, or before its sandbox syncs its files for a fork of it, as its node's agent resumes it, and its next bind marks it running; a running one's release thaws nothing", async () => {
  const env = await environment(4, { gvisor: true });
  const stand = await bayma();
  const recorded = agents();
  try {
    // A fork's sync of a bound sandbox, and its clone, as its node's agent runs them.
    const forking: NodeAgents = {
      ...recorded.agents,
      sync: (node, request) => Effect.sync(() => void recorded.asked.push(`sync ${node} ${request.namespace}/${request.pod}`)),
      cloneWorkspace: (from, to) => Effect.sync(() => void recorded.asked.push(`clone ${from.environment}/${from.workspace} into ${to.environment}/${to.workspace}`)),
    };
    const { binder, sessions } = await sessionsOf({ ...options(env, stand.port), releaseAfterMs: 0 }, forking);
    stand.status = { execsRunning: 0, execsQueued: 0, idleSinceMs: Date.now() - 600_000 };
    const bindOf = async (workspace: string) => {
      const key = sessionKey(workspace);
      const placement = await Effect.runPromise(sessions.place(key, { environment: env.name, mode: "none" }));
      return { key, placement, bound: await Effect.runPromise(binder.bind(placement.pool, key, placement)) };
    };
    // Left frozen by the installation's gateway before, its Lease saying so: released, thawed first, then saved.
    const frozenOne = await bindOf("fs-left-frozen");
    assert.ok(await run(markTier((await run(readLease(env.none, frozenOne.key)))!, "T1")));
    const running = await bindOf("fs-left-running");
    recorded.asked.splice(0);
    assert.deepEqual((await Effect.runPromise(Effect.provide(sessions.sweep, Layer.fresh(KubeClient.layer)))).toSorted(), [frozenOne.key, running.key].toSorted());
    await letGo(env.none, frozenOne.key);
    await letGo(env.none, running.key);
    const thawAt = recorded.asked.indexOf(`thaw node-a ${env.namespace}/${frozenOne.bound.pod}`);
    const saveAt = recorded.asked.indexOf(`checkpoint node-a ${frozenOne.bound.pod}`);
    assert.ok(thawAt >= 0 && saveAt > thawAt, recorded.asked.join("\n"));
    assert.deepEqual(recorded.asked.filter((each) => each.startsWith("thaw ")), [`thaw node-a ${env.namespace}/${frozenOne.bound.pod}`]);
    assert.ok(recorded.asked.includes(`checkpoint node-a ${running.bound.pod}`));
    // Bound again while its Lease says frozen still: thawed, marked running, and thawed again, as no freeze of this replica's left it.
    const again = await bindOf("fs-bound-frozen");
    assert.ok(await run(markTier((await run(readLease(env.none, again.key)))!, "T1")));
    recorded.asked.splice(0);
    await Effect.runPromise(binder.bind(again.placement.pool, again.key, again.placement));
    assert.deepEqual(recorded.asked, [`thaw node-a ${env.namespace}/${again.bound.pod}`, `thaw node-a ${env.namespace}/${again.bound.pod}`]);
    assert.equal((await run(readLease(env.none, again.key)))?.metadata?.annotations?.[TIER_ANNOTATION], "T0");
    // Forked while its Lease says frozen still: thawed before its sandbox syncs its files, its Lease marked running.
    const forked = await bindOf("fs-forked-frozen");
    assert.ok(await run(markTier((await run(readLease(env.none, forked.key)))!, "T1")));
    recorded.asked.splice(0);
    const claims = { key: forked.key, expires: Date.now() + 60_000, options: { environment: env.name, mode: "none" } };
    const answered = await Effect.runPromise(sessions.operate(claims, { method: "POST", path: "/workspace/forks", query: new URLSearchParams(), body: Buffer.from(JSON.stringify({ environment: env.name, workspace: "fs-fork-of-frozen" })) }));
    assert.deepEqual(answered, { status: 204 });
    assert.deepEqual(recorded.asked.filter((each) => /^(thaw|sync) /u.test(each)), [`thaw node-a ${env.namespace}/${forked.bound.pod}`, `sync node-a ${env.namespace}/${forked.bound.pod}`]);
    assert.equal((await run(readLease(env.none, forked.key)))?.metadata?.annotations?.[TIER_ANNOTATION], "T0");
  } finally {
    stand.close();
  }
});

test("where idle sessions are frozen, a bound pod idle for idleSaveAfterMs is saved live as it idles, once: never again while nothing changes, and again once its state generation, or its last exec's end, moves on; none before it has idled for that long", async () => {
  const env = await environment(1, { gvisor: true });
  const stand = await bayma();
  const recorded = agents();
  // Saved at the generation its bayma is at, as its hook catches it; what it moved on from spent.
  const nodeAgents: NodeAgents = {
    ...recorded.agents,
    checkpoint: (node, request) => Effect.map(recorded.agents.checkpoint(node, request), (manifest) => (request.live ? { ...manifest, live: { ...manifest.live!, generation: generation() } } : manifest)),
    spend: (node, _ref, snapshot) => Effect.sync(() => void recorded.asked.push(`spend ${node} ${snapshot}`)),
  };
  const generation = () => (stand.status as { generation?: number }).generation ?? 1;
  try {
    const { binder, sessions } = await sessionsOf({ ...options(env, stand.port), freeze: { freezes: makeFreezes(), idleSaveAfterMs: 60_000 } }, nodeAgents);
    const key = sessionKey("fs-idling");
    const placement = await Effect.runPromise(sessions.place(key, { environment: env.name, mode: "none" }));
    const bound = await Effect.runPromise(binder.bind(placement.pool, key, placement));
    const look = async (times = 1) => {
      for (let n = 0; n < times; n += 1) await Effect.runPromise(Effect.provide(sessions.live, Layer.fresh(KubeClient.layer)));
      await new Promise((resolve) => setTimeout(resolve, 100));
    };
    const saves = () => recorded.asked.filter((asked) => asked === `checkpoint node-a ${bound.pod} live`).length;
    const counted = await added("alasio.sandbox.live_checkpoints", async () => {
      // Idle for less than idleSaveAfterMs, or busy: not saved.
      stand.status = { execsRunning: 0, execsQueued: 0, idleSinceMs: Date.now() - 30_000 };
      await look();
      stand.status = { execsRunning: 0, execsQueued: 1, idleSinceMs: Date.now() - 600_000 };
      await look();
      assert.equal(saves(), 0);
      // Idle long enough: saved once, however often it is looked at while nothing changes.
      const idleSince = Date.now() - 600_000;
      stand.status = { execsRunning: 0, execsQueued: 0, idleSinceMs: idleSince };
      await look(3);
      assert.equal(saves(), 1);
      // Its state moved on, as an exec that changed nothing of its last exec's end would not: what it moved on from spent, and saved again, once.
      stand.status = { execsRunning: 0, execsQueued: 0, idleSinceMs: idleSince, generation: 2 } as typeof stand.status;
      await look(3);
      assert.equal(saves(), 2);
      // Another exec ran and ended since: saved again, once.
      stand.status = { execsRunning: 0, execsQueued: 0, idleSinceMs: Date.now() - 300_000, generation: 2 } as typeof stand.status;
      await look(3);
      assert.equal(saves(), 3);
    });
    assert.deepEqual(counted, { "alasio.sandbox.live_checkpoint.outcome=taken": 3, "alasio.sandbox.live_checkpoint.outcome=spent": 1 });
    assert.equal(recorded.asked.filter((asked) => asked.startsWith("spend ")).length, 1);
  } finally {
    stand.close();
  }
});

test("a freeze waits for the save of its session as it idles: while it runs, the session is neither frozen nor released, and once it is in the store, frozen; one whose save failed, or did not reach the store, is released as today, never frozen", async () => {
  const env = await environment(3, { gvisor: true });
  const stand = await bayma();
  const recorded = agents();
  const held = Effect.runSync(Deferred.make<void>());
  // The idle save of each workspace as it says: held until the test lets it through, failed, or left out of the store.
  const nodeAgents: NodeAgents = {
    ...recorded.agents,
    checkpoint: (node, request) => {
      if (!request.live) return recorded.agents.checkpoint(node, request);
      if (request.workspace === "fs-saving") return Effect.andThen(Deferred.await(held), recorded.agents.checkpoint(node, request));
      if (request.workspace === "fs-failed") return Effect.andThen(Effect.sync(() => void recorded.asked.push(`checkpoint ${node} ${request.pod} live`)), Effect.fail(new NodeAgentError({ node, call: "snapshot", status: 500, reason: "runsc checkpoint failed" })));
      return Effect.map(recorded.agents.checkpoint(node, request), ({ durability: _stored, ...manifest }) => manifest as Manifest);
    },
  };
  try {
    const freeze = { freezes: makeFreezes(), settleMs: 50, idleSaveAfterMs: 0 };
    const { binder, sessions } = await sessionsOf({ ...options(env, stand.port), releaseAfterMs: 0, idlePollMs: 100, freeze }, nodeAgents);
    const sweep = () => Effect.runPromise(Effect.provide(sessions.sweep, Layer.fresh(KubeClient.layer)));
    const boundOf = async (workspace: string) => {
      const key = sessionKey(workspace);
      const placement = await Effect.runPromise(sessions.place(key, { environment: env.name, mode: "none" }));
      return { key, ...(await Effect.runPromise(binder.bind(placement.pool, key, placement))) };
    };
    stand.status = { execsRunning: 0, execsQueued: 0, idleSinceMs: Date.now() - 600_000 };
    // Its save under way: neither frozen nor released, asked again.
    const saving = await boundOf("fs-saving");
    await Effect.runPromise(Effect.provide(sessions.live, Layer.fresh(KubeClient.layer)));
    assert.deepEqual(await sweep(), []);
    assert.deepEqual(recorded.asked.filter((asked) => /^(freeze|checkpoint node-a \S+$)/u.test(asked)), []);
    assert.equal((await run(readLease(env.none, saving.key)))?.metadata?.annotations?.[TIER_ANNOTATION], undefined);
    // Through, in the store: frozen as it is next asked.
    Effect.runSync(Deferred.succeed(held, undefined));
    for (const deadline = Date.now() + 5_000; !recorded.asked.includes(`checkpoint node-a ${saving.pod} live`); await new Promise((resolve) => setTimeout(resolve, 20))) assert.ok(Date.now() < deadline, "its save was not let through");
    await new Promise((resolve) => setTimeout(resolve, 150));
    assert.deepEqual(await sweep(), []);
    assert.deepEqual(recorded.asked.filter((asked) => asked.startsWith("freeze ")), [`freeze node-a ${env.namespace}/${saving.pod}`]);
    // Its save failed, or did not reach the store: released as today, saved by its release.
    for (const workspace of ["fs-failed", "fs-unstored"]) {
      const bound = await boundOf(workspace);
      await savedIdle(sessions, recorded, bound.pod);
      assert.deepEqual(await sweep(), [bound.key], workspace);
      await letGo(env.none, bound.key);
      assert.ok(recorded.asked.includes(`checkpoint node-a ${bound.pod}`), workspace);
    }
    assert.equal(recorded.asked.filter((asked) => asked.startsWith("freeze ")).length, 1);
  } finally {
    Effect.runSync(Deferred.succeed(held, undefined));
    stand.close();
  }
});

test("a session frozen on a node being drained, cordoned first, is thawed, saved and released, counted as drained, rather than kept frozen for its time; and one frozen whose pod is deleted, as a cut-over deletes it, is thawed before its save as its bayma holds its stop", async () => {
  await readyNode("node-d");
  const stand = await bayma();
  const recorded = agents();
  try {
    const freeze = { freezes: makeFreezes(), settleMs: 50, idleSaveAfterMs: 0 };
    const sweep = (sessions: { readonly sweep: Effect.Effect<readonly string[], unknown> }) => Effect.runPromise(Effect.provide(sessions.sweep, Layer.fresh(KubeClient.layer)));
    const drain = (sessions: { readonly drain: Effect.Effect<readonly string[], unknown> }) => Effect.runPromise(Effect.provide(sessions.drain, Layer.fresh(KubeClient.layer)));
    /** A session of `env` bound on `node`, saved as it idled, then frozen: its key and pod. */
    const frozenIn = async (env: Awaited<ReturnType<typeof environment>>, node: string) => {
      const { binder, sessions } = await sessionsOf({ ...options(env, stand.port), releaseAfterMs: 0, idlePollMs: 100, freeze }, recorded.agents);
      const key = sessionKey("fs-drained");
      const placement = await Effect.runPromise(sessions.place(key, { environment: env.name, mode: "none" }));
      const bound = await Effect.runPromise(binder.bind(placement.pool, key, placement));
      stand.status = { execsRunning: 0, execsQueued: 0, idleSinceMs: Date.now() - 600_000 };
      await savedIdle(sessions, recorded, bound.pod, node);
      assert.deepEqual(await sweep(sessions), []);
      assert.equal((await run(readLease(env.none, key)))?.metadata?.annotations?.[TIER_ANNOTATION], "T1");
      recorded.asked.splice(0);
      return { sessions, key, pod: bound.pod };
    };
    // On a node cordoned, as a drain cordons it first: released at once, thawed before its save.
    const cordonedEnv = await environment(1, { gvisor: true, node: "node-d" });
    const onCordoned = await frozenIn(cordonedEnv, "node-d");
    assert.deepEqual(await drain(onCordoned.sessions), []);
    const node = await coreApi().readNode({ name: "node-d" });
    await coreApi().replaceNode({ name: "node-d", body: { ...node, spec: { ...node.spec, unschedulable: true } } });
    const drainedBefore = await releasedFor(cordonedEnv.namespace, "drained");
    assert.deepEqual(await drain(onCordoned.sessions), [onCordoned.key]);
    await letGo(cordonedEnv.none, onCordoned.key);
    assert.deepEqual(recorded.asked.slice(0, 3), [`thaw node-d ${cordonedEnv.namespace}/${onCordoned.pod}`, `checkpoint node-d ${onCordoned.pod}`, `record ${cordonedEnv.namespace}/fs-drained released into s-1`]);
    await countedReleased(cordonedEnv.namespace, "drained", drainedBefore);
    // Its pod deleted, as a cut-over deletes a bound pod: thawed, then saved as its bayma holds its stop.
    recorded.asked.splice(0);
    const deletedEnv = await environment(1, { gvisor: true, holdsStop: true });
    const deleted = await frozenIn(deletedEnv, "node-a");
    await run(withKube((kube) => kube.remove("v1", "Pod", deletedEnv.namespace, deleted.pod)));
    assert.deepEqual(await drain(deleted.sessions), [deleted.key]);
    await letGo(deletedEnv.none, deleted.key);
    assert.deepEqual(recorded.asked.slice(0, 2), [`thaw node-a ${deletedEnv.namespace}/${deleted.pod}`, `checkpoint node-a ${deleted.pod}`]);
    assert.equal(recorded.saved.at(-1)?.ending, true);
  } finally {
    stand.close();
  }
});

/**
 * The session `workspace` of `env` bound by `binder` of `sessions`, its bayma `stand` idle, saved as it idled, then frozen
 * by a sweep, its Lease saying so: its key, placement and pod.
 */
const frozenSession = async (
  env: Awaited<ReturnType<typeof environment>>,
  { binder, sessions }: Awaited<ReturnType<typeof sessionsOf>>,
  stand: Awaited<ReturnType<typeof bayma>>,
  recorded: ReturnType<typeof agents>,
  workspace: string,
  node = "node-a",
) => {
  const key = sessionKey(workspace);
  const placement = await Effect.runPromise(sessions.place(key, { environment: env.name, mode: "none" }));
  const bound = await Effect.runPromise(binder.bind(placement.pool, key, placement));
  stand.status = { execsRunning: 0, execsQueued: 0, idleSinceMs: Date.now() - 600_000 };
  await savedIdle(sessions, recorded, bound.pod, node);
  for (const deadline = Date.now() + 5_000; (await run(readLease(env.none, key)))?.metadata?.annotations?.[TIER_ANNOTATION] !== "T1"; await new Promise((resolve) => setTimeout(resolve, 50))) {
    assert.ok(Date.now() < deadline, `${key} was not frozen`);
    await Effect.runPromise(Effect.provide(sessions.sweep, Layer.fresh(KubeClient.layer)));
  }
  return { key, placement, pod: bound.pod };
};

test("the tier policy never releases a frozen session sooner than releaseAfter after its last request: one asked of since its freeze is held for releaseAfter from then, though its cap and its node's pressure would hold it less", async () => {
  const env = await environment(1, { gvisor: true });
  const stand = await bayma();
  const recorded = agents();
  try {
    // Its node's budget all but full: the policy's hold at its floor; and its cap less than that.
    const pressured: NodeAgents = { ...recorded.agents, memory: () => Effect.succeed({ availableBytes: 8 * 1024 ** 3, budgetBytes: 4 * 1024 ** 3, budgetedBytes: 4 * 1024 ** 3 - 1, sandboxes: [] }) };
    const freeze = { freezes: makeFreezes(), settleMs: 50, idleSaveAfterMs: 0, holdMaxMs: 100 };
    const of = await sessionsOf({ ...options(env, stand.port), releaseAfterMs: 2_000, idlePollMs: 100, freeze }, pressured);
    const sweep = () => Effect.runPromise(Effect.provide(of.sessions.sweep, Layer.fresh(KubeClient.layer)));
    // Idle for releaseAfter since its pod was made, as its bind made it.
    await new Promise((resolve) => setTimeout(resolve, 2_100));
    const { key } = await frozenSession(env, of, stand, recorded, "fs-floor");
    // Asked of since, as another replica's front stamps its Lease: held for releaseAfter from then, no less.
    await run(touchLease(env.none, key, Date.now()));
    await new Promise((resolve) => setTimeout(resolve, 1_000));
    assert.deepEqual(await sweep(), []);
    assert.equal((await run(readLease(env.none, key)))?.metadata?.annotations?.[TIER_ANNOTATION], "T1");
    await new Promise((resolve) => setTimeout(resolve, 1_200));
    const decided = await added(TIER_DECISIONS, async () => assert.deepEqual(await sweep(), [key]));
    assert.deepEqual(decided, { "alasio.gateway.tier=T1,alasio.gateway.tier.decision=release": 1 });
    await letGo(env.none, key);
  } finally {
    stand.close();
  }
});

test("a node over its budget of what is held ahead has its oldest frozen session, by its last request, released as each sweep finds it, thawed and saved first, counted as budget; its other frozen sessions kept", async () => {
  const env = await environment(2, { gvisor: true });
  const stand = await bayma();
  const recorded = agents();
  try {
    const node = { availableBytes: 8 * 1024 ** 3, budgetBytes: 4 * 1024 ** 3, budgetedBytes: 0 };
    const nodeAgents: NodeAgents = { ...recorded.agents, memory: () => Effect.sync(() => ({ ...node, sandboxes: [] })) };
    const freeze = { freezes: makeFreezes(), settleMs: 50, idleSaveAfterMs: 0, memoryFreshMs: 1_000 };
    const of = await sessionsOf({ ...options(env, stand.port), releaseAfterMs: 0, idlePollMs: 100, freeze }, nodeAgents);
    const sweep = () => Effect.runPromise(Effect.provide(of.sessions.sweep, Layer.fresh(KubeClient.layer)));
    const older = await frozenSession(env, of, stand, recorded, "fs-older");
    const newer = await frozenSession(env, of, stand, recorded, "fs-newer");
    await run(touchLease(env.none, older.key, Date.now() - 1_000));
    await run(touchLease(env.none, newer.key, Date.now()));
    // Within its budget: both held.
    assert.deepEqual(await sweep(), []);
    // Over it, as what is held ahead grew: the older released, the newer kept frozen.
    node.budgetedBytes = node.budgetBytes + 1;
    await new Promise((resolve) => setTimeout(resolve, 1_100));
    const before = await releasedFor(env.namespace, "budget");
    recorded.asked.splice(0);
    const decided = await added(TIER_DECISIONS, async () => assert.deepEqual(await sweep(), [older.key]));
    assert.deepEqual(decided, { "alasio.gateway.tier=T1,alasio.gateway.tier.decision=budget": 1 });
    await letGo(env.none, older.key);
    assert.deepEqual(recorded.asked.slice(0, 2), [`thaw node-a ${env.namespace}/${older.pod}`, `checkpoint node-a ${older.pod}`]);
    await countedReleased(env.namespace, "budget", before);
    assert.equal((await run(readLease(env.none, newer.key)))?.metadata?.annotations?.[TIER_ANNOTATION], "T1");
  } finally {
    stand.close();
  }
});

test("an idle session whose freeze would bring its node over its budget of what is held ahead is released as today, never frozen to be released at once", async () => {
  const env = await environment(1, { gvisor: true });
  const stand = await bayma();
  const recorded = agents();
  try {
    // Its sandbox holding 1 GiB, its node's budget all but full.
    const nodeAgents: NodeAgents = { ...recorded.agents, memory: () => Effect.succeed({ availableBytes: 8 * 1024 ** 3, budgetBytes: 4 * 1024 ** 3, budgetedBytes: 3 * 1024 ** 3 + 1, sandboxes: [{ namespace: env.namespace, pod: "none-0", bytes: 1024 ** 3 }] }) };
    const freeze = { freezes: makeFreezes(), settleMs: 50, idleSaveAfterMs: 0 };
    const of = await sessionsOf({ ...options(env, stand.port), releaseAfterMs: 0, idlePollMs: 100, freeze }, nodeAgents);
    const key = sessionKey("fs-over");
    const placement = await Effect.runPromise(of.sessions.place(key, { environment: env.name, mode: "none" }));
    const bound = await Effect.runPromise(of.binder.bind(placement.pool, key, placement));
    stand.status = { execsRunning: 0, execsQueued: 0, idleSinceMs: Date.now() - 600_000 };
    await savedIdle(of.sessions, recorded, bound.pod);
    const decided = await added(TIER_DECISIONS, async () => assert.deepEqual(await Effect.runPromise(Effect.provide(of.sessions.sweep, Layer.fresh(KubeClient.layer))), [key]));
    assert.deepEqual(decided, { "alasio.gateway.tier=T0,alasio.gateway.tier.decision=release": 1 });
    assert.deepEqual(recorded.asked.filter((each) => each.startsWith("freeze ")), []);
    await letGo(env.none, key);
  } finally {
    stand.close();
  }
});

test("a frozen session idle past the policy's point for its reclaim has its memory moved to its node's swap by its node's agent, its Lease marked so and tier T1 still, counted as reclaim; released for its node's budget, it is released into its idle save, never thawed nor saved", async () => {
  const env = await environment(1, { gvisor: true });
  const stand = await bayma();
  const recorded = agents();
  try {
    const node = { availableBytes: 8 * 1024 ** 3, budgetBytes: 4 * 1024 ** 3, budgetedBytes: 0 };
    const nodeAgents: NodeAgents = {
      ...recorded.agents,
      memory: () => Effect.sync(() => ({ ...node, sandboxes: [{ namespace: env.namespace, pod: "none-0", bytes: 512 * 1024 ** 2 }] })),
      // Its current snapshot its idle save, taken live as it idled, as its freeze required.
      current: () => Effect.succeed({ snapshot: "s-live", release: "r1", durability: "store", live: { stateDir: "/state", generation: 1, running: [] } } as unknown as Manifest),
    };
    // Reclaimed once idle 2 s, as the policy would say of a node far under pressure.
    const freeze = { freezes: makeFreezes(), settleMs: 50, idleSaveAfterMs: 0, memoryFreshMs: 0, reclaim: true, reclaimOf: () => ({ reclaimAfterMs: 2_000 }) };
    const of = await sessionsOf({ ...options(env, stand.port), releaseAfterMs: 0, idlePollMs: 100, freeze }, nodeAgents);
    const { key, pod } = await frozenSession(env, of, stand, recorded, "fs-reclaimed");
    // Each sweep a gateway's started anew, which asks of each binding at once, its Lease stamped as the test says.
    const sweep = async () => Effect.runPromise(Effect.provide((await sessionsOf({ ...options(env, stand.port), releaseAfterMs: 0, idlePollMs: 100, freeze }, nodeAgents)).sessions.sweep, Layer.fresh(KubeClient.layer)));
    // Asked of just now: held, not reclaimed yet.
    await run(touchLease(env.none, key, Date.now()));
    recorded.asked.splice(0);
    assert.deepEqual(await sweep(), []);
    assert.deepEqual(recorded.asked.filter((each) => each.startsWith("reclaim ")), []);
    // Idle past its point: reclaimed, held still (its hold about 49 min, against a cold restore).
    await new Promise((resolve) => setTimeout(resolve, 2_100));
    const decided = await added(TIER_DECISIONS, async () => assert.deepEqual(await sweep(), []));
    assert.equal(decided["alasio.gateway.tier=T1,alasio.gateway.tier.decision=reclaim"], 1);
    assert.deepEqual(recorded.asked.filter((each) => each.startsWith("reclaim ")), [`reclaim node-a ${env.namespace}/${pod}`]);
    const lease = await run(readLease(env.none, key));
    assert.deepEqual([lease?.metadata?.annotations?.[TIER_ANNOTATION], lease?.metadata?.annotations?.["alasio.dev/reclaimed"]], ["T1", String(512 * 1024 ** 2)]);
    // Reclaimed already: not asked again.
    assert.deepEqual(await sweep(), []);
    assert.equal(recorded.asked.filter((each) => each.startsWith("reclaim ")).length, 1);
    // Over its node's budget: released into its idle save, its pod ended, neither thawed nor saved.
    node.budgetedBytes = node.budgetBytes + 1;
    recorded.asked.splice(0);
    assert.deepEqual(await sweep(), [key]);
    // Its sandbox ended paused by its node's agent as its pod is deleting, as kubelet then says it.
    await run(withKube((kube) => kube.patchPodStatus(env.namespace, pod, { status: { containerStatuses: [{ name: "bayma", image: "agent", imageID: "", ready: false, restartCount: 0, containerID: "containerd://ended", state: { terminated: { exitCode: 137 } } }] } })));
    await letGo(env.none, key);
    assert.deepEqual(recorded.asked.filter((each) => /^(thaw|checkpoint) /u.test(each)), []);
    assert.ok(recorded.asked.includes(`record ${env.namespace}/fs-reclaimed released into s-live`), recorded.asked.join("\n"));
  } finally {
    stand.close();
  }
});

test("where the gateway reclaims none, a frozen session whose Lease says it was reclaimed, before reclaims were turned off, is released as any frozen one: thawed and saved", async () => {
  const env = await environment(1, { gvisor: true });
  const stand = await bayma();
  const recorded = agents();
  try {
    const node = { availableBytes: 8 * 1024 ** 3, budgetBytes: 4 * 1024 ** 3, budgetedBytes: 0 };
    const nodeAgents: NodeAgents = {
      ...recorded.agents,
      memory: () => Effect.sync(() => ({ ...node, sandboxes: [{ namespace: env.namespace, pod: "none-0", bytes: 512 * 1024 ** 2 }] })),
      current: () => Effect.succeed({ snapshot: "s-live", release: "r1", durability: "store", live: { stateDir: "/state", generation: 1, running: [] } } as unknown as Manifest),
    };
    const freeze = { freezes: makeFreezes(), settleMs: 50, idleSaveAfterMs: 0, memoryFreshMs: 0 };
    const of = await sessionsOf({ ...options(env, stand.port), releaseAfterMs: 0, idlePollMs: 100, freeze }, nodeAgents);
    const { key, pod } = await frozenSession(env, of, stand, recorded, "fs-was-reclaimed");
    const lease = await run(readLease(env.none, key));
    assert.ok(lease);
    await run(markReclaimed(lease, { movedBytes: 512 * 1024 ** 2 }));
    const sweep = async () => Effect.runPromise(Effect.provide((await sessionsOf({ ...options(env, stand.port), releaseAfterMs: 0, idlePollMs: 100, freeze }, nodeAgents)).sessions.sweep, Layer.fresh(KubeClient.layer)));
    node.budgetedBytes = node.budgetBytes + 1;
    recorded.asked.splice(0);
    assert.deepEqual(await sweep(), [key]);
    await letGo(env.none, key);
    assert.ok(recorded.asked.some((each) => each.startsWith(`thaw node-a ${env.namespace}/${pod}`)), recorded.asked.join("\n"));
    assert.ok(!recorded.asked.includes(`record ${env.namespace}/fs-was-reclaimed released into s-live`), recorded.asked.join("\n"));
  } finally {
    stand.close();
  }
});

test("a reclaimed session thawed on a node whose memory would fall short of the policy's trigger once its pages come back has the oldest other frozen session there released for room, in the background, its thaw waiting on none of it", async () => {
  const env = await environment(2, { gvisor: true });
  const stand = await bayma();
  const recorded = agents();
  try {
    const node = { availableBytes: 8 * 1024 ** 3, budgetBytes: 16 * 1024 ** 3, budgetedBytes: 0 };
    const nodeAgents: NodeAgents = { ...recorded.agents, memory: () => Effect.sync(() => ({ ...node, sandboxes: [] })) };
    const freeze = { freezes: makeFreezes(), settleMs: 50, idleSaveAfterMs: 0, memoryFreshMs: 0, reclaim: true };
    const of = await sessionsOf({ ...options(env, stand.port), releaseAfterMs: 0, idlePollMs: 100, freeze }, nodeAgents);
    const other = await frozenSession(env, of, stand, recorded, "fs-other");
    const thawed = await frozenSession(env, of, stand, recorded, "fs-thawed");
    await run(touchLease(env.none, other.key, Date.now() - 1_000));
    const lease = await run(readLease(env.none, thawed.key));
    assert.ok(lease && (await run(markReclaimed(lease, { movedBytes: 1024 ** 3 }))));
    // 1 GiB coming back into what leaves 512 MiB above the trigger.
    node.availableBytes = TRIGGER_BYTES + 512 * 1024 ** 2;
    const before = await releasedFor(env.namespace, "room");
    recorded.asked.splice(0);
    const bound = await Effect.runPromise(of.binder.bind(thawed.placement.pool, thawed.key, thawed.placement));
    assert.equal(bound.pod, thawed.pod);
    assert.ok(recorded.asked.includes(`thaw node-a ${env.namespace}/${thawed.pod}`), recorded.asked.join("\n"));
    await letGo(env.none, other.key);
    await countedReleased(env.namespace, "room", before);
  } finally {
    stand.close();
  }
});

test("a frozen session is priced by its pod's memory request where that is more than its memory, as the request is what it holds of its node's room: released at its request's break-even point, never held for its few bytes' far later one", async () => {
  // Its pod requesting 256 GiB, as its limit defaults its request, which breaks even, against a cold restore's wait as its node
  // keeps no image of it, in under 6 s; its sandbox holding a byte, as its node's agent says, which never would.
  const env = await environment(1, { gvisor: true, memoryLimit: "256Gi" });
  const stand = await bayma();
  const recorded = agents();
  try {
    const nodeAgents: NodeAgents = { ...recorded.agents, memory: () => Effect.succeed({ availableBytes: 8 * 1024 ** 3, budgetBytes: 4 * 1024 ** 3, budgetedBytes: 0, sandboxes: [{ namespace: env.namespace, pod: "none-0", bytes: 1 }] }) };
    const freeze = { freezes: makeFreezes(), settleMs: 50, idleSaveAfterMs: 0 };
    const of = await sessionsOf({ ...options(env, stand.port), releaseAfterMs: 0, idlePollMs: 100, freeze }, nodeAgents);
    const { key } = await frozenSession(env, of, stand, recorded, "fs-requested");
    await new Promise((resolve) => setTimeout(resolve, 6_500));
    const decided = await added(TIER_DECISIONS, async () => assert.deepEqual(await Effect.runPromise(Effect.provide(of.sessions.sweep, Layer.fresh(KubeClient.layer))), [key]));
    assert.deepEqual(decided, { "alasio.gateway.tier=T1,alasio.gateway.tier.decision=release": 1 });
    await letGo(env.none, key);
  } finally {
    stand.close();
  }
});

/** A node `name`, Ready, with `memory` for pods and `labels`; its memory for pods set anew where it is there already. */
async function sizedNode(name: string, memory: string, labels: Readonly<Record<string, string>> = {}): Promise<void> {
  await coreApi().createNode({ body: { apiVersion: "v1", kind: "Node", metadata: { name, labels: { ...labels } } } }).catch(() => undefined);
  const node = await coreApi().readNode({ name });
  await coreApi().replaceNodeStatus({ name, body: { ...node, status: { allocatable: { memory }, conditions: [{ type: "Ready", status: "True", reason: "KubeletReady", message: "" }] } } });
}

test("where a pod of alasio's namespaces is Pending for want of memory, a harness's as a pool's, the oldest frozen session on a node it may run on, whose room and frozen sessions' requests cover its own, is released for it, counted as room, one at a time on a node while the one released holds its pod and a while after; none for a pod it would not help, nor for a promote's", async () => {
  // A node of 4 GiB for pods, labelled, its sessions' pods requesting 512 MiB each, as their limits default their requests.
  await sizedNode("node-p", "4Gi", { "alasio.dev/test-pool": "p" });
  const env = await environment(2, { gvisor: true, node: "node-p", memoryLimit: "512Mi" });
  const harnesses = `harnesses-${(namespaces += 1)}`;
  await run(withKube((kube) => kube.create({ apiVersion: "v1", kind: "Namespace", metadata: { name: harnesses } })));
  const stand = await bayma();
  const recorded = agents();
  /**
   * A pod of `namespace` the scheduler could not place for want of memory, requesting `request`, held to nodes `selected`
   * where given, of the binding of `key` where given, wanting CPU too where `cpu`.
   */
  const pending = (namespace: string, name: string, { key, request = "512Mi", selected, cpu = false }: { key?: string; request?: string; selected?: Record<string, string>; cpu?: boolean } = {}) =>
    run(withKube((kube) =>
      Effect.gen(function*() {
        yield* kube.create<V1Pod>({
          apiVersion: "v1",
          kind: "Pod",
          metadata: { name, namespace, ...(key ? { annotations: { [KEY_ANNOTATION]: key } } : {}) },
          spec: { ...(selected ? { nodeSelector: selected } : {}), containers: [{ name: "host", image: "host", resources: { requests: { memory: request } } }] },
        });
        const wants = cpu ? "1 Insufficient cpu, 1 Insufficient memory" : "1 Insufficient memory";
        yield* kube.patchPodStatus(namespace, name, { status: { phase: "Pending", conditions: [{ type: "PodScheduled", status: "False", reason: "Unschedulable", message: `0/1 nodes are available: ${wants}. preemption: 0/1 nodes are available: 1 No preemption victims found for incoming pod.` }] } });
      })
    ));
  /** Deletes the pod `name` of `namespace` at once, as kubelet would once it ended. */
  const gone = (namespace: string, name: string) => coreApi().deleteNamespacedPod({ name, namespace, gracePeriodSeconds: 0 });
  try {
    const freeze = { freezes: makeFreezes(), settleMs: 50, idleSaveAfterMs: 0, roomGoneSettleMs: 2_000 };
    const of = await sessionsOf({ ...options(env, stand.port), releaseAfterMs: 0, idlePollMs: 100, freeze, roomNamespaces: Effect.succeed([env.namespace, harnesses]) }, recorded.agents);
    const sweep = () => Effect.runPromise(Effect.provide(of.sessions.sweep, Layer.fresh(KubeClient.layer)));
    const older = await frozenSession(env, of, stand, recorded, "fs-pending-older", "node-p");
    const newer = await frozenSession(env, of, stand, recorded, "fs-pending-newer", "node-p");
    await run(touchLease(env.none, older.key, Date.now() - 1_000));
    await run(touchLease(env.none, newer.key, Date.now()));
    // No pod waits for room: both held.
    assert.deepEqual(await sweep(), []);
    // Pods a release would not help: held to nodes none of which holds a frozen session, wanting more than its room and its
    // frozen sessions free, or CPU too.
    await pending(harnesses, "elsewhere", { selected: { "alasio.dev/test-pool": "q" } });
    await pending(harnesses, "too-large", { request: "64Gi" });
    await pending(harnesses, "cpu-too", { cpu: true });
    assert.deepEqual(await sweep(), []);
    for (const name of ["elsewhere", "too-large", "cpu-too"]) await gone(harnesses, name);
    // A conversation's harness's pod, Pending for want of memory, which may run on the node: the older released for it.
    await pending(harnesses, "harness-0", { selected: { "alasio.dev/test-pool": "p" } });
    const before = await releasedFor(env.namespace, "room");
    const decided = await added(TIER_DECISIONS, async () => assert.deepEqual(await sweep(), [older.key]));
    assert.deepEqual(decided, { "alasio.gateway.tier=T1,alasio.gateway.tier.decision=room": 1 });
    await letGo(env.none, older.key);
    await countedReleased(env.namespace, "room", before);
    // While the pod released holds its request still, ending, none other is, however the harness's pod waits; nor just after
    // it went, the scheduler's next try to come.
    assert.deepEqual(await sweep(), []);
    await gone(env.namespace, older.pod);
    assert.deepEqual(await sweep(), []);
    assert.equal((await run(readLease(env.none, newer.key)))?.metadata?.annotations?.[TIER_ANNOTATION], "T1");
    await new Promise((resolve) => setTimeout(resolve, 2_100));
    // The harness's scheduled: a promote's restore's pod Pending for want of memory has none released for it.
    await gone(harnesses, "harness-0");
    const promoted = sessionKey("fs-pending-promoted");
    const promoting = Effect.runFork(of.sessions.promoting(env.none, promoted, Effect.never));
    try {
      await pending(env.namespace, "restore-promoted", { key: promoted });
      assert.deepEqual(await sweep(), []);
      assert.equal((await run(readLease(env.none, newer.key)))?.metadata?.annotations?.[TIER_ANNOTATION], "T1");
    } finally {
      await Effect.runPromise(Fiber.interrupt(promoting));
    }
    // Once its promote is through, the same pod, a turn's now, has one released.
    assert.deepEqual(await sweep(), [newer.key]);
    await letGo(env.none, newer.key);
  } finally {
    stand.close();
  }
});

test("a node holding frozen sessions keeps a sandbox's request of room free: one with less has its oldest frozen session released as each sweep finds it, before any pod waits, one at a time while its pod goes; and an idle session there is released, never frozen", async () => {
  // A node of 2 GiB for pods, its three sessions' pods requesting 512 MiB each.
  await sizedNode("node-h", "2304Mi");
  const env = await environment(3, { gvisor: true, node: "node-h", memoryLimit: "512Mi" });
  const stand = await bayma();
  const recorded = agents();
  try {
    const freeze = { freezes: makeFreezes(), settleMs: 50, idleSaveAfterMs: 0 };
    const given = options(env, stand.port);
    const of = await sessionsOf({ ...given, releaseAfterMs: 0, idlePollMs: 100, freeze }, recorded.agents);
    const sweep = () => Effect.runPromise(Effect.provide(of.sessions.sweep, Layer.fresh(KubeClient.layer)));
    // Room of 2304 - 3 x 512 - 256 MiB, 512 MiB: a sandbox's request, kept free, so two are frozen.
    const older = await frozenSession(env, of, stand, recorded, "fs-headroom-older", "node-h");
    const newer = await frozenSession(env, of, stand, recorded, "fs-headroom-newer", "node-h");
    await run(touchLease(env.none, older.key, Date.now() - 1_000));
    await run(touchLease(env.none, newer.key, Date.now()));
    assert.deepEqual(await sweep(), []);
    // The node's room shrunk below a sandbox's request, as another pod of it came: the older released, though no pod waits.
    await sizedNode("node-h", "2048Mi");
    const decided = await added(TIER_DECISIONS, async () => assert.deepEqual(await sweep(), [older.key]));
    assert.deepEqual(decided, { "alasio.gateway.tier=T1,alasio.gateway.tier.decision=room": 1 });
    await letGo(env.none, older.key);
    // Its pod still holding its request, ending: none other released.
    assert.deepEqual(await sweep(), []);
    assert.equal((await run(readLease(env.none, newer.key)))?.metadata?.annotations?.[TIER_ANNOTATION], "T1");
    // An idle session on that node is released rather than frozen.
    const key = sessionKey("fs-headroom-idle");
    const placement = await Effect.runPromise(of.sessions.place(key, { environment: env.name, mode: "none" }));
    const bound = await Effect.runPromise(of.binder.bind(placement.pool, key, placement));
    stand.status = { execsRunning: 0, execsQueued: 0, idleSinceMs: Date.now() - 600_000 };
    await savedIdle(of.sessions, recorded, bound.pod, "node-h");
    recorded.asked.splice(0);
    const idled = await added(TIER_DECISIONS, async () => assert.ok((await sweep()).includes(key)));
    assert.equal(idled["alasio.gateway.tier=T0,alasio.gateway.tier.decision=release"], 1);
    assert.deepEqual(recorded.asked.filter((each) => each.startsWith("freeze ")), []);
  } finally {
    stand.close();
  }
});

test("an unclaimed promote's release keeps the session where a request of it is stamped between the hold's read of its Lease and the release's mark, as the release reads the Lease it marks by its version", async () => {
  const env = await environment(1, { gvisor: true });
  const stand = await bayma();
  const recorded = agents();
  try {
    /** Armed, the next read of the session's Lease by the sessions has a request stamped on it just after, as a turn's front would. */
    let stampAfterRead: { readonly pool: Pool; readonly key: string } | null = null;
    const { binder, sessions } = await sessionsOf({ ...options(env, stand.port), releaseAfterMs: 60_000 }, recorded.agents, (kube) => ({
      ...kube,
      read: (apiVersion, kind, namespace, name) =>
        Effect.tap(kube.read(apiVersion, kind, namespace, name), () => {
          const armed = stampAfterRead;
          if (kind !== "Lease" || !armed) return Effect.void;
          stampAfterRead = null;
          return Effect.promise(() => run(touchLease(armed.pool, armed.key, Date.now() + 1)));
        }),
    }));
    const key = sessionKey("fs-stamped-between");
    const placement = await Effect.runPromise(sessions.place(key, { environment: env.name, mode: "none" }));
    const bound = await Effect.runPromise(binder.bind(placement.pool, key, placement));
    stand.status = { execsRunning: 0, execsQueued: 0, idleSinceMs: Date.now() - 600_000 };
    const heldAt = activeAt((await run(readLease(env.none, key)))!) ?? 0;
    stampAfterRead = { pool: env.none, key };
    const done = await Effect.runPromise(Effect.provide(sessions.releaseUnclaimed(env.none, key, bound.pod, heldAt), Layer.fresh(KubeClient.layer)));
    assert.equal(done, "kept");
    assert.equal(stampAfterRead, null, "the Lease was never read");
    const lease = await run(readLease(env.none, key));
    assert.deepEqual([lease?.spec?.holderIdentity, lease?.metadata?.annotations?.["alasio.dev/releasing"]], [bound.pod, undefined]);
    assert.deepEqual(recorded.asked.filter((each) => each.startsWith("checkpoint ") && !each.endsWith(" live")), []);
  } finally {
    stand.close();
  }
});

test("a bind whose restore finds no node with room for its pod's request has the oldest frozen session there released first, counted as room, and binds; a bind of a free pod, or where a node's room is unknown, releases none", async () => {
  // A node with room for its pods, requesting 512 MiB each, as their limits default their requests, as its sessions are frozen;
  // then of 1 GiB for pods, as others came, before a sweep has kept room on it.
  await sizedNode("node-r", "8Gi");
  const env = await environment(4, { gvisor: true, node: "node-r", memoryLimit: "512Mi" });
  const stand = await bayma();
  const recorded = agents();
  try {
    // Its sessions' sandboxes holding a byte each, as their node's agent says: held frozen for long, as the policy reckons it.
    const sandboxes = [0, 1, 2].map((n) => ({ namespace: env.namespace, pod: `none-${n}`, bytes: 1 }));
    // A session released into a snapshot, which its bind restores, into a pod of its own, rather than claim a free pod; one
    // of a release no longer kept, so the restore, once room is made, falls back to a free pod, as the test has no restore.
    const toRestore = new Set(["fs-room-third", "fs-room-roomy"]);
    const restorable = (agentsOf: NodeAgents): NodeAgents => ({
      ...agentsOf,
      released: (ref) => Effect.succeed(toRestore.has(ref.workspace) ? ({ snapshot: "s-gone", manifest: { release: "r-gone" } } as unknown as Released) : null),
    });
    const nodeAgents: NodeAgents = restorable({
      ...recorded.agents,
      releaseNodes: Effect.succeed({ nodes: ["node-r"], others: [], unready: [], unseen: 0 }),
      memory: () => Effect.succeed({ availableBytes: 8 * 1024 ** 3, budgetBytes: 4 * 1024 ** 3, budgetedBytes: 0, sandboxes }),
    });
    const given = options(env, stand.port);
    assert.ok(given.snapshots);
    // Its pool's pods request 512 MiB, as its template says.
    const requesting: V1PodTemplateSpec = { ...env.template, spec: { ...env.template.spec, containers: (env.template.spec?.containers ?? []).map((container) => ({ ...container, resources: { requests: { memory: "512Mi" } } })) } };
    const snapshots = { ...given.snapshots, templates: { none: { current: { ...requesting }, previous: null }, full: { current: { ...requesting }, previous: null } } };
    const freeze = { freezes: makeFreezes(), settleMs: 50, idleSaveAfterMs: 0 };
    const of = await sessionsOf({ ...given, snapshots, releaseAfterMs: 0, idlePollMs: 100, freeze }, nodeAgents);
    const older = await frozenSession(env, of, stand, recorded, "fs-room-older", "node-r");
    const newer = await frozenSession(env, of, stand, recorded, "fs-room-newer", "node-r");
    await sizedNode("node-r", "1Gi");
    await run(touchLease(env.none, older.key, Date.now() - 1_000));
    await run(touchLease(env.none, newer.key, Date.now()));
    recorded.asked.splice(0);
    const before = await releasedFor(env.namespace, "room");
    const key = sessionKey("fs-room-third");
    const placement = await Effect.runPromise(of.sessions.place(key, { environment: env.name, mode: "none" }));
    const decided = await added(TIER_DECISIONS, async () => void (await Effect.runPromise(of.binder.bind(placement.pool, key, placement))));
    assert.deepEqual(decided, { "alasio.gateway.tier=T1,alasio.gateway.tier.decision=room": 1 });
    await letGo(env.none, older.key);
    assert.deepEqual(recorded.asked.slice(0, 2), [`thaw node-r ${env.namespace}/${older.pod}`, `checkpoint node-r ${older.pod}`]);
    await countedReleased(env.namespace, "room", before);
    assert.equal((await run(readLease(env.none, newer.key)))?.metadata?.annotations?.[TIER_ANNOTATION], "T1");
    assert.ok(await run(readLease(env.none, key)));
    // A promote's restore takes room to spare alone: its place releases no frozen session, however little room its node has.
    toRestore.add("fs-room-promoted");
    const promotedKey = sessionKey("fs-room-promoted");
    const promoted = await Effect.runPromise(of.sessions.place(promotedKey, { environment: env.name, mode: "none" }, undefined, true));
    const unreleased = await added(TIER_DECISIONS, async () => void (await Effect.runPromise(of.binder.bind(promoted.pool, promotedKey, promoted))));
    assert.deepEqual(unreleased, {});
    assert.equal((await run(readLease(env.none, newer.key)))?.metadata?.annotations?.[TIER_ANNOTATION], "T1");
    // On node-a, whose Node says nothing of its memory for pods: a bind there releases nothing.
    const roomy = await environment(1, { gvisor: true });
    const unknown = await sessionsOf({ ...options(roomy, stand.port), releaseAfterMs: 0, freeze }, restorable(recorded.agents));
    const elsewhere = await Effect.runPromise(unknown.sessions.place(sessionKey("fs-room-roomy"), { environment: roomy.name, mode: "none" }));
    const none = await added(TIER_DECISIONS, async () => void (await Effect.runPromise(unknown.binder.bind(elsewhere.pool, sessionKey("fs-room-roomy"), elsewhere))));
    assert.deepEqual(none, {});
    assert.equal((await run(readLease(env.none, newer.key)))?.metadata?.annotations?.[TIER_ANNOTATION], "T1");
  } finally {
    stand.close();
  }
});

test("a bound pod is saved as of the pool's template it was made of, the one before the current kept as it is, or, of one kept no more, as of none a restore takes, never as of its Deployment's now", async () => {
  for (const made of ["t-previous", "t-gone"]) {
    const env = await environment(1, { gvisor: true });
    // Made of a template before the Deployment's now, whose bayma is another's.
    await run(withKube((kube) => kube.patch("v1", "Pod", env.namespace, "none-0", { metadata: { annotations: { "alasio.dev/session-template": made } } })));
    const previous: V1PodTemplateSpec = {
      metadata: { ...env.template.metadata, annotations: { "alasio.dev/session-template": "t-previous" } },
      spec: { ...env.template.spec, containers: (env.template.spec?.containers ?? []).map((container) => ({ ...container, image: "agent-before" })) },
    };
    const stand = await bayma();
    const recorded = agents();
    try {
      const given = options(env, stand.port);
      assert.ok(given.snapshots);
      const snapshots = { ...given.snapshots, templates: { none: { current: { ...env.template }, previous: { ...previous } }, full: { current: { ...env.template }, previous: null } } };
      const { binder, sessions } = await sessionsOf({ ...given, snapshots, releaseAfterMs: 0 }, recorded.agents);
      const key = sessionKey("fs-made");
      const placement = await Effect.runPromise(sessions.place(key, { environment: env.name, mode: "none" }));
      const bound = await Effect.runPromise(binder.bind(placement.pool, key, placement));
      const pod = (await run(withKube((kube) => kube.read("v1", "Pod", env.namespace, bound.pod)))) as V1Pod;
      stand.status = { execsRunning: 0, execsQueued: 0, idleSinceMs: Date.now() - 600_000 };
      assert.deepEqual(await Effect.runPromise(sessions.sweep), [key]);
      await letGo(env.none, key);
      const [saved] = recorded.saved;
      if (made === "t-previous") assert.deepEqual(saved?.podTemplate, previous);
      // Of its own spec, by its hash, which no restore takes: its snapshot falls back.
      else assert.deepEqual(JSON.parse(JSON.stringify(saved?.podTemplate)), JSON.parse(JSON.stringify({ metadata: { annotations: { "alasio.dev/session-template": "t-gone" } }, spec: pod.spec })));
    } finally {
      stand.close();
    }
  }
});

test("a release its caller asks is through once its snapshot is recorded, before its pod's containers stopped: its workspace detached as they stop, after it, a release asked again meanwhile finding none, and a bind meanwhile waiting for the detach", async () => {
  const env = await environment(2, { gvisor: true });
  const recorded = agents();
  // Its save leaves its pod's containers running as the API says them, as kubelet tells of a sandbox ended seconds after.
  const lingering: NodeAgents = {
    ...recorded.agents,
    checkpoint: (node, request) => Effect.sync(() => (recorded.asked.push(`checkpoint ${node} ${request.pod}`), { snapshot: "s-1" } as unknown as Manifest)),
  };
  const { binder, sessions } = await sessionsOf(options(env, 7290), lingering);
  const key = sessionKey("fs-window");
  const placement = await Effect.runPromise(sessions.place(key, { environment: env.name, mode: "none" }));
  const bound = await Effect.runPromise(binder.bind(placement.pool, key, placement));
  assert.equal(await Effect.runPromise(binder.release(placement.pool, key, placement.release)), "released");
  assert.deepEqual(recorded.asked, [`checkpoint node-a ${bound.pod}`, `record ${env.namespace}/fs-window released into s-1`]);
  assert.equal(await Effect.runPromise(binder.release(placement.pool, key, placement.release)), "unbound");
  const again = Effect.runPromise(binder.bind(placement.pool, key, placement)).then((rebound) => (recorded.asked.push("bound again"), rebound));
  await new Promise((resolve) => setTimeout(resolve, 1_000));
  assert.ok((await run(readLease(env.none, key)))?.metadata?.annotations?.["alasio.dev/releasing"]);
  assert.deepEqual(recorded.asked.slice(2), []);
  // Its containers stopped, as kubelet says once its deletion ended them.
  await run(withKube((kube) => kube.patchPodStatus(env.namespace, bound.pod, { status: { containerStatuses: [{ name: "bayma", image: "agent", imageID: "", ready: false, restartCount: 0, containerID: "containerd://c-0", state: { terminated: { exitCode: 0 } } }] } })));
  const rebound = await again;
  assert.deepEqual(recorded.asked.slice(2), [`detach node-a ${env.namespace}/${bound.pod}`, "bound again"]);
  assert.notEqual(rebound.pod, bound.pod);
});

test("a release's save is traced under the binder's step before the release: its record read, its sandbox's checkpoint, and its release recorded, saying how it came out", async () => {
  const env = await environment(1, { gvisor: true });
  const recorded = agents();
  const { binder, sessions } = await sessionsOf(options(env, 7290), recorded.agents);
  const key = sessionKey("fs-saved");
  const placement = await Effect.runPromise(sessions.place(key, { environment: env.name, mode: "none" }));
  await Effect.runPromise(binder.bind(placement.pool, key, placement));
  assert.equal(await Effect.runPromise(binder.release(placement.pool, key, placement.release).pipe(Effect.provide(TracingLayer))), "released");
  const save = endedSpan("alasio.sandbox.release");
  assert.equal(save.parentSpanContext?.spanId, endedSpan("alasio.binder.release.save").spanContext().spanId);
  assert.deepEqual(childrenOf(save).map(({ name }) => name), ["record_read", "checkpoint", "record"].map((step) => `alasio.sandbox.release.${step}`));
  assert.deepEqual([save.attributes["alasio.sandbox.name"], save.attributes["alasio.sandbox.release.outcome"]], ["fs-saved", "snapshotted"]);
});

test("a release asked again after its save took its snapshot, as one whose detach failed is, is released into that snapshot, never saved anew: the snapshot kept, and recorded, for its next bind to restore, and the binding counted released once, as the release that was through was", async () => {
  const env = await environment(1, { gvisor: true });
  const stand = await bayma();
  const recorded = agents();
  // The record its node's agents keep, as they keep it; a save of a sandbox ended finds none to save, as runsc finds no
  // container; and a detach refused once, as one is while its sandbox is seen running still.
  const records = new Map<string, Released | null>();
  let detaches = 0;
  const once: NodeAgents = {
    ...recording(recorded, records),
    checkpoint: (node, request) =>
      recorded.saved.length === 0
        ? recorded.agents.checkpoint(node, request)
        : Effect.andThen(Effect.sync(() => void recorded.asked.push(`checkpoint ${node} ${request.pod}`)), Effect.fail(new NodeAgentError({ node, call: "snapshot", status: 500, reason: "runsc state failed: loading container: file does not exist" }))),
    detach: (node, namespace, pod, containerIds) =>
      (detaches += 1) === 1
        ? Effect.fail(new NodeAgentError({ node, call: "detach", status: 409, reason: `${pod}'s sandbox still runs` }))
        : recorded.agents.detach(node, namespace, pod, containerIds),
  };
  try {
    const { binder, sessions } = await sessionsOf({ ...options(env, stand.port), releaseAfterMs: 0 }, once);
    const key = sessionKey("fs-again");
    const placement = await Effect.runPromise(sessions.place(key, { environment: env.name, mode: "none" }));
    const bound = await Effect.runPromise(binder.bind(placement.pool, key, placement));
    stand.status = { execsRunning: 0, execsQueued: 0, idleSinceMs: Date.now() - 600_000 };
    const counted = await added(RELEASES, async () => {
      // Its first release through as it saved, its bayma ended with the save, then failed at its detach, its binding kept.
      assert.deepEqual(await Effect.runPromise(sessions.sweep), [key]);
      assert.notEqual(await keptAfter(env.none, key), null);
      const ended = (await run(withKube((kube) => kube.read("v1", "Pod", env.namespace, bound.pod)))) as V1Pod | null;
      assert.ok(ended?.status?.containerStatuses?.find(({ name }) => name === "bayma")?.state?.terminated, "its bayma did not end with its save");
      // Asked again, as its pod ends: released into the snapshot its first took, not saved again.
      for (const deadline = Date.now() + 10_000; (await run(readLease(env.none, key))) !== null; await new Promise((resolve) => setTimeout(resolve, 100))) {
        assert.ok(Date.now() < deadline, `its binding was not let go: ${recorded.asked.join(", ")}`);
        await Effect.runPromise(Effect.provide(Effect.all([sessions.sweep, sessions.drain]), Layer.fresh(KubeClient.layer)));
      }
    });
    assert.deepEqual(counted, { [`alasio.binder.pool=${placement.pool.name},k8s.namespace.name=${env.namespace},alasio.gateway.release.reason=idle`]: 1 });
    assert.deepEqual(recorded.asked.filter((asked) => asked.startsWith("checkpoint")), [`checkpoint node-a ${bound.pod}`]);
    assert.deepEqual(records.get(`${env.namespace}/fs-again`), { snapshot: "s-1", release: undefined, manifest: { snapshot: "s-1" }, pod: bound.pod });
  } finally {
    stand.close();
  }
});

/** The agents of `recorded`, keeping the record of each workspace's release as node agents keep it, in `records`, by `<namespace>/<workspace>`. */
const recording = (recorded: ReturnType<typeof agents>, records: Map<string, Released | null>): NodeAgents => ({
  ...recorded.agents,
  released: (ref) => Effect.sync(() => records.get(`${ref.environment}/${ref.workspace}`) ?? null),
  setReleased: (ref, into) => Effect.andThen(recorded.agents.setReleased(ref, into), Effect.sync(() => void records.set(`${ref.environment}/${ref.workspace}`, into))),
});

test("a binding whose pod a release saved went before the release was done, as one whose detach failed and whose pod then went is, is let go released into that snapshot, not the one taken live, nor none, counted released once, as the release that was through was, not as lost", async () => {
  const env = await environment(1, { gvisor: true });
  const stand = await bayma();
  const recorded = agents();
  const records = new Map<string, Released | null>();
  // Its detach refused, as one is while its sandbox is seen running still.
  const refusing: NodeAgents = { ...recording(recorded, records), detach: (node, _namespace, pod) => Effect.fail(new NodeAgentError({ node, call: "detach", status: 409, reason: `${pod}'s sandbox still runs` })) };
  try {
    const { binder, sessions } = await sessionsOf({ ...options(env, stand.port), releaseAfterMs: 0 }, refusing);
    const key = sessionKey("fs-gone-saved");
    const placement = await Effect.runPromise(sessions.place(key, { environment: env.name, mode: "none" }));
    const bound = await Effect.runPromise(binder.bind(placement.pool, key, placement));
    stand.status = { execsRunning: 0, execsQueued: 0, idleSinceMs: Date.now() - 600_000 };
    assert.deepEqual(await Effect.runPromise(sessions.sweep), [key]);
    await keptAfter(env.none, key);
    assert.deepEqual(records.get(`${env.namespace}/fs-gone-saved`), { snapshot: "s-1", release: undefined, manifest: { snapshot: "s-1" }, pod: bound.pod });
    // Its pod gone for good, as kubelet ends it, before the release was asked again: its binding let go, told of as lost no more.
    await coreApi().deleteNamespacedPod({ name: bound.pod, namespace: env.namespace, gracePeriodSeconds: 0 });
    let set: { readonly leases: readonly string[] } = { leases: [] };
    assert.deepEqual(await added(RELEASES, async () => (set = await run(reconcile(env.none, (lease) => sessions.lost(env.none, lease), (lease) => sessions.recordLost(env.none, lease))))), {});
    assert.equal(set.leases.length, 1);
    assert.deepEqual(records.get(`${env.namespace}/fs-gone-saved`), { snapshot: "s-1", release: undefined, manifest: { snapshot: "s-1" }, pod: bound.pod });
  } finally {
    stand.close();
  }
});

test("a binding whose pod is gone, saved by a release whose gateway ended before it recorded it, is released into that snapshot, as its manifest says it is that pod's; one of another pod's is not taken for it", async () => {
  const env = await environment(2, { gvisor: true });
  const recorded = agents();
  const records = new Map<string, Released | null>();
  let current: Manifest | null = null;
  const { binder, sessions } = await sessionsOf(options(env, 7290), { ...recording(recorded, records), current: () => Effect.sync(() => current) });
  for (const [volumeId, another] of [["fs-unrecorded", false], ["fs-anothers", true]] as const) {
    const key = sessionKey(volumeId);
    const placement = await Effect.runPromise(sessions.place(key, { environment: env.name, mode: "none" }));
    const bound = await Effect.runPromise(binder.bind(placement.pool, key, placement));
    current = { snapshot: "s-9", release: "r1", pod: another ? "none-before" : bound.pod } as unknown as Manifest;
    await coreApi().deleteNamespacedPod({ name: bound.pod, namespace: env.namespace, gracePeriodSeconds: 0 });
    const lease = await run(readLease(env.none, key));
    assert.ok(lease);
    await Effect.runPromise(sessions.recordLost(env.none, lease));
    assert.deepEqual(records.get(`${env.namespace}/${volumeId}`), another ? null : { snapshot: "s-9", release: "r1", manifest: current, pod: bound.pod });
    current = null;
    await run(releaseLease(lease));
  }
});

test("a release whose Lease another gateway took on as it saved, as its own was cut off meanwhile, records nothing of what the workspace was released into", async () => {
  const env = await environment(1, { gvisor: true });
  const recorded = agents();
  const { binder, sessions } = await sessionsOf(options(env, 7290), recorded.agents);
  const key = sessionKey("fs-cut-off");
  const placement = await Effect.runPromise(sessions.place(key, { environment: env.name, mode: "none" }));
  const bound = await Effect.runPromise(binder.bind(placement.pool, key, placement));
  const asked = recorded.asked.length;
  assert.ok(placement.release?.before);
  await Effect.runPromise(placement.release.before({ ...bound, holding: Effect.succeed(false) }));
  assert.deepEqual(recorded.asked.slice(asked).filter((each) => /^(checkpoint|record|forget)/u.test(each)), [`checkpoint node-a ${bound.pod}`]);
});

test("a pod a bind that ended left bound is taken on by the next where its sandbox was restored and serves, its record cleared then; not one never restored, nor one whose record cannot be cleared", async () => {
  const env = await environment(1, { gvisor: true });
  const recorded = agents();
  let refuses = false;
  const { binder, sessions } = await sessionsOf(options(env, 7290), {
    ...recorded.agents,
    setReleased: (ref, into) => (refuses ? Effect.fail(new NodeAgentError({ node: "node-a", call: "record the release", status: 503, reason: "workspace storage is not mounted on this node now" })) : recorded.agents.setReleased(ref, into)),
  });
  const key = sessionKey("fs-left");
  const placement = await Effect.runPromise(sessions.place(key, { environment: env.name, mode: "none" }));
  const bound = await Effect.runPromise(binder.bind(placement.pool, key, placement));
  const pod = (await run(withKube((kube) => kube.read("v1", "Pod", env.namespace, bound.pod)))) as V1Pod;
  const restored: V1Pod = { ...pod, status: { ...pod.status, conditions: [...(pod.status?.conditions ?? []), { type: "alasio.dev/resumed", status: "True" }] } };
  const asked = recorded.asked.length;
  assert.ok(placement.adopt);
  assert.equal(await Effect.runPromise(placement.adopt(pod)), false);
  assert.deepEqual(recorded.asked.slice(asked), []);
  assert.equal(await Effect.runPromise(placement.adopt(restored)), true);
  assert.deepEqual(recorded.asked.slice(asked), [`record ${env.namespace}/fs-left released into none`]);
  refuses = true;
  assert.equal(await Effect.runPromise(placement.adopt(restored)), false);
});

test("a bound pod a release saved, whose bayma ended with the save, its pod's end failing after, is released as broken into that snapshot, not the one taken live, nor none", async () => {
  const env = await environment(1, { gvisor: true });
  const recorded = agents();
  const records = new Map<string, Released | null>();
  // A snapshot taken live once it is bound, which a pod gone unsaved is released into.
  let saved = false;
  const live: NodeAgents = { ...recording(recorded, records), current: () => Effect.succeed(saved ? ({ snapshot: "s-live", release: "r1", live: { stateDir: "/attach/ws/home/.bayma", generation: 1, running: [] } } as unknown as Manifest) : null) };
  const { binder, sessions } = await sessionsOf(options(env, 7290), live);
  const key = sessionKey("fs-saved-broken");
  const placement = await Effect.runPromise(sessions.place(key, { environment: env.name, mode: "none" }));
  const bound = await Effect.runPromise(binder.bind(placement.pool, key, placement));
  saved = true;
  // Saved by a release, its bayma ended with the save, its pod running on as its deletion failed.
  records.set(`${env.namespace}/fs-saved-broken`, { snapshot: "s-1", release: "r1", manifest: { snapshot: "s-1" } as unknown as Manifest, pod: bound.pod });
  await run(withKube((kube) => kube.patchPodStatus(env.namespace, bound.pod, { status: { containerStatuses: [{ name: "bayma", image: "agent", imageID: "", ready: false, restartCount: 0, containerID: "containerd://c-0", state: { terminated: { exitCode: 0 } } }] } })));
  await Effect.runPromise(Effect.provide(sessions.live, Layer.fresh(KubeClient.layer)));
  for (const deadline = Date.now() + 10_000; !recorded.asked.some((asked) => asked.startsWith("detach")); await new Promise((resolve) => setTimeout(resolve, 100))) assert.ok(Date.now() < deadline, recorded.asked.join(", "));
  assert.deepEqual(records.get(`${env.namespace}/fs-saved-broken`), { snapshot: "s-1", release: "r1", manifest: { snapshot: "s-1" }, pod: bound.pod });
  assert.ok(!recorded.asked.some((asked) => asked.startsWith("record")), recorded.asked.join(", "));
});

test("a pod whose bayma ended with a save another gateway asked, whose image uploads still, is released into that snapshot once it is committed; one whose save failed, ending it, into the one taken live before", async () => {
  const env = await environment(1, { gvisor: true });
  const recorded = agents();
  const records = new Map<string, Released | null>();
  // Of a gateway that ended meanwhile: its save commits only as the wait for it ends.
  let committed: Manifest | null = null;
  const waited: (string | null)[] = [];
  const { binder, sessions } = await sessionsOf(options(env, 7290), {
    ...recording(recorded, records),
    current: () => Effect.sync(() => committed),
    saved: (node) =>
      Effect.sleep("300 millis").pipe(Effect.andThen(Effect.sync(() => {
        waited.push(node);
        committed = { snapshot: "s-late", release: "r1", pod: bound.pod } as unknown as Manifest;
      }))),
  });
  const key = sessionKey("fs-uploading");
  const placement = await Effect.runPromise(sessions.place(key, { environment: env.name, mode: "none" }));
  const bound = await Effect.runPromise(binder.bind(placement.pool, key, placement));
  await run(withKube((kube) => kube.patchPodStatus(env.namespace, bound.pod, { status: { containerStatuses: [{ name: "bayma", image: "agent", imageID: "", ready: false, restartCount: 0, containerID: "containerd://c-0", state: { terminated: { exitCode: 0 } } }] } })));
  await Effect.runPromise(Effect.provide(sessions.live, Layer.fresh(KubeClient.layer)));
  await eventually("its release recorded", () => (records.get(`${env.namespace}/fs-uploading`) ? true : undefined), { seen: () => recorded.asked });
  assert.deepEqual([records.get(`${env.namespace}/fs-uploading`)?.snapshot, waited], ["s-late", ["node-a"]]);

  const other = await environment(1, { gvisor: true });
  const stand = await bayma();
  try {
    const failing = agents("fails, ending it");
    const live = { snapshot: "s-live", release: "r1", live: { stateDir: "/attach/ws/home/.bayma", generation: 1, running: [] } } as unknown as Manifest;
    const later = await sessionsOf({ ...options(other, stand.port), releaseAfterMs: 0 }, { ...failing.agents, current: () => Effect.succeed(live) });
    const place = await Effect.runPromise(later.sessions.place(key, { environment: other.name, mode: "none" }));
    await Effect.runPromise(later.binder.bind(place.pool, key, place));
    stand.status = { execsRunning: 0, execsQueued: 0, idleSinceMs: Date.now() - 600_000 };
    assert.deepEqual(await Effect.runPromise(later.sessions.sweep), [key]);
    await letGo(other.none, key);
    assert.ok(failing.asked.includes(`record ${other.namespace}/fs-uploading released into s-live`), failing.asked.join(", "));
    assert.ok(!failing.asked.some((asked) => asked.startsWith("forget")), failing.asked.join(", "));
  } finally {
    stand.close();
  }
});

test("a record of a workspace's release that cannot be read is written over by a save alone: its pod's end recorded where it saved; where it saved nothing, and where its binding is lost, or its pod broken, its binding kept, nothing forgotten, until the record can be read", async () => {
  // Unreadable once each workspace is bound, as a bind reads it first.
  const unread = { now: false, asked: 0 };
  const unreadable = (agentsOf: NodeAgents): NodeAgents => ({
    ...agentsOf,
    released: (ref) =>
      unread.now
        ? Effect.andThen(Effect.sync(() => void (unread.asked += 1)), Effect.fail(new NodeAgentError({ node: "node-a", call: "read the release", status: 503, reason: "workspace storage is not mounted on this node now" })))
        : agentsOf.released(ref),
  });
  // Its pod's end, deleted as a drain deletes it: recorded where its save took a snapshot, and not where it took none.
  for (const [checkpoint, asked] of [["saves", "record"], ["fails, ending it", null]] as const) {
    const env = await environment(1, { gvisor: true, holdsStop: true });
    const recorded = agents(checkpoint);
    const { binder, sessions } = await sessionsOf(options(env, 7290), unreadable(recorded.agents));
    const key = sessionKey("fs-unread");
    const placement = await Effect.runPromise(sessions.place(key, { environment: env.name, mode: "none" }));
    unread.now = false;
    const bound = await Effect.runPromise(binder.bind(placement.pool, key, placement));
    Object.assign(unread, { now: true, asked: 0 });
    await run(withKube((kube) => kube.remove("v1", "Pod", env.namespace, bound.pod)));
    assert.deepEqual(await Effect.runPromise(Effect.provide(sessions.drain, Layer.fresh(KubeClient.layer))), [key]);
    const said = () => recorded.asked.filter((each) => each.startsWith("record") || each.startsWith("forget"));
    if (asked === null) {
      for (const deadline = Date.now() + 10_000; unread.asked === 0; await new Promise((resolve) => setTimeout(resolve, 10))) assert.ok(Date.now() < deadline, "its record was not asked for");
      await keptAfter(env.none, key);
      assert.deepEqual([(await run(readLease(env.none, key)))?.spec?.holderIdentity, said()], [bound.pod, []]);
      // Read again, its end is tried again as it is next looked at, and what it was released into recorded.
      unread.now = false;
      // Begun once the end that failed, still ending as its binding says it is kept, has ended.
      while ((await Effect.runPromise(Effect.provide(sessions.drain, Layer.fresh(KubeClient.layer)))).length === 0) await new Promise((resolve) => setTimeout(resolve, 10));
    }
    await letGo(env.none, key);
    assert.deepEqual(said(), [`record ${env.namespace}/fs-unread released into ${asked === null ? "none" : "s-1"}`], checkpoint);
  }
  // Its binding let go as lost, its pod gone; and its pod released as broken, its bayma ended: neither writes it, nor lets it go.
  const env = await environment(1, { gvisor: true });
  const recorded = agents();
  const { binder, sessions } = await sessionsOf(options(env, 7290), unreadable(recorded.agents));
  const lease = { apiVersion: "coordination.k8s.io/v1", kind: "Lease", metadata: { uid: "uid-gone", namespace: env.namespace, annotations: { "alasio.dev/binding-key": sessionKey("fs-unread-lost") } }, spec: { holderIdentity: "none-9" } };
  unread.now = true;
  assert.equal(await Effect.runPromise(sessions.recordLost(env.none, lease)), false);
  const key = sessionKey("fs-unread-broken");
  const placement = await Effect.runPromise(sessions.place(key, { environment: env.name, mode: "none" }));
  unread.now = false;
  const bound = await Effect.runPromise(binder.bind(placement.pool, key, placement));
  unread.now = true;
  await run(withKube((kube) => kube.patchPodStatus(env.namespace, bound.pod, { status: { containerStatuses: [{ name: "bayma", image: "agent", imageID: "", ready: false, restartCount: 0, containerID: "containerd://c-0", state: { terminated: { exitCode: 0 } } }] } })));
  const live = () => Effect.runPromise(Effect.provide(sessions.live, Layer.fresh(KubeClient.layer)));
  await live();
  await leaseOnce(env.none, key, (held) => held?.metadata?.annotations?.["alasio.dev/releasing"] !== undefined, "it was not begun released");
  await keptAfter(env.none, key);
  assert.deepEqual(recorded.asked, []);
  unread.now = false;
  await live();
  await letGo(env.none, key);
  assert.deepEqual(recorded.asked, [`record ${env.namespace}/fs-unread-broken released into none`, `detach node-a ${env.namespace}/${bound.pod}`]);
});

test("a session's placement asks its pod's node agent to abort the release under way of it, for a bind; not of a pod being deleted, whose save keeps the session; and an agent of a release before, which answers 404, is taken as one that aborts none", async () => {
  const env = await environment(1, { gvisor: true });
  const stand = await bayma();
  const recorded = agents();
  let answering: "asks" | "404" = "asks";
  const agentsAsking: NodeAgents = {
    ...recorded.agents,
    abortRelease: (node, request) =>
      answering === "404"
        ? Effect.fail(new NodeAgentError({ node, call: "abort a release", status: 404, reason: "there is no POST /releases/abort" }))
        : Effect.sync(() => (recorded.asked.push(`abort ${node} ${request.pod}`), true)),
  };
  try {
    const { binder, sessions } = await sessionsOf(options(env, stand.port), agentsAsking);
    const key = sessionKey("fs-abc123");
    const placement = await Effect.runPromise(sessions.place(key, { environment: env.name, mode: "none" }));
    const bound = await Effect.runPromise(binder.bind(placement.pool, key, placement));
    assert.ok(placement.abortRelease);
    assert.equal(await Effect.runPromise(placement.abortRelease(bound.pod)), true);
    assert.deepEqual(recorded.asked.filter((each) => each.startsWith("abort ")), [`abort node-a ${bound.pod}`]);
    answering = "404";
    assert.equal(await Effect.runPromise(placement.abortRelease(bound.pod)), false);
    // Being deleted, held by a finalizer as its stop runs: never asked.
    answering = "asks";
    await run(withKube((kube) => kube.patch("v1", "Pod", env.namespace, bound.pod, { metadata: { finalizers: ["alasio.dev/test"] } })));
    await run(withKube((kube) => kube.remove("v1", "Pod", env.namespace, bound.pod)));
    assert.equal(await Effect.runPromise(placement.abortRelease(bound.pod)), false);
    assert.equal(recorded.asked.filter((each) => each.startsWith("abort ")).length, 1);
    await run(withKube((kube) => kube.patch("v1", "Pod", env.namespace, bound.pod, { metadata: { finalizers: null } })));
  } finally {
    stand.close();
  }
});

test("a release whose save fails, outlasts alasio's wait for it, is deferred as the pages it saves are still loading, or is aborted for a bind of its session, leaving the sandbox running keeps the binding, recording nothing, and one whose save fails ending it goes on, as bayma's checkpoints keep what ran", async () => {
  for (const [outcome, kept] of [["fails", true], ["outlasts alasio's wait", true], ["is deferred", true], ["is aborted", true], ["fails, ending it", false]] as const) {
    const env = await environment(1, { gvisor: true });
    const stand = await bayma();
    const recorded = agents(outcome);
    try {
      const { binder, sessions } = await sessionsOf({ ...options(env, stand.port), releaseAfterMs: 0 }, recorded.agents);
      const key = sessionKey("fs-abc123");
      const placement = await Effect.runPromise(sessions.place(key, { environment: env.name, mode: "none" }));
      const bound = await Effect.runPromise(binder.bind(placement.pool, key, placement));
      stand.status = { execsRunning: 0, execsQueued: 0, idleSinceMs: Date.now() - 600_000 };
      const logged: string[] = [];
      assert.deepEqual(await Effect.runPromise(sessions.sweep.pipe(Effect.provide(Logger.layer([Logger.make(({ message }) => void logged.push(Arr.ensure(message).join(" ")))])))), kept ? [] : [key], outcome);
      // Said as aborted alone of an aborted one, which runs on as the bind that asked it is served: not as a failed save.
      const saidAborted = logged.some((line) => line.includes("'s release was aborted, as a bind of it asked: "));
      assert.equal(saidAborted, outcome === "is aborted", `${outcome}: ${logged.join("\n")}`);
      const lease = await run(readLease(env.none, key));
      if (kept) {
        assert.deepEqual([lease?.spec?.holderIdentity, lease?.metadata?.annotations?.["alasio.dev/releasing"]], [bound.pod, undefined], outcome);
        // Nothing is recorded of a save that did not end saved, nor its bayma stopped, nor its pod detached.
        assert.deepEqual(recorded.asked, [`checkpoint node-a ${bound.pod}`], outcome);
        assert.deepEqual(recorded.detached, [], outcome);
      } else {
        await letGo(env.none, key);
        // Released into none, what was saved of it before forgotten, in the bucket and in every node's cache.
        assert.deepEqual(besidesDiscards(recorded.asked), [
          `checkpoint node-a ${bound.pod}`,
          `record ${env.namespace}/fs-abc123 released into none`,
          `forget ${env.namespace}/fs-abc123`,
          `detach node-a ${env.namespace}/${bound.pod}`,
        ], outcome);
        await discarded(recorded.asked, `discard node-a ${env.namespace}/fs-abc123 keeping none`);
      }
    } finally {
      stand.close();
    }
  }
});

/** What the stand-in agents were asked but their discards, which a forget asks of them in the background. */
const besidesDiscards = (asked: readonly string[]): string[] => asked.filter((each) => !each.startsWith("discard "));
/** Once each of `discards` has been asked of the stand-in agents, as a forget asks them in the background. */
const discarded = (asked: readonly string[], ...discards: readonly string[]): Promise<true> =>
  eventually(discards.join(", "), () => (discards.every((each) => asked.includes(each)) || undefined), { seen: () => asked });

/** A record of a release into `snapshot`, taken under `release`, with a manifest that says it, as the stand-in agents' checkpoints answer. */
const recordOf = (snapshot: string, release: string): Released => ({ snapshot, release, manifest: { snapshot, release } as unknown as Manifest });

/** Makes the namespace `name`, as a branch's sessions' is made, where it is not there. */
const namespaced = (name: string) => run(withKube((kube) => kube.create({ apiVersion: "v1", kind: "Namespace", metadata: { name } })).pipe(Effect.ignore));

/**
 * Node agents that keep workspaces as a map of their files, by environment and name, and their
 * current snapshots and records of what they were released into, as maps of theirs, recording
 * each call.
 */
function workspaceAgents(): {
  agents: NodeAgents;
  calls: string[];
  files: Map<string, Map<string, Uint8Array>>;
  snapshots: Map<string, { snapshot: string; release: string }>;
  records: Map<string, Released>;
  cached: Map<string, readonly string[]>;
} {
  const calls: string[] = [];
  const files = new Map<string, Map<string, Uint8Array>>();
  const snapshots = new Map<string, { snapshot: string; release: string }>();
  const records = new Map<string, Released>();
  // The images node-a caches of each workspace.
  const cached = new Map<string, readonly string[]>();
  const name = ({ environment, workspace }: { environment: string; workspace: string }) => `${environment}/${workspace}`;
  const missing = (call: string) => new NodeAgentError({ node: "node-a", call, status: 404, reason: "there is no such workspace" });
  const base = agents().agents;
  const ofName = (each: string) => ({ environment: each.split("/")[0] ?? "", workspace: each.split("/")[1] ?? "" });
  return {
    calls,
    files,
    snapshots,
    records,
    cached,
    agents: {
      ...base,
      current: (ref) => Effect.sync(() => (snapshots.has(name(ref)) ? ({ ...snapshots.get(name(ref)) } as unknown as Manifest) : null)),
      released: (ref) => Effect.sync(() => records.get(name(ref)) ?? null),
      setReleased: (ref, into) => Effect.sync(() => (calls.push(`record ${name(ref)} released into ${into?.snapshot ?? "none"}`), void (into ? records.set(name(ref), into) : records.delete(name(ref))))),
      copy: (from, to) =>
        Effect.suspend(() => {
          calls.push(`copy ${name(from)} ${name(to)}`);
          const source = snapshots.get(name(from));
          if (!source) return Effect.fail(missing("copy"));
          const copied = { snapshot: `${source.snapshot}-copy`, release: source.release };
          snapshots.set(name(to), copied);
          return Effect.succeed(copied as unknown as Manifest);
        }),
      forget: (ref) => Effect.sync(() => (calls.push(`forget ${name(ref)}`), void snapshots.delete(name(ref)))),
      discard: (node, ref, keep) => Effect.sync(() => (calls.push(`discard ${node} ${name(ref)} keeping ${keep.join(",") || "none"}`), cached.set(name(ref), (cached.get(name(ref)) ?? []).filter((digest) => keep.includes(digest))), true)),
      workspaces: (environment) => Effect.sync(() => [...snapshots.keys()].filter((each) => each.startsWith(`${environment}/`)).map((each) => ofName(each).workspace)),
      collect: (ref, keep) => Effect.sync(() => (calls.push(`collect ${name(ref)}${keep.length === 0 ? "" : ` keeping ${keep.join(",")}`}`), [`${snapshots.get(name(ref))?.snapshot}-image`])),
      holdings: (node) => Effect.sync(() => ({ node, releases: [], cached: [...cached].map(([each, images]) => ({ ...ofName(each), images, bytes: 1, usedAt: "2026-10-17T12:00:00Z" })) })),
      createWorkspace: (ref, quotaBytes) => Effect.sync(() => (calls.push(`create ${name(ref)} ${quotaBytes}`), void files.set(name(ref), files.get(name(ref)) ?? new Map()))),
      removeWorkspace: (ref) => Effect.sync(() => (calls.push(`remove ${name(ref)}`), void files.delete(name(ref)))),
      sync: (node, request) => Effect.sync(() => void calls.push(`sync ${node} ${request.namespace}/${request.pod} ${request.containerId}`)),
      cloneWorkspace: (from, to, quotaBytes) =>
        Effect.suspend(() => {
          calls.push(`clone ${name(from)} ${name(to)} ${quotaBytes}`);
          const source = files.get(name(from));
          return source ? Effect.sync(() => void files.set(name(to), new Map(source))) : Effect.fail(missing("clone"));
        }),
      listWorkspaces: (environment) => Effect.sync(() => [...files.keys()].filter((each) => each.startsWith(`${environment}/`)).map((each) => each.slice(environment.length + 1))),
      listEnvironments: Effect.sync(() => [...new Set([...files.keys()].map((each) => ofName(each).environment))].sort()),
      quota: (ref) => Effect.sync(() => (files.has(name(ref)) ? { capacityBytes: 2 * 1024 ** 3, usedBytes: 5 } : null)),
      readFile: (ref, path) => {
        const file = files.get(name(ref))?.get(path);
        return file ? Effect.succeed(file) : Effect.fail(missing("read"));
      },
      writeFile: (ref, path, bytes) => {
        const workspace = files.get(name(ref));
        return workspace ? Effect.sync(() => void workspace.set(path, Uint8Array.from(bytes))) : Effect.fail(missing("write"));
      },
    },
  };
}

test("a caller makes, writes, reads, measures, lists and deletes its own environment's workspace through the gateway alone, one bound not deleted", async () => {
  const env = await environment(1);
  const recorded = workspaceAgents();
  const { binder, sessions } = await sessionsOf({ ...options(env, 7290), environments: found([env, { name: "other", namespace: "other-sessions", parent: null }]) }, recorded.agents);
  const key = sessionKey("fs-own123");
  const claims = { key, expires: Date.now() + 60_000, options: { environment: env.name, mode: "none" } };
  const ask = (method: string, path: string, body: unknown = "", of = claims) => {
    const [route = "", search = ""] = path.split("?", 2);
    const bytes = typeof body === "string" ? Buffer.from(body) : Buffer.from(JSON.stringify(body));
    return Effect.runPromise(sessions.operate(of, { method, path: route, query: new URLSearchParams(search), body: bytes }));
  };
  assert.deepEqual(await ask("POST", "/workspace"), { status: 204 });
  assert.deepEqual(await ask("PUT", "/workspace/files?path=workspace/note.txt", "hello"), { status: 204 });
  const read = await ask("GET", "/workspace/files?path=workspace/note.txt");
  assert.deepEqual([read.status, Buffer.from(read.bytes ?? []).toString()], [200, "hello"]);
  assert.equal((await ask("GET", "/workspace/files?path=workspace/none.txt")).status, 404);
  assert.equal((await ask("GET", "/workspace/files?path=workspace/note.txt&max=many")).status, 400);
  assert.deepEqual(await ask("GET", "/workspace/quota"), { status: 200, json: { capacityBytes: 2 * 1024 ** 3, usedBytes: 5 } });
  assert.deepEqual(await ask("GET", "/workspace/all"), { status: 200, json: { workspaces: ["fs-own123"] } });
  // An agent's refusal of a moment passed on, saying when to ask again; any other failure of it 502.
  const notYet = new NodeAgentError({ node: "node-a", call: "write", status: 503, retryAfter: "2", reason: "workspace storage is not mounted on this node now" });
  const failures: Readonly<Record<string, NodeAgentError>> = {
    "workspace/not-yet": notYet,
    "workspace/unsaid": new NodeAgentError({ node: "node-a", call: "write", status: 503, reason: "it said no Retry-After" }),
    "workspace/failed": new NodeAgentError({ node: "node-a", call: "write", status: 500, reason: "it failed" }),
  };
  const refusing = await sessionsOf({ ...options(env, 7290), environments: found([env]) }, { ...recorded.agents, writeFile: (_ref, path) => Effect.fail(failures[path] ?? notYet) });
  const write = (path: string) => Effect.runPromise(refusing.sessions.operate(claims, { method: "PUT", path: "/workspace/files", query: new URLSearchParams({ path }), body: Buffer.from("later") }));
  assert.deepEqual(await write("workspace/not-yet"), { status: 503, json: { error: notYet.message }, headers: { "retry-after": "2" } });
  assert.deepEqual([(await write("workspace/unsaid")).status, (await write("workspace/failed")).status], [502, 502]);
  // Made in its own environment's namespace, of the gateway's quota; another's lists none of it.
  assert.deepEqual(recorded.calls, [`create ${env.namespace}/fs-own123 ${2 * 1024 ** 3}`]);
  assert.deepEqual(await ask("GET", "/workspace/all", "", { ...claims, options: { environment: "other", mode: "none" } }), { status: 200, json: { workspaces: [] } });
  // Bound, it is not deleted; released, it is.
  const placement = await Effect.runPromise(sessions.place(key, claims.options));
  await Effect.runPromise(binder.bind(placement.pool, key, placement));
  assert.equal((await ask("DELETE", "/workspace")).status, 409);
  await Effect.runPromise(binder.release(placement.pool, key));
  // Being bound, as by another binder whose bind is under way, it is not deleted either.
  const under = await run(takeLease(placement.pool, key, "another-binder"));
  assert.equal((await ask("DELETE", "/workspace")).status, 409);
  await run(releaseLease(under.lease));
  // Released into a snapshot, held by node-a's cache: deleted, its snapshots forgotten with it everywhere, under its Lease, let go after.
  recorded.snapshots.set(`${env.namespace}/fs-own123`, { snapshot: "s-1", release: "r1" });
  recorded.cached.set(`${env.namespace}/fs-own123`, ["s-1-image"]);
  recorded.calls.length = 0;
  assert.deepEqual(await ask("DELETE", "/workspace"), { status: 204 });
  assert.equal(recorded.files.has(`${env.namespace}/fs-own123`), false);
  assert.deepEqual(recorded.calls, [`remove ${env.namespace}/fs-own123`, `forget ${env.namespace}/fs-own123`, `discard node-a ${env.namespace}/fs-own123 keeping none`]);
  assert.equal(recorded.snapshots.size, 0);
  assert.equal(await run(readLease(placement.pool, key)), null);
  // An environment there is not, a key of no workspace, and a route there is not.
  assert.equal((await ask("POST", "/workspace", "", { ...claims, options: { environment: "nowhere", mode: "none" } })).status, 403);
  assert.equal((await ask("POST", "/workspace", "", { ...claims, key: "folder:claude:conversation" })).status, 403);
  assert.equal((await ask("PATCH", "/workspace")).status, 404);
});

test("main's token reads, of every environment workspace storage holds, by each gVisor release, the snapshots its workspaces may be restored from; another's is refused, and what cannot be read fails it whole", async () => {
  const main: SessionsEnvironment = { name: "main", namespace: "releases-main-sessions", parent: null };
  const one = { name: "one", namespace: "alasio-branch-one-sessions", parent: "main" };
  const recorded = workspaceAgents();
  await namespaced(main.namespace);
  const { sessions } = await sessionsOf({ ...options(main, 7290), environments: found([main, one]) }, recorded.agents);
  for (const each of ["releases-main-sessions/fs-moved01", "releases-main-sessions/fs-same001", "releases-main-sessions/fs-none001", "alasio-branch-one-sessions/fs-branch1", "gone-sessions/fs-left001"]) recorded.files.set(each, new Map());
  // Its current snapshot taken under another release than the one it was released into; both are restored from.
  recorded.snapshots.set("releases-main-sessions/fs-moved01", { snapshot: "s-2", release: "r2" });
  recorded.records.set("releases-main-sessions/fs-moved01", recordOf("s-1", "r1"));
  recorded.snapshots.set("releases-main-sessions/fs-same001", { snapshot: "s-3", release: "r2" });
  recorded.records.set("releases-main-sessions/fs-same001", recordOf("s-3", "r2"));
  recorded.snapshots.set("alasio-branch-one-sessions/fs-branch1", { snapshot: "s-4", release: "r3" });
  // Of an environment found no more, its workspace still held; and in the bucket alone, of a workspace gone, which restores nothing.
  recorded.records.set("gone-sessions/fs-left001", recordOf("s-5", "r1"));
  recorded.snapshots.set("releases-main-sessions/fs-gone001", { snapshot: "s-6", release: "r4" });
  const ask = (environment: string) =>
    Effect.runPromise(sessions.operate({ key: "snapshots", expires: Date.now() + 60_000, options: { environment } }, { method: "GET", path: "/snapshots/releases", query: new URLSearchParams(), body: new Uint8Array() }));
  assert.deepEqual(await ask("main"), {
    status: 200,
    json: {
      releases: {
        r1: ["gone-sessions/fs-left001/s-5", "releases-main-sessions/fs-moved01/s-1"],
        r2: ["releases-main-sessions/fs-moved01/s-2", "releases-main-sessions/fs-same001/s-3"],
        r3: ["alasio-branch-one-sessions/fs-branch1/s-4"],
      },
    },
  });
  assert.equal((await ask("one")).status, 403);
  const failing = await sessionsOf({ ...options(main, 7290), environments: found([main]) }, {
    ...recorded.agents,
    released: () => Effect.fail(new NodeAgentError({ node: "node-a", call: "read a record", status: 503, reason: "workspace storage is not mounted" })),
  });
  const failed = await Effect.runPromise(failing.sessions.operate({ key: "snapshots", expires: Date.now() + 60_000, options: { environment: "main" } }, { method: "GET", path: "/snapshots/releases", query: new URLSearchParams(), body: new Uint8Array() }));
  assert.equal(failed.status, 502);
});

test("main forks its workspace into a branch of its own, as the branch records main its parent, and a branch into itself, but never into main nor into a sibling", async () => {
  const main: SessionsEnvironment = { name: "main", namespace: "fork-main-sessions", parent: null };
  const one = { name: "one", namespace: "alasio-branch-one-sessions", parent: "main" };
  const two = { name: "two", namespace: "alasio-branch-two-sessions", parent: "main" };
  const recorded = workspaceAgents();
  for (const env of [main, one, two]) await namespaced(env.namespace);
  const { sessions } = await sessionsOf({ ...options(main, 7290), environments: found([main, one, two]) }, recorded.agents);
  for (const env of [main, one]) recorded.files.set(`${env.namespace}/fs-shared1`, new Map([["workspace/a", Buffer.from(env.name)]]));
  const fork = (from: SessionsEnvironment, to: string, workspace = "fs-shared1") =>
    Effect.runPromise(sessions.operate(
      { key: sessionKey("fs-shared1"), expires: Date.now() + 60_000, options: { environment: from.name, mode: "none" } },
      { method: "POST", path: "/workspace/forks", query: new URLSearchParams(), body: Buffer.from(JSON.stringify({ environment: to, workspace })) },
    ));
  assert.deepEqual(await fork(main, "one"), { status: 204 });
  assert.equal(Buffer.from(recorded.files.get(`${one.namespace}/fs-shared1`)?.get("workspace/a") ?? []).toString(), "main");
  assert.deepEqual(await fork(main, "main", "fs-copy01"), { status: 204 });
  assert.deepEqual(await fork(one, "one", "fs-copy02"), { status: 204 });
  for (const [from, to] of [[one, "main"], [one, "two"], [main, "nowhere"]] as const) {
    const refused = await fork(from, to, "fs-stolen1");
    assert.equal(refused.status, 403, `${from.name} into ${to}`);
  }
  assert.equal((await fork(main, "one", "Not A Name")).status, 400);
  assert.deepEqual(recorded.calls, [
    `clone ${main.namespace}/fs-shared1 ${one.namespace}/fs-shared1 ${2 * 1024 ** 3}`,
    `clone ${main.namespace}/fs-shared1 ${main.namespace}/fs-copy01 ${2 * 1024 ** 3}`,
    `clone ${one.namespace}/fs-shared1 ${one.namespace}/fs-copy02 ${2 * 1024 ** 3}`,
  ]);
});

test("a fork of main's workspace released into a snapshot into main is given a copy of it, recorded released into it, under both Leases; one of a workspace bound, or into a branch, a clone of its files alone; and none into a fork bound", async () => {
  const env = await environment(1);
  const branch = { name: "forked", namespace: "fork-branch-sessions", parent: env.name };
  const recorded = workspaceAgents();
  await namespaced(branch.namespace);
  const { binder, sessions } = await sessionsOf({ ...options(env, 7290), environments: found([env, branch]) }, recorded.agents);
  const source = `${env.namespace}/fs-source1`;
  recorded.files.set(source, new Map([["workspace/a", Buffer.from("a")]]));
  recorded.snapshots.set(source, { snapshot: "s-1", release: "r1" });
  recorded.records.set(source, recordOf("s-1", "r1"));
  const claims = { key: sessionKey("fs-source1"), expires: Date.now() + 60_000, options: { environment: env.name, mode: "none" } };
  const fork = (environment: string, workspace: string) =>
    Effect.runPromise(sessions.operate(claims, { method: "POST", path: "/workspace/forks", query: new URLSearchParams(), body: Buffer.from(JSON.stringify({ environment, workspace })) }));
  assert.deepEqual(await fork(env.name, "fs-fork0001"), { status: 204 });
  assert.deepEqual(recorded.calls, [
    `clone ${source} ${env.namespace}/fs-fork0001 ${2 * 1024 ** 3}`,
    `copy ${source} ${env.namespace}/fs-fork0001`,
    `record ${env.namespace}/fs-fork0001 released into s-1-copy`,
  ]);
  for (const workspace of ["fs-source1", "fs-fork0001"]) assert.equal(await run(readLease(env.none, sessionKey(workspace))), null, `${workspace}'s Lease is let go`);
  // Into a branch, whose sessions are not snapshotted: its files alone.
  recorded.calls.length = 0;
  assert.deepEqual(await fork(branch.name, "fs-fork0002"), { status: 204 });
  assert.deepEqual(recorded.calls, [`clone ${source} ${branch.namespace}/fs-fork0002 ${2 * 1024 ** 3}`]);
  // Of one that moved on from what it was released into: its files alone.
  recorded.snapshots.set(source, { snapshot: "s-2", release: "r1" });
  recorded.calls.length = 0;
  assert.deepEqual(await fork(env.name, "fs-fork0003"), { status: 204 });
  assert.deepEqual(recorded.calls, [`clone ${source} ${env.namespace}/fs-fork0003 ${2 * 1024 ** 3}`]);
  // Of one bound: its files alone, as its sandbox runs on from its snapshot, once its sandbox has written them through to its
  // node's mount; bound here from bayma's checkpoints, its record then as it was.
  recorded.records.delete(source);
  const placement = await Effect.runPromise(sessions.place(claims.key, claims.options));
  await Effect.runPromise(binder.bind(placement.pool, claims.key, placement));
  const boundPod = (await Effect.runPromise(binder.bound(placement.pool, claims.key)))?.pod;
  recorded.snapshots.set(source, { snapshot: "s-1", release: "r1" });
  recorded.records.set(source, recordOf("s-1", "r1"));
  recorded.calls.length = 0;
  assert.deepEqual(await fork(env.name, "fs-fork0004"), { status: 204 });
  assert.deepEqual(recorded.calls, [`sync node-a ${env.namespace}/${boundPod} c-0`, `clone ${source} ${env.namespace}/fs-fork0004 ${2 * 1024 ** 3}`]);
  await Effect.runPromise(binder.release(placement.pool, claims.key));
  // Into one bound, or being bound: none.
  const under = await run(takeLease(env.none, sessionKey("fs-fork0005"), "another-binder"));
  recorded.calls.length = 0;
  assert.equal((await fork(env.name, "fs-fork0005")).status, 409);
  assert.deepEqual(recorded.calls, []);
  await run(releaseLease(under.lease));
});

test("what of main's snapshots no workspace has a use for is collected: the snapshots of one gone forgotten, and what its node caches that none needs discarded", async () => {
  const env = await environment(1);
  const recorded = workspaceAgents();
  const { sessions } = await sessionsOf(options(env, 7290), recorded.agents);
  recorded.files.set(`${env.namespace}/fs-kept0001`, new Map());
  recorded.snapshots.set(`${env.namespace}/fs-kept0001`, { snapshot: "s-1", release: "r1" });
  recorded.snapshots.set(`${env.namespace}/fs-gone0001`, { snapshot: "s-2", release: "r1" });
  recorded.cached.set(`${env.namespace}/fs-kept0001`, ["s-1-image", "s-0-image"]);
  recorded.cached.set(`${env.namespace}/fs-gone0001`, ["s-2-image"]);
  recorded.cached.set("other-sessions/fs-other001", ["s-3-image"]);
  await Effect.runPromise(sessions.collect);
  assert.deepEqual(recorded.calls, [
    `collect ${env.namespace}/fs-kept0001`,
    `forget ${env.namespace}/fs-gone0001`,
    `discard node-a ${env.namespace}/fs-kept0001 keeping s-1-image`,
    `discard node-a ${env.namespace}/fs-gone0001 keeping none`,
  ]);
  assert.deepEqual([...recorded.snapshots.keys()], [`${env.namespace}/fs-kept0001`]);
});

test("each attach and detach is timed, and each binding released counted by why: asked by its caller, or lost as its pod went", async () => {
  const env = await environment(1);
  const recorded = agents();
  const { binder, sessions } = await sessionsOf(options(env, 7290), recorded.agents);
  const key = sessionKey("fs-timed1");
  const placement = await Effect.runPromise(sessions.place(key, { environment: env.name, mode: "none" }));
  const of = `k8s.namespace.name=${env.namespace}`;
  assert.deepEqual(await added(ATTACH_DURATION, () => Effect.runPromise(binder.bind(placement.pool, key, placement))), { [of]: 1 });
  // Released as its caller asks, as the binder's front runs its placement's release; its pod's deletion, under no gVisor, ends it.
  const bound = await Effect.runPromise(binder.bound(placement.pool, key));
  const stopping = (async () => {
    for (;;) {
      const pod = await run(withKube((kube) => kube.read("v1", "Pod", env.namespace, bound?.pod ?? ""))) as V1Pod | null;
      if (!pod || pod.metadata?.deletionTimestamp) {
        if (pod) await run(withKube((kube) => kube.patchPodStatus(env.namespace, pod.metadata?.name ?? "", { status: { containerStatuses: [{ name: "bayma", image: "agent", imageID: "", ready: false, restartCount: 0, containerID: "containerd://c-0", state: { terminated: { exitCode: 143 } } }] } })));
        return;
      }
      await new Promise((resolve) => setTimeout(resolve, 100));
    }
  })();
  const detached = await added(DETACH_DURATION, async () => {
    const asked = await added(RELEASES, async () => {
      assert.equal(await Effect.runPromise(binder.release(placement.pool, key, placement.release)), "released");
    });
    assert.deepEqual(asked, { [`alasio.binder.pool=${placement.pool.name},${of},alasio.gateway.release.reason=asked`]: 1 });
    // Its workspace detached once the release is through, as its pod's containers stop.
    await stopping;
    await letGo(env.none, key);
  });
  assert.deepEqual(detached, { [of]: 1 });
  const lease = { apiVersion: "coordination.k8s.io/v1", kind: "Lease", metadata: { uid: "uid-gone", namespace: env.namespace, annotations: { "alasio.dev/binding-key": key } }, spec: { holderIdentity: "none-0" } };
  assert.deepEqual(await added(RELEASES, () => Effect.runPromise(sessions.lost(env.none, lease))), { [`alasio.binder.pool=${env.none.name},${of},alasio.gateway.release.reason=lost`]: 1 });
});

test("a release whose sandbox can be saved no more has its bayma go on with the stop it holds, its node's agent running its hook, and is released into no snapshot", async () => {
  const env = await environment(1, { gvisor: true, holdsStop: true });
  const stand = await bayma();
  const recorded = agents("unsaveable");
  try {
    const { binder, sessions } = await sessionsOf({ ...options(env, stand.port), releaseAfterMs: 0 }, recorded.agents);
    const key = sessionKey("fs-abc123");
    const placement = await Effect.runPromise(sessions.place(key, { environment: env.name, mode: "none" }));
    const bound = await Effect.runPromise(binder.bind(placement.pool, key, placement));
    stand.status = { execsRunning: 0, execsQueued: 0, idleSinceMs: Date.now() - 600_000 };
    const counted = await added("alasio.sandbox.releases", async () => assert.deepEqual(await Effect.runPromise(sessions.sweep), [key]));
    assert.deepEqual(counted, { "alasio.sandbox.release.outcome=unsaveable": 1 });
    await letGo(env.none, key);
    assert.deepEqual(besidesDiscards(recorded.asked), [
      `checkpoint node-a ${bound.pod}`,
      `stop node-a ${bound.pod} node --no-memory-reducer --expose-gc /opt/bayma/bayma.js sandbox-hook stop --state-dir /attach/ws/home/.bayma`,
      `record ${env.namespace}/fs-abc123 released into none`,
      `forget ${env.namespace}/fs-abc123`,
      `detach node-a ${env.namespace}/${bound.pod}`,
    ]);
    await discarded(recorded.asked, `discard node-a ${env.namespace}/fs-abc123 keeping none`);
  } finally {
    stand.close();
  }
});

/** Its snapshot `snapshot` of the workspace `workspace` of `env`, taken under `r1` on its pool's template, its pages 64 MiB. */
const manifestOf = (env: SessionsEnvironment & { template: V1PodTemplateSpec }, workspace: string, snapshot: string): Manifest => ({
  environment: env.namespace,
  workspace,
  snapshot,
  release: "r1",
  cpuFeatures: ["sse"],
  podTemplate: { ...env.template },
  layers: [{ digest: `sha256:${"a".repeat(64)}`, files: [{ path: "pages.img", bytes: 64 * 1024 ** 2, sha256: "b".repeat(64), etag: '"c"' }] }],
  bytes: 64 * 1024 ** 2,
  takenAt: "2026-10-17T12:00:00Z",
  pauseMs: 0,
  uploadMs: 0,
});

/**
 * Node agents as `agents` makes them, which hold `current` of the workspace, and its record of `released`, of `current`'s
 * manifest unless it says another, as a release's record is; their prepare does as `prepare` says.
 */
function restoringAgents(current: Manifest | null, released: (Omit<Released, "manifest"> & { readonly manifest?: Manifest }) | null, { prepare = "prepares" as "prepares" | "fails" | "finds it corrupt" } = {}) {
  const base = agents();
  const manifest = released?.manifest ?? current;
  if (released !== null && manifest === null) throw new Error("a record of a release names a manifest");
  const state: { current: Manifest | null; released: Released | null; forgotten: boolean } = { current, released: released === null || manifest === null ? null : { ...released, manifest }, forgotten: false };
  const restoring: NodeAgents = {
    ...base.agents,
    released: () => Effect.sync(() => state.released),
    setReleased: (ref, into) => Effect.sync(() => (base.asked.push(`record ${ref.environment}/${ref.workspace} released into ${into?.snapshot ?? "none"}`), void (state.released = into))),
    current: () => Effect.sync(() => state.current),
    held: (node) => Effect.succeed({ node, releases: [{ release: "r1", cpuFeatures: ["sse", "avx"] }], cached: [] }),
    // Forgotten, its images are in no bucket nor cache: what a prepare of them finds.
    prepare: (node, ref, manifest, gofer) =>
      state.forgotten
        ? Effect.fail(new NodeAgentError({ node, call: "prepare", status: 422, reason: "its image is not in the bucket as it was put, nor in this node's cache" }))
        : prepare === "fails"
        ? Effect.fail(new NodeAgentError({ node, call: "prepare", status: 502, reason: "the snapshots bucket failed" }))
        : prepare === "finds it corrupt"
        ? Effect.fail(new NodeAgentError({ node, call: "prepare", status: 422, reason: "its image is not in the bucket as it was put" }))
        : Effect.sync(() => (base.asked.push(`prepare ${node}${gofer ? ` ${gofer.transport}${gofer.pagesRetry ? " retrying pages" : ""}` : ""}`), { manifest, imagePath: `/var/lib/alasio/snapshots/${ref.environment}/${ref.workspace}/${manifest.snapshot}`, source: "cache" as const })),
    // Once its pod runs its containers, as its agent waits for it to.
    resume: (node, request, bytes) =>
      withKube((kube) => kube.read("v1", "Pod", request.namespace, request.pod)).pipe(
        Effect.repeat({ schedule: Schedule.spaced("50 millis"), until: (pod) => ((pod as V1Pod | null)?.status?.containerStatuses ?? []).some(({ state }) => state?.running) }),
        Effect.provide(KubeClient.layer),
        Effect.orDie,
        Effect.andThen(Effect.sync(() => void base.asked.push(`resume ${node} ${request.pod} ${request.snapshot} on ${request.port}, of ${bytes} bytes${request.stopReason === undefined ? "" : `, told ${request.stopReason}`}`))),
      ),
    // As an agent does it: only where the workspace is at `snapshot` still.
    spend: (node, _ref, snapshot) => Effect.sync(() => (base.asked.push(`spend ${node} ${snapshot}`), void (state.current = state.current?.snapshot === snapshot ? null : state.current))),
    forget: (ref) => Effect.sync(() => (base.asked.push(`forget ${ref.workspace}`), void (state.current = null), void (state.forgotten = true))),
  };
  return { ...base, state, agents: restoring };
}

/** Waits until the agents `asked` were asked to spend `snapshot` on `node`. */
const spent = async (asked: readonly string[], node: string, snapshot: string): Promise<void> => {
  for (const deadline = Date.now() + 10_000; !asked.includes(`spend ${node} ${snapshot}`); await new Promise((resolve) => setTimeout(resolve, 50))) {
    assert.ok(Date.now() < deadline, `${snapshot} was not spent on ${node}: ${asked.join(", ")}`);
  }
};

/** Why `pod`'s resumed condition holds, as it says whether its snapshot is spent yet. */
const resumedReason = (pod: V1Pod | null): string | undefined => pod?.status?.conditions?.find(({ type }) => type === "alasio.dev/resumed")?.reason;

/** The restore's pod of `env`'s pool, once it is made. */
const restorePodOf = async (env: SessionsEnvironment): Promise<V1Pod> => {
  for (;;) {
    const [pod] = (await run(withKube((kube) => kube.list("v1", "Pod", env.namespace, "alasio.dev/binding")))) as V1Pod[];
    if (pod?.metadata?.name?.startsWith("sandboxes-none-restore-")) return pod;
    await new Promise((resolve) => setTimeout(resolve, 100));
  }
};

test("a workspace released into its snapshot is restored from it as it is next bound, by a pod of its own of the pool's template, its workspace attached into its directory, made for it, before the pod is made, its bayma's hook told why it stopped, paused until its node's agent resumes it, then spent", async () => {
  const env = await environment(1, { gvisor: true });
  await run(withKube((kube) => kube.create({ apiVersion: "node.k8s.io/v1", kind: "RuntimeClass", metadata: { name: "gvisor-r1" }, handler: "runsc-r1" } as never)).pipe(Effect.ignore));
  const snapshot = "20261017T120000000Z-0000000a";
  // Released as its sandbox ran out of its memory.
  const recorded = restoringAgents(manifestOf(env, "fs-restored", snapshot), { snapshot, release: "r1", memoryLimit: "4Gi" });
  const { binder, sessions } = await sessionsOf(options(env, 7290), recorded.agents);
  const key = sessionKey("fs-restored");
  const placement = await Effect.runPromise(sessions.place(key, { environment: env.name, mode: "none" }));
  const counted = await added("alasio.sandbox.restores", async () => {
    const binding = Effect.runPromise(binder.bind(placement.pool, key, placement));
    // Its pod runs, as kubelet would run it, its containers not ready as kubelet's probe has found them: unready until resumed, as its gate says,
    // and bound once resumed, its agent having found it accepting on its port, kubelet yet to say its containers ready.
    const restored = await restorePodOf(env);
    const name = restored.metadata?.name ?? "";
    // Never started again, as its container's start restores it from its snapshot.
    assert.equal(restored.spec?.restartPolicy, "Never");
    // Its workspace attached into its directory on the node it is restored on, made for it, before the pod was made.
    assert.deepEqual(recorded.attached.map(({ node, pod, made }) => ({ node, pod, made })), [{ node: "node-a", pod: name, made: true }]);
    assert.equal(recorded.attached[0]?.env["BAYMA_SANDBOX_STOP_REASON"], "it ran out of its memory (4Gi)");
    assert.deepEqual(recorded.asked, [`prepare node-a socket retrying pages`]);
    await run(withKube((kube) => kube.patchPodStatus(env.namespace, name, { status: { phase: "Running", podIP: "127.0.0.1", podIPs: [{ ip: "127.0.0.1" }], containerStatuses: [{ name: "bayma", image: "agent", imageID: "", ready: false, restartCount: 0, containerID: "containerd://c-restored", state: { running: {} } }], conditions: [{ type: "ContainersReady", status: "False" }, { type: "Ready", status: "False", reason: "ContainersNotReady" }] } })));
    const bound = await binding;
    assert.equal(bound.pod, name);
    // Of the pool's template, its sandbox restored paused from the image its node's agent prepared, under the release that took it, on that node.
    assert.deepEqual([restored.metadata?.annotations?.["dev.gvisor.internal.restore.host-image-path"], restored.metadata?.annotations?.["dev.gvisor.internal.restore.paused"]], [`/var/lib/alasio/snapshots/${env.namespace}/fs-restored/${snapshot}`, "true"]);
    assert.equal(restored.spec?.runtimeClassName, "gvisor-r1");
    const plain = (value: unknown) => JSON.parse(JSON.stringify(value)) as unknown;
    // Its own directory named by its volume's path, not a subpath, so its workspace, attached first, is bound into its container with it.
    assert.deepEqual(plain(restored.spec?.volumes?.find(({ name }) => name === "attach")), { name: "attach", hostPath: { path: `/var/lib/alasio/attach/${env.namespace}/${name}`, type: "Directory" } });
    assert.deepEqual(plain(restored.spec?.containers[0]?.volumeMounts), [{ name: "attach", mountPath: "/attach", mountPropagation: "HostToContainer" }]);
    assert.equal(restored.spec?.initContainers, undefined);
    assert.deepEqual(plain(restored.spec?.readinessGates), [{ conditionType: "alasio.dev/resumed" }]);
    assert.deepEqual(plain(restored.spec?.affinity?.nodeAffinity?.requiredDuringSchedulingIgnoredDuringExecution?.nodeSelectorTerms), [{ matchFields: [{ key: "metadata.name", operator: "In", values: ["node-a"] }] }]);
    // Bound from the first, and no pool's free pod, which its ReplicaSet would take for its own.
    assert.equal(restored.metadata?.labels?.["alasio.dev/free"], undefined);
    assert.equal(restored.metadata?.annotations?.["alasio.dev/binding-key"], key);
    // Its checkpoint gofer as the release that took it restores best; its record cleared before its bind is through, and its
    // snapshot spent after, by its node's agent, its pod no longer saying it is to be.
    await spent(recorded.asked, "node-a", snapshot);
    assert.deepEqual(recorded.asked, [
      `prepare node-a socket retrying pages`,
      // Its sandbox's resume told why it stopped, for bayma's hook asked over its socket.
      `resume node-a ${name} ${snapshot} on 7290, of ${64 * 1024 ** 2} bytes, told it ran out of its memory (4Gi)`,
      `record ${env.namespace}/fs-restored released into none`,
      `spend node-a ${snapshot}`,
    ]);
    for (const deadline = Date.now() + 10_000; resumedReason(await restorePodOf(env)) !== "SnapshotSpent"; await new Promise((resolve) => setTimeout(resolve, 50))) {
      assert.ok(Date.now() < deadline, `${name} does not say its snapshot is spent`);
    }
    assert.equal(recorded.attached[0]?.pod, name);
  });
  assert.deepEqual(counted, { "alasio.sandbox.restore.outcome=restored": 1 });
  // A free pod of the pool's claimed by none.
  assert.equal(((await run(withKube((kube) => kube.list("v1", "Pod", env.namespace, "alasio.dev/free=true")))) as V1Pod[]).length, 1);
});

test("a promote's restore makes its pod of the promotes' class, one below a turn's, so a turn's pod waiting with it is placed first; a turn's restore, of its template's", async () => {
  const env = await environment(0, { gvisor: true });
  await run(withKube((kube) => kube.create({ apiVersion: "node.k8s.io/v1", kind: "RuntimeClass", metadata: { name: "gvisor-r1" }, handler: "runsc-r1" } as never)).pipe(Effect.ignore));
  await run(withKube((kube) => kube.create({ apiVersion: "scheduling.k8s.io/v1", kind: "PriorityClass", metadata: { name: "promotes-below-turns" }, value: 99_999, preemptionPolicy: "Never" } as never)).pipe(Effect.ignore));
  for (const [workspace, promote] of [["fs-promoted-class", true], ["fs-turn-class", false]] as const) {
    const snapshot = `20261017T120000000Z-${promote ? "0000002a" : "0000002b"}`;
    const recorded = restoringAgents(manifestOf(env, workspace, snapshot), { snapshot, release: "r1" });
    const { binder, sessions } = await sessionsOf({ ...options(env, 7290), promotePriorityClass: "promotes-below-turns" }, recorded.agents);
    const key = sessionKey(workspace);
    const placement = await Effect.runPromise(sessions.place(key, { environment: env.name, mode: "none" }, undefined, promote));
    const binding = Effect.runFork(binder.bind(placement.pool, key, placement));
    try {
      let restored: V1Pod | undefined;
      for (const deadline = Date.now() + 10_000; !restored; await new Promise((resolve) => setTimeout(resolve, 100))) {
        assert.ok(Date.now() < deadline, `no pod was made to restore ${workspace}`);
        restored = ((await run(withKube((kube) => kube.list("v1", "Pod", env.namespace, "alasio.dev/binding")))) as V1Pod[]).find((pod) => pod.metadata?.annotations?.["alasio.dev/binding-key"] === key);
      }
      assert.equal(restored.spec?.priorityClassName, promote ? "promotes-below-turns" : undefined, workspace);
    } finally {
      await Effect.runPromise(Fiber.interrupt(binding));
    }
  }
});

test("a restore's bind is traced step by step: its Lease taken; its pod got, the restore's record read, its nodes found, a standby looked for, its snapshot prepared beside its workspace's attach, and its pod made; its pod readied, waited for to run, its network policies listed, its sandbox resumed in the trace its node's agent continues, its condition set and its record cleared; and its wait to serve; its spend a trace of its own, linked to its readying", async () => {
  const env = await environment(1, { gvisor: true });
  await run(withKube((kube) => kube.create({ apiVersion: "node.k8s.io/v1", kind: "RuntimeClass", metadata: { name: "gvisor-r1" }, handler: "runsc-r1" } as never)).pipe(Effect.ignore));
  const snapshot = "20261017T120000000Z-0000001a";
  const recorded = restoringAgents(manifestOf(env, "fs-traced", snapshot), { snapshot, release: "r1" });
  // The trace its node's agent is asked to resume it in.
  const resumedIn: (string | null)[] = [];
  const agents: NodeAgents = {
    ...recorded.agents,
    resume: (node, request, bytes) => Effect.sync(() => void resumedIn.push(currentTraceparent())).pipe(Effect.andThen(recorded.agents.resume(node, request, bytes))),
  };
  const { binder, sessions } = await sessionsOf(options(env, 7290), agents);
  const key = sessionKey("fs-traced");
  const placement = await Effect.runPromise(sessions.place(key, { environment: env.name, mode: "none" }));
  const since = ended().length;
  const binding = Effect.runPromise(binder.bind(placement.pool, key, placement).pipe(Effect.provide(TracingLayer)));
  await runs(env, (await restorePodOf(env)).metadata?.name ?? "");
  await binding;
  const spanOf = (name: string) => ended().slice(since).find((span) => span.name === name);
  const namesUnder = (name: string) => {
    const parent = spanOf(name);
    assert.ok(parent, `no span ${name} ended`);
    return childrenOf(parent).map((span) => span.name);
  };
  assert.deepEqual(namesUnder("alasio.binder.bind"), ["alasio.binder.lease", "alasio.binder.pod_for", "alasio.binder.readied", "alasio.binder.serving"]);
  assert.deepEqual(namesUnder("alasio.binder.pod_for"), ["alasio.sandbox.restore"]);
  assert.deepEqual(namesUnder("alasio.sandbox.restore"), ["record", "nodes", "standby", "prepare", "attach", "pod"].map((step) => `alasio.sandbox.restore.${step}`));
  assert.equal(spanOf("alasio.sandbox.restore.standby")?.attributes["alasio.standby.claimed"], false);
  assert.deepEqual(namesUnder("alasio.binder.readied"), ["alasio.sandbox.ready"]);
  // Its resume asked as its pod is waited for to run, beside it.
  const readying = namesUnder("alasio.sandbox.ready");
  assert.deepEqual([readying[0], readying.slice(1, 3).toSorted(), readying[3], readying.length], ["alasio.sandbox.ready.policies", ["alasio.sandbox.ready.pod_running", "alasio.sandbox.ready.resume"], "alasio.sandbox.ready.condition", 4]);
  const ready = spanOf("alasio.sandbox.ready");
  assert.deepEqual([ready?.attributes["alasio.sandbox.name"], ready?.attributes["k8s.namespace.name"]], ["fs-traced", env.namespace]);
  const resume = spanOf("alasio.sandbox.ready.resume");
  assert.deepEqual(resumedIn.map((traceparent) => traceparent?.split("-")[2]), [resume?.spanContext().spanId]);
  const spend = await endedLater("alasio.sandbox.ready.spend", since);
  assert.deepEqual([spend.parentSpanContext, spend.links.map(({ context }) => context.spanId)], [undefined, [ready?.spanContext().spanId]]);
  await spent(recorded.asked, "node-a", snapshot);
});

/** The standbys of `env`'s pool on node-a, not being deleted, once there are `count` of them. */
const standbysOf = async (env: SessionsEnvironment, count: number): Promise<V1Pod[]> => {
  for (const deadline = Date.now() + 10_000;; await new Promise((resolve) => setTimeout(resolve, 50))) {
    const found = ((await run(withKube((kube) => kube.list("v1", "Pod", env.namespace, "alasio.dev/standby=node-a")))) as V1Pod[]).filter((pod) => !pod.metadata?.deletionTimestamp);
    if (found.length === count) return found;
    assert.ok(Date.now() < deadline, `${count} standbys were not kept on node-a: ${found.map((pod) => pod.metadata?.name).join(", ")}`);
  }
};

/** `name` of `env` running, as kubelet runs a pod, its address and its containers its own. */
const runs = (env: SessionsEnvironment, name: string) =>
  run(withKube((kube) => kube.patchPodStatus(env.namespace, name, { status: { phase: "Running", podIP: "127.0.0.1", podIPs: [{ ip: "127.0.0.1" }], containerStatuses: [{ name: "bayma", image: "agent", imageID: "", ready: false, restartCount: 0, containerID: `containerd://c-${name}`, state: { running: {} } }] } })));

test("a workspace restored on a node is restored next into the standby kept there of its template and release, claimed for its binding, its workspace attached into the directory kubelet made, its snapshot restored into it, paused, by its node's agent, then resumed; another kept after it; and one whose restore fails is given up for a pod made for it", async () => {
  const env = await environment(1, { gvisor: true });
  await run(withKube((kube) => kube.create({ apiVersion: "node.k8s.io/v1", kind: "RuntimeClass", metadata: { name: "gvisor-r1" }, handler: "runsc-r1" } as never)).pipe(Effect.ignore));
  const recorded = restoringAgents(manifestOf(env, "fs-first", "20261017T120000000Z-00000010"), { snapshot: "20261017T120000000Z-00000010", release: "r1" });
  const into = { fails: false };
  const agents: NodeAgents = {
    ...recorded.agents,
    restoreStandby: (node, request) =>
      Effect.sync(() => void recorded.asked.push(`restore ${request.environment}/${request.workspace} into ${node} ${request.pod} from ${request.imagePath}`)).pipe(
        Effect.andThen(into.fails ? Effect.fail(new NodeAgentError({ node, call: "restore into the standby", status: 500, reason: "its shim answered 500" })) : Effect.succeed({ containers: ["c-pause", "c-bayma"], milliseconds: [21, 312] })),
      ),
  };
  const { binder, sessions } = await sessionsOf({ ...options(env, 7290), standbyAfterMs: 0 }, agents);
  /** Binds `workspace`, released into `snapshot`: the pod it is bound to, once `ready` has let the pod it gets run. */
  const restore = async (workspace: string, snapshot: string, ready: (pods: V1Pod[]) => Promise<void>) => {
    recorded.state.current = manifestOf(env, workspace, snapshot);
    recorded.state.released = { snapshot, release: "r1", manifest: recorded.state.current };
    const key = sessionKey(workspace);
    const placement = await Effect.runPromise(sessions.place(key, { environment: env.name, mode: "none" }));
    const binding = Effect.runPromise(binder.bind(placement.pool, key, placement));
    await ready((await run(withKube((kube) => kube.list("v1", "Pod", env.namespace, "alasio.dev/binding")))) as V1Pod[]);
    const bound = await binding;
    await spent(recorded.asked, "node-a", snapshot);
    return bound.pod;
  };
  // The first on the node, which keeps none yet, into a pod made for it.
  const first = await restore("fs-first", "20261017T120000000Z-00000010", async () => runs(env, (await restorePodOf(env)).metadata?.name ?? ""));
  // A standby kept there after it, of its template and release: a restore's pod, unbound, booted as a standby on a socket of its own.
  const [standby] = await standbysOf(env, 1);
  const name = standby?.metadata?.name ?? "";
  assert.match(name, /^sandboxes-none-restore-[0-9a-z]{7}$/u);
  assert.notEqual(name, first);
  const plain = (value: unknown) => JSON.parse(JSON.stringify(value)) as unknown;
  assert.equal(standby?.spec?.runtimeClassName, "gvisor-r1");
  assert.equal(standby?.spec?.restartPolicy, "Never");
  assert.equal(standby?.metadata?.annotations?.["dev.gvisor.internal.restore.standby"], `/run/gvisor/standby/${env.namespace}.${name}.sock`);
  assert.equal(standby?.metadata?.annotations?.["dev.gvisor.internal.restore.host-image-path"], undefined);
  assert.deepEqual([standby?.metadata?.labels?.["alasio.dev/binding"], standby?.metadata?.labels?.["alasio.dev/free"], standby?.metadata?.labels?.["alasio.dev/pool"]], [undefined, undefined, "sandboxes-none"]);
  // Its own directory, which kubelet makes as it starts.
  assert.deepEqual(plain(standby?.spec?.volumes?.find((volume) => volume.name === "attach")), { name: "attach", hostPath: { path: `/var/lib/alasio/attach/${env.namespace}/${name}`, type: "DirectoryOrCreate" } });
  assert.deepEqual(plain(standby?.spec?.readinessGates), [{ conditionType: "alasio.dev/resumed" }]);
  assert.deepEqual(plain(standby?.spec?.affinity?.nodeAffinity?.requiredDuringSchedulingIgnoredDuringExecution?.nodeSelectorTerms), [{ matchFields: [{ key: "metadata.name", operator: "In", values: ["node-a"] }] }]);
  // Claimed once it runs: restored into, as the next restore on the node.
  await runs(env, name);
  recorded.attached.length = 0;
  recorded.asked.length = 0;
  const second = await restore("fs-second", "20261017T120000000Z-00000011", async () => {});
  assert.equal(second, name);
  const claimed = (await run(withKube((kube) => kube.read("v1", "Pod", env.namespace, name)))) as V1Pod;
  assert.equal(claimed.metadata?.labels?.["alasio.dev/standby"], undefined);
  // Its resumed condition names the snapshot it runs on from, which no image's path on it says, for a gateway started again to spend it.
  assert.equal(claimed.status?.conditions?.find(({ type }) => type === "alasio.dev/resumed")?.message, "20261017T120000000Z-00000011");
  assert.equal(claimed.metadata?.annotations?.["alasio.dev/binding-key"], sessionKey("fs-second"));
  assert.ok(claimed.metadata?.labels?.["alasio.dev/binding"]);
  // Its workspace attached into the directory kubelet made, before its snapshot was restored into it, then resumed as a restore's pod is.
  assert.deepEqual(recorded.attached.map(({ pod, made }) => ({ pod, made })), [{ pod: name, made: undefined }]);
  assert.deepEqual(recorded.asked.slice(0, 3), [
    "prepare node-a socket retrying pages",
    `restore ${env.namespace}/fs-second into node-a ${name} from /var/lib/alasio/snapshots/${env.namespace}/fs-second/20261017T120000000Z-00000011`,
    `resume node-a ${name} 20261017T120000000Z-00000011 on 7290, of ${64 * 1024 ** 2} bytes`,
  ]);
  // Another kept after it; one whose restore fails is given up, deleted, and the restore made into a pod of its own.
  const [next] = await standbysOf(env, 1);
  const nextName = next?.metadata?.name ?? "";
  assert.notEqual(nextName, name);
  await runs(env, nextName);
  into.fails = true;
  recorded.asked.length = 0;
  const third = await restore("fs-third", "20261017T120000000Z-00000012", async () => {
    for (const deadline = Date.now() + 10_000;; await new Promise((resolve) => setTimeout(resolve, 50))) {
      const made = ((await run(withKube((kube) => kube.list("v1", "Pod", env.namespace, "alasio.dev/binding")))) as V1Pod[]).find((pod) =>
        pod.metadata?.annotations?.["alasio.dev/binding-key"] === sessionKey("fs-third") && pod.metadata.name !== nextName
      );
      if (made) return runs(env, made.metadata?.name ?? "");
      assert.ok(Date.now() < deadline, "no pod was made for the restore whose standby failed");
    }
  });
  assert.notEqual(third, nextName);
  assert.equal(await run(withKube((kube) => kube.read("v1", "Pod", env.namespace, nextName))), null);
  assert.deepEqual(recorded.asked.slice(0, 3), [
    "prepare node-a socket retrying pages",
    `restore ${env.namespace}/fs-third into node-a ${nextName} from /var/lib/alasio/snapshots/${env.namespace}/fs-third/20261017T120000000Z-00000012`,
    "prepare node-a socket retrying pages",
  ]);
  assert.ok(recorded.detached.some((detached) => detached.startsWith(`node-a ${nextName} `)), recorded.detached.join(", "));
});

test("a restore into a standby that fails, the standby then not deleted, fails its bind rather than make the binding another pod beside it", async () => {
  const env = await environment(1, { gvisor: true });
  await run(withKube((kube) => kube.create({ apiVersion: "node.k8s.io/v1", kind: "RuntimeClass", metadata: { name: "gvisor-r1" }, handler: "runsc-r1" } as never)).pipe(Effect.ignore));
  const recorded = restoringAgents(manifestOf(env, "fs-kept", "20261017T120000000Z-00000014"), { snapshot: "20261017T120000000Z-00000014", release: "r1" });
  const into = { fails: false };
  const agents: NodeAgents = {
    ...recorded.agents,
    restoreStandby: (node) => (into.fails ? Effect.fail(new NodeAgentError({ node, call: "restore into the standby", status: 500, reason: "its shim answered 500" })) : Effect.succeed({ containers: ["c-pause", "c-bayma"], milliseconds: [21, 312] })),
  };
  // Every standby's deletion by the gateway failing, as an API server that cannot be reached for it.
  const { binder, sessions } = await sessionsOf({ ...options(env, 7290), standbyAfterMs: 0 }, agents, (kube) => ({
    ...kube,
    remove: (apiVersion, kind, namespace, name, resourceVersion) =>
      kind === "Pod" && resourceVersion === undefined && into.fails ? Effect.fail(new KubeApiError({ status: 503, cause: new Error("unavailable") })) : kube.remove(apiVersion, kind, namespace, name, resourceVersion),
  }));
  const bind = async (workspace: string, snapshot: string) => {
    recorded.state.current = manifestOf(env, workspace, snapshot);
    recorded.state.released = { snapshot, release: "r1", manifest: recorded.state.current };
    const key = sessionKey(workspace);
    const placement = await Effect.runPromise(sessions.place(key, { environment: env.name, mode: "none" }));
    return { key, bound: Effect.runPromise(binder.bind(placement.pool, key, placement)) };
  };
  // The first restore on the node, into a pod made for it, keeps a standby there.
  const first = await bind("fs-kept", "20261017T120000000Z-00000014");
  await runs(env, (await restorePodOf(env)).metadata?.name ?? "");
  await first.bound;
  const [standby] = await standbysOf(env, 1);
  const name = standby?.metadata?.name ?? "";
  await runs(env, name);
  into.fails = true;
  const second = await bind("fs-unkept", "20261017T120000000Z-00000015");
  await assert.rejects(second.bound, /the standby \S+, given up, could not be deleted/u);
  // No pod made for the binding beside the standby it claimed.
  const bound = ((await run(withKube((kube) => kube.list("v1", "Pod", env.namespace, "alasio.dev/binding")))) as V1Pod[]).filter((pod) => pod.metadata?.annotations?.["alasio.dev/binding-key"] === second.key);
  assert.deepEqual(bound.map((pod) => pod.metadata?.name), [name]);
});

test("a workspace restored under a release whose shim restores into no standby is kept none on its node, as its shim would run a standby's containers", async () => {
  const env = await environment(1, { gvisor: true });
  await run(withKube((kube) => kube.create({ apiVersion: "node.k8s.io/v1", kind: "RuntimeClass", metadata: { name: "gvisor-r1" }, handler: "runsc-r1" } as never)).pipe(Effect.ignore));
  const snapshot = "20261017T120000000Z-00000013";
  const recorded = restoringAgents(manifestOf(env, "fs-unkept", snapshot), { snapshot, release: "r1" });
  const given = options(env, 7290);
  const snapshots = given.snapshots ? { ...given.snapshots, releases: given.snapshots.releases.map((release) => ({ ...release, standby: false })) } : null;
  const { binder, sessions } = await sessionsOf({ ...given, snapshots, standbyAfterMs: 0 }, recorded.agents);
  const key = sessionKey("fs-unkept");
  const placement = await Effect.runPromise(sessions.place(key, { environment: env.name, mode: "none" }));
  const binding = Effect.runPromise(binder.bind(placement.pool, key, placement));
  await runs(env, (await restorePodOf(env)).metadata?.name ?? "");
  await binding;
  await spent(recorded.asked, "node-a", snapshot);
  // Given the while one would be made in, of no wait.
  await new Promise((resolve) => setTimeout(resolve, 500));
  assert.deepEqual(await run(withKube((kube) => kube.list("v1", "Pod", env.namespace, "alasio.dev/standby"))), []);
});

test("a restore's node agent is asked to resume its sandbox as its pod is made, before the pod runs, as it waits for the pod itself, and the bind waits for its answer", async () => {
  const env = await environment(1, { gvisor: true });
  await run(withKube((kube) => kube.create({ apiVersion: "node.k8s.io/v1", kind: "RuntimeClass", metadata: { name: "gvisor-r1" }, handler: "runsc-r1" } as never)).pipe(Effect.ignore));
  const snapshot = "20261017T120000000Z-0000000d";
  const recorded = restoringAgents(manifestOf(env, "fs-looked", snapshot), { snapshot, release: "r1" });
  const answered = Deferred.makeUnsafe<void>();
  const asked: string[] = [];
  const agents: NodeAgents = {
    ...recorded.agents,
    resume: (node, request, bytes) => Effect.sync(() => void asked.push(request.pod)).pipe(Effect.andThen(Deferred.await(answered)), Effect.andThen(recorded.agents.resume(node, request, bytes))),
  };
  const { binder, sessions } = await sessionsOf(options(env, 7290), agents);
  const key = sessionKey("fs-looked");
  const placement = await Effect.runPromise(sessions.place(key, { environment: env.name, mode: "none" }));
  const binding = Effect.runFork(binder.bind(placement.pool, key, placement));
  const name = (await restorePodOf(env)).metadata?.name ?? "";
  // Asked as it is made, which runs nothing yet.
  for (const deadline = Date.now() + 3_000; !asked.includes(name); await new Promise((resolve) => setTimeout(resolve, 20))) {
    assert.ok(Date.now() < deadline, `its node's agent was not asked to resume it as it was made: ${asked.join(", ")}`);
  }
  // Running, as kubelet would run it: bound once its agent answers, having resumed it.
  await run(withKube((kube) => kube.patchPodStatus(env.namespace, name, { status: { phase: "Running", podIP: "127.0.0.1", podIPs: [{ ip: "127.0.0.1" }], containerStatuses: [{ name: "bayma", image: "agent", imageID: "", ready: false, restartCount: 0, containerID: "containerd://c-looked", state: { running: {} } }] } })));
  await new Promise((resolve) => setTimeout(resolve, 300));
  assert.equal(binding.pollUnsafe(), undefined);
  Deferred.doneUnsafe(answered, Effect.void);
  assert.equal((await Effect.runPromise(Fiber.join(binding))).pod, name);
});

/**
 * A restore of `workspace` whose bayma fails to start as `status` says, its pod in `phase`
 * (Running unless given), of a pool of two free pods, kubelet saying of its sandbox, as an Event,
 * that it could not make it as `sandboxNotMade` says, if given: what its bind came to, what the
 * agents were asked, what was abandoned, and what was counted.
 */
async function failedRestore(workspace: string, status: Record<string, unknown>, { phase = "Running", sandboxNotMade = undefined as string | undefined } = {}) {
  const env = await environment(2, { gvisor: true });
  await run(withKube((kube) => kube.create({ apiVersion: "node.k8s.io/v1", kind: "RuntimeClass", metadata: { name: "gvisor-r1" }, handler: "runsc-r1" } as never)).pipe(Effect.ignore));
  const snapshot = "20261017T120000000Z-0000000c";
  const recorded = restoringAgents(manifestOf(env, workspace, snapshot), { snapshot, release: "r1" });
  const abandoned: string[] = [];
  const agents: NodeAgents = { ...recorded.agents, abandon: (node, request) => Effect.sync(() => (abandoned.push(`${node} ${request.pod}`), [])) };
  const { binder, sessions } = await sessionsOf(options(env, 7290), agents);
  const key = sessionKey(workspace);
  const placement = await Effect.runPromise(sessions.place(key, { environment: env.name, mode: "none" }));
  let name = "";
  const counted = await added("alasio.sandbox.restores", async () => {
    const binding = Effect.runPromise(Effect.result(binder.bind(placement.pool, key, placement)));
    const restored = await restorePodOf(env);
    name = restored.metadata?.name ?? "";
    assert.deepEqual(recorded.attached.map(({ pod, made }) => ({ pod, made })), [{ pod: name, made: true }]);
    // Released as other than its memory running out, its hook told no reason.
    assert.equal(recorded.attached[0]?.env["BAYMA_SANDBOX_STOP_REASON"], undefined);
    await run(withKube((kube) => kube.patchPodStatus(env.namespace, name, { status: { phase, containerStatuses: [{ name: "bayma", image: "agent", imageID: "", ready: false, ...status }] } })));
    if (sandboxNotMade !== undefined) {
      const uid = restored.metadata?.uid ?? "";
      await run(withKube((kube) =>
        kube.create({
          apiVersion: "v1",
          kind: "Event",
          metadata: { name: `${name}.sandbox`, namespace: env.namespace },
          involvedObject: { apiVersion: "v1", kind: "Pod", name, namespace: env.namespace, uid },
          reason: "FailedCreatePodSandBox",
          message: sandboxNotMade,
          type: "Warning",
          source: { component: "kubelet", host: "node-a" },
        } as never)
      ));
    }
    return binding;
  });
  // What was attached for it detached once its pod, which its binder deletes, has gone.
  for (const deadline = Date.now() + 10_000; !recorded.asked.includes(`detach node-a ${env.namespace}/${name}`); await new Promise((resolve) => setTimeout(resolve, 100))) {
    assert.ok(Date.now() < deadline, `what was attached for ${name} was not detached: ${recorded.asked.join(", ")}`);
  }
  return { counted, recorded, abandoned, name, bindAgain: () => Effect.runPromise(Effect.result(binder.bind(placement.pool, key, placement))) };
}

test("a restore runsc refuses, its kernel failing to restore the sandbox, falls back at once, abandoned, its snapshot forgotten, the workspace bound to a free pod", async () => {
  const { counted, recorded, abandoned, name, bindAgain } = await failedRestore("fs-refused", {
    restartCount: 1,
    state: { waiting: { reason: "CrashLoopBackOff" } },
    lastState: { terminated: { exitCode: 128, reason: "StartError", message: "failed to start containerd task \"bayma\": OCI runtime restore failed: vfs.CompleteRestore() failed" } },
  });
  assert.deepEqual(counted, { "alasio.sandbox.restore.outcome=fallback,alasio.sandbox.restore.fallback=restore": 1 });
  assert.deepEqual(abandoned, [`node-a ${name}`]);
  assert.ok(recorded.asked.includes("forget fs-refused"), recorded.asked.join("\n"));
  const bound = await bindAgain();
  assert.ok(bound._tag === "Success" && /^none-/u.test(bound.success.pod));
});

test("a restore runsc refuses as it restores the pod's sandbox, before any container of it is made, as its images in the bucket are not as they were put, which a release that checks them itself finds where no prepare looked, falls back at once, as kubelet's Event of the sandbox it could not make says: abandoned, its snapshot forgotten, the workspace bound to a free pod", async () => {
  const sandbox = "187bc673c03c8ff08b4cd861920a79e36fdfb55b0e451aace82ba212b35b3fd2";
  const begun = Date.now();
  // As kubelet says it of a pod whose RunPodSandbox failed: no container of it made, and nothing of why but the Event.
  const { counted, recorded, abandoned, name, bindAgain } = await failedRestore("fs-stale", { restartCount: 0, state: { waiting: { reason: "ContainerCreating" } } }, {
    phase: "Pending",
    sandboxNotMade: `Failed to create pod sandbox: rpc error: code = Unknown desc = failed to start sandbox "${sandbox}": failed to start sandbox container task "${sandbox}": OCI runtime restore failed: starting container: restoring container "${sandbox}" from s3://snapshots/main/fs-stale/layers/${"a".repeat(64)}/: layer 0: pages.img: reading its last byte, at 54628351: stale file handle`,
  });
  // At once, not once the restore's wait for its pod to run has ended.
  assert.ok(Date.now() - begun < 30_000, `fell back after ${Date.now() - begun} ms`);
  assert.deepEqual(counted, { "alasio.sandbox.restore.outcome=fallback,alasio.sandbox.restore.fallback=restore": 1 });
  assert.deepEqual(abandoned, [`node-a ${name}`]);
  assert.ok(recorded.asked.includes("forget fs-stale"), recorded.asked.join("\n"));
  const bound = await bindAgain();
  assert.ok(bound._tag === "Success" && /^none-/u.test(bound.success.pod));
});

test("a restore whose sandbox kubelet could not make for what may pass, runsc failing a read of the bucket as the node agent's proxy is away, waits for kubelet to make it again, its snapshot kept, rather than fall back on the first Event: restored once the pod runs", async () => {
  const env = await environment(2, { gvisor: true });
  await run(withKube((kube) => kube.create({ apiVersion: "node.k8s.io/v1", kind: "RuntimeClass", metadata: { name: "gvisor-r1" }, handler: "runsc-r1" } as never)).pipe(Effect.ignore));
  const snapshot = "20261017T120000000Z-0000000e";
  const recorded = restoringAgents(manifestOf(env, "fs-blip", snapshot), { snapshot, release: "r1" });
  const abandoned: string[] = [];
  const agents: NodeAgents = { ...recorded.agents, abandon: (node, request) => Effect.sync(() => (abandoned.push(`${node} ${request.pod}`), [])) };
  const { binder, sessions } = await sessionsOf(options(env, 7290), agents);
  const key = sessionKey("fs-blip");
  const placement = await Effect.runPromise(sessions.place(key, { environment: env.name, mode: "none" }));
  const binding = Effect.runFork(binder.bind(placement.pool, key, placement));
  const restored = await restorePodOf(env);
  const name = restored.metadata?.name ?? "";
  const sandbox = "d64e6aa068a94166b9574c824cf81b12b5aa1394b31a3284d3d8e7ad93538ca5";
  // As kubelet says it of a pod whose RunPodSandbox failed, which it tries again: runsc's read of the bucket failed with an
  // I/O error, as the checkpoint gofer answers one it could not reach the store for, not an integrity refusal.
  await run(withKube((kube) => kube.patchPodStatus(env.namespace, name, { status: { phase: "Pending", containerStatuses: [{ name: "bayma", image: "agent", imageID: "", ready: false, restartCount: 0, state: { waiting: { reason: "ContainerCreating" } } }] } })));
  await run(withKube((kube) =>
    kube.create({
      apiVersion: "v1",
      kind: "Event",
      metadata: { name: `${name}.sandbox`, namespace: env.namespace },
      involvedObject: { apiVersion: "v1", kind: "Pod", name, namespace: env.namespace, uid: restored.metadata?.uid ?? "" },
      reason: "FailedCreatePodSandBox",
      message: `Failed to create pod sandbox: rpc error: code = Unknown desc = failed to start sandbox "${sandbox}": failed to start sandbox container task "${sandbox}": OCI runtime restore failed: starting container: restoring container "${sandbox}" from s3://snapshots/main/fs-blip/layers/${"b".repeat(64)}/: layer 0: pages.img: reading its last byte, at 54628351: input/output error`,
      type: "Warning",
      source: { component: "kubelet", host: "node-a" },
    } as never)
  ));
  // Several of its reads of the Events, which it reads once a second: nothing given up, nothing forgotten.
  await new Promise((resolve) => setTimeout(resolve, 3_500));
  assert.equal(binding.pollUnsafe(), undefined);
  assert.deepEqual(abandoned, []);
  assert.ok(!recorded.asked.some((asked) => asked.startsWith("forget ")), recorded.asked.join("\n"));
  // kubelet's next try makes the sandbox: the pod runs, restored from the snapshot kept.
  await runs(env, name);
  assert.equal((await Effect.runPromise(Fiber.join(binding))).pod, name);
  await spent(recorded.asked, "node-a", snapshot);
});

test("what runsc says of a restore whose snapshot is not as it was taken is told from what may pass, in its words: each file it reads missing or replaced, malformed metadata, another layer's, a state file failing its check, a file failing validation; not a read that failed, nor a bare stale handle", () => {
  const layer = "c".repeat(64);
  // As kubelet says it of a sandbox it could not make, runsc's words after it.
  const event = (said: string) =>
    `Failed to create pod sandbox: rpc error: code = Unknown desc = failed to start sandbox "s": failed to start sandbox container task "s": OCI runtime restore failed: starting container: restoring container "s" from s3://snapshots/main/fs-x/layers/${"a".repeat(64)}/: ${said}`;
  const refused = [
    "reading pages_meta.img: failed to read pages metadata header: stale file handle",
    "reading pages_meta.img: failed to read pages metadata header: no such file or directory",
    "reading pages_meta.img: failed to read pages metadata body: stale file handle",
    "reading pages_meta.img: failed to read pages metadata trailer: stale file handle",
    `layer 1 (${layer}): reading layers/${layer}/pages_meta.img: failed to read pages metadata header: no such file or directory`,
    "layer 0: pages.img: reading its last byte, at 54628351: stale file handle",
    `layer 2: layers/${layer}/pages.img: reading its last byte, at 4095: no such file or directory`,
    "creating statefile reader: statefile.NewReader failed: stale file handle",
    "creating statefile reader: statefile.NewReader failed: no such file or directory",
    "creating statefile reader: statefile.NewReader failed: bad magic header",
    "reading pages_meta.img: invalid checkpoint pages metadata: body CRC is 0x0000000000000001, want 0x0000000000000002",
    `layer 1: layers/${layer}/pages_meta.img has digest ${"d".repeat(64)}`,
    "statefile integrity check failed: hash mismatch",
    `restore failed due to external file system state in corruption: gofer.dentry("/a" in mount "/").restoreFile: file size validation failed: size changed from 1 to 2`,
  ];
  for (const said of refused) assert.ok(SNAPSHOT_NOT_AS_TAKEN.test(event(said)), said);
  const passing = [
    "layer 0: pages.img: reading its last byte, at 54628351: input/output error",
    `layer 1 (${layer}): reading layers/${layer}/pages_meta.img: failed to read pages metadata header: input/output error`,
    "creating statefile reader: statefile.NewReader failed: input/output error",
    "failed to load kernel: reading /workspace/notes: stale file handle",
  ];
  for (const said of passing) assert.ok(!SNAPSHOT_NOT_AS_TAKEN.test(event(said)), said);
});

test("a restore whose container ran, then ended, before it was seen running falls back, as its node's agent may have resumed it meanwhile: its snapshot forgotten, never restored again", async () => {
  const { counted, recorded } = await failedRestore("fs-ran", {
    restartCount: 0,
    state: { terminated: { exitCode: 137, reason: "Error", startedAt: "2026-10-17T12:00:01Z", finishedAt: "2026-10-17T12:00:02Z" } },
  });
  assert.deepEqual(counted, { "alasio.sandbox.restore.outcome=fallback,alasio.sandbox.restore.fallback=restore": 1 });
  assert.ok(recorded.asked.includes("forget fs-ran"), recorded.asked.join("\n"));
});

test("a restore whose resume its node's agent refused before it ran, as it refuses a request it does not take, or left paused, or that was never sent, as its node has no agent ready, or that it did not answer, is deferred, abandoned, its snapshot kept; one whose resume failed once its sandbox ran falls back, never restored again", async () => {
  for (const [status, outcome] of [[400, "deferred"], [504, "deferred"], ["unsent", "deferred"], [undefined, "deferred"], [500, "fallback"]] as const) {
    const env = await environment(1, { gvisor: true });
    await run(withKube((kube) => kube.create({ apiVersion: "node.k8s.io/v1", kind: "RuntimeClass", metadata: { name: "gvisor-r1" }, handler: "runsc-r1" } as never)).pipe(Effect.ignore));
    const snapshot = "20261017T120000000Z-00000013";
    const recorded = restoringAgents(manifestOf(env, "fs-unresumed", snapshot), { snapshot, release: "r1" });
    const abandoned: string[] = [];
    const agents: NodeAgents = {
      ...recorded.agents,
      resume: (node) =>
        Effect.fail(
          status === "unsent"
            ? new NodeAgentError({ node, call: "resume", reason: "no agent is ready there", unsent: true })
            : new NodeAgentError({ node, call: "resume", ...(status === undefined ? {} : { status }), reason: "it was refused" }),
        ),
      abandon: (node, request) => Effect.sync(() => (abandoned.push(`${node} ${request.pod}`), [])),
    };
    const { binder, sessions } = await sessionsOf(options(env, 7290), agents);
    const key = sessionKey("fs-unresumed");
    const placement = await Effect.runPromise(sessions.place(key, { environment: env.name, mode: "none" }));
    const counted = await added("alasio.sandbox.restores", () => Effect.runPromise(Effect.flip(binder.bind(placement.pool, key, placement))));
    assert.deepEqual(counted, { [`alasio.sandbox.restore.outcome=${outcome},alasio.sandbox.restore.fallback=restore`]: 1 }, String(status));
    assert.equal(abandoned.length, outcome === "deferred" ? 1 : 0, String(status));
    assert.equal(recorded.state.current === null, outcome === "fallback", String(status));
  }
});

test("a restore whose pod cannot be read for a moment, as the API server's hiccup fails a read, is read again, its sandbox resumed and bound, never abandoned", async () => {
  const env = await environment(1, { gvisor: true });
  await run(withKube((kube) => kube.create({ apiVersion: "node.k8s.io/v1", kind: "RuntimeClass", metadata: { name: "gvisor-r1" }, handler: "runsc-r1" } as never)).pipe(Effect.ignore));
  const snapshot = "20261017T120000000Z-00000014";
  const recorded = restoringAgents(manifestOf(env, "fs-unread", snapshot), { snapshot, release: "r1" });
  const abandoned: string[] = [];
  const agents: NodeAgents = { ...recorded.agents, abandon: (node, request) => Effect.sync(() => (abandoned.push(`${node} ${request.pod}`), [])) };
  // Its restore's pod's reads fail, three of them, as the agent resumes it.
  let failing = 3;
  const { binder, sessions } = await sessionsOf(options(env, 7290), agents, (kube) => ({
    ...kube,
    read: (apiVersion, kind, namespace, name) =>
      kind === "Pod" && name.includes("-restore-") && failing-- > 0 ? Effect.fail(new KubeApiError({ status: 500, cause: new Error("etcdserver: leader changed") })) : kube.read(apiVersion, kind, namespace, name),
  }));
  const key = sessionKey("fs-unread");
  const placement = await Effect.runPromise(sessions.place(key, { environment: env.name, mode: "none" }));
  const binding = Effect.runPromise(binder.bind(placement.pool, key, placement));
  const name = (await restorePodOf(env)).metadata?.name ?? "";
  await run(withKube((kube) => kube.patchPodStatus(env.namespace, name, { status: { phase: "Running", podIP: "127.0.0.1", podIPs: [{ ip: "127.0.0.1" }], containerStatuses: [{ name: "bayma", image: "agent", imageID: "", ready: false, restartCount: 0, containerID: "containerd://c-unread", state: { running: {} } }] } })));
  assert.equal((await binding).pod, name);
  assert.ok(failing < 3, "its pod's reads did not fail");
  assert.deepEqual(abandoned, []);
});

test("a restore whose pod cannot start otherwise, as a node's hiccup fails it, is deferred, abandoned, its snapshot kept for the next bind to restore", async () => {
  const { counted, recorded, abandoned, name } = await failedRestore("fs-hiccup", {
    restartCount: 0,
    state: { waiting: { reason: "CreateContainerError", message: "context deadline exceeded" } },
  });
  assert.deepEqual(counted, { "alasio.sandbox.restore.outcome=deferred,alasio.sandbox.restore.fallback=restore": 1 });
  assert.deepEqual(abandoned, [`node-a ${name}`]);
  assert.ok(!recorded.asked.some((asked) => asked.startsWith("forget")), recorded.asked.join("\n"));
  // Its snapshot, and its record of it, kept, for its next bind to restore, within DEFER_FOR_MS.
  assert.notEqual(recorded.state.current, null);
  assert.notEqual(recorded.state.released, null);
});

test("a restore reads nothing of the bucket but its prepare's own reads: of a workspace released into none, none, whatever the bucket holds; of one released into a snapshot, the manifest its record holds, or the one its node's agent compacted from it since, as its record is read with it", async () => {
  const env = await environment(1, { gvisor: true });
  await run(withKube((kube) => kube.create({ apiVersion: "node.k8s.io/v1", kind: "RuntimeClass", metadata: { name: "gvisor-r1" }, handler: "runsc-r1" } as never)).pipe(Effect.ignore));
  const snapshot = "20261017T120000000Z-0000002a";
  const compacted = { ...manifestOf(env, "fs-compacted", "20261017T123000000Z-0000002b"), compactedFrom: snapshot, layers: [{ digest: `sha256:${"d".repeat(64)}`, files: [] }], bytes: 0 };
  // Released into the snapshot a compaction compacted, its record read with the compaction's manifest, as its agents read it.
  const recorded = restoringAgents(manifestOf(env, "fs-compacted", snapshot), { snapshot, release: "r1", manifest: compacted });
  const prepared: Manifest[] = [];
  const agents: NodeAgents = {
    ...recorded.agents,
    current: () => Effect.die("a restore reads no current snapshot"),
    prepare: (node, ref, manifest, gofer) => Effect.sync(() => void prepared.push(manifest)).pipe(Effect.andThen(recorded.agents.prepare(node, ref, manifest, gofer))),
  };
  const { binder, sessions } = await sessionsOf(options(env, 7290), agents);
  const key = sessionKey("fs-compacted");
  const placement = await Effect.runPromise(sessions.place(key, { environment: env.name, mode: "none" }));
  const binding = Effect.runPromise(binder.bind(placement.pool, key, placement));
  const restored = await restorePodOf(env);
  await runs(env, restored.metadata?.name ?? "");
  await binding;
  // The compacted one prepared, resumed and spent, the one it was compacted from never read.
  assert.deepEqual(prepared, [compacted]);
  await spent(recorded.asked, "node-a", compacted.snapshot);
  assert.ok(recorded.asked.includes(`resume node-a ${restored.metadata?.name} ${compacted.snapshot} on 7290, of 0 bytes`), recorded.asked.join("\n"));
  // Released into none, bound to a free pod, its record and the bucket left as they are.
  const fresh = restoringAgents(manifestOf(env, "fs-unreleased", snapshot), null);
  const unreleased = await sessionsOf(options(env, 7290), { ...fresh.agents, current: () => Effect.die("a bind reads no current snapshot") });
  const free = sessionKey("fs-unreleased");
  const freePlacement = await Effect.runPromise(unreleased.sessions.place(free, { environment: env.name, mode: "none" }));
  const counted = await added("alasio.sandbox.restores", async () => assert.equal((await Effect.runPromise(unreleased.binder.bind(freePlacement.pool, free, freePlacement))).pod, "none-0"));
  assert.deepEqual(counted, {});
  assert.deepEqual(fresh.asked, []);
});

test("a release whose record cannot be written keeps its binding, and what it saved, nothing forgotten: its pod, ended, is released into that once its record can be written, as it is next looked at", async () => {
  const env = await environment(1, { gvisor: true });
  const stand = await bayma();
  const recorded = agents();
  const away = { now: true };
  const saved = { pod: "" };
  const unwritable: NodeAgents = {
    ...recorded.agents,
    // What its save committed, of that pod.
    current: () => Effect.succeed(saved.pod === "" ? null : { snapshot: "s-1", release: "r1", pod: saved.pod } as unknown as Manifest),
    setReleased: (ref, into) => recorded.agents.setReleased(ref, into).pipe(Effect.andThen(away.now ? Effect.fail(new NodeAgentError({ node: "node-a", call: "record the release", status: 503, reason: "workspace storage is not mounted on this node now" })) : Effect.void)),
  };
  try {
    const { binder, sessions } = await sessionsOf({ ...options(env, stand.port), releaseAfterMs: 0 }, unwritable);
    const key = sessionKey("fs-unrecorded");
    const placement = await Effect.runPromise(sessions.place(key, { environment: env.name, mode: "none" }));
    const bound = await Effect.runPromise(binder.bind(placement.pool, key, placement));
    saved.pod = bound.pod;
    stand.status = { execsRunning: 0, execsQueued: 0, idleSinceMs: Date.now() - 600_000 };
    assert.deepEqual(await Effect.runPromise(sessions.sweep), []);
    // Tried four times in all, then kept.
    assert.deepEqual(recorded.asked, [`checkpoint node-a ${bound.pod}`, ...Array.from({ length: 4 }, () => `record ${env.namespace}/fs-unrecorded released into s-1`)]);
    assert.equal((await keptAfter(env.none, key))?.spec?.holderIdentity, bound.pod);
    recorded.asked.length = 0;
    away.now = false;
    await Effect.runPromise(Effect.provide(sessions.live, Layer.fresh(KubeClient.layer)));
    await letGo(env.none, key);
    assert.deepEqual(recorded.asked, [`record ${env.namespace}/fs-unrecorded released into s-1`, `detach node-a ${env.namespace}/${bound.pod}`]);
  } finally {
    stand.close();
  }
});

test("a restore whose every node's agent is of another release, as one not yet rolled as alasio is upgraded, is deferred, its snapshot and its record kept, not fallen back", async () => {
  const env = await environment(1, { gvisor: true });
  const snapshot = "20261017T120000000Z-00000017";
  const recorded = restoringAgents(manifestOf(env, "fs-rolling", snapshot), { snapshot, release: "r1" });
  const { binder, sessions } = await sessionsOf(options(env, 7290), { ...recorded.agents, releaseNodes: Effect.succeed({ nodes: [], others: ["node-a"], unready: [], unseen: 0 }) });
  const key = sessionKey("fs-rolling");
  const placement = await Effect.runPromise(sessions.place(key, { environment: env.name, mode: "none" }));
  const counted = await added("alasio.sandbox.restores", async () => {
    const refused = await Effect.runPromise(Effect.flip(binder.bind(placement.pool, key, placement)));
    assert.match(refused.message, /deferred, to be tried again: .*of the nodes whose agents answered, those of node-a being of another release/u);
  });
  assert.deepEqual(counted, { "alasio.sandbox.restore.outcome=deferred,alasio.sandbox.restore.fallback=node": 1 });
  assert.equal(recorded.state.current?.snapshot, snapshot);
  assert.equal(recorded.state.released?.snapshot, snapshot);
  assert.ok(!recorded.asked.some((asked) => asked.startsWith("forget") || asked.startsWith("prepare")), recorded.asked.join("\n"));
});

test("a restore no node that answered can take, while another node's agent is not ready, as one starting or crashing is, is deferred, its snapshot kept, not fallen back", async () => {
  const env = await environment(1, { gvisor: true });
  const snapshot = "20261017T120000000Z-00000018";
  const recorded = restoringAgents(manifestOf(env, "fs-unready-agent", snapshot), { snapshot, release: "r1" });
  // Node-a's agent says it has no gVisor r1; node-b's is not ready.
  const agents: NodeAgents = {
    ...recorded.agents,
    releaseNodes: Effect.succeed({ nodes: ["node-a"], others: [], unready: ["node-b"], unseen: 0 }),
    held: (node) => Effect.succeed({ node, releases: [{ release: "r2", cpuFeatures: ["sse"] }], cached: [] }),
  };
  const { binder, sessions } = await sessionsOf(options(env, 7290), agents);
  const key = sessionKey("fs-unready-agent");
  const placement = await Effect.runPromise(sessions.place(key, { environment: env.name, mode: "none" }));
  const counted = await added("alasio.sandbox.restores", async () => {
    const refused = await Effect.runPromise(Effect.flip(binder.bind(placement.pool, key, placement)));
    assert.match(refused.message, /deferred, to be tried again: .*of the nodes whose agents answered, those of node-b not ready/u);
  });
  assert.deepEqual(counted, { "alasio.sandbox.restore.outcome=deferred,alasio.sandbox.restore.fallback=node": 1 });
  assert.equal(recorded.state.current?.snapshot, snapshot);
});

test("a restore no node that answered can take, while a node the agents' DaemonSet runs on has no agent listed yet, as one whose old pod is gone and whose new one is not yet made, is deferred, its snapshot kept", async () => {
  const env = await environment(1, { gvisor: true });
  const snapshot = "20261017T120000000Z-00000019";
  const recorded = restoringAgents(manifestOf(env, "fs-unseen-agent", snapshot), { snapshot, release: "r1" });
  const agents: NodeAgents = {
    ...recorded.agents,
    releaseNodes: Effect.succeed({ nodes: ["node-a"], others: [], unready: [], unseen: 1 }),
    held: (node) => Effect.succeed({ node, releases: [{ release: "r2", cpuFeatures: ["sse"] }], cached: [] }),
  };
  const { binder, sessions } = await sessionsOf(options(env, 7290), agents);
  const key = sessionKey("fs-unseen-agent");
  const placement = await Effect.runPromise(sessions.place(key, { environment: env.name, mode: "none" }));
  const counted = await added("alasio.sandbox.restores", async () => {
    const refused = await Effect.runPromise(Effect.flip(binder.bind(placement.pool, key, placement)));
    assert.match(refused.message, /deferred, to be tried again: .*1 more of the agents' nodes having none yet/u);
  });
  assert.deepEqual(counted, { "alasio.sandbox.restore.outcome=deferred,alasio.sandbox.restore.fallback=node": 1 });
  assert.equal(recorded.state.current?.snapshot, snapshot);
});

/** An effect that says it has begun, then waits for `other` to have begun too, failing as `what` if it does not within two seconds: what two asked at once finish, and two asked one after the other do not. */
const together = <A>(begun: Deferred.Deferred<void>, other: Deferred.Deferred<void>, what: string, value: A): Effect.Effect<A, NodeAgentError> =>
  Deferred.succeed(begun, undefined).pipe(
    Effect.andThen(Deferred.await(other)),
    Effect.timeoutOrElse({ duration: "2 seconds", orElse: () => Effect.fail(new NodeAgentError({ node: "node-a", call: what, reason: "it was asked alone" })) }),
    Effect.as(value),
  );

test("a restore reads what each node holds at once", async () => {
  const env = await environment(1, { gvisor: true });
  const snapshot = "20261017T120000000Z-0000000a";
  const recorded = restoringAgents(manifestOf(env, "fs-together", snapshot), { snapshot, release: "r1" }, { prepare: "fails" });
  const [nodeA, nodeB] = [Deferred.makeUnsafe<void>(), Deferred.makeUnsafe<void>()];
  const prepared: string[] = [];
  const agents: NodeAgents = {
    ...recorded.agents,
    nodes: Effect.succeed(["node-a", "node-b"]),
    releaseNodes: Effect.succeed({ nodes: ["node-a", "node-b"], others: [], unready: [], unseen: 0 }),
    held: (node) => together(node === "node-a" ? nodeA : nodeB, node === "node-a" ? nodeB : nodeA, "say what it holds", null).pipe(Effect.andThen(recorded.agents.held(node))),
    prepare: (node, ref, manifest, gofer) => Effect.sync(() => void prepared.push(node)).pipe(Effect.andThen(recorded.agents.prepare(node, ref, manifest, gofer))),
  };
  const { binder, sessions } = await sessionsOf(options(env, 7290), agents);
  const key = sessionKey("fs-together");
  const placement = await Effect.runPromise(sessions.place(key, { environment: env.name, mode: "none" }));
  // Both nodes found able to restore it, each tried in turn, neither prepared, as the bucket fails: deferred.
  const refused = await Effect.runPromise(Effect.flip(binder.bind(placement.pool, key, placement)));
  assert.match(refused.message, /deferred, to be tried again: .*the snapshots bucket failed/u);
  assert.deepEqual(prepared, ["node-a", "node-b"]);
});

test("a restore attaches its workspace into its pod's directory while its snapshot is prepared", async () => {
  const env = await environment(1, { gvisor: true });
  await run(withKube((kube) => kube.create({ apiVersion: "node.k8s.io/v1", kind: "RuntimeClass", metadata: { name: "gvisor-r1" }, handler: "runsc-r1" } as never)).pipe(Effect.ignore));
  const snapshot = "20261017T120000000Z-0000000e";
  const recorded = restoringAgents(manifestOf(env, "fs-beside", snapshot), { snapshot, release: "r1" });
  const [preparing, attaching] = [Deferred.makeUnsafe<void>(), Deferred.makeUnsafe<void>()];
  const agents: NodeAgents = {
    ...recorded.agents,
    prepare: (node, ref, manifest, gofer) => together(preparing, attaching, "prepare", null).pipe(Effect.andThen(recorded.agents.prepare(node, ref, manifest, gofer))),
    attach: (node, request) => together(attaching, preparing, "attach", null).pipe(Effect.andThen(recorded.agents.attach(node, request))),
  };
  const { binder, sessions } = await sessionsOf(options(env, 7290), agents);
  const key = sessionKey("fs-beside");
  const placement = await Effect.runPromise(sessions.place(key, { environment: env.name, mode: "none" }));
  const binding = Effect.runFork(binder.bind(placement.pool, key, placement));
  const came = await Promise.race([
    restorePodOf(env).then((pod) => `made ${pod.metadata?.name}`),
    Effect.runPromise(Effect.flip(Fiber.join(binding))).then((refused) => `refused: ${refused.message}`),
  ]);
  assert.equal(came, `made ${recorded.attached[0]?.pod}`);
  await Effect.runPromise(Fiber.interrupt(binding));
});

test("a restore's bind is through, its record cleared, before its snapshot is spent by its node's agent, tried again until it is, which leaves the snapshot a release committed meanwhile", async () => {
  const env = await environment(1, { gvisor: true });
  await run(withKube((kube) => kube.create({ apiVersion: "node.k8s.io/v1", kind: "RuntimeClass", metadata: { name: "gvisor-r1" }, handler: "runsc-r1" } as never)).pipe(Effect.ignore));
  const snapshot = "20261017T120000000Z-00000010";
  const newer = "20261017T130000000Z-00000011";
  const recorded = restoringAgents(manifestOf(env, "fs-spent", snapshot), { snapshot, release: "r1" });
  // Its spend fails twice, as an agent started again does, then waits until the test lets it.
  const released = Deferred.makeUnsafe<void>();
  let spends = 0;
  const agents: NodeAgents = {
    ...recorded.agents,
    spend: (node, ref, spending) =>
      Effect.suspend(() => (++spends <= 2 ? Effect.fail(new NodeAgentError({ node, call: "spend", status: 503, reason: "no agent is ready there" })) : Deferred.await(released))).pipe(
        Effect.andThen(recorded.agents.spend(node, ref, spending)),
      ),
  };
  const { binder, sessions } = await sessionsOf(options(env, 7290), agents);
  const key = sessionKey("fs-spent");
  const placement = await Effect.runPromise(sessions.place(key, { environment: env.name, mode: "none" }));
  const binding = Effect.runPromise(binder.bind(placement.pool, key, placement));
  const name = (await restorePodOf(env)).metadata?.name ?? "";
  await run(withKube((kube) => kube.patchPodStatus(env.namespace, name, { status: { phase: "Running", podIP: "127.0.0.1", podIPs: [{ ip: "127.0.0.1" }], containerStatuses: [{ name: "bayma", image: "agent", imageID: "", ready: false, restartCount: 0, containerID: "containerd://c-spent", state: { running: {} } }], conditions: [{ type: "ContainersReady", status: "True" }] } })));
  // Bound once resumed, its record cleared, its spend not done.
  assert.equal((await binding).pod, name);
  assert.equal(recorded.state.released, null);
  assert.equal(recorded.state.current?.snapshot, snapshot);
  // Released meanwhile into a newer snapshot, which it commits, as its release's save does: it stands.
  recorded.state.current = manifestOf(env, "fs-spent", newer);
  Deferred.doneUnsafe(released, Effect.void);
  await spent(recorded.asked, "node-a", snapshot);
  assert.equal(spends, 3);
  assert.equal(recorded.state.current.snapshot, newer);
});

test("a restored pod whose snapshot is not spent, as a gateway that stopped before it was leaves it, has it spent by its node's agent as a gateway next looks at its bound pods, its resumed condition saying so; one whose sandbox was not resumed has none spent", async () => {
  const env = await environment(1, { gvisor: true });
  await run(withKube((kube) => kube.create({ apiVersion: "node.k8s.io/v1", kind: "RuntimeClass", metadata: { name: "gvisor-r1" }, handler: "runsc-r1" } as never)).pipe(Effect.ignore));
  const snapshot = "20261017T120000000Z-00000012";
  const recorded = restoringAgents(manifestOf(env, "fs-unspent", snapshot), { snapshot, release: "r1" });
  // Restored by a gateway that stops before its spend is through.
  const { binder, sessions: stopping } = await sessionsOf(options(env, 7290), { ...recorded.agents, spend: () => Effect.never });
  const key = sessionKey("fs-unspent");
  const placement = await Effect.runPromise(stopping.place(key, { environment: env.name, mode: "none" }));
  const binding = Effect.runPromise(binder.bind(placement.pool, key, placement));
  const name = (await restorePodOf(env)).metadata?.name ?? "";
  // Scheduled onto its node, as the scheduler binds it.
  await coreApi().bindNamespacedPod({ name, namespace: env.namespace, node: "node-a" });
  await run(withKube((kube) => kube.patchPodStatus(env.namespace, name, { status: { phase: "Running", podIP: "127.0.0.1", podIPs: [{ ip: "127.0.0.1" }], containerStatuses: [{ name: "bayma", image: "agent", imageID: "", ready: false, restartCount: 0, containerID: "containerd://c-unspent", state: { running: {} } }], conditions: [{ type: "ContainersReady", status: "True" }] } })));
  assert.equal((await binding).pod, name);
  assert.equal(recorded.state.current?.snapshot, snapshot);
  const read = async () => (await run(withKube((kube) => kube.read("v1", "Pod", env.namespace, name)))) as V1Pod | null;
  assert.equal(resumedReason(await read()), "SnapshotUnspent");
  // The gateway after it, as it looks at its bound pods.
  const { sessions } = await sessionsOf(options(env, 7290), recorded.agents);
  const look = () => Effect.runPromise(Effect.provide(sessions.live, Layer.fresh(KubeClient.layer)));
  await look();
  await spent(recorded.asked, "node-a", snapshot);
  assert.equal(recorded.state.current, null);
  for (const deadline = Date.now() + 10_000; resumedReason(await read()) !== "SnapshotSpent"; await new Promise((resolve) => setTimeout(resolve, 50))) {
    assert.ok(Date.now() < deadline, `${name} does not say its snapshot is spent`);
  }
  // Spent, it is spent no more as it is looked at again.
  const asked = recorded.asked.length;
  await look();
  await new Promise((resolve) => setTimeout(resolve, 500));
  assert.deepEqual(recorded.asked.slice(asked), []);
  // Its sandbox not resumed, as its readiness gate's condition says: none spent.
  await run(withKube((kube) => kube.patchPodStatus(env.namespace, name, { status: { conditions: [{ type: "alasio.dev/resumed", status: "False", reason: "SnapshotUnspent" }] } })));
  await look();
  await new Promise((resolve) => setTimeout(resolve, 500));
  assert.deepEqual(recorded.asked.slice(asked), []);
});

test("a restored pod whose spend keeps failing is spent again only once a minute has passed since its tries last failed, not each time its gateway looks at its bound pods", async () => {
  const env = await environment(1, { gvisor: true });
  await run(withKube((kube) => kube.create({ apiVersion: "node.k8s.io/v1", kind: "RuntimeClass", metadata: { name: "gvisor-r1" }, handler: "runsc-r1" } as never)).pipe(Effect.ignore));
  const snapshot = "20261017T120000000Z-00000015";
  const recorded = restoringAgents(manifestOf(env, "fs-unspendable", snapshot), { snapshot, release: "r1" });
  const { binder, sessions: stopping } = await sessionsOf(options(env, 7290), { ...recorded.agents, spend: () => Effect.never });
  const key = sessionKey("fs-unspendable");
  const placement = await Effect.runPromise(stopping.place(key, { environment: env.name, mode: "none" }));
  const binding = Effect.runPromise(binder.bind(placement.pool, key, placement));
  const name = (await restorePodOf(env)).metadata?.name ?? "";
  await coreApi().bindNamespacedPod({ name, namespace: env.namespace, node: "node-a" });
  await run(withKube((kube) => kube.patchPodStatus(env.namespace, name, { status: { phase: "Running", podIP: "127.0.0.1", podIPs: [{ ip: "127.0.0.1" }], containerStatuses: [{ name: "bayma", image: "agent", imageID: "", ready: false, restartCount: 0, containerID: "containerd://c-unspendable", state: { running: {} } }], conditions: [{ type: "ContainersReady", status: "True" }] } })));
  assert.equal((await binding).pod, name);
  // The gateway after it, whose node agent fails every spend.
  let spends = 0;
  const { sessions } = await sessionsOf(options(env, 7290), { ...recorded.agents, spend: (node) => Effect.fail(new NodeAgentError({ node, call: "spend", status: 502, reason: "the snapshots bucket failed" })).pipe(Effect.ensuring(Effect.sync(() => void spends++))) });
  const look = () => Effect.runPromise(Effect.provide(sessions.live, Layer.fresh(KubeClient.layer)));
  await look();
  // Its first spend and its five tries more, then none as it is looked at again within the minute.
  for (const deadline = Date.now() + 15_000; spends < 6; await new Promise((resolve) => setTimeout(resolve, 100))) assert.ok(Date.now() < deadline, `spent ${spends} times`);
  await new Promise((resolve) => setTimeout(resolve, 300));
  await look();
  await look();
  await new Promise((resolve) => setTimeout(resolve, 500));
  assert.equal(spends, 6);
  assert.equal(resumedReason((await run(withKube((kube) => kube.read("v1", "Pod", env.namespace, name)))) as V1Pod | null), "SnapshotUnspent");
});

test("a restore whose readiness cannot be set is deferred, its record, which names its snapshot until its pod is taken as restored, and its snapshot kept for the next try", async () => {
  const env = await environment(1, { gvisor: true });
  await run(withKube((kube) => kube.create({ apiVersion: "node.k8s.io/v1", kind: "RuntimeClass", metadata: { name: "gvisor-r1" }, handler: "runsc-r1" } as never)).pipe(Effect.ignore));
  const snapshot = "20261017T120000000Z-00000016";
  const recorded = restoringAgents(manifestOf(env, "fs-unready", snapshot), { snapshot, release: "r1" });
  const { binder, sessions } = await sessionsOf(options(env, 7290), { ...recorded.agents, abandon: () => Effect.succeed([]) }, (kube) => ({
    ...kube,
    patchPodStatus: (namespace, name, patch) =>
      name.includes("-restore-") && JSON.stringify(patch).includes("SnapshotUnspent") ? Effect.fail(new KubeApiError({ status: 500, cause: new Error("etcdserver: leader changed") })) : kube.patchPodStatus(namespace, name, patch),
  }));
  const key = sessionKey("fs-unready");
  const placement = await Effect.runPromise(sessions.place(key, { environment: env.name, mode: "none" }));
  const binding = Effect.runPromise(Effect.flip(binder.bind(placement.pool, key, placement)));
  const name = (await restorePodOf(env)).metadata?.name ?? "";
  await run(withKube((kube) => kube.patchPodStatus(env.namespace, name, { status: { phase: "Running", podIP: "127.0.0.1", podIPs: [{ ip: "127.0.0.1" }], containerStatuses: [{ name: "bayma", image: "agent", imageID: "", ready: false, restartCount: 0, containerID: "containerd://c-unready", state: { running: {} } }] } })));
  assert.match((await binding).message, /its readiness could not be set/u);
  assert.deepEqual(recorded.asked.filter((asked) => asked.startsWith("record") || asked.startsWith("forget")), []);
  assert.equal(recorded.state.released?.snapshot, snapshot);
});

test("a restore whose record cannot be told cleared once its sandbox resumed leaves its pod, which runs, for the next bind to take on once its Lease goes unrenewed, clearing the record then: nothing is forgotten", async () => {
  const env = await environment(2, { gvisor: true });
  await run(withKube((kube) => kube.create({ apiVersion: "node.k8s.io/v1", kind: "RuntimeClass", metadata: { name: "gvisor-r1" }, handler: "runsc-r1" } as never)).pipe(Effect.ignore));
  const snapshot = "20261017T120000000Z-0000002c";
  const recorded = restoringAgents(manifestOf(env, "fs-uncleared", snapshot), { snapshot, release: "r1" });
  // Its record can be written no more for now, as workspace storage on the node is away.
  const away = { now: true };
  const agents: NodeAgents = {
    ...recorded.agents,
    setReleased: (ref, into) => (away.now ? Effect.fail(new NodeAgentError({ node: "node-a", call: "record the release", status: 503, reason: "workspace storage is not mounted on this node now" })) : recorded.agents.setReleased(ref, into)),
  };
  const { binder, sessions } = await sessionsOf(options(env, 7290), agents);
  const key = sessionKey("fs-uncleared");
  const placement = await Effect.runPromise(sessions.place(key, { environment: env.name, mode: "none" }));
  const binding = Effect.runPromise(Effect.flip(binder.bind(placement.pool, key, placement)));
  const pod = (await restorePodOf(env)).metadata?.name ?? "";
  await runs(env, pod);
  assert.match((await binding).message, /its record of its release could not be cleared/u);
  assert.ok(!recorded.asked.includes("forget fs-uncleared"), recorded.asked.join("\n"));
  assert.equal(recorded.state.released?.snapshot, snapshot);
  const left = await run(readLease(env.none, key));
  assert.ok(left && left.spec?.holderIdentity === undefined);
  // Unrenewed for as long as makes it another's to take.
  away.now = false;
  await run(withKube((kube) => kube.replace({ ...left, spec: { ...left.spec, renewTime: "2026-01-01T00:00:00.000000Z" } } as BindingLease)));
  assert.equal((await Effect.runPromise(binder.bind(placement.pool, key, placement))).pod, pod);
  assert.equal(recorded.state.released, null);
});

test("a forget of a workspace's snapshots goes on in every ready node's cache where the bucket's fails, and asks a node's agent that declines, as other work on the workspace runs, again", async () => {
  const env = await environment(1, { gvisor: true });
  const stand = await bayma();
  const recorded = agents("fails, ending it");
  const declines = { "node-a": 2 } as Record<string, number>;
  const forgetting: NodeAgents = {
    ...recorded.agents,
    // node-c's agent is not ready, and is listed by none.
    nodes: Effect.succeed(["node-a", "node-b"]),
    forget: (ref) => recorded.agents.forget(ref).pipe(Effect.andThen(Effect.fail(new NodeAgentError({ node: "node-a", call: "forget", status: 502, reason: "the snapshots bucket failed" })))),
    discard: (node, ref, keep) =>
      recorded.agents.discard(node, ref, keep).pipe(Effect.map(() => {
        const left = declines[node] ?? 0;
        declines[node] = Math.max(0, left - 1);
        return left === 0;
      })),
  };
  try {
    const { binder, sessions } = await sessionsOf({ ...options(env, stand.port), releaseAfterMs: 0 }, forgetting);
    const key = sessionKey("fs-forgotten");
    const placement = await Effect.runPromise(sessions.place(key, { environment: env.name, mode: "none" }));
    await Effect.runPromise(binder.bind(placement.pool, key, placement));
    stand.status = { execsRunning: 0, execsQueued: 0, idleSinceMs: Date.now() - 600_000 };
    assert.deepEqual(await Effect.runPromise(sessions.sweep), [key]);
    await letGo(env.none, key);
    const count = (said: string) => recorded.asked.filter((each) => each === said).length;
    // The bucket's tried six times in all; node-a's asked, in the background, until it took it, node-b's once.
    assert.equal(count(`forget ${env.namespace}/fs-forgotten`), 6);
    await eventually("node-a's discard taken", () => (count(`discard node-a ${env.namespace}/fs-forgotten keeping none`) === 3 || undefined), { seen: () => recorded.asked });
    assert.equal(count(`discard node-b ${env.namespace}/fs-forgotten keeping none`), 1);
  } finally {
    stand.close();
  }
});

test("a forget of a workspace's snapshots holds off nothing that follows it while a node's agent declines to discard them, as one does while a restore of the workspace there runs on until its pod is gone: the agent is asked again in the background", async () => {
  const env = await environment(1, { gvisor: true });
  const stand = await bayma();
  const recorded = agents("fails, ending it");
  // Declined five times, some 6 s of asking.
  let declines = 5;
  const declining: NodeAgents = {
    ...recorded.agents,
    discard: (node, ref, keep) => recorded.agents.discard(node, ref, keep).pipe(Effect.map(() => declines-- <= 0)),
  };
  try {
    const { binder, sessions } = await sessionsOf({ ...options(env, stand.port), releaseAfterMs: 0 }, declining);
    const key = sessionKey("fs-declined");
    const placement = await Effect.runPromise(sessions.place(key, { environment: env.name, mode: "none" }));
    const bound = await Effect.runPromise(binder.bind(placement.pool, key, placement));
    stand.status = { execsRunning: 0, execsQueued: 0, idleSinceMs: Date.now() - 600_000 };
    assert.deepEqual(await Effect.runPromise(sessions.sweep), [key]);
    await letGo(env.none, key);
    const discards = () => recorded.asked.filter((each) => each === `discard node-a ${env.namespace}/fs-declined keeping none`).length;
    // Released, its pod detached, while node-a's agent is still asked.
    assert.ok(recorded.asked.includes(`detach node-a ${env.namespace}/${bound.pod}`), recorded.asked.join("\n"));
    assert.ok(discards() < 6, recorded.asked.join("\n"));
    await eventually("node-a's discard taken", () => (discards() === 6 || undefined), { seen: () => recorded.asked });
  } finally {
    stand.close();
  }
});

test("a bound pod ending whose save cannot even begin, as its pod cannot be read, keeps its binding, and is saved as it is next looked at, its bayma holding its stop still", async () => {
  const env = await environment(1, { gvisor: true, holdsStop: true });
  const recorded = agents();
  const records = new Map<string, Released | null>();
  const unread = { pod: "" };
  const { binder, sessions } = await sessionsOf(options(env, 7290), recording(recorded, records), (kube) => ({
    ...kube,
    read: (apiVersion, kind, namespace, name) =>
      // Its first read alone, which its save begins with.
      kind === "Pod" && name === unread.pod
        ? Effect.sync(() => void (unread.pod = "")).pipe(Effect.andThen(Effect.fail(new KubeApiError({ status: 503, cause: new Error("etcdserver: request timed out") }))))
        : kube.read(apiVersion, kind, namespace, name),
  }));
  const key = sessionKey("fs-unbegun");
  const placement = await Effect.runPromise(sessions.place(key, { environment: env.name, mode: "none" }));
  const bound = await Effect.runPromise(binder.bind(placement.pool, key, placement));
  await run(withKube((kube) => kube.remove("v1", "Pod", env.namespace, bound.pod)));
  unread.pod = bound.pod;
  const drain = () => Effect.runPromise(Effect.provide(sessions.drain, Layer.fresh(KubeClient.layer)));
  const counted = await added("alasio.sandbox.stop_releases", async () => {
    assert.deepEqual(await drain(), [key]);
    await leaseOnce(env.none, key, (held) => unread.pod === "" && held?.metadata?.annotations?.["alasio.dev/releasing"] === undefined, "its end did not fail");
    assert.deepEqual(recorded.asked, []);
    // Once what its release's failure leaves is set right, in the background.
    await eventually("its end begun again", async () => ((await drain()).length > 0 ? true : undefined));
    await letGo(env.none, key);
  });
  assert.deepEqual(counted, { "alasio.sandbox.stop_release.outcome=error": 1, "alasio.sandbox.stop_release.outcome=snapshotted": 1 });
  assert.equal(records.get(`${env.namespace}/fs-unbegun`)?.snapshot, "s-1");
});

test("what a restore attached beside a prepare that failed is detached: the restore deferred where the failure may pass, fallen back where its snapshot is corrupt", async () => {
  for (const [prepare, outcome] of [["fails", "deferred"], ["finds it corrupt", "fallback"]] as const) {
    const env = await environment(1, { gvisor: true });
    const snapshot = "20261017T120000000Z-0000000f";
    const recorded = restoringAgents(manifestOf(env, "fs-unprepared", snapshot), { snapshot, release: "r1" }, { prepare });
    const { binder, sessions } = await sessionsOf(options(env, 7290), recorded.agents);
    const key = sessionKey("fs-unprepared");
    const placement = await Effect.runPromise(sessions.place(key, { environment: env.name, mode: "none" }));
    const counted = await added("alasio.sandbox.restores", () => Effect.runPromise(Effect.result(binder.bind(placement.pool, key, placement))));
    assert.deepEqual(counted, { [`alasio.sandbox.restore.outcome=${outcome},alasio.sandbox.restore.fallback=prepare`]: 1 }, prepare);
    const [attached] = recorded.attached;
    assert.ok(attached?.made, `nothing was attached beside the prepare that ${prepare}`);
    for (const deadline = Date.now() + 10_000; !recorded.asked.includes(`detach node-a ${env.namespace}/${attached.pod}`); await new Promise((resolve) => setTimeout(resolve, 100))) {
      assert.ok(Date.now() < deadline, `what was attached into ${attached.pod} was not detached: ${recorded.asked.join(", ")}`);
    }
    // No pod made for it; one that fell back bound to the pool's free pod, its snapshot forgotten.
    const bound = (await run(withKube((kube) => kube.list("v1", "Pod", env.namespace, "alasio.dev/binding")))) as V1Pod[];
    assert.deepEqual(bound.map((pod) => pod.metadata?.name), outcome === "fallback" ? ["none-0"] : [], prepare);
    assert.equal(recorded.state.current === null, outcome === "fallback", prepare);
  }
});

test("a restore whose snapshot cannot be prepared now is deferred, the bind refused to be tried again, its snapshot kept; and one deferred for long enough falls back", async () => {
  const env = await environment(1, { gvisor: true });
  const snapshot = "20261017T120000000Z-0000000a";
  const recorded = restoringAgents(manifestOf(env, "fs-deferred", snapshot), { snapshot, release: "r1" }, { prepare: "fails" });
  const { binder, sessions } = await sessionsOf(options(env, 7290), recorded.agents);
  const key = sessionKey("fs-deferred");
  const placement = await Effect.runPromise(sessions.place(key, { environment: env.name, mode: "none" }));
  // Its deferrals timed by a clock of the test's, from its first.
  const later = await added("alasio.sandbox.restores", () =>
    Effect.runPromise(Effect.gen(function*() {
      const refused = yield* Effect.flip(binder.bind(placement.pool, key, placement));
      assert.match(refused.message, /deferred, to be tried again: .*the snapshots bucket failed/u);
      assert.equal(recorded.state.current?.snapshot, snapshot);
      assert.equal(yield* Effect.promise(() => run(readLease(env.none, key))), null);
      // Deferred for long enough: bound to a free pod, its snapshot forgotten.
      yield* TestClock.adjust(DEFER_FOR_MS);
      return yield* binder.bind(placement.pool, key, placement);
    }).pipe(Effect.provide(TestClock.layer()))));
  assert.deepEqual(later, {
    "alasio.sandbox.restore.outcome=deferred,alasio.sandbox.restore.fallback=prepare": 1,
    "alasio.sandbox.restore.outcome=fallback,alasio.sandbox.restore.fallback=prepare": 1,
  });
  assert.equal(recorded.state.current, null);
  assert.equal((await run(readLease(env.none, key)))?.spec?.holderIdentity, "none-0");
});

test("a bound pod ended by other than the gateway, as a drain ends one, is saved as its bayma holds its stop, its save said to be of a pod that ends, which its node's agent does not defer, its release recorded, its workspace detached once its containers stopped, and its binding let go", async () => {
  const env = await environment(1, { gvisor: true, holdsStop: true });
  const recorded = agents();
  const { binder, sessions } = await sessionsOf(options(env, 7290), recorded.agents);
  const key = sessionKey("fs-drained");
  const placement = await Effect.runPromise(sessions.place(key, { environment: env.name, mode: "none" }));
  const bound = await Effect.runPromise(binder.bind(placement.pool, key, placement));
  const deletedBefore = await releasedFor(env.namespace, "deleted");
  // Deleted as a drain deletes it: with its grace, kubelet to end it.
  await run(withKube((kube) => kube.remove("v1", "Pod", env.namespace, bound.pod)));
  const counted = await added("alasio.sandbox.stop_releases", async () => {
    assert.deepEqual(await Effect.runPromise(Effect.provide(sessions.drain, Layer.fresh(KubeClient.layer))), [key]);
    // Begun once, however often it is looked at meanwhile.
    assert.deepEqual(await Effect.runPromise(Effect.provide(sessions.drain, Layer.fresh(KubeClient.layer))), []);
    for (const deadline = Date.now() + 10_000; (await run(readLease(env.none, key))) !== null; await new Promise((resolve) => setTimeout(resolve, 100))) {
      assert.ok(Date.now() < deadline, "its binding was not let go");
    }
  });
  assert.deepEqual(counted, { "alasio.sandbox.stop_release.outcome=snapshotted": 1 });
  assert.deepEqual(recorded.asked, [`checkpoint node-a ${bound.pod}`, `record ${env.namespace}/fs-drained released into s-1`, `detach node-a ${env.namespace}/${bound.pod}`]);
  assert.equal(recorded.saved[0]?.ending, true);
  await countedReleased(env.namespace, "deleted", deletedBefore);
});

test("a bound pod ending whose binding another releases, as a broken one's is, is looked at again for as long as it is there, as that release may be left part way, and released by none meanwhile", async () => {
  const env = await environment(1, { gvisor: true, holdsStop: true });
  const recorded = agents();
  const { binder, sessions } = await sessionsOf(options(env, 7290), recorded.agents);
  const key = sessionKey("fs-elsewhere");
  const placement = await Effect.runPromise(sessions.place(key, { environment: env.name, mode: "none" }));
  const bound = await Effect.runPromise(binder.bind(placement.pool, key, placement));
  const lease = await run(readLease(env.none, key));
  assert.ok(lease);
  await run(markReleasing(lease, "another-binder"));
  await run(withKube((kube) => kube.remove("v1", "Pod", env.namespace, bound.pod)));
  const drain = () => Effect.runPromise(Effect.provide(sessions.drain, Layer.fresh(KubeClient.layer)));
  assert.deepEqual(await drain(), [key]);
  // Its release one of none, as another's runs.
  await new Promise((resolve) => setTimeout(resolve, 1_000));
  assert.deepEqual(await drain(), [key]);
  await new Promise((resolve) => setTimeout(resolve, 1_000));
  assert.deepEqual(recorded.asked, []);
});

test("a bound pod ending whose key was bound anew to another pod before its release came leaves that pod and its binding whole", async () => {
  const env = await environment(2, { gvisor: true, holdsStop: true });
  const recorded = agents();
  const { binder, sessions } = await sessionsOf(options(env, 7290), recorded.agents);
  const key = sessionKey("fs-rebound");
  const placement = await Effect.runPromise(sessions.place(key, { environment: env.name, mode: "none" }));
  const bound = await Effect.runPromise(binder.bind(placement.pool, key, placement));
  await run(withKube((kube) => kube.remove("v1", "Pod", env.namespace, bound.pod)));
  // Bound anew, to the pool's other pod, before the drain looks at the first.
  const other = bound.pod === "none-0" ? "none-1" : "none-0";
  await run(withKube((kube) => kube.patch("coordination.k8s.io/v1", "Lease", env.namespace, leaseName(key), { spec: { holderIdentity: other } })));
  assert.deepEqual(await Effect.runPromise(Effect.provide(sessions.drain, Layer.fresh(KubeClient.layer))), [key]);
  await new Promise((resolve) => setTimeout(resolve, 1_000));
  assert.equal((await run(readLease(env.none, key)))?.spec?.holderIdentity, other);
  const pod = await run(withKube((kube) => kube.read("v1", "Pod", env.namespace, other))) as V1Pod | null;
  assert.equal(pod?.metadata?.deletionTimestamp, undefined, `${other}, bound anew, was deleted`);
  assert.deepEqual(recorded.asked, []);
});

/** A stand-in for bayma's /status that says its state generation too, as bayma 0.14 does, and how many times it was asked. */
async function baymaOfGeneration(): Promise<{ port: number; status: { execsRunning: number; execsQueued: number; idleSinceMs: number | null; generation: number }; readonly asked: number; close: () => void }> {
  const stand = { status: { execsRunning: 0, execsQueued: 0, idleSinceMs: 0 as number | null, generation: 1 }, asked: 0 };
  const server = createServer((_incoming, outgoing) => {
    stand.asked += 1;
    outgoing.writeHead(200, { "content-type": "application/json" }).end(JSON.stringify(stand.status));
  });
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  return { port: (server.address() as AddressInfo).port, get status() { return stand.status; }, set status(value) { stand.status = value; }, get asked() { return stand.asked; }, close: () => server.close() };
}

/**
 * Looks at the bound pods of `sessions` every 5 s of the test's clock, as the gateway does, from `from` s to `to` s since
 * the test's clock was set, sweeping them as often, too, where `sweeping`, `before` run ahead of each look: when, in s, `stand`
 * was asked at a look, and the keys each sweep released, by when.
 */
const lookEvery5s = (
  sessions: { readonly live: Effect.Effect<void, KubeApiError, never>; readonly sweep: Effect.Effect<readonly string[], KubeApiError, never> },
  stand: { readonly asked: number },
  from: number,
  to: number,
  { sweeping = false, before = () => Effect.void }: { readonly sweeping?: boolean; readonly before?: (at: number) => Effect.Effect<void, KubeApiError, KubeClient> } = {},
) =>
  Effect.gen(function*() {
    const askedAt: number[] = [];
    const releasedAt: [number, readonly string[]][] = [];
    for (let at = from; at <= to; at += 5) {
      yield* before(at);
      const was = stand.asked;
      yield* sessions.live;
      if (stand.asked > was) askedAt.push(at);
      if (sweeping) {
        const released = yield* sessions.sweep;
        if (released.length > 0) releasedAt.push([at, released]);
      }
      yield* TestClock.adjust(5_000);
    }
    return { askedAt, releasedAt };
  });

/** Runs `effect` on the test's clock, set to now, and a KubeClient of its own. */
const onTestClock = <A, E>(effect: Effect.Effect<A, E, KubeClient>): Promise<A> =>
  Effect.runPromise(Effect.andThen(TestClock.setTime(Date.now()), effect).pipe(Effect.provide(Layer.merge(TestClock.layer(), Layer.fresh(KubeClient.layer)))));

test("an idle bound pod's bayma is asked how it stands, as its pods are looked at every 5 s, 5, 10, 20, 40, 60 and 60 s apart, as it says nothing goes on in it", async () => {
  const env = await environment(1, { gvisor: true });
  const stand = await baymaOfGeneration();
  try {
    const { binder, sessions } = await sessionsOf({ ...options(env, stand.port), statusPoll: STATUS_POLL }, agents().agents);
    const key = sessionKey("fs-quiet");
    const placement = await Effect.runPromise(sessions.place(key, { environment: env.name, mode: "none" }));
    await Effect.runPromise(binder.bind(placement.pool, key, placement));
    stand.status = { execsRunning: 0, execsQueued: 0, idleSinceMs: Date.now() - 1_000, generation: 1 };
    const { askedAt } = await onTestClock(lookEvery5s(sessions, stand, 0, 215));
    assert.deepEqual(askedAt, [0, 5, 15, 35, 75, 135, 195]);
  } finally {
    stand.close();
  }
});

test("an idle bound pod's bayma is asked how it stands again from 5 s apart once a request of its binding is relayed, its Lease's active stamp moves on, or it says its state generation, or its last exec, moved on since", async () => {
  const env = await environment(1, { gvisor: true });
  const stand = await baymaOfGeneration();
  try {
    const { binder, sessions } = await sessionsOf({ ...options(env, stand.port), statusPoll: STATUS_POLL }, agents().agents);
    const key = sessionKey("fs-woken");
    const placement = await Effect.runPromise(sessions.place(key, { environment: env.name, mode: "none" }));
    const bound = await Effect.runPromise(binder.bind(placement.pool, key, placement));
    const idleSinceMs = Date.now() - 1_000;
    stand.status = { execsRunning: 0, execsQueued: 0, idleSinceMs, generation: 1 };
    const { askedAt } = await onTestClock(lookEvery5s(sessions, stand, 0, 210, {
      before: (at) =>
        Effect.gen(function*() {
          // A request relayed by this replica, as its next ask was 60 s on.
          if (at === 90) yield* sessions.relayed(bound.binding);
          // One relayed by another, its Lease stamped, as its next ask was 40 s on.
          if (at === 140) yield* touchLease(env.none, key, yield* Clock.currentTimeMillis);
          // Between two asks, as its next was 10 s on, its state generation alone moved on, as bayma moves it of its own.
          if (at === 150) stand.status = { execsRunning: 0, execsQueued: 0, idleSinceMs, generation: 2 };
          // And, as its next was 20 s on, the time of its last exec alone.
          if (at === 175) stand.status = { execsRunning: 0, execsQueued: 0, idleSinceMs: idleSinceMs + 174_000, generation: 2 };
        }),
    }));
    assert.deepEqual(askedAt, [0, 5, 15, 35, 75, 90, 95, 105, 125, 140, 145, 155, 160, 170, 190, 195, 205]);
  } finally {
    stand.close();
  }
});

test("an idle bound pod whose bayma is asked how it stands seldom is released by the sweep within its wait and a sweep's 5 s of its last exec all the same", async () => {
  const env = await environment(1);
  const stand = await baymaOfGeneration();
  try {
    const { binder, sessions } = await sessionsOf({ ...options(env, stand.port), statusPoll: STATUS_POLL }, agents().agents);
    const key = sessionKey("fs-released");
    const placement = await Effect.runPromise(sessions.place(key, { environment: env.name, mode: "none" }));
    await Effect.runPromise(binder.bind(placement.pool, key, placement));
    // Its last exec ran as the test's clock is set, after its bind's stamp: its wait, 60 s, is over at 60 s.
    const idleSinceMs = Date.now() + 1_000;
    stand.status = { execsRunning: 0, execsQueued: 0, idleSinceMs, generation: 1 };
    const { releasedAt } = await onTestClock(Effect.andThen(TestClock.setTime(idleSinceMs), lookEvery5s(sessions, stand, 0, 60, { sweeping: true })));
    assert.deepEqual(releasedAt, [[60, [key]]]);
  } finally {
    stand.close();
  }
});

test("a bound pod whose sandbox was killed for its memory while its bayma is asked how it stands seldom is released as oom at the next look all the same", async () => {
  const env = await environment(1, { gvisor: true, memoryLimit: "1Gi" });
  const stand = await baymaOfGeneration();
  const recorded = agents();
  try {
    const { binder, sessions } = await sessionsOf({ ...options(env, stand.port), statusPoll: STATUS_POLL }, recorded.agents);
    const key = sessionKey("fs-killed-idle");
    const oomBefore = await releasedFor(env.namespace, "oom");
    const placement = await Effect.runPromise(sessions.place(key, { environment: env.name, mode: "none" }));
    const bound = await Effect.runPromise(binder.bind(placement.pool, key, placement));
    stand.status = { execsRunning: 0, execsQueued: 0, idleSinceMs: Date.now() - 1_000, generation: 1 };
    await onTestClock(Effect.gen(function*() {
      // Its next ask 60 s on, at 135 s.
      assert.deepEqual((yield* lookEvery5s(sessions, stand, 0, 75)).askedAt, [0, 5, 15, 35, 75]);
      // Ended as kubelet says one the kernel killed for its memory ended, then looked at, its bayma not asked.
      yield* withKube((kube) => kube.patchPodStatus(env.namespace, bound.pod, { status: { containerStatuses: [{ name: "bayma", image: "agent", imageID: "", ready: false, restartCount: 0, containerID: "containerd://c-0", state: { terminated: { exitCode: 137, reason: "OOMKilled" } } }] } }));
      assert.deepEqual((yield* lookEvery5s(sessions, stand, 80, 80)).askedAt, []);
      // Its release under way, its pod's end waited for on the test's clock.
      for (const deadline = Date.now() + 10_000; (yield* readLease(env.none, key)) !== null; yield* Effect.promise(() => new Promise((resolve) => setTimeout(resolve, 100)))) {
        assert.ok(Date.now() < deadline, "its binding was not let go");
        yield* TestClock.adjust(500);
      }
    }));
    // Taken live by none, into none.
    assert.deepEqual(recorded.asked, [`record ${env.namespace}/fs-killed-idle released into none`, `detach node-a ${env.namespace}/${bound.pod}`]);
    await countedReleased(env.namespace, "oom", oomBefore);
  } finally {
    stand.close();
  }
});

test("a bound pod whose execs run is saved live every liveEvery, its sandbox running on, and its snapshot spent by its node's agent once bayma's generation moves on from it", async () => {
  const env = await environment(1, { gvisor: true });
  const stand = await baymaOfGeneration();
  const recorded = agents();
  const spentOn: string[] = [];
  try {
    const opts = options(env, stand.port);
    const { binder, sessions } = await sessionsOf({ ...opts, snapshots: { ...opts.snapshots!, liveEverySeconds: 1 } }, { ...recorded.agents, spend: (node, _ref, snapshot) => Effect.sync(() => void spentOn.push(`${node} ${snapshot}`)) });
    const key = sessionKey("fs-busy");
    const placement = await Effect.runPromise(sessions.place(key, { environment: env.name, mode: "none" }));
    const bound = await Effect.runPromise(binder.bind(placement.pool, key, placement));
    stand.status = { execsRunning: 1, execsQueued: 0, idleSinceMs: null, generation: 1 };
    const look = () => Effect.runPromise(Effect.provide(sessions.live, Layer.fresh(KubeClient.layer)));
    const counted = await added("alasio.sandbox.live_checkpoints", async () => {
      // Its execs begun: not saved live before liveEvery has passed since.
      await look();
      assert.deepEqual(recorded.asked, [] as string[]);
      await new Promise((resolve) => setTimeout(resolve, 1_100));
      await look();
      for (const deadline = Date.now() + 5_000; !recorded.asked.includes(`checkpoint node-a ${bound.pod} live`); await new Promise((resolve) => setTimeout(resolve, 50))) assert.ok(Date.now() < deadline);
      // Its upload yielding to the node's restores for as long as the interval it is saved every, at the most.
      assert.deepEqual(recorded.saved.at(-1)?.live, { stateDir: "/attach/ws/home/.bayma", yieldForMs: 1_000 });
      // bayma moved on from the generation it caught: spent.
      stand.status = { execsRunning: 0, execsQueued: 0, idleSinceMs: Date.now(), generation: 2 };
      await look();
    });
    // By the agent of its node, which saved it.
    assert.deepEqual(spentOn, ["node-a s-live"]);
    assert.deepEqual(counted, { "alasio.sandbox.live_checkpoint.outcome=taken": 1, "alasio.sandbox.live_checkpoint.outcome=spent": 1 });
  } finally {
    stand.close();
  }
});

test("a bound pod whose execs run, its sandbox's restore from the bucket reading it still, is not saved live, as its node's agent answers, counted as deferred and said, its binding held, and saved live once it may be", async () => {
  const env = await environment(1, { gvisor: true });
  const stand = await baymaOfGeneration();
  const recorded = agents();
  // Its node's agent defers a live save while the sandbox's restore reads the bucket still.
  let loading = true;
  const deferring: NodeAgents = {
    ...recorded.agents,
    checkpoint: (node, request) =>
      loading && request.live
        ? Effect.sync(() => void recorded.asked.push(`deferred ${node} ${request.pod}`)).pipe(
          Effect.andThen(Effect.fail(new NodeAgentError({ node, call: "snapshot", status: 425, reason: "the sandbox is not saved live while its restore from the bucket reads it still" }))),
        )
        : recorded.agents.checkpoint(node, request),
  };
  try {
    const opts = options(env, stand.port);
    const { binder, sessions } = await sessionsOf({ ...opts, snapshots: { ...opts.snapshots!, liveEverySeconds: 1 } }, deferring);
    const key = sessionKey("fs-loading");
    const placement = await Effect.runPromise(sessions.place(key, { environment: env.name, mode: "none" }));
    const bound = await Effect.runPromise(binder.bind(placement.pool, key, placement));
    stand.status = { execsRunning: 1, execsQueued: 0, idleSinceMs: null, generation: 1 };
    const look = () => Effect.runPromise(Effect.provide(sessions.live, Layer.fresh(KubeClient.layer)));
    const until = async (asked: string) => {
      for (const deadline = Date.now() + 5_000; !recorded.asked.includes(asked); await new Promise((resolve) => setTimeout(resolve, 50))) assert.ok(Date.now() < deadline, `not asked: ${asked}`);
    };
    const counted = await added("alasio.sandbox.live_checkpoints", async () => {
      await look();
      await new Promise((resolve) => setTimeout(resolve, 1_100));
      await look();
      await until(`deferred node-a ${bound.pod}`);
      await new Promise((resolve) => setTimeout(resolve, 200));
      // Its binding held, the pod running on.
      assert.equal((await run(readLease(env.none, key)))?.spec?.holderIdentity, bound.pod);
      // Its restore done reading: saved live at the next look past liveEvery.
      loading = false;
      await new Promise((resolve) => setTimeout(resolve, 1_100));
      await look();
      await until(`checkpoint node-a ${bound.pod} live`);
      await new Promise((resolve) => setTimeout(resolve, 200));
    });
    assert.deepEqual(counted, { "alasio.sandbox.live_checkpoint.outcome=deferred": 1, "alasio.sandbox.live_checkpoint.outcome=taken": 1 });
  } finally {
    stand.close();
  }
});

test("a bound pod whose bayma ended in it, or was started again, is released as broken, into the snapshot taken of it live; and one whose pod went, as lost, into it too, recorded while its Lease holds", async () => {
  const env = await environment(2, { gvisor: true });
  const recorded = agents();
  // Saved live once it is bound.
  let saved = false;
  const live = { ...recorded.agents, current: () => Effect.succeed(saved ? ({ snapshot: "s-live", release: "r1", live: { stateDir: "/attach/ws/home/.bayma", generation: 1, running: [] } } as unknown as Manifest) : null) };
  const { binder, sessions } = await sessionsOf(options(env, 7290), live);
  const key = sessionKey("fs-broken");
  const brokenBefore = await releasedFor(env.namespace, "broken");
  const placement = await Effect.runPromise(sessions.place(key, { environment: env.name, mode: "none" }));
  const bound = await Effect.runPromise(binder.bind(placement.pool, key, placement));
  saved = true;
  // Started again in its pod, as kubelet starts a container that ended.
  await run(withKube((kube) => kube.patchPodStatus(env.namespace, bound.pod, { status: { containerStatuses: [{ name: "bayma", image: "agent", imageID: "", ready: false, restartCount: 1, containerID: "containerd://c-0", state: { waiting: { reason: "CrashLoopBackOff" } } }] } })));
  // Its deletion ends it, as kubelet would.
  const ending = (async () => {
    for (;;) {
      const pod = (await run(withKube((kube) => kube.read("v1", "Pod", env.namespace, bound.pod)))) as V1Pod | null;
      if (pod?.metadata?.deletionTimestamp) {
        await run(withKube((kube) => kube.patchPodStatus(env.namespace, bound.pod, { status: { containerStatuses: [{ name: "bayma", image: "agent", imageID: "", ready: false, restartCount: 1, containerID: "containerd://c-0", state: { terminated: { exitCode: 1 } } }] } })));
        return;
      }
      await new Promise((resolve) => setTimeout(resolve, 100));
    }
  })();
  await Effect.runPromise(Effect.provide(sessions.live, Layer.fresh(KubeClient.layer)));
  await ending;
  for (const deadline = Date.now() + 10_000; (await run(readLease(env.none, key))) !== null; await new Promise((resolve) => setTimeout(resolve, 100))) assert.ok(Date.now() < deadline, "its binding was not let go");
  assert.deepEqual(recorded.asked, [`record ${env.namespace}/fs-broken released into s-live`, `detach node-a ${env.namespace}/${bound.pod}`]);
  await countedReleased(env.namespace, "broken", brokenBefore);
  // One whose pod went: released into it as its Lease is let go.
  const lease = { apiVersion: "coordination.k8s.io/v1", kind: "Lease", metadata: { uid: "uid-gone", namespace: env.namespace, annotations: { "alasio.dev/binding-key": sessionKey("fs-gone") } }, spec: { holderIdentity: "none-9" } };
  await Effect.runPromise(sessions.recordLost(env.none, lease));
  assert.equal(recorded.asked.at(-1), `record ${env.namespace}/fs-gone released into s-live`);
});

test("a bound pod whose sandbox was killed for its memory is released as oom, into the snapshot taken of it live, the limit it ran out of recorded with it", async () => {
  const env = await environment(1, { gvisor: true, memoryLimit: "1Gi" });
  const recorded = agents();
  let saved = false;
  const live = { ...recorded.agents, current: () => Effect.succeed(saved ? ({ snapshot: "s-live", release: "r1", live: { stateDir: "/attach/ws/home/.bayma", generation: 1, running: [] } } as unknown as Manifest) : null) };
  const { binder, sessions } = await sessionsOf(options(env, 7290), live);
  const key = sessionKey("fs-killed");
  const [oomBefore, brokenBefore] = [await releasedFor(env.namespace, "oom"), await releasedFor(env.namespace, "broken")];
  const placement = await Effect.runPromise(sessions.place(key, { environment: env.name, mode: "none" }));
  const bound = await Effect.runPromise(binder.bind(placement.pool, key, placement));
  saved = true;
  // Ended as kubelet says one the kernel killed for its memory ended.
  await run(withKube((kube) => kube.patchPodStatus(env.namespace, bound.pod, { status: { containerStatuses: [{ name: "bayma", image: "agent", imageID: "", ready: false, restartCount: 0, containerID: "containerd://c-0", state: { terminated: { exitCode: 137, reason: "OOMKilled" } } }] } })));
  await Effect.runPromise(Effect.provide(sessions.live, Layer.fresh(KubeClient.layer)));
  for (const deadline = Date.now() + 10_000; (await run(readLease(env.none, key))) !== null; await new Promise((resolve) => setTimeout(resolve, 100))) assert.ok(Date.now() < deadline, "its binding was not let go");
  assert.deepEqual(recorded.asked, [`record ${env.namespace}/fs-killed released into s-live, out of 1Gi`, `detach node-a ${env.namespace}/${bound.pod}`]);
  await countedReleased(env.namespace, "oom", oomBefore);
  assert.equal(await releasedFor(env.namespace, "broken"), brokenBefore);
});

for (
  const [how, guarded, ending, outOf] of [
    ["at the limit its node's guard of its memory set, less than its pod's, that limit", { limitBytes: 1.5 * 1024 ** 3, endedBytes: null }, { exitCode: 137, reason: "OOMKilled" }, "1536Mi"],
    ["by its node's guard of its memory, as its node had no more, what it held then", { limitBytes: null, endedBytes: 3 * 1024 ** 3 + 1 }, { exitCode: 137, reason: "Error" }, "3073Mi"],
  ] as const
) {
  test(`a bound pod whose sandbox was killed for its memory ${how} is recorded with it, its release as oom`, async () => {
    const env = await environment(1, { gvisor: true, memoryLimit: "4Gi" });
    const recorded = agents();
    let saved = false;
    const guardedOn: string[] = [];
    const live = {
      ...recorded.agents,
      current: () => Effect.succeed(saved ? ({ snapshot: "s-live", release: "r1", live: { stateDir: "/attach/ws/home/.bayma", generation: 1, running: [] } } as unknown as Manifest) : null),
      guarded: (node: string) => Effect.sync(() => (guardedOn.push(node), [{ namespace: env.namespace, pod: "another", limitBytes: 1024 ** 3, endedBytes: 1024 ** 3 }, { namespace: env.namespace, pod: bound.pod, ...guarded }])),
    };
    const { binder, sessions } = await sessionsOf(options(env, 7291), live);
    const key = sessionKey("fs-guarded");
    const oomBefore = await releasedFor(env.namespace, "oom");
    const placement = await Effect.runPromise(sessions.place(key, { environment: env.name, mode: "none" }));
    const bound = await Effect.runPromise(binder.bind(placement.pool, key, placement));
    saved = true;
    await run(withKube((kube) => kube.patchPodStatus(env.namespace, bound.pod, { status: { containerStatuses: [{ name: "bayma", image: "agent", imageID: "", ready: false, restartCount: 0, containerID: "containerd://c-0", state: { terminated: ending } }] } })));
    await Effect.runPromise(Effect.provide(sessions.live, Layer.fresh(KubeClient.layer)));
    for (const deadline = Date.now() + 10_000; (await run(readLease(env.none, key))) !== null; await new Promise((resolve) => setTimeout(resolve, 100))) assert.ok(Date.now() < deadline, "its binding was not let go");
    assert.deepEqual(recorded.asked, [`record ${env.namespace}/fs-guarded released into s-live, out of ${outOf}`, `detach node-a ${env.namespace}/${bound.pod}`]);
    assert.deepEqual(guardedOn, ["node-a"]);
    await countedReleased(env.namespace, "oom", oomBefore);
  });
}

test("a bound pod whose workspace's open files its node's mount lost, as it started its mount process again, is released as broken, its bayma told to go on with the stop it holds as no save is to come, so its pod ends at once, then its workspace detached", async () => {
  const env = await environment(1, { gvisor: true, holdsStop: true });
  const recorded = agents();
  let lostIn = "";
  const live: NodeAgents = {
    ...recorded.agents,
    current: () => Effect.succeed({ snapshot: "s-live", release: "r1", live: { stateDir: "/attach/ws/home/.bayma", generation: 1, running: [] } } as unknown as Manifest),
    attachments: (node) => Effect.sync(() => (recorded.asked.push(`attachments ${node}`), lostIn ? [{ namespace: env.namespace, pod: lostIn, reachable: false, restarted: true as const }] : [])),
  };
  const { binder, sessions } = await sessionsOf(options(env, 7292), live);
  const key = sessionKey("fs-lost");
  const placement = await Effect.runPromise(sessions.place(key, { environment: env.name, mode: "none" }));
  const bound = await Effect.runPromise(binder.bind(placement.pool, key, placement));
  lostIn = bound.pod;
  const ending = (async () => {
    for (;;) {
      const pod = (await run(withKube((kube) => kube.read("v1", "Pod", env.namespace, bound.pod)))) as V1Pod | null;
      if (pod?.metadata?.deletionTimestamp) {
        await run(withKube((kube) => kube.patchPodStatus(env.namespace, bound.pod, { status: { containerStatuses: [{ name: "bayma", image: "agent", imageID: "", ready: false, restartCount: 0, containerID: "containerd://c-0", state: { terminated: { exitCode: 0 } } }] } })));
        return;
      }
      await new Promise((resolve) => setTimeout(resolve, 100));
    }
  })();
  await Effect.runPromise(Effect.provide(sessions.live, Layer.fresh(KubeClient.layer)));
  await ending;
  for (const deadline = Date.now() + 10_000; (await run(readLease(env.none, key))) !== null; await new Promise((resolve) => setTimeout(resolve, 100))) {
    assert.ok(Date.now() < deadline, "its binding was not let go");
  }
  assert.deepEqual(recorded.asked.filter((each) => !each.startsWith("discard ")), [
    "attachments node-a",
    `record ${env.namespace}/fs-lost released into s-live`,
    `stop node-a ${bound.pod} node --no-memory-reducer --expose-gc /opt/bayma/bayma.js sandbox-hook stop --state-dir /attach/ws/home/.bayma`,
    `detach node-a ${env.namespace}/${bound.pod}`,
  ]);
});

/** A session released as broken, a snapshot taken of it live at bayma's generation 1, its generation.json read as `generation` says: what it is released into. */
async function releasedAsBroken(generation: () => Effect.Effect<Uint8Array, NodeAgentError>, into: string): Promise<void> {
  const env = await environment(2, { gvisor: true });
  const recorded = agents();
  let saved = false;
  let unreachable = "";
  const live: NodeAgents = {
    ...recorded.agents,
    current: () => Effect.succeed(saved ? ({ snapshot: "s-live", release: "r1", live: { stateDir: "/attach/ws/home/.bayma", generation: 1, running: [] } } as unknown as Manifest) : null),
    readFile: (workspace, path) => Effect.andThen(Effect.sync(() => void recorded.asked.push(`read ${workspace.workspace} ${path}`)), generation()),
    attachments: (node) => Effect.sync(() => (recorded.asked.push(`attachments ${node}`), [{ namespace: env.namespace, pod: unreachable, reachable: false }])),
  };
  const { binder, sessions } = await sessionsOf(options(env, 7291), live);
  const key = sessionKey("fs-unreachable");
  const kept = sessionKey("fs-reachable");
  const brokenBefore = await releasedFor(env.namespace, "broken");
  const placement = await Effect.runPromise(sessions.place(key, { environment: env.name, mode: "none" }));
  const bound = await Effect.runPromise(binder.bind(placement.pool, key, placement));
  const other = await Effect.runPromise(binder.bind(placement.pool, kept, await Effect.runPromise(sessions.place(kept, { environment: env.name, mode: "none" }))));
  saved = true;
  unreachable = bound.pod;
  // Its deletion ends it, as kubelet would.
  const ending = (async () => {
    for (;;) {
      const pod = (await run(withKube((kube) => kube.read("v1", "Pod", env.namespace, bound.pod)))) as V1Pod | null;
      if (pod?.metadata?.deletionTimestamp) {
        await run(withKube((kube) => kube.patchPodStatus(env.namespace, bound.pod, { status: { containerStatuses: [{ name: "bayma", image: "agent", imageID: "", ready: false, restartCount: 0, containerID: "containerd://c-0", state: { terminated: { exitCode: 1 } } }] } })));
        return;
      }
      await new Promise((resolve) => setTimeout(resolve, 100));
    }
  })();
  await Effect.runPromise(Effect.provide(sessions.live, Layer.fresh(KubeClient.layer)));
  await ending;
  // Its binding let go, then its release counted, once its Lease is gone.
  for (const deadline = Date.now() + 10_000; (await run(readLease(env.none, key))) !== null || (await releasedFor(env.namespace, "broken")) === brokenBefore; await new Promise((resolve) => setTimeout(resolve, 100))) {
    assert.ok(Date.now() < deadline, "its binding was not let go as broken");
  }
  // Its node was asked once, for both.
  assert.deepEqual(recorded.asked, ["attachments node-a", "read fs-unreachable home/.bayma/generation.json", `record ${env.namespace}/fs-unreachable released into ${into}`, `detach node-a ${env.namespace}/${bound.pod}`]);
  assert.notEqual(await run(readLease(env.none, kept)), null);
  // That one alone.
  await countedReleased(env.namespace, "broken", brokenBefore);
  assert.notEqual(other.pod, bound.pod);
}

/** bayma's generation.json at `generation`. */
const generationFile = (generation: number) => Effect.succeed(new TextEncoder().encode(JSON.stringify({ schemaVersion: 1, generation })));

test("a bound pod whose workspace its node can reach no more, as its node's mount of workspace storage ended under it, is released as broken, into the snapshot taken of it live; one whose workspace is reachable is kept", () => releasedAsBroken(() => generationFile(1), "s-live"));

test("a bound pod released as broken is released into none where its session has moved on from the snapshot taken of it live, as bayma's generation says, so its next bind starts from bayma's checkpoints at once", () => releasedAsBroken(() => generationFile(2), "none"));

test("a bound pod released as broken is released into the snapshot taken of it live where bayma's generation cannot be read, which its restore then checks", () =>
  releasedAsBroken(() => Effect.fail(new NodeAgentError({ node: "node-a", call: "read", status: 404, reason: "no such file" })), "s-live"));

// The gateway's standbys (../src/gateway/standbys.ts) alone: none kept on a node cordoned, not Ready or gone, a claim whose
// answer was lost read again, and a gateway that stops deleting its own alone.

/** The RuntimeClass the standbys name, made as their first namespace is, as the API server admits no pod of one there is not. */
const STANDBY_RUNTIME_CLASS = "gvisor-standbys";

let standbyNamespaces = 0;

/** A namespace of sessions of its own for the standbys, its pool, and the pool's template. */
async function standbySessions(): Promise<{ readonly namespace: string; readonly pool: Pool; readonly template: V1PodTemplateSpec }> {
  const namespace = `standbys-${(standbyNamespaces += 1)}`;
  await run(withKube((kube) => kube.create({ apiVersion: "v1", kind: "Namespace", metadata: { name: namespace } })));
  await run(withKube((kube) => kube.create({ apiVersion: "node.k8s.io/v1", kind: "RuntimeClass", metadata: { name: STANDBY_RUNTIME_CLASS }, handler: "runsc" } as never).pipe(Effect.ignore)));
  const pool: Pool = { name: "sandboxes-none", namespace };
  const template: V1PodTemplateSpec = {
    metadata: { labels: { "alasio.dev/pool": pool.name, "alasio.dev/free": "true" }, annotations: { "alasio.dev/session-template": "t-current" } },
    spec: { containers: [{ name: "bayma", image: "agent" }] },
  };
  return { namespace, pool, template };
}

/**
 * The gateway's standbys of `namespace`, kept at once and looked at every 100 ms, their KubeClient as `kubeOf` makes it, each
 * node's memory budget as `budgetOf` says (none told, unless given): and how they stop.
 */
async function keptStandbys(
  namespace: string,
  kubeOf: (kube: KubeClient["Service"]) => KubeClient["Service"] = (kube) => kube,
  budgetOf: (node: string) => Effect.Effect<MemoryBudget | null> = () => Effect.succeed(null),
): Promise<{ readonly standbys: Standbys; readonly stop: () => Promise<void> }> {
  const scope = await Effect.runPromise(Scope.make());
  const standbys = await run(makeStandbys(namespace, { budgetOf, afterMs: 0, sweepMs: 100 }).pipe(Scope.provide(scope), Effect.updateService(KubeClient, kubeOf)));
  return { standbys, stop: () => Effect.runPromise(Scope.close(scope, Exit.void)) };
}

/** The standbys of `namespace` on `node`, not being deleted, once there are `count` of them, within five seconds. */
async function standbysOnNode(namespace: string, node: string, count: number): Promise<V1Pod[]> {
  for (const deadline = Date.now() + 5_000;; await new Promise((resolve) => setTimeout(resolve, 50))) {
    const found = ((await run(withKube((kube) => kube.list("v1", "Pod", namespace, `alasio.dev/standby=${node}`)))) as V1Pod[]).filter((pod) => !pod.metadata?.deletionTimestamp);
    if (found.length === count) return found;
    assert.ok(Date.now() < deadline, `${count} standbys were not kept on ${node}: ${found.map((pod) => pod.metadata?.name).join(", ")}`);
  }
}

/** `name` of `namespace` running, as kubelet runs a pod, its address and its containers its own. */
const runsIn = (namespace: string, name: string) =>
  run(withKube((kube) => kube.patchPodStatus(namespace, name, { status: { phase: "Running", podIP: "127.0.0.1", podIPs: [{ ip: "127.0.0.1" }], containerStatuses: [{ name: "bayma", image: "agent", imageID: "", ready: false, restartCount: 0, containerID: `containerd://c-${name}`, state: { running: {} } }] } })));

/** The Node `name`, cordoned where `cordoned`, of no condition: not Ready. */
const nodeOf = (name: string, cordoned: boolean) => run(withKube((kube) => kube.create<V1Node>({ apiVersion: "v1", kind: "Node", metadata: { name }, spec: { unschedulable: cordoned } })));

test("a standby is deleted once its node is cordoned or gone, and none is made on a node cordoned, not Ready or gone, as a drain would find it there, and one aimed at a node gone would stay pending", async () => {
  const { namespace, pool, template } = await standbySessions();
  const { standbys, stop } = await keptStandbys(namespace);
  try {
    await readyNode("node-cordoned");
    await Effect.runPromise(standbys.keep(pool, "node-cordoned", template, STANDBY_RUNTIME_CLASS));
    await standbysOnNode(namespace, "node-cordoned", 1);
    await run(withKube((kube) => kube.patch("v1", "Node", "", "node-cordoned", { spec: { unschedulable: true } })));
    await standbysOnNode(namespace, "node-cordoned", 0);
    await Effect.runPromise(standbys.keep(pool, "node-cordoned", template, STANDBY_RUNTIME_CLASS));
    await nodeOf("node-unready", false);
    await Effect.runPromise(standbys.keep(pool, "node-unready", template, STANDBY_RUNTIME_CLASS));
    await Effect.runPromise(standbys.keep(pool, "node-none", template, STANDBY_RUNTIME_CLASS));
    // Kept on a node Ready, pending, and deleted once its Node is, as the cluster never collects a pod it never bound.
    await readyNode("node-gone");
    await Effect.runPromise(standbys.keep(pool, "node-gone", template, STANDBY_RUNTIME_CLASS));
    await standbysOnNode(namespace, "node-gone", 1);
    await run(withKube((kube) => kube.remove("v1", "Node", "", "node-gone")));
    await standbysOnNode(namespace, "node-gone", 0);
    await new Promise((resolve) => setTimeout(resolve, 500));
    for (const node of ["node-cordoned", "node-unready", "node-none", "node-gone"]) await standbysOnNode(namespace, node, 0);
  } finally {
    await stop();
    await run(withKube((kube) => Effect.forEach(["node-cordoned", "node-unready"], (name) => kube.remove("v1", "Node", "", name), { discard: true })));
  }
});

test("a standby whose claim's answer was lost is the binding's where, read again, it carries its labels and annotations; one another restore claimed meanwhile is left to it", async () => {
  const { namespace, pool, template } = await standbySessions();
  const labels = { "alasio.dev/binding": "b-lost" };
  const annotations = { "alasio.dev/binding-key": "session:lost" };
  // Each claim made, and its answer lost, as a reset after the API server applied it.
  for (const node of ["node-lost", "node-raced"]) await readyNode(node);
  const { standbys, stop } = await keptStandbys(namespace, (kube) => ({ ...kube, replace: (object) => Effect.andThen(kube.replace(object), Effect.fail(new KubeApiError({ cause: new Error("socket hang up") }))) }));
  try {
    await Effect.runPromise(standbys.keep(pool, "node-lost", template, STANDBY_RUNTIME_CLASS));
    const [standby] = await standbysOnNode(namespace, "node-lost", 1);
    await runsIn(namespace, standby?.metadata?.name ?? "");
    const claimed = await Effect.runPromise(standbys.claim(pool, "node-lost", template, STANDBY_RUNTIME_CLASS, labels, annotations));
    assert.equal(claimed?.metadata?.name, standby?.metadata?.name);
    assert.deepEqual([claimed?.metadata?.labels?.["alasio.dev/binding"], claimed?.metadata?.labels?.["alasio.dev/standby"], claimed?.metadata?.annotations?.["alasio.dev/binding-key"]], ["b-lost", undefined, "session:lost"]);
  } finally {
    await stop();
  }
  // Claimed by another restore between its read and this one's update, which the API server refuses (409): not this one's.
  const rival = { "alasio.dev/binding": "b-rival" };
  const { standbys: raced, stop: stopRaced } = await keptStandbys(namespace, (kube) => ({
    ...kube,
    replace: (object) => {
      const { ["alasio.dev/standby"]: _standby, ...own } = object.metadata?.labels ?? {};
      return Effect.andThen(kube.replace({ ...object, metadata: { ...object.metadata, labels: { ...own, ...rival } } }), kube.replace(object));
    },
  }));
  try {
    await Effect.runPromise(raced.keep(pool, "node-raced", template, STANDBY_RUNTIME_CLASS));
    const [standby] = await standbysOnNode(namespace, "node-raced", 1);
    await runsIn(namespace, standby?.metadata?.name ?? "");
    assert.equal(await Effect.runPromise(raced.claim(pool, "node-raced", template, STANDBY_RUNTIME_CLASS, labels, annotations)), null);
    const read = (await run(withKube((kube) => kube.read("v1", "Pod", namespace, standby?.metadata?.name ?? "")))) as V1Pod | null;
    assert.equal(read?.metadata?.labels?.["alasio.dev/binding"], "b-rival");
  } finally {
    await stopRaced();
  }
});

test("a gateway that starts deletes every standby there, a gateway's beside it among them, but none a restore claimed", async () => {
  const { namespace, pool, template } = await standbySessions();
  for (const node of ["node-beside", "node-claimed"]) await readyNode(node);
  const beside = await keptStandbys(namespace);
  try {
    await Effect.runPromise(beside.standbys.keep(pool, "node-beside", template, STANDBY_RUNTIME_CLASS));
    await Effect.runPromise(beside.standbys.keep(pool, "node-claimed", template, STANDBY_RUNTIME_CLASS));
    await standbysOnNode(namespace, "node-beside", 1);
    const [standby] = await standbysOnNode(namespace, "node-claimed", 1);
    await runsIn(namespace, standby?.metadata?.name ?? "");
    const claimed = await Effect.runPromise(beside.standbys.claim(pool, "node-claimed", template, STANDBY_RUNTIME_CLASS, { "alasio.dev/binding": "b-claimed" }, {}));
    assert.equal(claimed?.metadata?.name, standby?.metadata?.name);
    const starting = await keptStandbys(namespace);
    await starting.stop();
    await standbysOnNode(namespace, "node-beside", 0);
    // Claimed, it carries the standby label no more: a session's pod, left to its binding.
    const read = (await run(withKube((kube) => kube.read("v1", "Pod", namespace, standby?.metadata?.name ?? "")))) as V1Pod | null;
    assert.ok(read && !read.metadata?.deletionTimestamp, "the claimed standby was deleted");
  } finally {
    await beside.stop();
  }
});

test("no standby is made on a node whose memory budget for what is held ahead has no room for one, and one is deleted once its node holds more ahead than its budget", async () => {
  const { namespace, pool, template } = await standbySessions();
  for (const node of ["node-roomy", "node-full", "node-untold"]) await readyNode(node);
  const budgets = new Map<string, MemoryBudget>([
    ["node-roomy", { budgetBytes: 4 * STANDBY_MEMORY_BYTES, budgetedBytes: 2 * STANDBY_MEMORY_BYTES }],
    ["node-full", { budgetBytes: 4 * STANDBY_MEMORY_BYTES, budgetedBytes: 3 * STANDBY_MEMORY_BYTES + 1 }],
  ]);
  const { standbys, stop } = await keptStandbys(namespace, undefined, (node) => Effect.sync(() => budgets.get(node) ?? null));
  try {
    for (const node of ["node-roomy", "node-full", "node-untold"]) await Effect.runPromise(standbys.keep(pool, node, template, STANDBY_RUNTIME_CLASS));
    await standbysOnNode(namespace, "node-roomy", 1);
    // A node whose agent cannot tell its budget keeps one.
    await standbysOnNode(namespace, "node-untold", 1);
    await new Promise((resolve) => setTimeout(resolve, 300));
    await standbysOnNode(namespace, "node-full", 0);
    // Its bound sandboxes grown into its budget, what it holds ahead is over it: its standby is deleted as the standbys are looked at.
    budgets.set("node-roomy", { budgetBytes: 2 * STANDBY_MEMORY_BYTES, budgetedBytes: 2 * STANDBY_MEMORY_BYTES + 1 });
    await standbysOnNode(namespace, "node-roomy", 0);
    await standbysOnNode(namespace, "node-untold", 1);
  } finally {
    await stop();
    await run(withKube((kube) => Effect.forEach(["node-roomy", "node-full", "node-untold"], (name) => kube.remove("v1", "Node", "", name), { discard: true })));
  }
});

test("a gateway that stops deletes the standbys it made, not those of a gateway rolled in beside it", async () => {
  const { namespace, pool, template } = await standbySessions();
  for (const node of ["node-before", "node-after"]) await readyNode(node);
  const older = await keptStandbys(namespace);
  const newer = await keptStandbys(namespace);
  try {
    await Effect.runPromise(older.standbys.keep(pool, "node-before", template, STANDBY_RUNTIME_CLASS));
    await Effect.runPromise(newer.standbys.keep(pool, "node-after", template, STANDBY_RUNTIME_CLASS));
    await standbysOnNode(namespace, "node-before", 1);
    await standbysOnNode(namespace, "node-after", 1);
    await older.stop();
    await standbysOnNode(namespace, "node-before", 0);
    await standbysOnNode(namespace, "node-after", 1);
  } finally {
    await newer.stop();
  }
  await standbysOnNode(namespace, "node-after", 0);
});
