import assert from "node:assert/strict";
import { randomBytes } from "node:crypto";
import { once } from "node:events";
import { createServer, type ServerResponse } from "node:http";
import type { AddressInfo } from "node:net";
import { afterEach, before, test } from "node:test";

import { CoreV1Api, KubeConfig, type V1Pod, type V1PodSpec } from "@kubernetes/client-node";
import { Effect, Exit, Fiber, Layer, Scope } from "effect";

import { Binder } from "../src/binder/binder.ts";
import { readLease, TIER_ANNOTATION, touchLease } from "../src/binder/bindings.ts";
import { type Freezes, makeFreezes } from "../src/binder/freezes.ts";
import { freeLabels, NO_BIND_HEADER, type Pool } from "../src/binder/names.ts";
import { serveBinder } from "../src/binder/server.ts";
import { mintToken } from "../src/binder/tokens.ts";
import type { SessionsEnvironment } from "../src/gateway/environments.ts";
import { makeSessions, type Sessions, type SessionsFreeze } from "../src/gateway/sessions.ts";
import { KubeClient } from "../src/kube/client.ts";
import type { Manifest } from "../src/node-agent/agent.ts";
import type { NodeAgents } from "../src/sandbox/node-agents.ts";
import { sessionKey } from "../src/sandbox/names.ts";
import { startKubeApiServer } from "./support/kube-apiserver.ts";

// A session's freeze as the gateway's front passes its requests, on a real API server: its pod served at the loopback by a
// stand-in for bayma, which, frozen by the stand-in for its node's agent, answers nothing until it is thawed, as a paused
// sandbox does; saved as it idles by that agent first, as a freeze waits for. The front's watch of the Leases stands in as
// one that has not heard of the freeze, so whatever route it knew is the request's but for the freezes it passes requests
// by.

const run = <A, E>(effect: Effect.Effect<A, E, KubeClient>): Promise<A> => Effect.runPromise(Effect.provide(effect, Layer.fresh(KubeClient.layer)));

const CALLER_KEY = randomBytes(32);
const BINDING_KEY = randomBytes(32);
/** How long a request of a session frozen, or being frozen, may take to be answered: its thaw, with room, never a release's wait. */
const ANSWERED_WITHIN_MS = 2_000;
/** How long a test may take, so one whose request is never answered fails rather than hangs. */
const TEST_MS = 30_000;

before(async () => {
  process.env["KUBECONFIG"] = (await startKubeApiServer()).kubeconfig;
  const config = new KubeConfig();
  config.loadFromDefault();
  const core = config.makeApiClient(CoreV1Api);
  await core.createNode({ body: { apiVersion: "v1", kind: "Node", metadata: { name: "node-a" } } });
  const node = await core.readNode({ name: "node-a" });
  await core.replaceNodeStatus({ name: "node-a", body: { ...node, status: { conditions: [{ type: "Ready", status: "True", reason: "KubeletReady", message: "" }] } } });
  // The RuntimeClass gVisor pods name, as the API server admits no pod of one there is not.
  await run(Effect.flatMap(KubeClient, (kube) => kube.create({ apiVersion: "node.k8s.io/v1", kind: "RuntimeClass", metadata: { name: "gvisor" }, handler: "runsc" } as never)));
});

/** A pool pod's spec, as its template gives it: gVisor's, its bayma with the state directory its hook is told. */
const POD_SPEC: V1PodSpec = {
  runtimeClassName: "gvisor",
  containers: [{ name: "bayma", image: "agent", command: ["node", "/opt/bayma/bayma.js"], args: ["mcp-http", "--state-dir", "/attach/ws/home/.bayma"] }],
};

/** What bayma's /status says. */
interface Status {
  execsRunning: number;
  execsQueued: number;
  idleSinceMs: number | null;
  generation: number;
}

/**
 * A stand-in for a bound pod's bayma: /status answered as `status` says, any other request answered `{ ok: true }`; while
 * frozen, nothing answered until it is thawed, as a paused sandbox answers nothing.
 */
interface Bayma {
  readonly port: number;
  status: Status;
  frozen: boolean;
  /** The requests it answered but /status, as `<method> <path>`. */
  readonly answered: string[];
  close: () => void;
}

async function bayma(): Promise<Bayma> {
  const held: (() => void)[] = [];
  const server = createServer((incoming, outgoing: ServerResponse) => {
    const reply = () => {
      if (incoming.url === "/status") return void outgoing.writeHead(200, { "content-type": "application/json" }).end(JSON.stringify(stand.status));
      stand.answered.push(`${incoming.method} ${incoming.url}`);
      outgoing.writeHead(200, { "content-type": "application/json" }).end(JSON.stringify({ ok: true }));
    };
    incoming.resume();
    if (stand.frozen) held.push(reply);
    else reply();
  });
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  let frozen = false;
  const stand: Bayma = {
    port: (server.address() as AddressInfo).port,
    status: { execsRunning: 0, execsQueued: 0, idleSinceMs: 0, generation: 1 },
    get frozen() {
      return frozen;
    },
    set frozen(now: boolean) {
      frozen = now;
      if (!now) for (const reply of held.splice(0)) reply();
    },
    answered: [],
    close: () => {
      server.closeAllConnections();
      server.close();
    },
  };
  return stand;
}

/**
 * Node agents that freeze and thaw the stand-in `stand`, as `onFreeze` says beside, and save it live, at its generation, in
 * the store, recording what they are asked; no workspace of theirs has a snapshot to restore, their node's memory has room to
 * spare and holds no image, and what else they are asked is not asked of them here.
 */
function agentsOf(stand: Bayma, asked: string[], onFreeze: () => Promise<void> = async () => {}): NodeAgents {
  const given: Partial<NodeAgents> = {
    nodes: Effect.succeed(["node-a"]),
    current: () => Effect.succeed(null),
    released: () => Effect.succeed(null),
    // What is attached on its node is reachable.
    attachments: () => Effect.succeed([]),
    attach: () => Effect.void,
    // As the tier policy reads its node.
    memory: () => Effect.succeed({ availableBytes: 8 * 1024 ** 3, budgetBytes: 4 * 1024 ** 3, budgetedBytes: 0, sandboxes: [] }),
    held: (node) => Effect.succeed({ node, releases: [], cached: [] }),
    checkpoint: (node, request) =>
      Effect.sync(() => {
        asked.push(`checkpoint ${node} ${request.pod}${request.live ? " live" : ""}`);
        return { snapshot: "s-live", release: "r1", bytes: 0, pauseMs: 0, durability: "store", live: { stateDir: request.live?.stateDir ?? "", generation: stand.status.generation, running: [] } } as unknown as Manifest;
      }),
    freeze: (node, namespace, pod) =>
      Effect.promise(async () => {
        asked.push(`freeze ${node} ${namespace}/${pod}`);
        stand.frozen = true;
        await onFreeze();
      }),
    thaw: (node, namespace, pod) =>
      Effect.sync(() => {
        asked.push(`thaw ${node} ${namespace}/${pod}`);
        stand.frozen = false;
      }),
  };
  return new Proxy(given, { get: (target, name) => (target as Record<string | symbol, unknown>)[name] ?? (() => Effect.die(`not asked: ${String(name)}`)) }) as NodeAgents;
}

/** The scopes the running test opened, and what it forked, closed and interrupted as it ends, however it came out. */
const scopes: Scope.Closeable[] = [];
const forked: Fiber.Fiber<unknown, unknown>[] = [];
const closing: (() => void)[] = [];
afterEach(async () => {
  for (const close of closing.splice(0)) close();
  await Effect.runPromise(Effect.forEach(forked.splice(0), Fiber.interrupt, { discard: true }));
  await Effect.runPromise(Effect.forEach(scopes.splice(0), (scope) => Scope.close(scope, Exit.void), { discard: true }));
});

let namespaces = 0;

/** A namespace of the test's own, its environment's, with a free pod of its `none` pool on node-a, serving at the loopback. */
async function environment(): Promise<SessionsEnvironment & { readonly pool: Pool }> {
  const namespace = `freezes-${(namespaces += 1)}`;
  const pool: Pool = { name: "sandboxes-none", namespace };
  await run(Effect.gen(function*() {
    const kube = yield* KubeClient;
    yield* kube.create({ apiVersion: "v1", kind: "Namespace", metadata: { name: namespace } });
    yield* kube.create<V1Pod>({ apiVersion: "v1", kind: "Pod", metadata: { name: "none-0", namespace, labels: { ...freeLabels(pool) } }, spec: { nodeName: "node-a", ...POD_SPEC } });
    yield* kube.patchPodStatus(namespace, "none-0", {
      status: { phase: "Running", podIP: "127.0.0.1", conditions: [{ type: "Ready", status: "True" }], containerStatuses: [{ name: "bayma", image: "agent", imageID: "", ready: true, restartCount: 0, containerID: "containerd://c-0", state: { running: {} } }] },
    });
  }));
  return { name: `env-${namespaces}`, namespace, parent: null, pool };
}

/**
 * A session of a fresh environment bound through the gateway's front, its first request passed, so the front knows its
 * route; its pod's bayma idle since long ago, and saved as it idles; and its sweep, which freezes it, as `settleMs` and
 * `onFreeze` say.
 */
async function frontedSession({ settleMs = 50, onFreeze }: { readonly settleMs?: number; readonly onFreeze?: (request: () => Promise<Answered>) => Promise<void> } = {}) {
  const env = await environment();
  const stand = await bayma();
  closing.push(stand.close);
  const asked: string[] = [];
  const key = sessionKey("fs-frozen");
  const freezes = makeFreezes();
  const scope = Effect.runSync(Scope.make());
  scopes.push(scope);
  let port = 0;
  const token = mintToken(CALLER_KEY, { key, expires: Date.now() + 10 * 60_000, options: { environment: env.name, mode: "none" } });
  /** A request of the session through the front, and how long it took to be answered, or why it was not within its bound. */
  const request = (headers: Record<string, string> = {}): Promise<Answered> => {
    const sent = Date.now();
    return fetch(`http://127.0.0.1:${port}/mcp`, { method: "POST", headers: { authorization: `Bearer ${token}`, "content-type": "application/json", ...headers }, body: "{}", signal: AbortSignal.timeout(ANSWERED_WITHIN_MS * 2) })
      .then((response) => ({ status: response.status, tookMs: Date.now() - sent }), (error: unknown) => ({ status: 0, tookMs: Date.now() - sent, error: String(error) }));
  };
  const freeze: SessionsFreeze = { freezes, settleMs, idleSaveAfterMs: 0 };
  const made = await Effect.runPromise(Effect.provide(Effect.gen(function*() {
    const binder = yield* Binder;
    const sessions = yield* makeSessions({
      environments: { current: Effect.succeed([env]), named: (name) => Effect.succeed(name === env.name ? env : null), ofNamespace: (namespace) => Effect.succeed(namespace === env.namespace ? env : null) },
      pools: { none: env.pool.name, full: "sandboxes-full" },
      releaseAfterMs: 0,
      idlePollMs: 100,
      podPort: stand.port,
      bindingKey: BINDING_KEY,
      quotaBytes: 1024 ** 3,
      // Main's, snapshotted, of its pool's template.
      snapshots: {
        liveEverySeconds: 600,
        releases: [{ release: "r1", runtimeClassName: "gvisor-r1", gofer: { transport: "socket", pagesRetry: true }, standby: false }],
        templates: { none: { current: { spec: POD_SPEC }, previous: null }, full: { current: { spec: POD_SPEC }, previous: null } },
      },
      mainNamespace: env.namespace,
      freeze,
    }, agentsOf(stand, asked, onFreeze ? () => onFreeze(request) : undefined), binder).pipe(Scope.provide(scope));
    // The Leases' watch not caught up with the freeze: whatever route the front knew is held, as its watch would say.
    const served = yield* serveBinder({ port: 0, host: "127.0.0.1", callerKey: CALLER_KEY, bindingKey: BINDING_KEY, podPort: stand.port, poolOf: (asked, options) => sessions.place(asked, options), routeHeld: () => Effect.succeed("held"), freezes, stopping: { callsMs: 1_000, lingerMs: 0 } }).pipe(Scope.provide(scope));
    return { sessions, port: served.port };
  }), Layer.provideMerge(Binder.layer({ waitMs: 5_000 }), Layer.fresh(KubeClient.layer))));
  port = made.port;
  // Bound through the front, its route known to it.
  assert.equal((await request()).status, 200);
  stand.status = { execsRunning: 0, execsQueued: 0, idleSinceMs: Date.now() - 600_000, generation: 1 };
  // Saved as it idles, as the gateway looks at its bound pods.
  await Effect.runPromise(Effect.provide(made.sessions.live, Layer.fresh(KubeClient.layer)));
  for (const deadline = Date.now() + 5_000; !asked.includes(`checkpoint node-a none-0 live`); await new Promise((resolve) => setTimeout(resolve, 20))) assert.ok(Date.now() < deadline, "it was not saved as it idled");
  await new Promise((resolve) => setTimeout(resolve, 50));
  asked.splice(0);
  return { env, stand, asked, key, freezes, request, sessions: made.sessions };
}

/** How a request through the front was answered: its status, 0 where it was not within twice its bound, and how long it took. */
interface Answered {
  readonly status: number;
  readonly tookMs: number;
  readonly error?: string;
}

/** The session's sweep, forked, interrupted as the test ends where it has not ended. */
const sweeping = (sessions: Sessions): Fiber.Fiber<readonly string[], unknown> => {
  const fiber = Effect.runFork(Effect.provide(sessions.sweep, Layer.fresh(KubeClient.layer)));
  forked.push(fiber);
  return fiber;
};

const tierOf = async (pool: Pool, key: string) => (await run(readLease(pool, key)))?.metadata?.annotations?.[TIER_ANNOTATION];

/** Asserts `answered` was answered, and within ANSWERED_WITHIN_MS. */
const answeredPromptly = (answered: Answered, what: string) => {
  assert.equal(answered.status, 200, `${what}: ${answered.error ?? `answered ${answered.status}`} after ${answered.tookMs} ms`);
  assert.ok(answered.tookMs < ANSWERED_WITHIN_MS, `${what} took ${answered.tookMs} ms`);
};

/** The state the freezes say `key` of `pool` is in. */
const stateIn = (freezes: Freezes, pool: Pool, key: string) => freezes.stateOf(pool, key);

test("a request that comes as a session's pod is being paused, its settle through, on the route the front knew, waits for the pause, and is answered at once, its pod thawed, its Lease running", { timeout: TEST_MS }, async (t) => {
  let during: Promise<Answered> | null = null;
  const { env, stand, asked, key, freezes, sessions } = await frontedSession({
    // The pause takes a while, and the request comes in the middle of it.
    onFreeze: async (request) => {
      during = request();
      await new Promise((resolve) => setTimeout(resolve, 300));
    },
  });
  assert.deepEqual(await Effect.runPromise(Fiber.join(sweeping(sessions))), []);
  assert.ok(during, "the pause was never asked");
  const answered = await (during as Promise<Answered>);
  t.diagnostic(`the request that came as the pod was paused was answered in ${answered.tookMs} ms`);
  answeredPromptly(answered, "the request that came as the pod was paused");
  assert.deepEqual(asked, [`freeze node-a ${env.namespace}/none-0`, `thaw node-a ${env.namespace}/none-0`]);
  assert.equal(stand.frozen, false);
  assert.equal(await tierOf(env.pool, key), "T0");
  assert.equal(stateIn(freezes, env.pool, key), "running");
});

test("a request that comes once a session's pod is frozen, on the route the front knew, binds it again, which thaws it, and is answered; one that binds nothing is answered as of no binding serving, never passed to the frozen pod", { timeout: TEST_MS }, async (t) => {
  const { env, stand, asked, key, freezes, request, sessions } = await frontedSession();
  assert.deepEqual(await Effect.runPromise(Fiber.join(sweeping(sessions))), []);
  assert.deepEqual(asked, [`freeze node-a ${env.namespace}/none-0`]);
  assert.equal(await tierOf(env.pool, key), "T1");
  assert.equal(stateIn(freezes, env.pool, key), "frozen");
  const answered = await request();
  t.diagnostic(`the request that came once the pod was frozen was answered in ${answered.tookMs} ms`);
  answeredPromptly(answered, "the request that came once the pod was frozen");
  assert.deepEqual(asked, [`freeze node-a ${env.namespace}/none-0`, `thaw node-a ${env.namespace}/none-0`]);
  assert.equal(stand.frozen, false);
  assert.equal(await tierOf(env.pool, key), "T0");
  assert.equal(stateIn(freezes, env.pool, key), "running");
  // Idle again, frozen again, once it is next asked: one that binds nothing is not passed, and thaws nothing.
  await new Promise((resolve) => setTimeout(resolve, 150));
  assert.deepEqual(await Effect.runPromise(Fiber.join(sweeping(sessions))), []);
  assert.equal(stateIn(freezes, env.pool, key), "frozen");
  const answeredBefore = stand.answered.length;
  const unbound = await request({ [NO_BIND_HEADER]: "never" });
  assert.equal(unbound.status, 409, unbound.error);
  assert.ok(unbound.tookMs < ANSWERED_WITHIN_MS, `the request that binds nothing took ${unbound.tookMs} ms`);
  assert.deepEqual([asked.length, stand.answered.length], [3, answeredBefore]);
});

test("a session whose Lease another replica's request stamps active as its pod is being paused is thawed at once, its Lease running, no request of it here", { timeout: TEST_MS }, async () => {
  let pool: Pool | null = null;
  const { env, stand, asked, key, freezes, sessions } = await frontedSession({
    onFreeze: async () => {
      if (pool) await run(touchLease(pool, sessionKey("fs-frozen"), Date.now()));
    },
  });
  pool = env.pool;
  assert.deepEqual(await Effect.runPromise(Fiber.join(sweeping(sessions))), []);
  assert.deepEqual(asked, [`freeze node-a ${env.namespace}/none-0`, `thaw node-a ${env.namespace}/none-0`]);
  assert.equal(stand.frozen, false);
  assert.equal(await tierOf(env.pool, key), "T0");
  assert.equal(stateIn(freezes, env.pool, key), "running");
});

test("a request that comes in a freeze's settle, on the route the front knew, gives the freeze up at once and is answered: the pod never paused, its Lease running", { timeout: TEST_MS }, async (t) => {
  // A settle far longer than the request's bound: given up as the request comes, not waited out.
  const { env, stand, asked, key, freezes, request, sessions } = await frontedSession({ settleMs: 5_000 });
  const began = Date.now();
  const sweep = sweeping(sessions);
  for (const deadline = Date.now() + 5_000; (await tierOf(env.pool, key)) !== "T1"; await new Promise((resolve) => setTimeout(resolve, 20))) assert.ok(Date.now() < deadline, "the freeze never marked its Lease");
  const answered = await request();
  t.diagnostic(`the request that came in the settle was answered in ${answered.tookMs} ms`);
  answeredPromptly(answered, "the request that came in the settle");
  assert.deepEqual(await Effect.runPromise(Fiber.join(sweep)), []);
  assert.ok(Date.now() - began < 5_000, `the freeze was waited out, ${Date.now() - began} ms`);
  assert.deepEqual(asked, []);
  assert.equal(stand.frozen, false);
  assert.equal(await tierOf(env.pool, key), "T0");
  assert.equal(stateIn(freezes, env.pool, key), "running");
});

test("a freeze is given up where its bayma, asked again just before the pause, says an exec is asked, or its last exec's end or its state generation moved since the settle began, whatever came through the front", { timeout: TEST_MS }, async () => {
  for (const moved of [{ execsQueued: 1 }, { idleSinceMs: Date.now() - 1_000 }, { generation: 2 }] as const) {
    const { env, stand, asked, key, sessions } = await frontedSession({ settleMs: 300 });
    const sweep = sweeping(sessions);
    for (const deadline = Date.now() + 5_000; (await tierOf(env.pool, key)) !== "T1"; await new Promise((resolve) => setTimeout(resolve, 20))) assert.ok(Date.now() < deadline, "the freeze never marked its Lease");
    stand.status = { ...stand.status, ...moved };
    assert.deepEqual(await Effect.runPromise(Fiber.join(sweep)), []);
    assert.deepEqual(asked, [], JSON.stringify(moved));
    assert.equal(await tierOf(env.pool, key), "T0", JSON.stringify(moved));
  }
});
