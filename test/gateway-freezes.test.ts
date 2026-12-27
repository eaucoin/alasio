import { added } from "./support/metrics.ts";

import assert from "node:assert/strict";
import { randomBytes } from "node:crypto";
import { once } from "node:events";
import { createServer, type ServerResponse } from "node:http";
import type { AddressInfo } from "node:net";
import { afterEach, before, test } from "node:test";

import { CoreV1Api, KubeConfig, type V1Pod, type V1PodSpec } from "@kubernetes/client-node";
import { Context, Effect, Exit, Fiber, Layer, Scope } from "effect";

import { Binder } from "../src/binder/binder.ts";
import { activeAt, type BindingLease, FROZEN_BY_ANNOTATION, markPromoted, markTier, PROMOTED_ANNOTATION, readLease, RELEASING_ANNOTATION, TIER_ANNOTATION, touchLease } from "../src/binder/bindings.ts";
import { type Freezes, makeFreezes } from "../src/binder/freezes.ts";
import { makeUpstreams } from "../src/binder/upstreams.ts";
import { freeLabels, keyHash, leaseName, NO_BIND_HEADER, type Pool } from "../src/binder/names.ts";
import { LiveBindings } from "../src/binder/live.ts";
import { serveBinder } from "../src/binder/server.ts";
import { mintToken } from "../src/binder/tokens.ts";
import type { SessionsEnvironment } from "../src/gateway/environments.ts";
import { FREEZES, makeSessions, type Sessions, type SessionsFreeze } from "../src/gateway/sessions.ts";
import { KubeClient } from "../src/kube/client.ts";
import type { Manifest } from "../src/node-agent/agent.ts";
import { type NodeAgents, NodeAgentError } from "../src/sandbox/node-agents.ts";
import { sessionKey } from "../src/sandbox/names.ts";
import { startKubeApiServer } from "./support/kube-apiserver.ts";
import { eventually } from "./support/wait.ts";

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
  /** What /status says next, each once, before `status`. */
  readonly next: Status[];
  frozen: boolean;
  /** The requests it answered but /status, as `<method> <path>`. */
  readonly answered: string[];
  /** How many requests but /status reached it while it was frozen, as a paused sandbox would hold them. */
  readonly reachedFrozen: number;
  close: () => void;
}

async function bayma(): Promise<Bayma> {
  const held: (() => void)[] = [];
  const server = createServer((incoming, outgoing: ServerResponse) => {
    const reply = () => {
      if (incoming.url === "/status") return void outgoing.writeHead(200, { "content-type": "application/json" }).end(JSON.stringify(stand.next.shift() ?? stand.status));
      stand.answered.push(`${incoming.method} ${incoming.url}`);
      outgoing.writeHead(200, { "content-type": "application/json" }).end(JSON.stringify({ ok: true }));
    };
    incoming.resume();
    if (!stand.frozen) return reply();
    if (incoming.url !== "/status") reachedFrozen += 1;
    held.push(reply);
  });
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  let frozen = false;
  let reachedFrozen = 0;
  const stand: Bayma = {
    port: (server.address() as AddressInfo).port,
    status: { execsRunning: 0, execsQueued: 0, idleSinceMs: 0, generation: 1 },
    next: [],
    get frozen() {
      return frozen;
    },
    set frozen(now: boolean) {
      frozen = now;
      if (!now) for (const reply of held.splice(0)) reply();
    },
    answered: [],
    get reachedFrozen() {
      return reachedFrozen;
    },
    close: () => {
      server.closeAllConnections();
      server.close();
    },
  };
  return stand;
}

/**
 * How the stand-in agents' freezes fail, where they do: `refused`, its pod paused by none, as an agent refuses one (409);
 * `unanswered`, its pod paused, then no answer within the gateway's call, as of a freeze given up as it ran.
 */
type FreezeFailure = "refused" | "unanswered";

/**
 * Node agents that freeze and thaw the stand-in `stand`, as `onFreeze` says beside, failing as `failing.freeze` says where it
 * says one, and thaw it unless `failing.thaw` says they fail to, and save it, live or not, at its generation, in the store, recording what they are asked, and the tier the
 * session's Lease said as each thaw was asked (`thawedAt`), but no save while `failing.save` says so, nor of a pod paused, as a
 * save's hook runs in it; no workspace of theirs has a snapshot to restore, their node's memory has room to spare and holds no
 * image, and what else they are asked is not asked of them here.
 */
function agentsOf(stand: Bayma, asked: string[], onFreeze: () => Promise<void> = async () => {}, failing: { freeze?: FreezeFailure; save?: boolean; thaw?: boolean; thawedAt?: string[]; tierNow?: () => Promise<string | undefined>; leases?: unknown[] } = {}): NodeAgents {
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
      Effect.suspend(() => {
        asked.push(`checkpoint ${node} ${request.pod}${request.live ? " live" : ""}`);
        if (!request.live && (failing.save || stand.frozen)) return Effect.fail(new NodeAgentError({ node, call: `save ${request.pod}`, reason: stand.frozen ? "its save's hook found its sandbox paused" : "the save failed", status: 502 }));
        return Effect.succeed( { snapshot: "s-live", release: "r1", bytes: 0, pauseMs: 0, durability: "store", live: { stateDir: request.live?.stateDir ?? "", generation: stand.status.generation, running: [] } } as unknown as Manifest);
      }),
    freeze: (node, namespace, pod, lease) =>
      Effect.flatMap(
        Effect.promise(async () => {
          asked.push(`freeze ${node} ${namespace}/${pod}`);
          failing.leases?.push(lease);
          if (failing.freeze === "refused") return;
          stand.frozen = true;
          await onFreeze();
        }),
        () =>
          failing.freeze === undefined
            ? Effect.void
            : Effect.fail(new NodeAgentError({ node, call: `freeze ${namespace}/${pod}`, ...(failing.freeze === "refused" ? { status: 409, reason: "its container is paused" } : { reason: "the operation was aborted due to timeout" }) })),
      ),
    // A sync runs in the sandbox, as runsc exec runs it: one of a paused sandbox never comes back.
    sync: (node, request) => (stand.frozen ? Effect.never : Effect.sync(() => void asked.push(`sync ${node} ${request.namespace}/${request.pod}`))),
    cloneWorkspace: (from, to) => Effect.sync(() => void asked.push(`clone ${from.environment}/${from.workspace} into ${to.environment}/${to.workspace}`)),
    thaw: (node, namespace, pod) =>
      Effect.flatMap(
        Effect.promise(async () => {
          asked.push(`thaw ${node} ${namespace}/${pod}`);
          failing.thawedAt?.push((await failing.tierNow?.()) ?? "none");
          if (!failing.thaw) stand.frozen = false;
        }),
        () => (failing.thaw ? Effect.fail(new NodeAgentError({ node, call: `thaw ${namespace}/${pod}`, status: 502, reason: "its sandbox could not be resumed" })) : Effect.void),
      ),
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
async function frontedSession({ settleMs = 50, onFreeze, failing = {}, watched = false, lagging = false }: { readonly settleMs?: number; readonly onFreeze?: (request: () => Promise<Answered>) => Promise<void>; readonly failing?: { freeze?: FreezeFailure; save?: boolean; thaw?: boolean }; readonly watched?: boolean; readonly lagging?: boolean } = {}) {
  const env = await environment();
  const stand = await bayma();
  closing.push(stand.close);
  const asked: string[] = [];
  const key = sessionKey("fs-frozen");
  const freezes = makeFreezes();
  /** The tier the session's Lease said as each thaw was asked. */
  const thawedAt: string[] = [];
  /** The binding's Lease each freeze was asked of. */
  const leases: unknown[] = [];
  const failures = { ...failing, thawedAt, leases, tierNow: () => tierOf(env.pool, key) };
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
  // Where the front's watches are its own, its bindings' Leases and their pods, watched as the gateway watches them.
  const live = watched
    ? Context.get(await Effect.runPromise(Layer.buildWithScope(Layer.provide(LiveBindings.layer({ namespaces: { current: Effect.succeed([env.namespace]), known: (namespace) => Effect.succeed(namespace === env.namespace) } }), Layer.fresh(KubeClient.layer)), scope)), LiveBindings)
    : null;
  /** Where the front's watches lag (lagging): its binding's Lease and its pod as they last said them, as it was first bound. */
  const lagged: { said: { lease: BindingLease; pod: V1Pod } | null } = { said: null };
  /** Whether the front's and the sessions' patches of Leases are held, and until what. */
  const leasePatches: { held: Promise<void> | null } = { held: null };
  /** Holds the patches of Leases until what it returns is called. */
  const holdLeasePatches = () => {
    let release = () => {};
    leasePatches.held = new Promise<void>((resolve) => (release = resolve));
    return () => ((leasePatches.held = null), release());
  };
  /** A bind of the session through the front, ahead of any request, as alasio asks one at a turn's start. */
  const bind = (): Promise<Answered> => {
    const sent = Date.now();
    return fetch(`http://127.0.0.1:${port}/bind`, { method: "POST", headers: { authorization: `Bearer ${token}` }, signal: AbortSignal.timeout(ANSWERED_WITHIN_MS * 2) })
      .then((response) => ({ status: response.status, tookMs: Date.now() - sent }), (error: unknown) => ({ status: 0, tookMs: Date.now() - sent, error: String(error) }));
  };
  /** The reads of the API server the front's binds and the sessions make, each with how many thaws were asked before it. */
  const reads: { readonly call: string; readonly thawed: number }[] = [];
  const read = (call: string) => reads.push({ call, thawed: asked.filter((each) => each.startsWith("thaw ")).length });
  const observed = Layer.effect(KubeClient, Effect.map(KubeClient, (kube) => ({
    ...kube,
    read: (...args: Parameters<typeof kube.read>) => Effect.suspend(() => (read(`read ${args[1]} ${args[3]}`), kube.read(...args))),
    list: (...args: Parameters<typeof kube.list>) => Effect.suspend(() => (read(`list ${args[1]} ${args[3]}`), kube.list(...args))),
    // A patch of a Lease waiting while the test holds them.
    patch: (...args: Parameters<typeof kube.patch>) =>
      Effect.suspend(() => (args[1] === "Lease" && leasePatches.held ? Effect.flatMap(Effect.promise(() => leasePatches.held as Promise<void>), () => kube.patch(...args)) : kube.patch(...args))),
  }))).pipe(Layer.provide(Layer.fresh(KubeClient.layer)));
  // The front's connections kept to each pod (../src/binder/upstreams.ts), and when the gateway let them go.
  const upstreams = makeUpstreams();
  const dropped: { readonly pod: string; readonly asked: number }[] = [];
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
      // The front's connections kept to the pod let go before its pause, as the gateway lets them go: when, by what was asked of its agent then.
      beforeSave: (namespace, pod) => {
        dropped.push({ pod: `${namespace}/${pod}`, asked: asked.length });
        upstreams.drop(namespace, pod);
      },
    }, agentsOf(stand, asked, onFreeze ? () => onFreeze(request) : undefined, failures), binder).pipe(Scope.provide(scope));
    // The Leases' watch not caught up with the freeze: whatever route the front knew is held, as its watch would say.
    const served = yield* serveBinder({ port: 0, host: "127.0.0.1", callerKey: CALLER_KEY, bindingKey: BINDING_KEY, podPort: stand.port, poolOf: (asked, options) => sessions.place(asked, options), routeHeld: live ? live.holds : () => Effect.succeed("held"), ...(live ? { boundOf: live.boundOf } : lagging ? { boundOf: () => Effect.succeed(lagged.said) } : {}), freezes, upstreams, stopping: { callsMs: 1_000, lingerMs: 0 } }).pipe(Scope.provide(scope));
    return { sessions, port: served.port };
  }), Layer.provideMerge(Binder.layer({ waitMs: 5_000 }), observed)));
  port = made.port;
  // Bound through the front, its route known to it.
  assert.equal((await request()).status, 200);
  if (lagging) lagged.said = { lease: (await run(readLease(env.pool, key)))!, pod: (await run(Effect.flatMap(KubeClient, (kube) => kube.read("v1", "Pod", env.namespace, "none-0")))) as V1Pod };
  stand.status = { execsRunning: 0, execsQueued: 0, idleSinceMs: Date.now() - 600_000, generation: 1 };
  // Saved as it idles, as the gateway looks at its bound pods.
  await Effect.runPromise(Effect.provide(made.sessions.live, Layer.fresh(KubeClient.layer)));
  for (const deadline = Date.now() + 5_000; !asked.includes(`checkpoint node-a none-0 live`); await new Promise((resolve) => setTimeout(resolve, 20))) assert.ok(Date.now() < deadline, "it was not saved as it idled");
  await new Promise((resolve) => setTimeout(resolve, 50));
  asked.splice(0);
  return { env, stand, asked, key, freezes, request, bind, holdLeasePatches, thawedAt, leases, token, sessions: made.sessions, live, reads, dropped, upstreams };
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
  // Thawed by the freeze itself, as a request came as it paused: never counted frozen, nor thawed by a bind.
  const counted = await added(FREEZES, async () => {
    assert.deepEqual(await Effect.runPromise(Fiber.join(sweeping(sessions))), []);
    assert.ok(during, "the pause was never asked");
    const answered = await (during as Promise<Answered>);
    t.diagnostic(`the request that came as the pod was paused was answered in ${answered.tookMs} ms`);
    answeredPromptly(answered, "the request that came as the pod was paused");
  });
  assert.deepEqual(counted, {});
  // It waited for the pause to be through, and so never reached the pod while it was paused.
  assert.equal(stand.reachedFrozen, 0);
  assert.deepEqual(asked, [`freeze node-a ${env.namespace}/none-0`, `thaw node-a ${env.namespace}/none-0`]);
  assert.equal(stand.frozen, false);
  assert.equal(await tierOf(env.pool, key), "T0");
  assert.equal(stateIn(freezes, env.pool, key), "running");
});

test("a request that comes once a session's pod is frozen, on the route the front knew, binds it again, which thaws it, and is answered; one that binds nothing is answered as of no binding serving, never passed to the frozen pod", { timeout: TEST_MS }, async (t) => {
  const { env, stand, asked, key, freezes, request, leases, sessions } = await frontedSession();
  assert.deepEqual(await Effect.runPromise(Fiber.join(sweeping(sessions))), []);
  assert.deepEqual(asked, [`freeze node-a ${env.namespace}/none-0`]);
  assert.equal(await tierOf(env.pool, key), "T1");
  // Of its binding's Lease as its mark left it, frozen, which its agent freezes it of alone.
  const marked = await run(readLease(env.pool, key));
  assert.deepEqual(leases, [{ name: marked?.metadata?.name, version: marked?.metadata?.resourceVersion }]);
  assert.equal(stateIn(freezes, env.pool, key), "frozen");
  const answered = await request();
  t.diagnostic(`the request that came once the pod was frozen was answered in ${answered.tookMs} ms`);
  answeredPromptly(answered, "the request that came once the pod was frozen");
  assert.equal(stand.reachedFrozen, 0);
  // Thawed by its bind; its Lease marked running after the request, then thawed again.
  assert.equal(stand.frozen, false);
  await eventually("its Lease running, thawed again", async () => ((await tierOf(env.pool, key)) === "T0" && asked.length === 3 && stateIn(freezes, env.pool, key) === "running") || undefined);
  assert.deepEqual(asked, [`freeze node-a ${env.namespace}/none-0`, `thaw node-a ${env.namespace}/none-0`, `thaw node-a ${env.namespace}/none-0`]);
  assert.equal(stateIn(freezes, env.pool, key), "running");
  // Idle again, frozen again, once it is next asked: one that binds nothing is not passed, and thaws nothing.
  await new Promise((resolve) => setTimeout(resolve, 150));
  assert.deepEqual(await Effect.runPromise(Fiber.join(sweeping(sessions))), []);
  assert.equal(stateIn(freezes, env.pool, key), "frozen");
  const answeredBefore = stand.answered.length;
  const unbound = await request({ [NO_BIND_HEADER]: "never" });
  assert.equal(unbound.status, 409, unbound.error);
  assert.ok(unbound.tookMs < ANSWERED_WITHIN_MS, `the request that binds nothing took ${unbound.tookMs} ms`);
  assert.deepEqual([asked.length, stand.answered.length], [4, answeredBefore]);
});

test("the front's connections kept to a session's pod are let go before its pause, so none stays open across it, and its next request, after its thaw, is answered on a new one", { timeout: TEST_MS }, async () => {
  const { asked, sessions, request, dropped, upstreams, env } = await frontedSession();
  await Effect.runPromise(Fiber.join(sweeping(sessions)));
  const paused = asked.findIndex((each) => each.startsWith("freeze "));
  assert.ok(paused >= 0, asked.join("\n"));
  // Let go just before its pause was asked, nothing else asked of its agent between; and before its idle save, as before any save.
  assert.ok(dropped.some(({ pod, asked: at }) => pod === `${env.namespace}/none-0` && at === paused), JSON.stringify({ dropped, asked }));
  const saved = asked.findIndex((each) => each.startsWith("checkpoint "));
  assert.ok(saved < 0 || dropped.some(({ asked: at }) => at === saved), JSON.stringify({ dropped, asked }));
  assert.equal(upstreams.size(), 0);
  // Its next request thaws it, and is answered.
  const answered = await request();
  assert.equal(answered.status, 200, answered.error);
});

test("a bind through the front of a session running, its watches having heard of it, reads neither its Lease nor its pod, and is answered before its Lease's active stamp is written, which is written after", { timeout: TEST_MS }, async () => {
  const { env, key, bind, holdLeasePatches, live, reads } = await frontedSession({ watched: true });
  const { pod } = await eventually("the front's watches to say it running", async () => {
    const said = await Effect.runPromise(live!.boundOf(key, env.namespace));
    return said && said.lease.metadata?.annotations?.[TIER_ANNOTATION] !== "T1" ? said : undefined;
  });
  const stampedBefore = activeAt((await run(readLease(env.pool, key)))!) ?? 0;
  reads.splice(0);
  const release = holdLeasePatches();
  const answered = await bind();
  assert.equal(answered.status, 200, answered.error);
  assert.ok(answered.tookMs < ANSWERED_WITHIN_MS, `the bind took ${answered.tookMs} ms`);
  assert.deepEqual(reads.filter(({ call }) => call.endsWith(` ${leaseName(key)}`) || call.endsWith(` ${pod.metadata?.name}`) || call.includes(keyHash(key))), [], JSON.stringify(reads));
  release();
  await eventually("its Lease stamped active", async () => ((activeAt((await run(readLease(env.pool, key)))!) ?? 0) > stampedBefore || undefined));
});

test("a promote's hold that ends as a turn's bind of its session is through, the front's stamp of the bind held back, releases nothing: the bind claimed it first, and the turn's requests are answered", { timeout: TEST_MS }, async () => {
  const { env, key, bind, request, holdLeasePatches, live, sessions } = await frontedSession({ watched: true });
  // Held by a promote, as its own bind stamped it, and the watches have heard so.
  const lease = (await run(readLease(env.pool, key)))!;
  const heldAt = activeAt(lease)!;
  assert.ok(await run(markPromoted(env.pool, key, heldAt)));
  await eventually("the front's watches to hear it held by its promote", async () => ((await Effect.runPromise(live!.boundOf(key, env.namespace)))?.lease.metadata?.annotations?.[PROMOTED_ANNOTATION] !== undefined || undefined));
  // The turn's bind, the front's stamp of it held back; then the hold ends, its release asked as the promote asks it.
  const release = holdLeasePatches();
  const bound = await bind();
  assert.equal(bound.status, 200, bound.error);
  const released = await Effect.runPromise(Effect.provide(sessions.releaseUnclaimed(env.pool, key, lease.spec?.holderIdentity ?? "", heldAt), Layer.fresh(KubeClient.layer)));
  assert.notEqual(released, "released");
  release();
  // Bound still, to the same pod, claimed, and the turn's requests answered.
  const after = (await run(readLease(env.pool, key)))!;
  assert.deepEqual([after.spec?.holderIdentity, after.metadata?.annotations?.[RELEASING_ANNOTATION], after.metadata?.annotations?.[PROMOTED_ANNOTATION]], [lease.spec?.holderIdentity, undefined, undefined]);
  assert.ok((activeAt(after) ?? 0) > heldAt, "the bind did not claim it");
  assert.equal((await request()).status, 200);
});

test("a request that comes once a session's pod is frozen here, the front's watches lagging the freeze and saying it runs, binds it reading its Lease, which says it is frozen, and thaws it before it is passed: never to the paused pod", { timeout: TEST_MS }, async (t) => {
  const { env, stand, asked, key, freezes, request, sessions } = await frontedSession({ lagging: true });
  assert.deepEqual(await Effect.runPromise(Fiber.join(sweeping(sessions))), []);
  assert.equal(await tierOf(env.pool, key), "T1");
  assert.equal(stateIn(freezes, env.pool, key), "frozen");
  const answered = await request();
  t.diagnostic(`the request that came once the pod was frozen, its watches lagging, was answered in ${answered.tookMs} ms`);
  answeredPromptly(answered, "the request that came once the pod was frozen, its watches lagging");
  assert.equal(stand.reachedFrozen, 0);
  assert.equal(stand.frozen, false);
  assert.deepEqual(asked.slice(0, 2), [`freeze node-a ${env.namespace}/none-0`, `thaw node-a ${env.namespace}/none-0`]);
  await eventually("its Lease running", async () => ((await tierOf(env.pool, key)) === "T0" || undefined));
});

test("a request that comes once a session's pod is frozen, the front's watches having heard of it frozen, binds it as they say of its Lease and its pod, whether or not the front knew its route, reading neither of the API server before it thaws it, and is answered, its Lease marked running after", { timeout: TEST_MS }, async (t) => {
  const { env, stand, asked, key, request, sessions, live, reads } = await frontedSession({ watched: true });
  assert.deepEqual(await Effect.runPromise(Fiber.join(sweeping(sessions))), []);
  assert.equal(await tierOf(env.pool, key), "T1");
  await eventually("the front's watches to say it frozen", async () => ((await Effect.runPromise(live!.boundOf(key, env.namespace)))?.lease.metadata?.annotations?.[TIER_ANNOTATION] === "T1" || undefined));
  // One that binds nothing, answered as of no binding serving, as the front forgets the route it knew of a binding frozen: the
  // request after knows none, and binds it as the watches say all the same.
  assert.equal((await request({ [NO_BIND_HEADER]: "never" })).status, 409);
  reads.splice(0);
  const answered = await request();
  t.diagnostic(`the request that came once the pod was frozen was answered in ${answered.tookMs} ms`);
  answeredPromptly(answered, "the request that came once the pod was frozen");
  assert.equal(stand.reachedFrozen, 0);
  // Thawed again once its Lease is marked running, which may be by now.
  assert.deepEqual(asked.slice(0, 2), [`freeze node-a ${env.namespace}/none-0`, `thaw node-a ${env.namespace}/none-0`]);
  const ofIts = reads.filter(({ call }) => call.endsWith(` ${leaseName(key)}`) || call.includes(keyHash(key)));
  assert.deepEqual(ofIts.filter(({ thawed }) => thawed === 0), [], JSON.stringify(reads));
  await eventually("its Lease running", async () => ((await tierOf(env.pool, key)) === "T0" || undefined));
  assert.equal(stand.frozen, false);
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

test("a session whose Lease another replica's bind marks running as its pod is being paused, which its agent then fails to thaw, is marked frozen again, named as the freeze that paused it, so a bind's mark after gives way to it", { timeout: TEST_MS }, async () => {
  let pool: Pool | null = null;
  let named: string | undefined;
  const { env, stand, asked, key, freezes, sessions } = await frontedSession({
    failing: { thaw: true },
    onFreeze: async () => {
      if (!pool) return;
      const lease = (await run(readLease(pool, sessionKey("fs-frozen"))))!;
      named = lease.metadata?.annotations?.[FROZEN_BY_ANNOTATION];
      assert.ok(await run(markTier(lease, "T0")));
    },
  });
  pool = env.pool;
  assert.deepEqual(await Effect.runPromise(Fiber.join(sweeping(sessions))), []);
  assert.deepEqual(asked, [`freeze node-a ${env.namespace}/none-0`, `thaw node-a ${env.namespace}/none-0`]);
  assert.equal(stand.frozen, true);
  assert.ok(named, "the freeze's mark named nothing");
  const after = (await run(readLease(env.pool, key)))!;
  assert.deepEqual([after.metadata?.annotations?.[TIER_ANNOTATION], after.metadata?.annotations?.[FROZEN_BY_ANNOTATION]], ["T1", named]);
  assert.equal(stateIn(freezes, env.pool, key), "frozen");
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

test("a freeze its agent was not seen to refuse, as one given up past its call's bound may have paused the pod, has it thawed before its Lease says it runs, and the release that follows thaws it again before its save; one its agent refused is thawed by its release alone", { timeout: TEST_MS }, async () => {
  for (const [failure, thawedAt] of [["unanswered", ["T1", "T0"]], ["refused", ["T0"]]] as const) {
    // Its release's save failing, so the binding is kept and nothing of the pod is ended after.
    const { env, stand, asked, key, sessions, thawedAt: thawed } = await frontedSession({ failing: { freeze: failure, save: true } });
    assert.deepEqual(await Effect.runPromise(Fiber.join(sweeping(sessions))), []);
    assert.deepEqual(asked.slice(0, 2), [`freeze node-a ${env.namespace}/none-0`, `thaw node-a ${env.namespace}/none-0`], failure);
    assert.deepEqual(thawed, thawedAt, failure);
    assert.equal(stand.frozen, false, failure);
    assert.equal(await tierOf(env.pool, key), "T0", failure);
  }
});

test("a promote's hold of a session for its turn keeps it from being frozen until the hold is through, its turn finding it running", { timeout: TEST_MS }, async () => {
  const { env, stand, asked, key, sessions } = await frontedSession();
  await Effect.runPromise(sessions.holdTurn(env.pool, key, Date.now() + 1_500));
  assert.deepEqual(await Effect.runPromise(Fiber.join(sweeping(sessions))), []);
  assert.deepEqual(asked, []);
  assert.equal(await tierOf(env.pool, key), undefined);
  assert.equal(stand.frozen, false);
  // Its hold through: frozen as any idle one is.
  await new Promise((resolve) => setTimeout(resolve, 1_600));
  assert.deepEqual(await Effect.runPromise(Fiber.join(sweeping(sessions))), []);
  assert.deepEqual(asked, [`freeze node-a ${env.namespace}/none-0`]);
  assert.equal(await tierOf(env.pool, key), "T1");
});

test("a promote's session no request claimed is never released while its bayma runs an exec or has one asked, nor where a request of it was stamped since the promote's own bind, as its release reads the Lease it marks; nor where an exec came as its release began", { timeout: TEST_MS }, async () => {
  const { env, stand, key, sessions } = await frontedSession();
  const lease = await run(readLease(env.pool, key));
  const heldAt = activeAt(lease!) ?? 0;
  /** How its release went: what it says, or that it failed. */
  const releasing = () =>
    Effect.runPromise(Effect.provide(sessions.releaseUnclaimed(env.pool, key, "none-0", heldAt), Layer.fresh(KubeClient.layer)).pipe(Effect.orElseSucceed(() => "failed" as const)));
  /** That the binding is held still, by its pod, not marked releasing. */
  const kept = async (what: string) => {
    const now = await run(readLease(env.pool, key));
    assert.deepEqual([now?.spec?.holderIdentity, now?.metadata?.annotations?.[RELEASING_ANNOTATION]], ["none-0", undefined], what);
  };
  // A turn's exec running, its requests stamped by none as the front's throttle stamps them.
  stand.status = { ...stand.status, execsRunning: 1 };
  assert.equal(await releasing(), "kept");
  await kept("an exec running");
  stand.status = { ...stand.status, execsRunning: 0, execsQueued: 1 };
  assert.equal(await releasing(), "kept");
  await kept("an exec asked");
  // Quiet, but a request of it stamped since the promote's own bind.
  stand.status = { ...stand.status, execsQueued: 0 };
  await run(touchLease(env.pool, key, heldAt + 1));
  assert.equal(await releasing(), "kept");
  await kept("a request stamped");
  await run(touchLease(env.pool, key, heldAt));
  // Quiet as its release is asked, an exec asked as it is marked releasing: the release fails, the binding kept.
  stand.next.push({ ...stand.status }, { ...stand.status, execsQueued: 1 });
  assert.equal(await releasing(), "failed");
  await kept("an exec asked as its release began");
});

test("a fork of a session frozen thaws it before its sandbox syncs its files, its Lease marked running, never waiting on its paused sandbox", { timeout: TEST_MS }, async () => {
  const { env, stand, asked, key, sessions } = await frontedSession();
  assert.deepEqual(await Effect.runPromise(Fiber.join(sweeping(sessions))), []);
  assert.equal(stand.frozen, true);
  asked.splice(0);
  const claims = { key, expires: Date.now() + 60_000, options: { environment: env.name, mode: "none" } };
  const forked = await Effect.runPromise(
    Effect.provide(sessions.operate(claims, { method: "POST", path: "/workspace/forks", query: new URLSearchParams(), body: new TextEncoder().encode(JSON.stringify({ environment: env.name, workspace: "fs-forked" })) }), Layer.fresh(KubeClient.layer)).pipe(
      Effect.timeoutOrElse({ duration: ANSWERED_WITHIN_MS * 2, orElse: () => Effect.succeed({ status: 0 }) }),
    ),
  );
  assert.equal(forked.status, 204, "the fork was not answered");
  assert.deepEqual(asked, [`thaw node-a ${env.namespace}/none-0`, `sync node-a ${env.namespace}/none-0`, `clone ${env.namespace}/fs-frozen into ${env.namespace}/fs-forked`]);
  assert.equal(stand.frozen, false);
  assert.equal(await tierOf(env.pool, key), "T0");
});
