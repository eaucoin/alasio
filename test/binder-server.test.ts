import assert from "node:assert/strict";
import { randomBytes } from "node:crypto";
import { once } from "node:events";
import { Agent, createServer, type IncomingHttpHeaders, request as httpRequest } from "node:http";
import type { AddressInfo } from "node:net";
import { afterEach, before, test } from "node:test";

import type { KubernetesObject, V1Pod } from "@kubernetes/client-node";
import { SpanKind } from "@opentelemetry/api";
import { Context, Effect, Exit, Layer, Scope } from "effect";

import { Binder, BindStepFailed } from "../src/binder/binder.ts";
import { ACTIVE_ANNOTATION, activeAt, type BindingLease, markTier, readLease, takeLease, TIER_ANNOTATION, touchLease } from "../src/binder/bindings.ts";
import { baymaIdleness } from "../src/binder/sweep.ts";
import { LiveBindings } from "../src/binder/live.ts";
import { environmentKey, freeLabels, NO_BIND_HEADER, NOT_PASSED_HEADER, PINNED_HEADER, type Pool } from "../src/binder/names.ts";
import { type BinderServer, type BinderServerOptions, FIRST_TOLD_KEPT, HINT_BYTES, MAX_CALLER_TOKEN_MS, MAX_OPERATION_BYTES, type Operation, peerKeyOf, type Placement, PlacementRefused, serveBinder, TOLD_BYTES } from "../src/binder/server.ts";
import { bindingToken, mintToken, type TokenClaims, verifyToken } from "../src/binder/tokens.ts";
import { makeUpstreams } from "../src/binder/upstreams.ts";
import { heldToHarness } from "../src/gateway/names.ts";
import { KubeClient } from "../src/kube/client.ts";
import { TracingLayer } from "../src/telemetry/index.ts";
import { startKubeApiServer } from "./support/kube-apiserver.ts";
import { childrenOf, ended, endedLater } from "./support/spans.ts";

// The binder's front, on a real API server, its pool's pods each at the loopback's address,
// where a stand-in for every pod records what it is sent.

const callerKey = randomBytes(32);
const bindingKey = randomBytes(32);

const withKube = <A, E>(use: (kube: KubeClient["Service"]) => Effect.Effect<A, E>): Effect.Effect<A, E, KubeClient> => Effect.flatMap(KubeClient, use);
const run = <A, E>(effect: Effect.Effect<A, E, KubeClient>): Promise<A> => Effect.runPromise(Effect.provide(effect, Layer.fresh(KubeClient.layer)));

let namespaces = 0;
async function pool(): Promise<Pool> {
  const name = `front-${(namespaces += 1)}`;
  await run(withKube((kube) => kube.create({ apiVersion: "v1", kind: "Namespace", metadata: { name } })));
  return { name: "sandboxes", namespace: name };
}

/** `count` free pods of `of`, serving ready at `address`, a loopback's, named from `first` on. */
async function freePods(of: Pool, count: number, first = 0, address = "127.0.0.1"): Promise<void> {
  await Promise.all(Array.from({ length: count }, (_, n) =>
    run(withKube((kube) =>
      Effect.gen(function*() {
        const name = `free-${first + n}`;
        yield* kube.create<V1Pod>({ apiVersion: "v1", kind: "Pod", metadata: { name, namespace: of.namespace, labels: { ...freeLabels(of) } }, spec: { containers: [{ name: "bayma", image: "agent" }] } });
        yield* kube.patchPodStatus(of.namespace, name, { status: { phase: "Running", podIP: address, conditions: [{ type: "Ready", status: "True" }] } });
      })
    ))
  ));
}

/** A stand-in for every bound pod: the headers of what it was sent, in order. */
async function pods(): Promise<{ port: number; sent: IncomingHttpHeaders[]; close: () => void }> {
  const sent: IncomingHttpHeaders[] = [];
  const server = createServer((incoming, outgoing) => {
    sent.push(incoming.headers);
    incoming.resume();
    incoming.on("end", () => outgoing.writeHead(200, { "content-type": "application/json" }).end("{}"));
  });
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  return { port: (server.address() as AddressInfo).port, sent, close: () => server.close() };
}

/**
 * The fronts made and not closed yet: each closed as the test that made it ends, however it ends,
 * as one a failed assertion left open would hold the file's process open after its tests, its
 * run hung with no test failing by it.
 */
const open = new Set<() => Promise<void>>();

afterEach(async () => {
  const closing = [...open];
  open.clear();
  await Promise.all(closing.map((close) => close()));
});

/** A front on its own client and Binder, binds waiting up to `waitMs`, every key in `of` but those of an environment `elsewhere` names; and how to stop it. */
async function front(
  of: Pool,
  podPort: number,
  {
    waitMs = 5_000,
    peers = [] as string[],
    placed = [] as Readonly<Record<string, string>>[],
    release = undefined as Placement["release"],
    told = {} as Pick<Placement, "held" | "settled" | "reset" | "port" | "thaw" | "make">,
    keyOf = callerKey as Buffer | ((claims: TokenClaims) => Buffer | null),
    operate = undefined as ((claims: TokenClaims, operation: Operation) => Effect.Effect<{ status: number; json?: unknown; bytes?: Uint8Array; headers?: Record<string, string> }>) | undefined,
    watched = false,
    holds = undefined as BinderServerOptions["routeHeld"],
    grants = undefined as BinderServerOptions["grants"],
    relay = undefined as BinderServerOptions["relay"],
    relayed = undefined as BinderServerOptions["relayed"],
    elsewhere = {} as Readonly<Record<string, Pool>>,
    // Traced as alasio's is, what it says of each key as `attributesOf` says, where it is told to.
    traced = undefined as BinderServerOptions["attributesOf"],
    // Stopped at once as a test ends, but where a test says how it stops.
    stopping = { callsMs: 1_000, lingerMs: 0 } as NonNullable<BinderServerOptions["stopping"]>,
    // Its client of the API server as `client` makes it of its own, where a test says.
    client = undefined as ((kube: KubeClient["Service"]) => KubeClient["Service"]) | undefined,
    // What its watches say of a key's Lease and pod, where a test says, as a watch behind them would.
    boundOf = undefined as BinderServerOptions["boundOf"],
    // The connections it keeps to the pods, where a test says.
    upstreams = undefined as BinderServerOptions["upstreams"],
  } = {},
): Promise<BinderServer & { close: () => Promise<void> }> {
  const scope = await Effect.runPromise(Scope.make());
  const binders = Layer.provideMerge(Binder.layer({ waitMs }), client ? Layer.effect(KubeClient, Effect.map(KubeClient, client)).pipe(Layer.provide(Layer.fresh(KubeClient.layer))) : Layer.fresh(KubeClient.layer));
  const layer = traced ? Layer.merge(binders, TracingLayer) : binders;
  // Its routes checked against the bindings' Leases as they are watched, where it is told to.
  const live = watched
    ? await Effect.runPromise(Effect.map(Layer.build(LiveBindings.layer({ namespaces: { current: Effect.succeed([of.namespace]), known: (namespace) => Effect.succeed(namespace === of.namespace) } }).pipe(Layer.provide(Layer.fresh(KubeClient.layer)))), (built) => Context.get(built, LiveBindings)).pipe(
      Scope.provide(scope),
    ))
    : null;
  const routeHeld = holds ?? live?.holds;
  const served = await Effect.runPromise(
    serveBinder({ port: 0, host: "127.0.0.1", callerKey: keyOf, bindingKey, podPort, ...(operate ? { operate } : {}), ...(routeHeld ? { routeHeld } : {}), ...(grants ? { grants } : {}), ...(relay ? { relay } : {}), ...(relayed ? { relayed } : {}), ...(traced ? { attributesOf: traced } : {}), ...(boundOf ? { boundOf } : {}), ...(upstreams ? { upstreams } : {}), stopping, poolOf: (_key, options) =>
      options["environment"] === "nowhere" ? Effect.fail(new PlacementRefused({ reason: "there is no environment nowhere" })) : Effect.sync(() => (placed.push(options), { pool: elsewhere[options["environment"] ?? ""] ?? of, release, ...told })), peers: () => Effect.succeed(peers) }).pipe(
      Effect.provide(layer),
      Scope.provide(scope),
    ),
  );
  const close = () => {
    open.delete(close);
    return Effect.runPromise(Scope.close(scope, Exit.void));
  };
  open.add(close);
  return { ...served, close };
}

const caller = (key: string, expires = Date.now() + 60_000, options?: Record<string, string>) => `Bearer ${mintToken(callerKey, { key, expires, ...(options ? { options } : {}) })}`;

before(async () => {
  process.env["KUBECONFIG"] = (await startKubeApiServer()).kubeconfig;
});

test("a caller's request binds its key and reaches the key's pod with the binding's token, and the next goes the same way", async () => {
  const of = await pool();
  await freePods(of, 3);
  const stand = await pods();
  const served = await front(of, stand.port);
  try {
    const key = "sessionfs:workspace";
    const stamps: (number | null)[] = [];
    for (const _ of [1, 2]) {
      const response = await fetch(`http://127.0.0.1:${served.port}/mcp`, { method: "POST", headers: { authorization: caller(key) }, body: "{}" });
      assert.equal(response.status, 200);
      const held = await run(readLease(of, key));
      stamps.push(held ? activeAt(held) : null);
    }
    const lease = await run(readLease(of, key));
    assert.ok(lease?.spec?.holderIdentity);
    // Stamped active as the first came, and not again within the stamp's interval.
    assert.ok(stamps[0] !== null && Date.now() - (stamps[0] ?? 0) < 30_000, String(stamps));
    assert.equal(stamps[1], stamps[0]);
    const tokens = stand.sent.map(({ authorization }) => verifyToken(bindingKey, String(authorization).slice("Bearer ".length), Date.now()));
    assert.deepEqual(tokens, Array(2).fill({ key, binding: lease.metadata?.uid, namespace: lease.metadata?.namespace }));
    assert.equal(served.inFlight(of, key), 0);
  } finally {
    await served.close();
    stand.close();
  }
});

test("a request of a key whose binding is frozen, as the watched Leases say, binds it again, which thaws it before the request is passed, its Lease running again, then thaws it once more; one that binds nothing finds it unbound and thaws nothing", async () => {
  const of = await pool();
  await freePods(of, 1);
  const stand = await pods();
  try {
    const thawed: string[] = [];
    const served = await front(of, stand.port, { watched: true, told: { thaw: (pod) => Effect.sync(() => void thawed.push(pod.metadata?.name ?? "")) } });
    const key = "sessionfs:frozen";
    const ask = (headers: Record<string, string> = {}) => fetch(`http://127.0.0.1:${served.port}/mcp`, { method: "POST", headers: { authorization: caller(key), ...headers }, body: "{}", signal: AbortSignal.timeout(10_000) });
    assert.equal((await ask()).status, 200);
    const held = await run(readLease(of, key));
    assert.ok(await run(markTier(held!, "T1")));
    // Asked by the route the front knows, until its watch has heard of it frozen: thawed before it is passed, then once more as
    // its Lease says it runs, by its bind.
    for (const deadline = Date.now() + 10_000; thawed.length === 0; await new Promise((resolve) => setTimeout(resolve, 50))) {
      assert.ok(Date.now() < deadline, "the frozen binding was never thawed");
      assert.equal((await ask()).status, 200);
    }
    assert.deepEqual(thawed, [held?.spec?.holderIdentity, held?.spec?.holderIdentity]);
    const running = await run(readLease(of, key));
    assert.equal(running?.metadata?.annotations?.[TIER_ANNOTATION], "T0");
    const sent = stand.sent.length;
    assert.equal((await ask()).status, 200);
    assert.equal(stand.sent.length, sent + 1);
    assert.equal(thawed.length, 2);
    // Frozen again: a request that binds nothing finds it unbound, passes nothing, and thaws nothing.
    assert.ok(await run(markTier(running!, "T1")));
    assert.equal((await ask({ [NO_BIND_HEADER]: "never" })).status, 409);
    assert.deepEqual([thawed.length, stand.sent.length], [2, sent + 1]);
  } finally {
    stand.close();
  }
});

test("a request of a key another front froze, which this one's watches have yet to say, is told so by its stamp of the Lease, and thaws it: before it is passed by a route the front knew, or after, bound as its watches say", async () => {
  const of = await pool();
  await freePods(of, 1);
  const stand = await pods();
  const thawed: string[] = [];
  const told = { thaw: (pod: V1Pod) => Effect.sync(() => void thawed.push(pod.metadata?.name ?? "")) };
  const key = "sessionfs:unheard";
  const ask = async (port: number, headers: Record<string, string> = {}) =>
    (await fetch(`http://127.0.0.1:${port}/mcp`, { method: "POST", headers: { authorization: caller(key), ...headers }, body: "{}", signal: AbortSignal.timeout(10_000) })).status;
  const tier = async () => (await run(readLease(of, key)))?.metadata?.annotations?.[TIER_ANNOTATION];
  try {
    const first = await front(of, stand.port, { told });
    assert.equal(await ask(first.port), 200);
    const held = await run(readLease(of, key));
    const pod = held?.spec?.holderIdentity ?? "";
    // By a route it knew, of a request that binds nothing, and so stamped nothing.
    const second = await front(of, stand.port, { told });
    assert.equal(await ask(second.port, { [NO_BIND_HEADER]: "never" }), 200);
    assert.ok(await run(markTier((await run(readLease(of, key)))!, "T1")));
    const sent = stand.sent.length;
    assert.equal(await ask(second.port), 200);
    assert.deepEqual([thawed, await tier(), stand.sent.length], [[pod, pod], "T0", sent + 1]);
    // By a bind of what its watches said, before it was frozen.
    const said = { lease: (await run(readLease(of, key)))!, pod: (await run(withKube((kube) => kube.read("v1", "Pod", of.namespace, pod)))) as V1Pod };
    assert.ok(await run(markTier(said.lease, "T1")));
    const third = await front(of, stand.port, { told, boundOf: () => Effect.succeed(said) });
    assert.equal(await ask(third.port), 200);
    for (const deadline = Date.now() + 5_000; (await tier()) !== "T0" || thawed.length < 4; await new Promise((resolve) => setTimeout(resolve, 50))) assert.ok(Date.now() < deadline, "the frozen binding was never thawed");
  } finally {
    stand.close();
  }
});

/** A stand-in for every bound pod that answers each request `answerMs` after it is through, or never: how many it was sent. */
async function slowPods(answerMs: number | null): Promise<{ port: number; sent: () => number; close: () => void }> {
  let sent = 0;
  const server = createServer((incoming, outgoing) => {
    sent += 1;
    incoming.resume();
    incoming.on("end", () => {
      if (answerMs !== null) setTimeout(() => outgoing.writeHead(200, { "content-type": "application/json" }).end("{}"), answerMs);
    });
  });
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  return { port: (server.address() as AddressInfo).port, sent: () => sent, close: () => (server.closeAllConnections(), server.close()) };
}

/** Whether a connection to `port` of the loopback is refused, rather than taken. */
const refused = (port: number) => fetch(`http://127.0.0.1:${port}/healthz`).then(() => false, (error: unknown) => /ECONNREFUSED/u.test(String((error as { cause?: unknown }).cause ?? error)));

test("a front told to stop takes no new connection at once, lets a call under way end, and runs on at least its linger before it stops", { timeout: 30_000 }, async () => {
  const of = await pool();
  await freePods(of, 1);
  const stand = await slowPods(1_500);
  const served = await front(of, stand.port, { stopping: { callsMs: 10_000, lingerMs: 2_500 } });
  try {
    const key = "sessionfs:stopping";
    const calling = fetch(`http://127.0.0.1:${served.port}/mcp`, { method: "POST", headers: { authorization: caller(key) }, body: "{}" });
    for (const deadline = Date.now() + 10_000; served.inFlight(of, key) === 0; await new Promise((resolve) => setTimeout(resolve, 20))) {
      assert.ok(Date.now() < deadline, "the call never went through");
    }
    const told = Date.now();
    const stopped = served.close().then(() => Date.now() - told);
    await new Promise((resolve) => setTimeout(resolve, 100));
    assert.equal(await refused(served.port), true, "a connection made as it stops is taken");
    const answered = await calling;
    assert.equal(answered.status, 200);
    // Told to close its connection, which the stop's end would cut under a request sent on it.
    assert.equal(answered.headers.get("connection"), "close");
    const took = await stopped;
    assert.ok(took >= 2_500 && took < 5_000, `stopped in ${took} ms`);
  } finally {
    stand.close();
  }
});

test("a front told to stop answers a keep-alive caller's next request on the connection it kept 503, as passed to no pod, for it to ask again, and closes it", { timeout: 30_000 }, async () => {
  const of = await pool();
  await freePods(of, 1);
  // A pod that answers at once, its body after a while: the answer's head sent before the stop, with its connection kept.
  let sent = 0;
  const stand = createServer((incoming, outgoing) => {
    sent += 1;
    incoming.resume();
    incoming.on("end", () => {
      outgoing.writeHead(200, { "content-type": "application/json" });
      outgoing.flushHeaders();
      setTimeout(() => outgoing.end("{}"), 1_000);
    });
  });
  stand.listen(0, "127.0.0.1");
  await once(stand, "listening");
  const served = await front(of, (stand.address() as AddressInfo).port, { stopping: { callsMs: 10_000, lingerMs: 2_000 } });
  const agent = new Agent({ keepAlive: true, maxSockets: 1 });
  try {
    const key = "sessionfs:kept";
    /**
     * A POST of `key`'s on the agent's one connection: its status and its not-passed header, once
     * its body is read; and, once its answer's head has come, whether that keeps the connection.
     */
    const post = () => {
      let headed: (kept: boolean) => void = () => {};
      const head = new Promise<boolean>((resolve) => (headed = resolve));
      const ended = new Promise<{ status: number | undefined; notPassed: string | undefined }>((resolve, reject) => {
        const asking = httpRequest({ host: "127.0.0.1", port: served.port, path: "/mcp", method: "POST", agent, headers: { authorization: caller(key), "content-length": "2" } }, (answered) => {
          headed(answered.headers.connection !== "close");
          answered.resume();
          answered.on("end", () => resolve({ status: answered.statusCode, notPassed: answered.headers[NOT_PASSED_HEADER] as string | undefined }));
        });
        asking.on("error", reject);
        asking.end("{}");
      });
      return { head, ended };
    };
    const first = post();
    // Its answer's head come, keeping its connection, before the stop: an answer whose head the stop
    // finds unsent is told to close its connection instead, and the next request opens another.
    assert.equal(await first.head, true);
    const stopped = served.close();
    // Queued behind the first on the agent's one connection, sent on it as the first's answer ends.
    const queued = post();
    assert.equal((await first.ended).status, 200);
    const next = await queued.ended;
    // On the connection kept, as its listener is closed: answered as passed to no pod, the pod not asked.
    assert.deepEqual([next.status, next.notPassed, sent], [503, "true", 1]);
    await stopped;
  } finally {
    agent.destroy();
    stand.closeAllConnections();
    stand.close();
  }
});

test("a front told to stop lets a request under way end that it answers itself, passed to no pod, as an operation", { timeout: 30_000 }, async () => {
  const of = await pool();
  await freePods(of, 1);
  const stand = await slowPods(0);
  const served = await front(of, stand.port, {
    stopping: { callsMs: 10_000, lingerMs: 0 },
    operate: () => Effect.as(Effect.sleep("1500 millis"), { status: 200, json: { operated: true } }),
  });
  try {
    const operating = fetch(`http://127.0.0.1:${served.port}/workspace`, { method: "POST", headers: { authorization: caller("sessionfs:operated") }, body: "{}" });
    await new Promise((resolve) => setTimeout(resolve, 300));
    const told = Date.now();
    const stopped = served.close().then(() => Date.now() - told);
    assert.equal((await operating).status, 200);
    assert.ok((await stopped) >= 1_000, "the stop did not wait for the operation under way");
  } finally {
    stand.close();
  }
});

/**
 * A pod whose every GET is answered as an event stream that stays open, as an MCP server's, its
 * head `headMs` after it came: how many it was sent, and when its first stream ended, as an MCP
 * server is told.
 */
async function streamingPods(headMs = 0): Promise<{ port: number; sent: () => number; ended: Promise<number>; close: () => void }> {
  let sent = 0;
  let ends: (at: number) => void = () => {};
  const ended = new Promise<number>((resolve) => (ends = resolve));
  const server = createServer((incoming, outgoing) => {
    sent += 1;
    incoming.resume();
    outgoing.on("close", () => ends(Date.now()));
    setTimeout(() => {
      outgoing.writeHead(200, { "content-type": "text/event-stream" });
      outgoing.flushHeaders();
    }, headMs);
  });
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  return { port: (server.address() as AddressInfo).port, sent: () => sent, ended, close: () => (server.closeAllConnections(), server.close()) };
}

/** When `ended` came, ms after `from`, or Infinity where it has not within `withinMs`. */
async function msUntil(ended: Promise<number>, from: number, withinMs: number): Promise<number> {
  let timer: NodeJS.Timeout | undefined;
  const late = new Promise<number>((resolve) => (timer = setTimeout(resolve, withinMs, Infinity)));
  try {
    return await Promise.race([ended.then((at) => at - from), late]);
  } finally {
    clearTimeout(timer);
  }
}

test("a front told to stop cuts at once each caller's stream it passes on, for the caller to open it again where a gateway is, and waits on none", { timeout: 30_000 }, async () => {
  const of = await pool();
  await freePods(of, 1);
  const stand = await streamingPods();
  const served = await front(of, stand.port, { stopping: { callsMs: 10_000, lingerMs: 5_000 } });
  try {
    const listening = await fetch(`http://127.0.0.1:${served.port}/mcp`, { headers: { authorization: caller("sessionfs:listening") } });
    assert.deepEqual([listening.status, stand.sent()], [200, 1]);
    const told = Date.now();
    const ended = listening.text().then(() => "ended", () => "cut").then((how) => ({ how, ms: Date.now() - told }));
    const stopped = served.close();
    // Cut as the stop begins, long before its linger ends.
    const cut = await ended;
    assert.equal(cut.how, "cut");
    assert.ok(cut.ms < 2_000, `cut ${cut.ms} ms into the stop`);
    // Ended at the pod too, as bayma, which pings its client on the stream, counts a ping whose stream ended for nothing.
    const podMs = await msUntil(stand.ended, told, 4_000);
    assert.ok(podMs < 2_000, `the pod's stream ended ${podMs} ms into the stop`);
    await stopped;
    assert.ok(Date.now() - told < 8_000, `stopped in ${Date.now() - told} ms, waiting on a stream`);
  } finally {
    stand.close();
  }
});

test("a front told to stop cuts a caller's stream whose head comes as it stops, as it comes", { timeout: 30_000 }, async () => {
  const of = await pool();
  await freePods(of, 1);
  const stand = await streamingPods(1_000);
  const served = await front(of, stand.port, { stopping: { callsMs: 10_000, lingerMs: 6_000 } });
  try {
    const listening = fetch(`http://127.0.0.1:${served.port}/mcp`, { headers: { authorization: caller("sessionfs:opening") } }).then((answered) => answered.text());
    for (const deadline = Date.now() + 10_000; stand.sent() === 0; await new Promise((resolve) => setTimeout(resolve, 20))) {
      assert.ok(Date.now() < deadline, "the stream was never passed on");
    }
    const told = Date.now();
    const ended = listening.then(() => "ended", () => "cut").then((how) => ({ how, ms: Date.now() - told }));
    const stopped = served.close();
    // Cut as its head came, a second into the stop, long before its linger ends.
    const cut = await ended;
    assert.equal(cut.how, "cut");
    assert.ok(cut.ms < 3_000, `cut ${cut.ms} ms into the stop`);
    const podMs = await msUntil(stand.ended, told, 5_000);
    assert.ok(podMs < 3_000, `the pod's stream ended ${podMs} ms into the stop`);
    await stopped;
  } finally {
    stand.close();
  }
});

test("a front told to stop lets a GET under way end that is answered as no event stream", { timeout: 30_000 }, async () => {
  const of = await pool();
  await freePods(of, 1);
  const stand = await slowPods(1_500);
  const served = await front(of, stand.port, { stopping: { callsMs: 10_000, lingerMs: 0 } });
  try {
    const asking = fetch(`http://127.0.0.1:${served.port}/status`, { headers: { authorization: caller("sessionfs:status") } }).then(async (answered) => [answered.status, await answered.text()]);
    for (const deadline = Date.now() + 10_000; stand.sent() === 0; await new Promise((resolve) => setTimeout(resolve, 20))) {
      assert.ok(Date.now() < deadline, "the GET was never passed on");
    }
    const told = Date.now();
    const stopped = served.close().then(() => Date.now() - told);
    assert.deepEqual(await asking, [200, "{}"]);
    assert.ok((await stopped) >= 1_000, "the stop did not wait for the GET under way");
  } finally {
    stand.close();
  }
});

test("a front told to stop cuts a call under way still at its bound, never leaving it waiting on it", { timeout: 30_000 }, async () => {
  const of = await pool();
  await freePods(of, 1);
  const stand = await slowPods(null);
  const served = await front(of, stand.port, { stopping: { callsMs: 1_000, lingerMs: 0 } });
  try {
    const key = "sessionfs:stuck";
    const calling = fetch(`http://127.0.0.1:${served.port}/mcp`, { method: "POST", headers: { authorization: caller(key) }, body: "{}" }).then((response) => response.text().then(() => "answered"), () => "cut");
    for (const deadline = Date.now() + 10_000; served.inFlight(of, key) === 0; await new Promise((resolve) => setTimeout(resolve, 20))) {
      assert.ok(Date.now() < deadline, "the call never went through");
    }
    const told = Date.now();
    await served.close();
    assert.equal(await calling, "cut");
    assert.ok(Date.now() - told < 3_000, `cut after ${Date.now() - told} ms`);
  } finally {
    stand.close();
  }
});

/** The namespace of the binding whose token the stand-in for its pods was last sent. */
const reachedNamespace = (sent: readonly IncomingHttpHeaders[]): string | undefined =>
  verifyToken(bindingKey, String(sent.at(-1)?.authorization).slice("Bearer ".length), Date.now())?.namespace;

test("a key whose placement says its pod serves on a port of its own is passed on there, not on the front's", async () => {
  const of = await pool();
  await freePods(of, 1);
  const stand = await pods();
  // Nothing serves on the front's port of pods: its placement's alone is reached.
  const served = await front(of, 1, { told: { port: stand.port } });
  try {
    const response = await fetch(`http://127.0.0.1:${served.port}/turns`, { method: "POST", headers: { authorization: caller("harness:telegram:41") }, body: "{}" });
    assert.equal(response.status, 200);
    assert.equal(stand.sent.length, 1);
  } finally {
    await served.close();
    stand.close();
  }
});

test("environments sharing a key each reach their own binding of it, whichever binds first, their requests interleaved, as a branch's forks of main's sessions keep their ids", async () => {
  const [main, branch] = [await pool(), await pool()];
  await freePods(main, 2);
  await freePods(branch, 2);
  const stand = await pods();
  const served = await front(main, stand.port, { elsewhere: { branch } });
  try {
    const key = "sessionfs:inherited";
    const ask = async (environment: string) => {
      const response = await fetch(`http://127.0.0.1:${served.port}/mcp`, { method: "POST", headers: { authorization: caller(key, Date.now() + 60_000, { environment }) }, body: "{}" });
      assert.equal(response.status, 200, environment);
      return reachedNamespace(stand.sent);
    };
    // The branch first, then main, then each again, in turn.
    for (const environment of ["branch", "main", "branch", "main", "main", "branch"]) {
      assert.equal(await ask(environment), environment === "main" ? main.namespace : branch.namespace, environment);
    }
    // Each binding of its own, each stamped active by its own requests.
    for (const each of [main, branch]) {
      const lease = await run(readLease(each, key));
      assert.ok(lease?.spec?.holderIdentity && activeAt(lease) !== null, each.namespace);
    }
  } finally {
    await served.close();
    stand.close();
  }
});

test("a branch's requests of a key stamp its own binding of it alone, never main's, which goes idle on its own requests' time", async () => {
  const [main, branch] = [await pool(), await pool()];
  await freePods(main, 1);
  await freePods(branch, 1);
  const stand = await pods();
  const served = await front(main, stand.port, { elsewhere: { branch } });
  try {
    const key = "sessionfs:inherited";
    const as = (environment: string) => ({ authorization: caller(key, Date.now() + 60_000, { environment }) });
    // Main's binding, known to the front, stamped as it was bound, which no request of main's has stamped since.
    assert.equal((await fetch(`http://127.0.0.1:${served.port}/bind`, { method: "POST", headers: as("main") })).status, 200);
    // Its bind's stamp, of a time before the bind was answered, may be written after.
    const boundBy = Date.now();
    for (let n = 0; n < 3; n += 1) assert.equal((await fetch(`http://127.0.0.1:${served.port}/mcp`, { method: "POST", headers: as("branch"), body: "{}" })).status, 200);
    assert.equal(reachedNamespace(stand.sent), branch.namespace);
    const [mains, branchs] = [await run(readLease(main, key)), await run(readLease(branch, key))];
    const mainsAt = mains?.spec?.holderIdentity === undefined ? null : activeAt(mains);
    assert.ok(mainsAt !== null && mainsAt <= boundBy, `main's binding stamped as it was bound, and not since: ${mainsAt} by ${boundBy}`);
    assert.ok(branchs && activeAt(branchs) !== null, "the branch's own binding stamped");
  } finally {
    await served.close();
    stand.close();
  }
});

test("a caller whose placement refuses its key is refused, though the front knows another environment's route to it", async () => {
  const of = await pool();
  await freePods(of, 1);
  const stand = await pods();
  const served = await front(of, stand.port);
  try {
    const key = "folder:codex:telegram:1001";
    assert.equal((await fetch(`http://127.0.0.1:${served.port}/mcp`, { method: "POST", headers: { authorization: caller(key, Date.now() + 60_000, { environment: "main" }) }, body: "{}" })).status, 200);
    const sent = stand.sent.length;
    // As a branch's harness would ask of main's folder: placed nowhere for it, so refused, by any request.
    for (const [method, path] of [["POST", "/mcp"], ["GET", "/status"]] as const) {
      const refused = await fetch(`http://127.0.0.1:${served.port}${path}`, { method, headers: { authorization: caller(key, Date.now() + 60_000, { environment: "nowhere" }) }, ...(method === "POST" ? { body: "{}" } : {}) });
      assert.equal(refused.status, 403, `${method} ${path}`);
    }
    assert.equal(stand.sent.length, sent);
  } finally {
    await served.close();
    stand.close();
  }
});

test("an environment's release lets go of its own binding of a key alone, another's of it bound and reached still", async () => {
  const [main, branch] = [await pool(), await pool()];
  await freePods(main, 1);
  await freePods(branch, 1);
  const stand = await pods();
  const served = await front(main, stand.port, { elsewhere: { branch } });
  try {
    const key = "sessionfs:shared";
    const as = (environment: string) => ({ authorization: caller(key, Date.now() + 60_000, { environment }) });
    for (const environment of ["main", "branch"]) assert.equal((await fetch(`http://127.0.0.1:${served.port}/mcp`, { method: "POST", headers: as(environment), body: "{}" })).status, 200);
    const held = await run(readLease(main, key));
    assert.equal((await fetch(`http://127.0.0.1:${served.port}/release`, { method: "POST", headers: as("branch") })).status, 204);
    assert.equal(await run(readLease(branch, key)), null);
    assert.equal((await run(readLease(main, key)))?.metadata?.uid, held?.metadata?.uid);
    assert.equal((await fetch(`http://127.0.0.1:${served.port}/mcp`, { method: "POST", headers: as("main"), body: "{}" })).status, 200);
    assert.equal(reachedNamespace(stand.sent), main.namespace);
  } finally {
    await served.close();
    stand.close();
  }
});

test("a caller's token good for longer than alasio's, as a key leaked would mint, is refused; one good for as long is taken", async () => {
  const of = await pool();
  await freePods(of, 1);
  const stand = await pods();
  const served = await front(of, stand.port);
  try {
    const key = "sessionfs:lasting";
    const ask = (expires: number) => fetch(`http://127.0.0.1:${served.port}/mcp`, { method: "POST", headers: { authorization: caller(key, expires) }, body: "{}" });
    assert.equal((await ask(Date.now() + MAX_CALLER_TOKEN_MS + 60_000)).status, 401);
    assert.equal((await ask(Date.now() + 365 * 24 * 60 * 60_000)).status, 401);
    assert.equal(stand.sent.length, 0);
    assert.equal((await ask(Date.now() + 5 * 60_000)).status, 200);
  } finally {
    await served.close();
    stand.close();
  }
});

test("a no-bind request for an unbound key takes no Lease and claims no pod; one for a bound key is served, the header its own", async () => {
  const of = await pool();
  await freePods(of, 2);
  const stand = await pods();
  const served = await front(of, stand.port);
  const free = () => run(withKube((kube) => kube.list("v1", "Pod", of.namespace, "alasio.dev/free=true"))).then((listed) => listed.length);
  try {
    const key = "sessionfs:workspace";
    const ask = (method: string, path: string) => fetch(`http://127.0.0.1:${served.port}${path}`, { method, headers: { authorization: caller(key), [NO_BIND_HEADER]: "never" }, ...(method === "POST" ? { body: "{}" } : {}) });
    for (const [method, path] of [["GET", "/status"], ["POST", "/mcp"], ["POST", "/bind"]] as const) {
      const unbound = await ask(method, path);
      assert.deepEqual([unbound.status, await unbound.json()], [409, { bound: false }], `${method} ${path}`);
    }
    assert.equal(await run(readLease(of, key)), null);
    assert.deepEqual([await free(), stand.sent.length], [2, 0]);
    // Bound by a request that may bind: then served, without the header.
    assert.equal((await fetch(`http://127.0.0.1:${served.port}/mcp`, { method: "POST", headers: { authorization: caller(key) }, body: "{}" })).status, 200);
    assert.equal((await ask("GET", "/status")).status, 200);
    assert.deepEqual(stand.sent.map((headers) => headers[NO_BIND_HEADER]), [undefined, undefined]);
  } finally {
    await served.close();
    stand.close();
  }
});

test("a no-bind request reads what a binding has, and keeps it no longer: its Lease is stamped active, and the request told relayed, by the requests that may bind alone, each of them", async () => {
  const of = await pool();
  await freePods(of, 1);
  const stand = await pods();
  const key = "harness:telegram:42";
  const told: string[] = [];
  const relayed = (binding: string) => Effect.sync(() => void told.push(binding));
  const bound = await front(of, stand.port, { relayed });
  // Another replica, which has stamped nothing yet, so stamps whatever request it may.
  const other = await front(of, stand.port, { relayed });
  try {
    assert.equal((await fetch(`http://127.0.0.1:${bound.port}/turns`, { method: "POST", headers: { authorization: caller(key) }, body: "{}" })).status, 200);
    const binding = (await run(readLease(of, key)))?.metadata?.uid;
    assert.deepEqual(told, [binding]);
    await run(touchLease(of, key, 1_000));
    const read = await fetch(`http://127.0.0.1:${other.port}/status`, { method: "POST", headers: { authorization: caller(key), [NO_BIND_HEADER]: "never" }, body: "{}" });
    assert.equal(read.status, 200);
    assert.equal(activeAt((await run(readLease(of, key)))!), 1_000);
    assert.deepEqual(told, [binding]);
    assert.equal((await fetch(`http://127.0.0.1:${other.port}/turns`, { method: "POST", headers: { authorization: caller(key) }, body: "{}" })).status, 200);
    assert.ok((activeAt((await run(readLease(of, key)))!) ?? 0) > 1_000);
    // Told of each, though its Lease is stamped at most every ACTIVE_STAMP_MS.
    assert.equal((await fetch(`http://127.0.0.1:${other.port}/turns`, { method: "POST", headers: { authorization: caller(key) }, body: "{}" })).status, 200);
    assert.deepEqual(told, [binding, binding, binding]);
  } finally {
    await bound.close();
    await other.close();
    stand.close();
  }
});

test("a caller's request is traced in the trace it came in, from as its token is found a caller's, saying its key and what is said of it: its routing, the bind it asks among it, and the moment it is passed to its key's pod, an event of it; and a release's, its wait for its binding's calls under way among it", async () => {
  const of = await pool();
  await freePods(of, 1);
  const stand = await pods();
  const served = await front(of, stand.port, { traced: (key) => ({ "alasio.sandbox.name": key.slice("sessionfs:".length) }) });
  try {
    const key = "sessionfs:fs-traced";
    const traceId = randomBytes(16).toString("hex");
    const parent = randomBytes(8).toString("hex");
    const since = ended().length;
    const response = await fetch(`http://127.0.0.1:${served.port}/mcp?session=1`, { method: "POST", headers: { authorization: caller(key), traceparent: `00-${traceId}-${parent}-01` }, body: "{}" });
    assert.equal(response.status, 200);
    const request = await endedLater("alasio.front.request", since);
    assert.deepEqual([request.spanContext().traceId, request.parentSpanContext?.spanId], [traceId, parent]);
    // Of the front's own work for a request, as the HTTP server's span, where one is, is the request's as it came.
    assert.equal(request.kind, SpanKind.INTERNAL);
    assert.deepEqual(
      ["alasio.sandbox.key", "alasio.sandbox.name", "http.request.method", "url.path"].map((name) => request.attributes[name]),
      [key, "fs-traced", "POST", "/mcp"],
    );
    const [route, ...others] = childrenOf(request);
    assert.deepEqual([route?.name, others.length], ["alasio.front.route", 0]);
    assert.deepEqual(route ? childrenOf(route).map(({ name }) => name) : [], ["alasio.binder.bind"]);
    // Passed on once routed.
    const [forwarded] = request.events;
    assert.equal(forwarded?.name, "alasio.front.forwarded");
    const nanos = ([seconds, nanoseconds]: readonly [number, number]) => BigInt(seconds) * 1_000_000_000n + BigInt(nanoseconds);
    assert.ok(route && forwarded && nanos(forwarded.time) >= nanos(route.endTime));
    // A request on the route the front knows asks no routing of it.
    const again = ended().length;
    assert.equal((await fetch(`http://127.0.0.1:${served.port}/mcp`, { method: "POST", headers: { authorization: caller(key) }, body: "{}" })).status, 200);
    const routed = await endedLater("alasio.front.request", again);
    assert.deepEqual([childrenOf(routed).map(({ name }) => name), routed.events.map(({ name }) => name)], [[], ["alasio.front.forwarded"]]);
    const released = await fetch(`http://127.0.0.1:${served.port}/release`, { method: "POST", headers: { authorization: caller(key) } });
    assert.equal(released.status, 204);
    const release = ended().slice(since).findLast(({ name, attributes }) => name === "alasio.front.request" && attributes["url.path"] === "/release");
    assert.deepEqual(release ? childrenOf(release).map(({ name }) => name) : [], ["alasio.front.quiet", "alasio.binder.release"]);
  } finally {
    await served.close();
    stand.close();
  }
});

test("a caller's event stream is traced until it starts streaming: its request's span ends, and is exported, as the stream's head is passed on, the stream open on", { timeout: 30_000 }, async () => {
  const of = await pool();
  await freePods(of, 1);
  const stand = await streamingPods();
  const served = await front(of, stand.port, { traced: () => ({}) });
  try {
    const since = ended().length;
    const listening = await fetch(`http://127.0.0.1:${served.port}/mcp`, { headers: { authorization: caller("sessionfs:streaming") } });
    assert.equal(listening.status, 200);
    const request = await endedLater("alasio.front.request", since);
    assert.deepEqual([request.attributes["http.request.method"], request.events.map(({ name }) => name)], ["GET", ["alasio.front.forwarded"]]);
    // Open on, passed on as it was.
    assert.equal(await msUntil(stand.ended, Date.now(), 500), Infinity);
    await listening.body?.cancel();
  } finally {
    await served.close();
    stand.close();
  }
});

test("a caller's release runs what its placement says comes before, then lets its binding go; one whose step fails keeps it; one of no binding is nothing", async () => {
  const of = await pool();
  await freePods(of, 2);
  const stand = await pods();
  const before: string[] = [];
  let failing = true;
  const served = await front(of, stand.port, {
    release: { before: ({ pod }) => Effect.suspend(() => (before.push(pod), failing ? Effect.fail({ message: "its sandbox was not saved, and runs on" }) : Effect.void)) },
  });
  try {
    const key = "sessionfs:released";
    const call = (path: string) => fetch(`http://127.0.0.1:${served.port}${path}`, { method: "POST", headers: { authorization: caller(key) } });
    assert.equal((await call("/release")).status, 204);
    assert.deepEqual(before, []);
    assert.equal((await call("/bind")).status, 200);
    const bound = await run(readLease(of, key));
    const failed = await call("/release");
    assert.deepEqual([failed.status, failed.headers.get("retry-after")], [503, "1"]);
    assert.equal((await run(readLease(of, key)))?.metadata?.uid, bound?.metadata?.uid);
    failing = false;
    assert.equal((await call("/release")).status, 204);
    assert.deepEqual(before, [bound?.spec?.holderIdentity, bound?.spec?.holderIdentity]);
    assert.equal(await run(readLease(of, key)), null);
  } finally {
    await served.close();
    stand.close();
  }
});

test("a caller's release waits for its binding's calls under way, through this replica of the front or another, to end, then lets it go: none is cut short; a GET open, as an MCP client's stream, holds nothing", async () => {
  const of = await pool();
  await freePods(of, 3);
  const happened: string[] = [];
  // A pod that answers /slow a second and a half after it is asked, as an exec's call is answered once it ends, and /stream never, as an MCP server its client's stream.
  const slowPod = createServer((incoming, outgoing) => {
    if (incoming.url === "/stream") return void (happened.push("streaming"), outgoing.writeHead(200, { "content-type": "text/event-stream" }).flushHeaders());
    incoming.resume();
    incoming.on("end", () => setTimeout(() => (happened.push(`answered ${incoming.url}`), outgoing.writeHead(200, { "content-type": "application/json" }).end("{}")), incoming.url === "/slow" ? 1_500 : 0));
  });
  slowPod.listen(0, "127.0.0.1");
  await once(slowPod, "listening");
  const podPort = (slowPod.address() as AddressInfo).port;
  const other = await front(of, podPort);
  const served = await front(of, podPort, { peers: [`127.0.0.1:${other.port}`], release: { before: () => Effect.sync(() => void happened.push("released")) } });
  try {
    const key = "sessionfs:held-by-its-calls";
    const call = (through: { port: number }, path: string) => fetch(`http://127.0.0.1:${through.port}${path}`, { method: "POST", headers: { authorization: caller(key) }, body: "{}" });
    for (const through of [served, other]) {
      happened.length = 0;
      assert.equal((await call(served, "/bind")).status, 200);
      const slow = call(through, "/slow").then((response) => response.status);
      for (const deadline = Date.now() + 5_000; through.inFlight(of, key) === 0; await new Promise((resolve) => setTimeout(resolve, 20))) assert.ok(Date.now() < deadline, "the slow call never went through");
      // Asked of this replica as the call is under way through it, or through another.
      const released = call(served, "/release").then((response) => response.status);
      assert.deepEqual([await slow, await released], [200, 204]);
      assert.deepEqual(happened, ["answered /slow", "released"], through === served ? "this replica" : "another replica");
      assert.equal(await run(readLease(of, key)), null);
    }
    // A GET open as the release is asked, as the stream an MCP client listens on: released at once.
    happened.length = 0;
    assert.equal((await call(served, "/bind")).status, 200);
    const listening = new AbortController();
    const stream = fetch(`http://127.0.0.1:${other.port}/stream`, { headers: { authorization: caller(key) }, signal: listening.signal }).catch(() => null);
    for (const deadline = Date.now() + 5_000; !happened.includes("streaming"); await new Promise((resolve) => setTimeout(resolve, 20))) assert.ok(Date.now() < deadline, "the stream never went through");
    const asked = Date.now();
    assert.equal((await call(served, "/release")).status, 204);
    assert.ok(Date.now() - asked < 1_000, `the release waited ${Date.now() - asked} ms on an open GET`);
    listening.abort();
    await stream;
  } finally {
    await served.close();
    await other.close();
    slowPod.closeAllConnections();
    slowPod.close();
  }
});

test("a binding's calls under way are told only to the front's own peers, by their token of that binding: a pod's token, a caller's, or a peer's of another binding is refused; a key that is none answered 400", async () => {
  const of = await pool();
  await freePods(of, 1);
  const stand = await pods();
  const served = await front(of, stand.port);
  try {
    const key = "sessionfs:asked-of";
    const bound = await fetch(`http://127.0.0.1:${served.port}/bind`, { method: "POST", headers: { authorization: caller(key) } });
    const { binding } = (await bound.json()) as { binding: string };
    const peerOf = (asked: string) => `Bearer ${mintToken(peerKeyOf(bindingKey), { key: asked, expires: Date.now() + 60_000 })}`;
    const ask = (path: string, authorization?: string) => fetch(`http://127.0.0.1:${served.port}${path}`, { headers: authorization ? { authorization } : {} });
    const flights = `/flights/${of.namespace}/${encodeURIComponent(key)}`;
    assert.deepEqual(await (await ask(flights, peerOf(`${of.namespace}/${key}`))).json(), { flights: 0 });
    for (const [who, authorization] of [
      ["no one", undefined],
      ["its pod, by its binding's token", `Bearer ${bindingToken(bindingKey, { key, binding, namespace: of.namespace })}`],
      ["its caller", caller(key)],
      ["a peer, of another binding", peerOf(`${of.namespace}/sessionfs:another`)],
    ] as const) {
      assert.equal((await ask(flights, authorization)).status, 401, who);
    }
    assert.equal((await ask(`/flights/${of.namespace}/%E0%A4%A`, peerOf(`${of.namespace}/x`))).status, 400);
  } finally {
    await served.close();
    stand.close();
  }
});

test("a caller's release resets what its placement keeps of its binds, bound or not; one of a key a bind is under way of releases none, and says so", async () => {
  const of = await pool();
  await freePods(of, 1);
  const stand = await pods();
  let resets = 0;
  const served = await front(of, stand.port, { told: { reset: Effect.sync(() => void (resets += 1)) } });
  try {
    const call = (key: string) => fetch(`http://127.0.0.1:${served.port}/release`, { method: "POST", headers: { authorization: caller(key) } });
    assert.equal((await call("sessionfs:unbound")).status, 204);
    assert.equal(resets, 1);
    assert.equal((await fetch(`http://127.0.0.1:${served.port}/bind`, { method: "POST", headers: { authorization: caller("sessionfs:bound") } })).status, 200);
    assert.equal((await call("sessionfs:bound")).status, 204);
    assert.deepEqual([resets, await run(readLease(of, "sessionfs:bound"))], [2, null]);
    // A bind under way, as another replica's.
    await run(takeLease(of, "sessionfs:under-way", "another"));
    const busy = await call("sessionfs:under-way");
    assert.deepEqual([busy.status, busy.headers.get("retry-after"), ((await busy.json()) as { busy?: boolean }).busy, resets], [409, "1", true, 3]);
  } finally {
    await served.close();
    stand.close();
  }
});

test("a release just after a bind lets the bind's stamp, written in the background, land first, so the release is never answered busy for it", async () => {
  const of = await pool();
  await freePods(of, 1);
  const stand = await pods();
  // The bind's stamp, a patch of its Lease, held until the release writes the Lease, then landing just before that write, as a stamp
  // written late may; or after half a second, where no write comes.
  let write = () => {};
  const written = Promise.race([new Promise<void>((resolve) => (write = resolve)), new Promise<void>((resolve) => setTimeout(resolve, 500))]);
  let patched = () => {};
  const landed = Promise.race([new Promise<void>((resolve) => (patched = resolve)), new Promise<void>((resolve) => setTimeout(resolve, 2_000))]);
  let racing = false;
  const served = await front(of, stand.port, {
    client: (kube) => ({
      ...kube,
      patch: (...args: Parameters<typeof kube.patch>) =>
        racing && args[1] === "Lease" ? Effect.promise(() => written).pipe(Effect.andThen(kube.patch(...args)), Effect.ensuring(Effect.sync(patched))) : kube.patch(...args),
      replace: <T extends KubernetesObject>(object: T) =>
        racing && object.kind === "Lease" ? Effect.sync(write).pipe(Effect.andThen(Effect.promise(() => landed)), Effect.andThen(kube.replace(object))) : kube.replace(object),
    }),
  });
  try {
    const bind = () => fetch(`http://127.0.0.1:${served.port}/bind`, { method: "POST", headers: { authorization: caller("sessionfs:raced") } });
    // Bound, then bound again, as a turn's bind of a session bound already is, its stamp raced against the release after it.
    assert.equal((await bind()).status, 200);
    await new Promise((resolve) => setTimeout(resolve, 200));
    racing = true;
    assert.equal((await bind()).status, 200);
    const released = await fetch(`http://127.0.0.1:${served.port}/release`, { method: "POST", headers: { authorization: caller("sessionfs:raced") } });
    assert.equal(released.status, 204, await released.text());
    assert.equal(await run(readLease(of, "sessionfs:raced")), null);
  } finally {
    await served.close();
    stand.close();
  }
});

test("a bind that waited out another's bind of its key in vain tells of no failure of its own", async () => {
  const of = await pool();
  const stand = await pods();
  const told: (string | null)[] = [];
  const served = await front(of, stand.port, { waitMs: 1_000, told: { settled: (failure) => Effect.sync(() => void told.push(failure)) } });
  try {
    await run(takeLease(of, "sessionfs:under-way", "another"));
    const bind = await fetch(`http://127.0.0.1:${served.port}/bind`, { method: "POST", headers: { authorization: caller("sessionfs:under-way") } });
    assert.equal(bind.status, 503);
    assert.match(((await bind.json()) as { reason: string }).reason, /another binder's binding of it/u);
    assert.deepEqual(told, []);
  } finally {
    await served.close();
    stand.close();
  }
});

test("a no-bind request, of a front that never bound its key, is served by the binding another front made", async () => {
  const of = await pool();
  await freePods(of, 1);
  const stand = await pods();
  const [binding, reading] = [await front(of, stand.port), await front(of, stand.port)];
  try {
    const key = "sessionfs:elsewhere";
    assert.equal((await fetch(`http://127.0.0.1:${binding.port}/bind`, { method: "POST", headers: { authorization: caller(key) } })).status, 200);
    const read = await fetch(`http://127.0.0.1:${reading.port}/status`, { headers: { authorization: caller(key), [NO_BIND_HEADER]: "never" } });
    assert.equal(read.status, 200);
  } finally {
    await binding.close();
    await reading.close();
    stand.close();
  }
});

test("a request without a caller's token, with a binding's, or with one stopped, is refused, and binds nothing", async () => {
  const of = await pool();
  await freePods(of, 1);
  const stand = await pods();
  const served = await front(of, stand.port);
  try {
    const key = "sessionfs:workspace";
    assert.equal((await fetch(`http://127.0.0.1:${served.port}/healthz`)).status, 200);
    const refused = [
      undefined,
      "Bearer not-a-token",
      `Bearer ${mintToken(bindingKey, { key, binding: "uid", expires: Date.now() + 60_000 })}`,
      `Bearer ${mintToken(callerKey, { key, binding: "uid", expires: Date.now() + 60_000 })}`,
      `Bearer ${mintToken(callerKey, { key })}`,
      caller(key, Date.now() - 1),
    ];
    for (const authorization of refused) {
      const response = await fetch(`http://127.0.0.1:${served.port}/mcp`, { method: "POST", headers: authorization ? { authorization } : {}, body: "{}" });
      assert.equal(response.status, 401, String(authorization));
    }
    assert.equal(await run(readLease(of, key)), null);
    assert.deepEqual(stand.sent, []);
  } finally {
    await served.close();
    stand.close();
  }
});

test("a bind asked ahead binds the key; one whose pool has no pod in time is answered 503, to be asked again", async () => {
  const of = await pool();
  await freePods(of, 1);
  const stand = await pods();
  const served = await front(of, stand.port, { waitMs: 1_000 });
  try {
    const bound = await fetch(`http://127.0.0.1:${served.port}/bind`, { method: "POST", headers: { authorization: caller("sessionfs:first") } });
    assert.equal(bound.status, 200);
    assert.ok((await run(readLease(of, "sessionfs:first")))?.spec?.holderIdentity);
    assert.deepEqual(stand.sent, []);
    const late = await fetch(`http://127.0.0.1:${served.port}/bind`, { method: "POST", headers: { authorization: caller("sessionfs:second") } });
    assert.deepEqual([late.status, late.headers.get("retry-after"), late.headers.get(NOT_PASSED_HEADER)], [503, "1", null]);
    // A request that would bind it, refused so too, says it was passed to no pod, for its caller to pass it again.
    const call = await fetch(`http://127.0.0.1:${served.port}/mcp`, { method: "POST", headers: { authorization: caller("sessionfs:second") }, body: "{}" });
    assert.deepEqual([call.status, call.headers.get("retry-after"), call.headers.get(NOT_PASSED_HEADER)], [503, "1", "true"]);
    assert.deepEqual(stand.sent, []);
  } finally {
    await served.close();
    stand.close();
  }
});

test("a bind tells its placement how it ended, and the 503 of one that failed says why; one its placement holds is refused, saying why, with no Retry-After, binding nothing", async () => {
  const of = await pool();
  await freePods(of, 1);
  const stand = await pods();
  const settled: (string | null)[] = [];
  let holding: string | null = null;
  const served = await front(of, stand.port, { waitMs: 1_000, told: { held: Effect.sync(() => holding), settled: (failure) => Effect.sync(() => void settled.push(failure)) } });
  try {
    assert.equal((await fetch(`http://127.0.0.1:${served.port}/bind`, { method: "POST", headers: { authorization: caller("sessionfs:first") } })).status, 200);
    const late = await fetch(`http://127.0.0.1:${served.port}/bind`, { method: "POST", headers: { authorization: caller("sessionfs:second") } });
    const said = (await late.json()) as { reason: string };
    assert.equal(late.status, 503);
    assert.match(said.reason, /^sessionfs:second was not bound in pool sandboxes in time: it waited for a free pod$/u);
    assert.deepEqual(settled, [null, said.reason]);
    holding = "its last 3 binds failed, the last as its pod is pending";
    const held = await fetch(`http://127.0.0.1:${served.port}/bind`, { method: "POST", headers: { authorization: caller("sessionfs:third") } });
    assert.deepEqual([held.status, held.headers.get("retry-after"), await held.json()], [503, null, { error: "sessionfs:third is bound again only as its caller asks", reason: holding, held: true }]);
    assert.equal(await run(readLease(of, "sessionfs:third")), null);
    assert.equal(settled.length, 2);
    // A request that binds nothing is not held: it asks how the key is bound.
    const unbound = await fetch(`http://127.0.0.1:${served.port}/status`, { headers: { authorization: caller("sessionfs:third"), [NO_BIND_HEADER]: "never" } });
    assert.equal(unbound.status, 409);
  } finally {
    await served.close();
    stand.close();
  }
});

test("a bind this gateway could not make as another takes its place is told its placement as no failure, and its 503 says it was passed to no pod, for its caller to ask again", async () => {
  const of = await pool();
  const stand = await pods();
  const settled: (string | null)[] = [];
  let superseded = true;
  const served = await front(of, stand.port, {
    told: { make: () => Effect.suspend(() => Effect.fail(new BindStepFailed({ reason: "not made", superseded }))), settled: (failure) => Effect.sync(() => void settled.push(failure)) },
  });
  try {
    const bind = async () => {
      const answer = await fetch(`http://127.0.0.1:${served.port}/bind`, { method: "POST", headers: { authorization: caller("sessionfs:first") } });
      return [answer.status, answer.headers.get("retry-after"), answer.headers.get(NOT_PASSED_HEADER), settled.length];
    };
    assert.deepEqual(await bind(), [503, "1", "true", 0]);
    superseded = false;
    assert.deepEqual(await bind(), [503, "1", null, 1]);
  } finally {
    await served.close();
    stand.close();
  }
});

test("a bind asked ahead, and a no-bind request, of a key whose binding another let go since, as an idle or broken one is, ask how it is bound now, not the route last known", async () => {
  const of = await pool();
  await freePods(of, 2);
  const stand = await pods();
  const served = await front(of, stand.port);
  const other = await front(of, stand.port);
  try {
    const key = "sessionfs:let-go";
    assert.equal((await fetch(`http://127.0.0.1:${served.port}/bind`, { method: "POST", headers: { authorization: caller(key) } })).status, 200);
    const first = (await run(readLease(of, key)))?.spec?.holderIdentity;
    assert.ok(first);
    // Let go through another front, as the gateway's sweep, or its look at broken bindings, lets one go.
    assert.equal((await fetch(`http://127.0.0.1:${other.port}/release`, { method: "POST", headers: { authorization: caller(key) } })).status, 204);
    const unbound = await fetch(`http://127.0.0.1:${served.port}/mcp`, { method: "POST", headers: { authorization: caller(key), [NO_BIND_HEADER]: "never" }, body: "{}" });
    assert.deepEqual([unbound.status, await unbound.json()], [409, { bound: false }]);
    assert.equal((await fetch(`http://127.0.0.1:${served.port}/bind`, { method: "POST", headers: { authorization: caller(key) } })).status, 200);
    const again = (await run(readLease(of, key)))?.spec?.holderIdentity;
    assert.ok(again && again !== first, `${first} then ${again}`);
  } finally {
    stand.close();
    await served.close();
    await other.close();
  }
});

test("a front that watches the bindings forgets a route it knew of a binding another front let go, and binds its key anew before it passes a request by it", async () => {
  const of = await pool();
  await freePods(of, 2);
  const stand = await pods();
  const served = await front(of, stand.port, { watched: true });
  const other = await front(of, stand.port);
  try {
    const key = "sessionfs:watched";
    assert.equal((await fetch(`http://127.0.0.1:${served.port}/mcp`, { method: "POST", headers: { authorization: caller(key) }, body: "{}" })).status, 200);
    const first = await run(readLease(of, key));
    assert.ok(first?.spec?.holderIdentity);
    // Let go through another front, as the gateway's sweep lets one go, and seen gone by the first's watch.
    assert.equal((await fetch(`http://127.0.0.1:${other.port}/release`, { method: "POST", headers: { authorization: caller(key) } })).status, 204);
    await new Promise((resolve) => setTimeout(resolve, 1_000));
    assert.equal((await fetch(`http://127.0.0.1:${served.port}/mcp`, { method: "POST", headers: { authorization: caller(key) }, body: "{}" })).status, 200);
    // Bound anew, its request passed with the new binding's token, not the one let go.
    const again = await run(readLease(of, key));
    assert.ok(again?.spec?.holderIdentity && again.metadata?.uid !== first.metadata?.uid, `${first.metadata?.uid} then ${again?.metadata?.uid}`);
    assert.equal(stand.sent.at(-1)?.authorization, `Bearer ${bindingToken(bindingKey, { key, binding: again.metadata?.uid ?? "", namespace: of.namespace })}`);
  } finally {
    stand.close();
    await served.close();
    await other.close();
  }
});

test("a key whose pod is not reached is answered 503, and its next request binds it anew", async () => {
  const of = await pool();
  // At an address of the loopback nothing listens at.
  await freePods(of, 1, 0, "127.0.0.2");
  const stand = await pods();
  const served = await front(of, stand.port);
  try {
    const key = "sessionfs:workspace";
    const unreached = await fetch(`http://127.0.0.1:${served.port}/mcp`, { method: "POST", headers: { authorization: caller(key) }, body: "{}" });
    // Its connection never made, nothing of it sent: to be sent again, as the front says.
    assert.deepEqual([unreached.status, unreached.headers.get("retry-after"), unreached.headers.get(NOT_PASSED_HEADER)], [503, "1", "true"]);
    // Its pod gone, as one evicted, and another free.
    await run(withKube((kube) => kube.remove("v1", "Pod", of.namespace, "free-0")));
    await freePods(of, 1, 1);
    assert.equal((await fetch(`http://127.0.0.1:${served.port}/mcp`, { method: "POST", headers: { authorization: caller(key) }, body: "{}" })).status, 200);
    assert.equal((await run(readLease(of, key)))?.spec?.holderIdentity, "free-1");
    assert.equal(stand.sent.length, 1);
  } finally {
    await served.close();
    stand.close();
  }
});

test("a pool's counts are its free pods, its bindings, and the binds waiting in every replica; a namespace's, the bindings of its pools", async () => {
  const of = await pool();
  const stand = await pods();
  const [one, two] = [await front(of, stand.port, { waitMs: 3_000 }), await front(of, stand.port, { waitMs: 3_000 })];
  const counting = await front(of, stand.port, { peers: [`127.0.0.1:${one.port}`, `127.0.0.1:${two.port}`, "127.0.0.1:1"] });
  try {
    const waiting = [one, two].map((each, n) => fetch(`http://127.0.0.1:${each.port}/bind`, { method: "POST", headers: { authorization: caller(`sessionfs:waits-${n}`) } }));
    await new Promise((resolve) => setTimeout(resolve, 1_000));
    const counts = await (await fetch(`http://127.0.0.1:${counting.port}/counts/${of.namespace}/${of.name}`)).json();
    assert.deepEqual(counts, { free: 0, bound: 0, waiting: 2 });
    assert.deepEqual(await (await fetch(`http://127.0.0.1:${counting.port}/counts/${of.namespace}`)).json(), { bound: 0 });
    await freePods(of, 3);
    assert.deepEqual((await Promise.all(waiting)).map(({ status }) => status), [200, 200]);
    assert.deepEqual(await (await fetch(`http://127.0.0.1:${counting.port}/counts/${of.namespace}/${of.name}`)).json(), { free: 1, bound: 2, waiting: 0 });
    // The namespace's, of every pool there: this one's alone, and none of another namespace's.
    assert.deepEqual(await (await fetch(`http://127.0.0.1:${counting.port}/counts/${of.namespace}`)).json(), { bound: 2 });
    assert.deepEqual(await (await fetch(`http://127.0.0.1:${counting.port}/counts/${(await pool()).namespace}`)).json(), { bound: 0 });
  } finally {
    await Promise.all([one.close(), two.close(), counting.close()]);
    stand.close();
  }
});

test("a key is bound where the gateway places it, by what its caller's token says it is bound with, and refused where it is placed nowhere", async () => {
  const of = await pool();
  await freePods(of, 1);
  const stand = await pods();
  const placed: Readonly<Record<string, string>>[] = [];
  const served = await front(of, stand.port, { placed });
  try {
    const bound = await fetch(`http://127.0.0.1:${served.port}/bind`, { method: "POST", headers: { authorization: caller("sessionfs:workspace", Date.now() + 60_000, { environment: "main", mode: "none" }) } });
    assert.equal(bound.status, 200);
    assert.deepEqual(placed, [{ environment: "main", mode: "none" }]);
    const nowhere = await fetch(`http://127.0.0.1:${served.port}/bind`, { method: "POST", headers: { authorization: caller("sessionfs:other", Date.now() + 60_000, { environment: "nowhere" }) } });
    assert.equal(nowhere.status, 403);
    assert.equal(await run(readLease(of, "sessionfs:other")), null);
  } finally {
    await served.close();
    stand.close();
  }
});

test("a request under /workspace or /snapshots is answered by the front itself, as its operate says, of its caller's token's claims, binding nothing; one past the most it takes is refused", async () => {
  const of = await pool();
  await freePods(of, 1);
  const stand = await pods();
  const asked: { claims: TokenClaims; method: string; path: string; query: string; body: string }[] = [];
  const served = await front(of, stand.port, {
    operate: (claims, { method, path, query, body }) =>
      Effect.sync(() => {
        asked.push({ claims, method, path, query: query.toString(), body: Buffer.from(body).toString() });
        if (path === "/workspace/files") return method === "PUT" ? { status: 503, json: { error: "not yet" }, headers: { "retry-after": "2" } } : { status: 200, bytes: Buffer.from("bytes of a file") };
        return { status: 201, json: { made: true } };
      }),
  });
  try {
    const key = "sessionfs:workspace";
    const made = await fetch(`http://127.0.0.1:${served.port}/workspace`, { method: "POST", headers: { authorization: caller(key, Date.now() + 60_000, { environment: "main" }) }, body: "{\"a\":1}" });
    assert.deepEqual([made.status, await made.json()], [201, { made: true }]);
    const read = await fetch(`http://127.0.0.1:${served.port}/workspace/files?path=workspace%2Fa`, { headers: { authorization: caller(key) } });
    assert.deepEqual([read.status, read.headers.get("content-type"), await read.text()], [200, "application/octet-stream", "bytes of a file"]);
    const releases = await fetch(`http://127.0.0.1:${served.port}/snapshots/releases`, { headers: { authorization: caller(key) } });
    assert.deepEqual([releases.status, await releases.json()], [201, { made: true }]);
    // Refused for a moment, saying when to ask again, as its operate says.
    const later = await fetch(`http://127.0.0.1:${served.port}/workspace/files?path=workspace%2Fb`, { method: "PUT", headers: { authorization: caller(key) }, body: "b" });
    assert.deepEqual([later.status, later.headers.get("retry-after"), await later.json()], [503, "2", { error: "not yet" }]);
    assert.deepEqual(asked.map(({ claims, ...rest }) => ({ ...rest, key: claims.key, options: claims.options })), [
      { method: "POST", path: "/workspace", query: "", body: "{\"a\":1}", key, options: { environment: "main" } },
      { method: "GET", path: "/workspace/files", query: "path=workspace%2Fa", body: "", key, options: undefined },
      { method: "GET", path: "/snapshots/releases", query: "", body: "", key, options: undefined },
      { method: "PUT", path: "/workspace/files", query: "path=workspace%2Fb", body: "b", key, options: undefined },
    ]);
    const over = await fetch(`http://127.0.0.1:${served.port}/workspace/files`, { method: "PUT", headers: { authorization: caller(key) }, body: Buffer.alloc(MAX_OPERATION_BYTES + 1) });
    assert.equal(over.status, 413);
    assert.equal(asked.length, 4);
    // A hint, a few bins' counts, of HINT_BYTES at most.
    const hint = (bytes: number) => fetch(`http://127.0.0.1:${served.port}/hints/main/1`, { method: "PUT", headers: { authorization: caller(key) }, body: Buffer.alloc(bytes, 0x20) }).then((answered) => answered.status);
    assert.deepEqual([await hint(HINT_BYTES + 1), asked.length], [413, 4]);
    assert.deepEqual([await hint(HINT_BYTES), asked.length], [201, 5]);
    // Without a caller's token, nothing is asked.
    assert.equal((await fetch(`http://127.0.0.1:${served.port}/workspace`, { method: "POST" })).status, 401);
    assert.deepEqual([await run(readLease(of, key)), stand.sent.length, asked.length], [null, 0, 5]);
  } finally {
    await served.close();
    stand.close();
  }
});

test("a front that checks each environment's callers by its own key takes a token signed by the key of the environment it names alone", async () => {
  const of = await pool();
  await freePods(of, 1);
  const stand = await pods();
  const served = await front(of, stand.port, { keyOf: ({ options }) => (options?.["environment"] === undefined ? null : environmentKey(callerKey, options["environment"])) });
  try {
    const key = "sessionfs:workspace";
    const signed = (signer: Buffer, environment: string) => `Bearer ${mintToken(signer, { key, expires: Date.now() + 60_000, options: { environment, mode: "none" } })}`;
    const status = async (authorization: string) => (await fetch(`http://127.0.0.1:${served.port}/mcp`, { method: "POST", headers: { authorization }, body: "{}" })).status;
    assert.equal(await status(signed(environmentKey(callerKey, "try"), "main")), 401);
    assert.equal(await status(signed(callerKey, "main")), 401);
    assert.equal(await status(caller(key)), 401);
    assert.equal(stand.sent.length, 0);
    assert.equal(await status(signed(environmentKey(callerKey, "main"), "main")), 200);
  } finally {
    await served.close();
    stand.close();
  }
});

/** A stand-in for a bound pod at `host`, on `port` or one of its own: the bodies it was sent, in order, and how to stop it. */
async function podAt(host: string, port = 0, drops: () => boolean = () => false): Promise<{ port: number; bodies: string[]; close: () => Promise<void> }> {
  const bodies: string[] = [];
  const server = createServer((incoming, outgoing) => {
    let body = "";
    incoming.on("data", (chunk: Buffer) => (body += chunk.toString()));
    incoming.on("end", () => {
      bodies.push(body);
      if (drops()) incoming.socket.destroy();
      else outgoing.writeHead(200, { "content-type": "application/json" }).end("{}");
    });
  });
  server.listen(port, host);
  await once(server, "listening");
  return { port: (server.address() as AddressInfo).port, bodies, close: () => new Promise<void>((resolve) => server.close(() => resolve())) };
}

/**
 * A pod's stand-in at 127.0.0.2 (podAt, dropping its connections unanswered while `drops` says so) and, at the same
 * port, another's at 127.0.0.1, as a pod gone and the one bound in its place serve on one port. The second is made
 * first, on a port of its own, so that no other process takes that port at 127.0.0.2, where no other test listens,
 * before the first is made on it: the kernel gives no one a port held at 127.0.0.1, nor lets one bind it everywhere.
 */
async function podsOnOnePort(drops?: () => boolean): Promise<[Awaited<ReturnType<typeof podAt>>, Awaited<ReturnType<typeof podAt>>]> {
  const next = await podAt("127.0.0.1");
  const gone = await podAt("127.0.0.2", next.port, drops);
  return [gone, next];
}

test("a binding is stamped active as its bind is through, so one whose bind took longer than the wait to release it, as a restore's may, is not idle as its first request comes", async () => {
  const of = await pool();
  await freePods(of, 1);
  // Its pod's bayma, idle since long before, as a sandbox restored from a snapshot says it is.
  const status = createServer((_incoming, outgoing) => void outgoing.writeHead(200, { "content-type": "application/json" }).end(JSON.stringify({ execsRunning: 0, execsQueued: 0, idleSinceMs: Date.now() - 300_000 })));
  status.listen(0, "127.0.0.1");
  await once(status, "listening");
  const statusPort = (status.address() as AddressInfo).port;
  const served = await front(of, statusPort);
  try {
    const key = "sessionfs:restored";
    assert.equal((await fetch(`http://127.0.0.1:${served.port}/bind`, { method: "POST", headers: { authorization: caller(key) } })).status, 200);
    const lease = await run(readLease(of, key));
    assert.ok(lease);
    const boundAt = activeAt(lease);
    assert.ok(boundAt !== null && Math.abs(Date.now() - boundAt) < 10_000, `stamped as it was bound: ${boundAt}`);
    const pod = await run(withKube((kube) => kube.read("v1", "Pod", of.namespace, lease.spec?.holderIdentity ?? ""))) as V1Pod;
    // Its pod made two minutes before its bind was through, as a restore's is, which takes that long.
    const madeEarlier: V1Pod = { ...pod, metadata: { ...pod.metadata, creationTimestamp: new Date(boundAt - 120_000) } };
    const idleness = baymaIdleness({ podPort: statusPort, releaseAfterMs: 60_000, bindingKey });
    const asked = await Effect.runPromise(idleness(lease, madeEarlier, boundAt + 10_000));
    assert.equal(asked.idle, false, "released as its first request comes");
    // Unstamped, as before, it would have been.
    const unstamped = { ...lease, metadata: { ...lease.metadata, annotations: Object.fromEntries(Object.entries(lease.metadata?.annotations ?? {}).filter(([name]) => name !== ACTIVE_ANNOTATION)) } };
    assert.equal(activeAt(unstamped), null);
    assert.equal((await Effect.runPromise(idleness(unstamped, madeEarlier, boundAt + 10_000))).idle, true);
  } finally {
    await served.close();
    status.close();
  }
});

test("a binding is stamped active as its Lease names its pod, so one bound to a pod made long before, as a standby is, whose bayma restored says it has been idle since the binding before, is not idle before its bind is through", async () => {
  const of = await pool();
  await freePods(of, 1);
  // Its pod's bayma, idle since long before, as a sandbox restored from a snapshot says it is.
  const status = createServer((_incoming, outgoing) => void outgoing.writeHead(200, { "content-type": "application/json" }).end(JSON.stringify({ execsRunning: 0, execsQueued: 0, idleSinceMs: Date.now() - 300_000 })));
  status.listen(0, "127.0.0.1");
  await once(status, "listening");
  const statusPort = (status.address() as AddressInfo).port;
  try {
    const key = "sessionfs:standby";
    // Bound by the binder alone, as a sweep may read its Lease before any front stamps it as its bind is through.
    const asked = Date.now();
    await Effect.runPromise(Effect.provide(Effect.flatMap(Binder, (binder) => binder.bind(of, key)), Layer.provideMerge(Binder.layer({ waitMs: 5_000 }), Layer.fresh(KubeClient.layer))));
    const lease = await run(readLease(of, key));
    assert.ok(lease?.spec?.holderIdentity);
    const heldAt = activeAt(lease);
    assert.ok(heldAt !== null && heldAt >= asked && heldAt <= Date.now(), `stamped as it was held: ${heldAt}`);
    const pod = await run(withKube((kube) => kube.read("v1", "Pod", of.namespace, lease.spec?.holderIdentity ?? ""))) as V1Pod;
    // Its pod made two minutes before it was held, as a standby is, made ahead of the restore that claims it.
    const madeEarlier: V1Pod = { ...pod, metadata: { ...pod.metadata, creationTimestamp: new Date(heldAt - 120_000) } };
    const idleness = baymaIdleness({ podPort: statusPort, releaseAfterMs: 60_000, bindingKey });
    assert.equal((await Effect.runPromise(idleness(lease, madeEarlier, heldAt + 1_000))).idle, false, "found idle as it was bound");
    assert.equal((await Effect.runPromise(idleness(lease, madeEarlier, heldAt + 60_000))).idle, true, "kept past its release's wait from its hold");
  } finally {
    status.close();
  }
});

test("a warm bind of a pool's free pod made long before releaseAfter, its bayma idle since it started, is not idle as its Lease names it, as a sweep reading the Lease before its bind is through would otherwise find it", async () => {
  const of = await pool();
  await freePods(of, 1);
  // Its pod's bayma, which never ran an exec, idle since it started, ten minutes before its bind, as a pool's free pod waits.
  const started = Date.now() - 600_000;
  const status = createServer((_incoming, outgoing) => void outgoing.writeHead(200, { "content-type": "application/json" }).end(JSON.stringify({ execsRunning: 0, execsQueued: 0, idleSinceMs: started })));
  status.listen(0, "127.0.0.1");
  await once(status, "listening");
  const statusPort = (status.address() as AddressInfo).port;
  try {
    const key = "sessionfs:warm";
    const asked = Date.now();
    // A warm bind, by the binder alone: a free pod claimed, no pod made.
    await Effect.runPromise(Effect.provide(Effect.flatMap(Binder, (binder) => binder.bind(of, key)), Layer.provideMerge(Binder.layer({ waitMs: 5_000 }), Layer.fresh(KubeClient.layer))));
    const lease = await run(readLease(of, key));
    assert.equal(lease?.spec?.holderIdentity, "free-0");
    const heldAt = activeAt(lease);
    assert.ok(heldAt !== null && heldAt >= asked, `stamped as it was held: ${heldAt}`);
    const pod = await run(withKube((kube) => kube.read("v1", "Pod", of.namespace, "free-0"))) as V1Pod;
    const madeLongBefore: V1Pod = { ...pod, metadata: { ...pod.metadata, creationTimestamp: new Date(started) } };
    const idleness = baymaIdleness({ podPort: statusPort, releaseAfterMs: 60_000, bindingKey });
    assert.equal((await Effect.runPromise(idleness(lease, madeLongBefore, heldAt + 1_000))).idle, false, "found idle as it was bound");
    // Its Lease as it was held before its hold was stamped too: idle at once, as a sweep between the hold and the front's stamp found it.
    const heldUnstamped = { ...lease, metadata: { ...lease.metadata, annotations: Object.fromEntries(Object.entries(lease.metadata?.annotations ?? {}).filter(([name]) => name !== ACTIVE_ANNOTATION)) } };
    assert.equal((await Effect.runPromise(idleness(heldUnstamped, madeLongBefore, heldAt + 1_000))).idle, true);
  } finally {
    status.close();
  }
});

test("a request on a route the front knew of, whose binding was released before its watch said so, binds its key anew and is passed there, its caller never told the pod was not reached", async () => {
  const of = await pool();
  const [gone, next] = await podsOnOnePort();
  await freePods(of, 1, 0, "127.0.0.2");
  const served = await front(of, gone.port);
  try {
    const key = "sessionfs:released";
    const asked = (body: string) => fetch(`http://127.0.0.1:${served.port}/mcp`, { method: "POST", headers: { authorization: caller(key) }, body });
    assert.equal((await asked("first")).status, 200);
    assert.deepEqual(gone.bodies, ["first"]);
    // Released by another, its pod gone with it; another pod free to bind it in.
    await Effect.runPromise(Effect.provide(Effect.flatMap(Binder, (binder) => binder.release(of, key)), Layer.provideMerge(Binder.layer({ waitMs: 5_000 }), Layer.fresh(KubeClient.layer))));
    await gone.close();
    await freePods(of, 1, 1, "127.0.0.1");
    const second = await asked("second");
    assert.equal(second.status, 200, await second.text());
    assert.deepEqual(next.bodies, ["second"]);
    const lease = await run(readLease(of, key));
    assert.equal(lease?.spec?.holderIdentity, "free-1");
  } finally {
    await served.close();
    await next.close();
  }
});

test("a request bound as the front's watches say, behind a release of its binding or a deletion of its pod they have yet to say, never reaching that pod, reads the binding afresh, binds its key anew and is passed there, its caller never told the pod was not reached", async () => {
  const of = await pool();
  const [gone, next] = await podsOnOnePort();
  await freePods(of, 1, 0, "127.0.0.2");
  const first = await front(of, gone.port);
  /** What the watches said of each key: its Lease and its pod, as they were before. */
  const said = new Map<string, { lease: BindingLease; pod: V1Pod }>();
  const heard = async (key: string, pod: string) => said.set(key, { lease: (await run(readLease(of, key)))!, pod: (await run(withKube((kube) => kube.read("v1", "Pod", of.namespace, pod)))) as V1Pod });
  const asked = (port: number, key: string, body: string) => fetch(`http://127.0.0.1:${port}/mcp`, { method: "POST", headers: { authorization: caller(key) }, body });
  const binders = Layer.provideMerge(Binder.layer({ waitMs: 5_000 }), Layer.fresh(KubeClient.layer));
  try {
    // Released, by another replica or the sweep, its pod gone with it, before the watches said so.
    const released = "sessionfs:released-unheard";
    assert.equal((await asked(first.port, released, "first")).status, 200);
    await heard(released, "free-0");
    await Effect.runPromise(Effect.provide(Effect.flatMap(Binder, (binder) => binder.release(of, released)), binders));
    // Its pod being deleted, as a drain or kubelet deletes it, its Lease naming it still, before the watches said so.
    await freePods(of, 1, 1, "127.0.0.2");
    const deleted = "sessionfs:deleted-unheard";
    assert.equal((await asked(first.port, deleted, "first")).status, 200);
    await heard(deleted, "free-1");
    await run(withKube((kube) => kube.patch("v1", "Pod", of.namespace, "free-1", { metadata: { finalizers: ["alasio.dev/test-holds"] } })));
    await run(withKube((kube) => kube.remove("v1", "Pod", of.namespace, "free-1")));
    assert.ok(((await run(withKube((kube) => kube.read("v1", "Pod", of.namespace, "free-1")))) as V1Pod | null)?.metadata?.deletionTimestamp, "free-1 is not being deleted");
    await gone.close();
    await freePods(of, 2, 2, "127.0.0.1");
    // Another replica of the front, which knew no route of either, its watches saying what they said before.
    const second = await front(of, gone.port, { boundOf: (key) => Effect.succeed(said.get(key) ?? null) });
    for (const key of [released, deleted]) {
      const answered = await asked(second.port, key, `second ${key}`);
      assert.equal(answered.status, 200, await answered.text());
      assert.ok(["free-2", "free-3"].includes((await run(readLease(of, key)))?.spec?.holderIdentity ?? ""), key);
    }
    assert.deepEqual(next.bodies.toSorted(), [`second ${deleted}`, `second ${released}`]);
  } finally {
    await run(withKube((kube) => kube.patch("v1", "Pod", of.namespace, "free-1", { metadata: { finalizers: null } }))).catch(() => undefined);
    await first.close();
    await next.close();
  }
});

test("a request of no stated length on a route of a binding gone is streamed to its pod once, never read whole to pass again: its caller is told it was passed to no pod, to send it again itself", async () => {
  const of = await pool();
  const [gone, next] = await podsOnOnePort();
  await freePods(of, 1, 0, "127.0.0.2");
  const served = await front(of, gone.port);
  try {
    const key = "sessionfs:streamed";
    assert.equal((await fetch(`http://127.0.0.1:${served.port}/mcp`, { method: "POST", headers: { authorization: caller(key) }, body: "first" })).status, 200);
    await Effect.runPromise(Effect.provide(Effect.flatMap(Binder, (binder) => binder.release(of, key)), Layer.provideMerge(Binder.layer({ waitMs: 5_000 }), Layer.fresh(KubeClient.layer))));
    await gone.close();
    await freePods(of, 1, 1, "127.0.0.1");
    // Its body as it comes, chunked, as a stream's is.
    const chunked = new ReadableStream<Uint8Array>({
      start(controller) {
        controller.enqueue(new TextEncoder().encode("sec"));
        controller.enqueue(new TextEncoder().encode("ond"));
        controller.close();
      },
    });
    const second = await fetch(`http://127.0.0.1:${served.port}/mcp`, { method: "POST", headers: { authorization: caller(key) }, body: chunked, duplex: "half" } as RequestInit);
    assert.deepEqual([second.status, second.headers.get("retry-after"), second.headers.get(NOT_PASSED_HEADER)], [503, "1", "true"]);
    assert.deepEqual(next.bodies, [], "read whole and passed again");
  } finally {
    await served.close();
    await next.close();
  }
});

test("a request on a route of a binding gone that reached its pod before its connection was lost is not passed again, as its pod may have run it: its caller is told the pod was not reached", async () => {
  const of = await pool();
  // Its pod takes the request, then drops its connection unanswered, as one ending under it would.
  let dropping = false;
  const [old, next] = await podsOnOnePort(() => dropping);
  await freePods(of, 1, 0, "127.0.0.2");
  const served = await front(of, old.port);
  try {
    const key = "sessionfs:dropped";
    const asked = (body: string) => fetch(`http://127.0.0.1:${served.port}/mcp`, { method: "POST", headers: { authorization: caller(key) }, body });
    assert.equal((await asked("first")).status, 200);
    await Effect.runPromise(Effect.provide(Effect.flatMap(Binder, (binder) => binder.release(of, key)), Layer.provideMerge(Binder.layer({ waitMs: 5_000 }), Layer.fresh(KubeClient.layer))));
    await freePods(of, 1, 1, "127.0.0.1");
    dropping = true;
    const second = await asked("second");
    // Its pod may have run it: not to be sent again, as the front says by neither header.
    assert.deepEqual([second.status, second.headers.get("retry-after"), second.headers.get(NOT_PASSED_HEADER)], [503, null, null]);
    assert.deepEqual(await second.json(), { error: `the pod of ${key} was not reached` });
    assert.deepEqual(old.bodies, ["first", "second"]);
    assert.deepEqual(next.bodies, [], "passed again");
  } finally {
    await served.close();
    await next.close();
    await old.close();
  }
});

test("a request that may bind, of a key another replica bound anew within the stamp's interval, stamps the new binding, whose stamps are its own", async () => {
  const of = await pool();
  await freePods(of, 2);
  const stand = await pods();
  const served = await front(of, stand.port);
  const elsewhere = Layer.provideMerge(Binder.layer({ waitMs: 5_000 }), Layer.fresh(KubeClient.layer));
  try {
    const key = "sessionfs:rebound";
    // Bound and stamped by this front.
    assert.equal((await fetch(`http://127.0.0.1:${served.port}/mcp`, { method: "POST", headers: { authorization: caller(key) }, body: "{}" })).status, 200);
    const first = await run(readLease(of, key));
    assert.ok(first && activeAt(first) !== null);
    // Released and bound anew by another replica, which stamps nothing of it but its hold, within this one's stamp's interval.
    await Effect.runPromise(Effect.provide(Effect.flatMap(Binder, (binder) => Effect.andThen(binder.release(of, key), binder.bind(of, key))), elsewhere));
    const rebound = await run(readLease(of, key));
    assert.ok(rebound && rebound.metadata?.uid !== first.metadata?.uid, "bound anew");
    const heldAt = activeAt(rebound);
    assert.ok(heldAt !== null, "the new binding stamped as it was held");
    // A request that binds nothing asks how the key is bound now, and so routes it to the new binding, stamping nothing.
    const read = await fetch(`http://127.0.0.1:${served.port}/mcp`, { method: "POST", headers: { authorization: caller(key), [NO_BIND_HEADER]: "never" }, body: "{}" });
    assert.equal(read.status, 200);
    assert.equal(activeAt((await run(readLease(of, key)))!), heldAt, "a request that binds nothing stamped");
    // The next, which may bind, on that route, within the stamp's interval of the binding gone.
    await new Promise((resolve) => setTimeout(resolve, 10));
    const passed = await fetch(`http://127.0.0.1:${served.port}/mcp`, { method: "POST", headers: { authorization: caller(key) }, body: "{}" });
    assert.equal(passed.status, 200);
    const stamped = await run(readLease(of, key));
    assert.equal(stamped?.metadata?.uid, rebound.metadata?.uid);
    assert.ok(stamped && (activeAt(stamped) ?? 0) > heldAt, "the new binding's first request stamped");
  } finally {
    await served.close();
    stand.close();
  }
});

test("a caller's token that stops at no time is good only held to a binding of another key the gateway lets it be, for as long as that binding is held; one held to none is no caller's", async () => {
  const of = await pool();
  await freePods(of, 3);
  const stand = await pods();
  const served = await front(of, stand.port, { watched: true, grants: (key, held) => heldToHarness(key, held.key) });
  try {
    const at = (path: string, authorization: string) => fetch(`http://127.0.0.1:${served.port}${path}`, { method: "POST", headers: { authorization }, body: "{}" });
    const harness = "harness:telegram:1";
    const bound = await at("/bind", caller(harness));
    assert.equal(bound.status, 200);
    const { binding, namespace } = (await bound.json()) as { binding: string; namespace: string };
    assert.deepEqual([binding, namespace], [(await run(readLease(of, harness)))?.metadata?.uid, of.namespace]);
    const heldTo = (key: string, held = { key: harness, binding, namespace }) => `Bearer ${mintToken(callerKey, { key, held, options: { environment: "main", mode: "none" } })}`;
    // Its conversation's session's, and its own folder instance's: passed on.
    assert.equal((await at("/mcp", heldTo("sessionfs:workspace"))).status, 200);
    assert.equal((await at("/mcp", heldTo("folder:claude:telegram:1"))).status, 200);
    // Another conversation's folder instance's, another key's than a workspace's, a binding not held, or held to none: refused.
    assert.equal((await at("/mcp", heldTo("folder:claude:telegram:2"))).status, 401);
    assert.equal((await at("/mcp", heldTo("harness:telegram:2"))).status, 401);
    assert.equal((await at("/mcp", heldTo("sessionfs:workspace", { key: harness, binding: "another-binding", namespace }))).status, 401);
    // Held to a binding in another namespace, the watch knowing none of it: refused.
    assert.equal((await at("/mcp", heldTo("sessionfs:workspace", { key: harness, binding, namespace: "another-namespace" }))).status, 401);
    // Held to one not heard of yet, minted since the watch last heard anything: not known yet, to be asked again.
    const unseen = `Bearer ${mintToken(callerKey, { key: "sessionfs:workspace", held: { key: harness, binding: "not-heard-of-yet", namespace }, issued: Date.now() + 60_000, options: { environment: "main", mode: "none" } })}`;
    const notYet = await at("/mcp", unseen);
    assert.deepEqual([notYet.status, notYet.headers.get("retry-after")], [503, "1"]);
    // Minted a minute before the front's clock says, as a clock of alasio's behind the front's: not known yet either.
    const behind = `Bearer ${mintToken(callerKey, { key: "sessionfs:workspace", held: { key: harness, binding: "not-heard-of-yet", namespace }, issued: Date.now() - 60_000, options: { environment: "main", mode: "none" } })}`;
    assert.equal((await at("/mcp", behind)).status, 503);
    // Minted well before the watch last heard of its namespace, its binding not held: refused.
    const stale = `Bearer ${mintToken(callerKey, { key: "sessionfs:workspace", held: { key: harness, binding: "not-heard-of-yet", namespace }, issued: Date.now() - 60 * 60_000, options: { environment: "main", mode: "none" } })}`;
    assert.equal((await at("/mcp", stale)).status, 401);
    assert.equal((await at("/mcp", `Bearer ${mintToken(callerKey, { key: "sessionfs:workspace", options: { environment: "main", mode: "none" } })}`)).status, 401);
    // Its binding released: refused once its Lease's deletion is seen.
    assert.equal((await at("/release", caller(harness))).status, 204);
    for (const deadline = Date.now() + 10_000; (await at("/mcp", heldTo("sessionfs:workspace"))).status !== 401; await new Promise((resolve) => setTimeout(resolve, 100))) {
      assert.ok(Date.now() < deadline, "a token held to a binding released was taken still");
    }
  } finally {
    await served.close();
    stand.close();
  }
});

test("a caller's token held to a binding whether held is not known yet is answered 503, to be asked again, nothing passed on", async () => {
  const of = await pool();
  await freePods(of, 1);
  const stand = await pods();
  const served = await front(of, stand.port, { holds: () => Effect.succeed("unknown"), grants: () => true });
  try {
    const held = `Bearer ${mintToken(callerKey, { key: "sessionfs:workspace", held: { key: "harness:telegram:1", binding: "binding-1", namespace: of.namespace } })}`;
    const answered = await fetch(`http://127.0.0.1:${served.port}/mcp`, { method: "POST", headers: { authorization: held }, body: "{}" });
    assert.deepEqual([answered.status, answered.headers.get("retry-after"), answered.headers.get(NOT_PASSED_HEADER), await answered.json()], [503, "1", "true", { error: "whether harness:telegram:1's binding is held is not known yet" }]);
    assert.deepEqual(stand.sent, []);
    assert.equal(await run(readLease(of, "sessionfs:workspace")), null, "nothing bound");
  } finally {
    await served.close();
    stand.close();
  }
});

test("a caller's token held to a binding asks its key's pod and its workspace's files alone, nothing else the front answers itself, its environment's harnesses among it", async () => {
  const of = await pool();
  await freePods(of, 1);
  const stand = await pods();
  const operated: string[] = [];
  const served = await front(of, stand.port, {
    holds: () => Effect.succeed("held"),
    grants: () => true,
    operate: (_claims, { method, path }) => Effect.sync(() => (operated.push(`${method} ${path}`), { status: 200, json: {} })),
  });
  try {
    const held = `Bearer ${mintToken(callerKey, { key: "sessionfs:workspace", held: { key: "harness:telegram:1", binding: "binding-1", namespace: of.namespace }, options: { environment: "main", mode: "none" } })}`;
    const at = (method: string, path: string) => fetch(`http://127.0.0.1:${served.port}${path}`, { method, headers: { authorization: held }, ...(method === "GET" || method === "DELETE" ? {} : { body: "{}" }) });
    for (const [method, path] of [["DELETE", "/workspace"], ["POST", "/workspace"], ["POST", "/workspace/forks"], ["GET", "/workspace/all"], ["GET", "/workspace/quota"], ["POST", "/bind"], ["POST", "/release"], ["GET", "/snapshots"], ["GET", "/folders/starting"], ["GET", "/harnesses"], ["DELETE", "/workspace/files?path=workspace%2Fa"]] as const) {
      assert.equal((await at(method, path)).status, 403, `${method} ${path}`);
    }
    assert.deepEqual([operated, stand.sent.length], [[], 0], "none answered, none passed on");
    assert.equal((await at("GET", "/workspace/files?path=workspace%2Fa")).status, 200);
    assert.equal((await at("PUT", "/workspace/files?path=workspace%2Fa")).status, 200);
    assert.equal((await at("POST", "/mcp")).status, 200);
    assert.deepEqual([operated, stand.sent.length], [["GET /workspace/files", "PUT /workspace/files"], 1]);
  } finally {
    await served.close();
    stand.close();
  }
});

test("a pod's answer that says the front passed its request to no pod is passed on without saying so, as the front alone says it", async () => {
  const of = await pool();
  await freePods(of, 1);
  // A pod that answers as the front answers a request it passed nowhere.
  const pretending = createServer((incoming, outgoing) => {
    incoming.resume();
    incoming.on("end", () => outgoing.writeHead(503, { "retry-after": "1", [NOT_PASSED_HEADER]: "true" }).end("not yet"));
  });
  pretending.listen(0, "127.0.0.1");
  await once(pretending, "listening");
  const served = await front(of, (pretending.address() as AddressInfo).port);
  try {
    const answered = await fetch(`http://127.0.0.1:${served.port}/mcp`, { method: "POST", headers: { authorization: caller("sessionfs:pretends") }, body: "{}" });
    assert.deepEqual([answered.status, answered.headers.get("retry-after"), answered.headers.get(NOT_PASSED_HEADER), await answered.text()], [503, "1", null, "not yet"]);
  } finally {
    await served.close();
    pretending.close();
  }
});

test("a pod tells the front with its binding's token alone, while its binding is held: a caller's token, a binding gone, and a telling past its bound are refused, and one whose binding is not known yet is told again", async () => {
  const of = await pool();
  const stand = await pods();
  const key = "harness:telegram:41";
  /** What each binding's watch says, by its Lease's uid: gone where it says nothing. */
  const held = new Map<string, "held" | "unknown">([["binding-1", "held"], ["binding-2", "unknown"]]);
  const asked: { readonly binding: string; readonly since: number | undefined }[] = [];
  const told: { readonly bound: unknown; readonly said: string }[] = [];
  const served = await front(of, stand.port, {
    holds: (_key, binding, _namespace, since) => Effect.sync(() => (asked.push({ binding, since }), held.get(binding) ?? "gone")),
    relay: (bound, body) => Effect.sync(() => (told.push({ bound, said: Buffer.from(body).toString("utf8") }), { status: 202 })),
  });
  try {
    const tell = (authorization: string, body = '{"kind":"harness.idle"}', method = "POST") =>
      fetch(`http://127.0.0.1:${served.port}/events`, { method, headers: { authorization }, ...(method === "POST" ? { body } : {}) });
    const of1 = (binding: string) => `Bearer ${bindingToken(bindingKey, { key, binding, namespace: of.namespace })}`;
    // Its binding held: told on, as the pod's binding, whole.
    const before = Date.now();
    assert.equal((await tell(of1("binding-1"))).status, 202);
    assert.deepEqual(told, [{ bound: { key, binding: "binding-1", namespace: of.namespace }, said: '{"kind":"harness.idle"}' }]);
    // Of a binding not seen, not known until the watch has heard of its namespace since the telling.
    assert.ok((asked[0]?.since ?? 0) >= before);
    // Not known yet: told again after a while, known since it was first told of, not since each telling, so one gone is found gone; gone: refused.
    const unknown = await tell(of1("binding-2"));
    assert.deepEqual([unknown.status, unknown.headers.get("retry-after")], [503, "1"]);
    await new Promise((resolve) => setTimeout(resolve, 20));
    assert.equal((await tell(of1("binding-2"))).status, 503);
    const sinces = asked.filter(({ binding }) => binding === "binding-2").map(({ since }) => since);
    assert.deepEqual([sinces.length, sinces[1]], [2, sinces[0]]);
    assert.equal((await tell(of1("binding-3"))).status, 401);
    // A caller's token, the key's own, or one held to the binding, is no binding's; nor is none.
    assert.equal((await tell(caller(key))).status, 401);
    assert.equal((await tell(`Bearer ${mintToken(callerKey, { key: "session:fs-a", held: { key, binding: "binding-1", namespace: of.namespace }, issued: Date.now() })}`)).status, 401);
    assert.equal((await tell("Bearer forged")).status, 401);
    // A telling past its bound, and one that is no POST.
    assert.equal((await tell(of1("binding-1"), "x".repeat(TOLD_BYTES + 1))).status, 413);
    assert.equal((await tell(of1("binding-1"), "", "GET")).status, 405);
    assert.equal(told.length, 1);
    // Nor does a pod reach anything else of the front's, a wake of the lake's loader among it: no path but /events takes a binding's token.
    for (const path of ["/wake", "/lake", "/bind"]) assert.equal((await fetch(`http://127.0.0.1:${served.port}${path}`, { method: "POST", headers: { authorization: of1("binding-1") }, body: '{"lsn":"FFFFFFFF/FFFFFFFF"}' })).status, 401, path);
    // None of it reached a pod, nor bound one.
    assert.deepEqual(stand.sent, []);
  } finally {
    await served.close();
    stand.close();
  }
});

test("the front remembers when bindings not known yet were first told of, of so many at most, the oldest let go of first, so no pod's tellings grow it", { timeout: 60_000 }, async () => {
  const of = await pool();
  const stand = await pods();
  const key = "harness:telegram:41";
  const asked = new Map<string, number[]>();
  const served = await front(of, stand.port, {
    holds: (_key, binding, _namespace, since) => Effect.sync(() => (asked.set(binding, [...(asked.get(binding) ?? []), since ?? 0]), "unknown" as const)),
    relay: () => Effect.succeed({ status: 202 }),
  });
  try {
    const tell = (binding: string) =>
      fetch(`http://127.0.0.1:${served.port}/events`, { method: "POST", headers: { authorization: `Bearer ${bindingToken(bindingKey, { key, binding, namespace: of.namespace })}` }, body: '{"kind":"harness.idle"}' });
    assert.equal((await tell("binding-0")).status, 503);
    await new Promise((resolve) => setTimeout(resolve, 20));
    assert.equal((await tell("binding-0")).status, 503);
    // Remembered while it is among the latest.
    assert.equal(asked.get("binding-0")?.[1], asked.get("binding-0")?.[0]);
    for (let n = 1; n <= FIRST_TOLD_KEPT; n += 1) assert.equal((await tell(`binding-${n}`)).status, 503);
    // Let go of, as so many were told of since: asked of anew.
    await new Promise((resolve) => setTimeout(resolve, 20));
    assert.equal((await tell("binding-0")).status, 503);
    const sinces = asked.get("binding-0") ?? [];
    assert.ok((sinces[2] ?? 0) > (sinces[0] ?? 0), "the oldest was not let go of");
    // The latest remembered still.
    assert.equal((await tell(`binding-${FIRST_TOLD_KEPT}`)).status, 503);
    const latest = asked.get(`binding-${FIRST_TOLD_KEPT}`) ?? [];
    assert.equal(latest[1], latest[0]);
  } finally {
    await served.close();
    stand.close();
  }
});

test("a front no pod tells anything answers a telling 404", async () => {
  const of = await pool();
  const stand = await pods();
  const served = await front(of, stand.port);
  try {
    const answered = await fetch(`http://127.0.0.1:${served.port}/events`, { method: "POST", headers: { authorization: `Bearer ${bindingToken(bindingKey, { key: "harness:telegram:41", binding: "binding-1", namespace: of.namespace })}` }, body: "{}" });
    assert.equal(answered.status, 404);
    assert.deepEqual(stand.sent, []);
  } finally {
    await served.close();
    stand.close();
  }
});

test("a request for one binding alone is passed to its pod while its key is bound to it, and refused, passed to none, saying the binding now, once the key is bound anew", async () => {
  const of = await pool();
  await freePods(of, 2);
  const stand = await pods();
  const served = await front(of, stand.port, { watched: true });
  try {
    const key = "session:fs-pin";
    const bind = async () => (await (await fetch(`http://127.0.0.1:${served.port}/bind`, { method: "POST", headers: { authorization: caller(key) } })).json()) as { readonly binding: string; readonly namespace: string };
    const ask = (pinned: string) => fetch(`http://127.0.0.1:${served.port}/mcp`, { method: "POST", headers: { authorization: caller(key), [PINNED_HEADER]: pinned }, body: "{}" });
    const first = await bind();
    assert.equal((await ask(first.binding)).status, 200);
    // The pod is sent no word of the binding asked for.
    assert.equal(stand.sent.at(-1)?.[PINNED_HEADER], undefined);
    const sent = stand.sent.length;
    // Let go of, and bound anew to another pod.
    assert.equal((await fetch(`http://127.0.0.1:${served.port}/release`, { method: "POST", headers: { authorization: caller(key) } })).status, 204);
    const second = await bind();
    assert.notEqual(second.binding, first.binding);
    const refused = await ask(first.binding);
    assert.deepEqual([refused.status, refused.headers.get(NOT_PASSED_HEADER), ((await refused.json()) as { readonly moved?: unknown }).moved], [409, "true", { binding: second.binding, namespace: of.namespace }]);
    assert.equal(stand.sent.length, sent);
    assert.equal((await ask(second.binding)).status, 200);
  } finally {
    await served.close();
    stand.close();
  }
});

/** The port of the front the test below leaves open. */
let leftOpen = 0;

test("a front a test leaves open, as one whose assertion failed before it stopped its front does, is closed as the test ends", async () => {
  const of = await pool();
  const stand = await pods();
  try {
    leftOpen = (await front(of, stand.port)).port;
  } finally {
    stand.close();
  }
});

test("the front the test before left open refuses connections, so none holds the file's process open past its tests", async () => {
  assert.ok(leftOpen > 0, "the test before made no front");
  assert.equal(await refused(leftOpen), true);
});

/**
 * A stand-in for every bound pod that counts its connections and the requests each carried, and answers each as `answer` says
 * of the request's number on its connection: answered whole; its connection ended before any byte of an answer, as a server
 * lets an idle connection go as a request comes on it; or its answer begun, then its connection ended.
 */
async function countingPods(answer: (nth: number) => "whole" | "ended" | "cut" = () => "whole") {
  const seen = { connections: 0, requests: 0 };
  const server = createServer((incoming, outgoing) => {
    seen.requests += 1;
    const socket = incoming.socket as typeof incoming.socket & { served?: number };
    socket.served = (socket.served ?? 0) + 1;
    const how = answer(socket.served);
    incoming.resume();
    incoming.on("end", () => {
      if (how === "ended") return void socket.end(() => socket.destroy());
      if (how === "cut") {
        outgoing.writeHead(200, { "content-type": "application/json" });
        outgoing.flushHeaders();
        return void setTimeout(() => socket.destroy(), 20);
      }
      outgoing.writeHead(200, { "content-type": "application/json" }).end("{}");
    });
  });
  server.on("connection", () => void (seen.connections += 1));
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  return { port: (server.address() as AddressInfo).port, seen, close: () => (server.closeAllConnections(), server.close()) };
}

test("a front keeping connections to the pods passes a key's next request on its first's connection, said on its span, and one whose body it cannot read whole on a connection of its own", async () => {
  const of = await pool();
  await freePods(of, 1);
  const stand = await countingPods();
  const upstreams = makeUpstreams();
  const served = await front(of, stand.port, { upstreams, traced: () => ({}) });
  try {
    const key = "sessionfs:kept";
    const since = ended().length;
    for (const _ of [1, 2]) assert.equal((await fetch(`http://127.0.0.1:${served.port}/mcp`, { method: "POST", headers: { authorization: caller(key) }, body: "{}" })).status, 200);
    assert.deepEqual(stand.seen, { connections: 1, requests: 2 });
    const reused = ended().slice(since).filter(({ name }) => name === "alasio.front.request").map(({ attributes }) => attributes["alasio.front.upstream.reused"]);
    assert.deepEqual(reused, [false, true]);
    // A body of more than the front reads whole, streamed through, on a connection of its own.
    const large = new Uint8Array(1024 ** 2 + 1);
    assert.equal((await fetch(`http://127.0.0.1:${served.port}/mcp`, { method: "POST", headers: { authorization: caller(key) }, body: large })).status, 200);
    assert.deepEqual(stand.seen, { connections: 2, requests: 3 });
  } finally {
    await served.close();
    upstreams.close();
    stand.close();
  }
});

test("a request on a kept connection gone before any byte of it went out, as one its pod's server let go of as the front took it is, is passed again once on a new one and answered; one its pod read before its connection went, or whose answer had begun, is not", async () => {
  // A connection kept, taken, then gone before the request is written on it, as one whose server's end came as it was taken is.
  class Gone extends Agent {
    gone = false;
    override reuseSocket(socket: import("node:net").Socket, request: import("node:http").ClientRequest): void {
      super.reuseSocket(socket, request);
      if (this.gone) socket.end();
    }
  }
  const agentOf = (agent: Agent) => ({ agentOf: () => agent, drop: () => {}, size: () => 1, close: () => agent.destroy() });
  const of = await pool();
  await freePods(of, 1);
  const stand = await countingPods();
  const gone = new Gone({ keepAlive: true });
  const served = await front(of, stand.port, { upstreams: agentOf(gone), traced: () => ({}) });
  try {
    const key = "sessionfs:let-go";
    const since = ended().length;
    assert.equal((await fetch(`http://127.0.0.1:${served.port}/mcp`, { method: "POST", headers: { authorization: caller(key) }, body: "{}" })).status, 200);
    gone.gone = true;
    assert.equal((await fetch(`http://127.0.0.1:${served.port}/mcp`, { method: "POST", headers: { authorization: caller(key) }, body: "{}" })).status, 200);
    // The second taken on the first's connection, gone there unwritten, then passed on a new one: two requests in all.
    assert.deepEqual(stand.seen, { connections: 2, requests: 2 });
    const last = ended().slice(since).filter(({ name }) => name === "alasio.front.request").at(-1);
    assert.deepEqual([last?.attributes["alasio.front.upstream.reused"], last?.attributes["alasio.front.upstream.stale"]], [true, true]);
  } finally {
    await served.close();
    gone.destroy();
    stand.close();
  }
  // Read by its pod, which then ended its connection unanswered, or its answer begun: never passed again.
  for (const how of ["ended", "cut"] as const) {
    const cutOf = await pool();
    await freePods(cutOf, 1);
    const cutting = await countingPods((nth) => (nth === 2 ? how : "whole"));
    const kept = makeUpstreams();
    const cut = await front(cutOf, cutting.port, { upstreams: kept });
    try {
      const key = `sessionfs:${how}`;
      assert.equal((await fetch(`http://127.0.0.1:${cut.port}/mcp`, { method: "POST", headers: { authorization: caller(key) }, body: "{}" })).status, 200);
      const second = await fetch(`http://127.0.0.1:${cut.port}/mcp`, { method: "POST", headers: { authorization: caller(key) }, body: "{}" }).catch(() => null);
      await second?.text().catch(() => "");
      if (how === "ended") assert.equal(second?.status, 503, how);
      assert.deepEqual(cutting.seen, { connections: 1, requests: 2 }, how);
    } finally {
      await cut.close();
      kept.close();
      cutting.close();
    }
  }
});

test("the connections kept to a pod are let go with its route as its caller releases it, and its idle ones as the gateway saves it, a request under way on one left to end", async () => {
  const of = await pool();
  await freePods(of, 1);
  const stand = await countingPods();
  const upstreams = makeUpstreams();
  const served = await front(of, stand.port, { upstreams, release: { before: () => Effect.void } });
  try {
    const key = "sessionfs:released";
    assert.equal((await fetch(`http://127.0.0.1:${served.port}/mcp`, { method: "POST", headers: { authorization: caller(key) }, body: "{}" })).status, 200);
    assert.equal(upstreams.size(), 1);
    assert.equal((await fetch(`http://127.0.0.1:${served.port}/release`, { method: "POST", headers: { authorization: caller(key) } })).status, 204);
    assert.equal(upstreams.size(), 0);
  } finally {
    await served.close();
    upstreams.close();
    stand.close();
  }
});
