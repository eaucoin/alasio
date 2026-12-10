import assert from "node:assert/strict";
import { randomBytes } from "node:crypto";
import { afterEach, before, test } from "node:test";

import { CoreV1Api, KubeConfig, type V1Pod } from "@kubernetes/client-node";
import { Array as Arr, Deferred, Effect, Exit, Fiber, Layer, Logger, Scope } from "effect";

import { added } from "./support/metrics.ts";
import { Binder, type MakePod } from "../src/binder/binder.ts";
import { activeAt, markTier, PROMOTED_ANNOTATION, readLease, TIER_ANNOTATION, touchLease } from "../src/binder/bindings.ts";
import type { Pool } from "../src/binder/names.ts";
import { type Placement, serveBinder } from "../src/binder/server.ts";
import { mintToken, type TokenClaims } from "../src/binder/tokens.ts";
import type { Environments, SessionsEnvironment } from "../src/gateway/environments.ts";
import { seeded } from "../src/gateway/gaps.ts";
import { promoteToken } from "../src/gateway/names.ts";
import { makePromotes, PROMOTE_MEMORY_MARGIN_BYTES, type PromoteOutcome, PROMOTES, type Promotes } from "../src/gateway/promotes.ts";
import type { Sessions } from "../src/gateway/sessions.ts";
import { OTHER_PODS_REQUEST_BYTES, requestRoomOn } from "../src/gateway/node-memory.ts";
import { makeTierInputs, SEED_WASTED_SHARE } from "../src/gateway/tiers.ts";
import { KubeClient } from "../src/kube/client.ts";
import { NODE_MEMORY_SOFT_EVICTION_BYTES } from "../src/node-agent/names.ts";
import { describeMemoryPressure } from "../cli/src/capacity.ts";
import type { NodeAgents } from "../src/sandbox/node-agents.ts";
import { sessionKey } from "../src/sandbox/names.ts";
import { startKubeApiServer } from "./support/kube-apiserver.ts";

// The gateway's promotes on a real API server and the binder's own Leases: a session's restore stood in for by a maker that
// makes its pod serving at once, counting each, as the binder makes a restore's pod (../src/gateway/snapshots.ts restoring).

const run = <A, E>(effect: Effect.Effect<A, E, KubeClient>): Promise<A> => Effect.runPromise(Effect.provide(effect, Layer.fresh(KubeClient.layer)));
const core = () => {
  const config = new KubeConfig();
  config.loadFromDefault();
  return config.makeApiClient(CoreV1Api);
};

const GIB = 1024 ** 3;
const MIB = 1024 ** 2;
/** The request of a sandbox's pod, as its pool's template says it. */
const SANDBOX_REQUEST = 512 * MIB;
const CALLER_KEY = randomBytes(32);
/** How long a test may take: its promotes' holds, and their binds' waits, with room, so one whose promote never comes out fails rather than hangs. */
const TEST_MS = 60_000;

before(async () => {
  process.env["KUBECONFIG"] = (await startKubeApiServer()).kubeconfig;
  // The node sessions are restored on, Ready, with 4 GiB for its pods.
  await core().createNode({ body: { apiVersion: "v1", kind: "Node", metadata: { name: "node-a" } } });
  const node = await core().readNode({ name: "node-a" });
  await core().replaceNodeStatus({ name: "node-a", body: { ...node, status: { allocatable: { memory: "4Gi" }, capacity: { memory: "4Gi" }, conditions: [{ type: "Ready", status: "True", reason: "KubeletReady", message: "" }] } } });
});

let namespaces = 0;

/** A namespace of the test's own, its environment's, and its pool there. */
async function environment(): Promise<SessionsEnvironment & { readonly pool: Pool }> {
  const namespace = `promotes-${(namespaces += 1)}`;
  await run(Effect.flatMap(KubeClient, (kube) => kube.create({ apiVersion: "v1", kind: "Namespace", metadata: { name: namespace } })));
  return { name: `env-${namespaces}`, namespace, parent: null, pool: { name: "sandboxes-none", namespace } };
}

/**
 * The stand-in of a session's restore: each make counted, its pod made on node-a, serving at once, once `gate` is open,
 * where one is given; none made, as of a session with no snapshot, where `snapshotted` says so.
 */
interface Restores {
  readonly made: string[];
  readonly onlyOn: (ReadonlySet<string> | undefined)[];
  /** Whether each place was a promote's, which releases no frozen session for its room. */
  readonly promotePlaces: boolean[];
  /** The sessions held for their turns, as a promote holds one, and until when. */
  readonly heldTurns: (readonly [string, number])[];
  /** Whether a pod made serves only once the test says so (`serveMade`), as a restore's pod does once it is resumed. */
  unready: boolean;
  readonly released: string[];
  /** The pods a bind thawed, found frozen. */
  readonly thawed: string[];
  gate: Deferred.Deferred<void> | null;
  snapshotted: boolean;
  /** What a release of a session runs before it, as its save, unless none is given. */
  save: Effect.Effect<void> | null;
}

/** The sessions of `env`'s pool, of the stand-in restores `restores`, on `binder`. */
function sessionsOf(env: SessionsEnvironment & { readonly pool: Pool }, restores: Restores, binder: Binder["Service"]): Pick<Sessions, "place" | "releaseUnclaimed" | "promoting" | "holdTurn" | "pools"> {
  const restore = (key: string): MakePod => (labels, annotations) =>
    Effect.gen(function*() {
      if (restores.gate) yield* Deferred.await(restores.gate);
      if (!restores.snapshotted) return null;
      const name = `restore-${restores.made.length}-${randomBytes(3).toString("hex")}`;
      restores.made.push(key);
      const kube = yield* KubeClient;
      const pod = yield* kube.create<V1Pod>({ apiVersion: "v1", kind: "Pod", metadata: { name, namespace: env.namespace, labels: { ...labels }, annotations: { ...annotations } }, spec: { nodeName: "node-a", containers: [{ name: "bayma", image: "agent" }] } });
      if (!restores.unready) yield* kube.patchPodStatus(env.namespace, name, { status: { phase: "Running", podIP: "127.0.0.1", conditions: [{ type: "Ready", status: "True" }] } });
      return pod;
    }).pipe(Effect.provide(KubeClient.layer), Effect.orDie);
  return {
    place: (key, _options, onlyOn, promote) =>
      Effect.sync((): Placement => (restores.onlyOn.push(onlyOn), restores.promotePlaces.push(promote ?? false), { pool: env.pool, make: restore(key), thaw: (pod) => Effect.sync(() => void restores.thawed.push(pod.metadata?.name ?? "")) })),
    // As the gateway's sessions release one: kept where a request of it was stamped since the promote's own bind.
    releaseUnclaimed: (pool, key, pod, heldAt) =>
      binder.release(pool, key, { ...(restores.save ? { before: () => restores.save ?? Effect.void } : {}), unless: (lease) => activeAt(lease) !== heldAt }, pod).pipe(
        Effect.tap((done) => Effect.sync(() => void (done === "released" && restores.released.push(pod)))),
      ),
    promoting: (_pool, _key, effect) => effect,
    // Its environment's pools of each internet.
    pools: Effect.succeed([env.pool, { name: "sandboxes-full", namespace: env.namespace }]),
    holdTurn: (_pool, key, untilMs) => Effect.sync(() => void restores.heldTurns.push([key, untilMs])),
  };
}

/** Node agents that say node-a's memory has `available` bytes available. */
const agentsWith = (memory: { available: number }): NodeAgents =>
  ({
    releaseNodes: Effect.succeed({ nodes: ["node-a"], others: [], unready: [], unseen: 0 }),
    availableMemory: () => Effect.sync(() => memory.available),
  }) as unknown as NodeAgents;

const found = (env: SessionsEnvironment): Environments => ({
  current: Effect.succeed([env]),
  named: (name) => Effect.succeed(name === env.name ? env : null),
  ofNamespace: (namespace) => Effect.succeed(namespace === env.namespace ? env : null),
});

/** The scopes the running test opened, its promotes' and its front's, each closed as it ends. */
const scopes: Scope.Closeable[] = [];
/** What the running test forked, its promotes, binds and releases, each interrupted as it ends, so one that failed leaves none holding on. */
const forked: Fiber.Fiber<unknown, unknown>[] = [];
/** The gates the running test held restores and saves up by, each opened as it ends, so nothing it left waiting on one waits on. */
const gates: Deferred.Deferred<void>[] = [];
afterEach(async () => {
  // Each in turn, however the test came out: what waits on a gate let through before it is interrupted, and the scopes,
  // whose promotes and servers those waited in, closed last.
  for (const gate of gates.splice(0)) Effect.runSync(Deferred.succeed(gate, undefined));
  await Effect.runPromise(Effect.forEach(forked.splice(0), Fiber.interrupt, { discard: true }));
  await Effect.runPromise(Effect.forEach(scopes.splice(0), (scope) => Scope.close(scope, Exit.void), { discard: true }));
});

/** A gate, closed, opened by the test or as it ends. */
const gate = (): Deferred.Deferred<void> => {
  const made = Effect.runSync(Deferred.make<void>());
  gates.push(made);
  return made;
};

/** `effect` run in the background, interrupted as the test ends where it has not ended. */
const forking = <A, E>(effect: Effect.Effect<A, E>): Fiber.Fiber<A, E> => {
  const fiber = Effect.runFork(effect);
  forked.push(fiber);
  return fiber;
};

/** The promotes of a fresh environment, held `holdMs`, its restores stood in for, its node's memory as `memory` says, and the binder they bind on. */
async function promotesOf({ holdMs = 60_000, memory = { available: 8 * GIB }, releaseWaitMs = undefined as number | undefined } = {}) {
  const env = await environment();
  const restores: Restores = { made: [], onlyOn: [], promotePlaces: [], heldTurns: [], unready: false, released: [], thawed: [], gate: null, snapshotted: true, save: null };
  /** The namespaces whose pods hold the node's room, as the gateway reads them: the environment's, and those a test adds. */
  const roomIn = [env.namespace];
  const inputs = makeTierInputs();
  const made = await Effect.runPromise(Effect.provide(Effect.gen(function*() {
    const binder = yield* Binder;
    const scope = yield* Scope.make();
    scopes.push(scope);
    const sessions = sessionsOf(env, restores, binder);
    const promotes = yield* makePromotes({ environments: found(env), sessions, binder, agents: agentsWith(memory), token: promoteToken(CALLER_KEY), requestBytes: () => SANDBOX_REQUEST, holdMs, ...(releaseWaitMs === undefined ? {} : { releaseWaitMs }), inputs, roomNamespaces: Effect.sync(() => [...roomIn]) }).pipe(Scope.provide(scope));
    return { binder, sessions, promotes, scope };
  }), Layer.provideMerge(Binder.layer({ waitMs: 10_000 }), Layer.fresh(KubeClient.layer))));
  return { env, restores, memory, inputs, roomIn, ...made };
}

/** The claims of alasio's token of the session `volumeId` of `env`, of no internet, as it hints. */
const hintClaims = (env: SessionsEnvironment, volumeId: string): TokenClaims => ({ key: sessionKey(volumeId), expires: Date.now() + 60_000, options: { environment: env.name, mode: "none" } });

/** Tells `promotes` that `chat`'s turn of `env` ran in `volumeId`. */
const hinted = async (promotes: Promotes, env: SessionsEnvironment, chat: string, volumeId: string): Promise<void> => {
  const answer = await Effect.runPromise(promotes.operate(hintClaims(env, volumeId), { method: "PUT", path: `/hints/${env.name}/${chat}`, query: new URLSearchParams(), body: new Uint8Array() }));
  assert.equal(answer.status, 204);
};

/** `key`'s Lease in `pool` once `done` holds of it, within ten seconds. */
const leaseOnce = async (pool: Pool, key: string, done: (holder: string | undefined | null) => boolean, what: string) => {
  for (const deadline = Date.now() + 10_000;; await new Promise((resolve) => setTimeout(resolve, 50))) {
    const lease = await run(readLease(pool, key));
    if (done(lease === null ? null : lease.spec?.holderIdentity)) return lease;
    assert.ok(Date.now() < deadline, what);
  }
};

/**
 * How long a promote a test awaits the outcome of may take to come out: a refusal's asking, or a promote's restore and a hold
 * a test shortens, with room. One that has not come out by then fails the test as still promoting, rather than holding it to
 * its own timeout.
 */
const OUTCOME_MS = 10_000;

/** How the promote of `chat` of `env` came out, forked as promoting forks it: `still promoting` where it has not within OUTCOME_MS. */
const outcome = (promotes: Promotes, env: SessionsEnvironment, chat: string): Promise<PromoteOutcome | "still promoting"> =>
  Effect.runPromise(Fiber.join(promoting(promotes, env, chat)).pipe(Effect.timeoutOrElse({ duration: OUTCOME_MS, orElse: () => Effect.succeed("still promoting" as const) })));

/** The promote of `chat` of `env`, forked: how it comes out, once it has. */
const promoting = (promotes: Promotes, env: SessionsEnvironment, chat: string): Fiber.Fiber<PromoteOutcome> => forking(promotes.promoted(env.name, chat));

test("a promote of a released session restores it, bound by no caller, held to its node's room; the turn's bind, as it comes or while the restore runs, joins it, never restoring again; and, claimed, it is held, the tier policy told it was not wasted", { timeout: TEST_MS }, async () => {
  const { env, restores, binder, sessions, promotes, inputs } = await promotesOf({ holdMs: 1_500 });
  const key = sessionKey("fs-promoted");
  await hinted(promotes, env, "1001", "fs-promoted");
  // Its restore held up, as one reading its snapshot is: the turn's bind, asked meanwhile, waits for it under its Lease.
  restores.gate = gate();
  const counted = await added(PROMOTES, async () => {
    const promoted = promoting(promotes, env, "1001");
    await leaseOnce(env.pool, key, (holder) => holder !== null, "the promote took no Lease");
    const placement = await Effect.runPromise(sessions.place(key, { environment: env.name, mode: "none" }));
    const turn = Effect.runPromise(Fiber.join(forking(binder.bind(env.pool, key, placement))));
    await new Promise((resolve) => setTimeout(resolve, 300));
    assert.deepEqual(restores.made, []);
    Effect.runSync(Deferred.succeed(restores.gate!, undefined));
    const bound = await turn;
    // Restored once, by the promote, on the nodes with room alone, as a promote's, which releases no frozen session for its room.
    assert.deepEqual(restores.made, [key]);
    assert.deepEqual(restores.onlyOn.map((nodes) => (nodes ? [...nodes] : null)), [null, ["node-a"], null]);
    assert.deepEqual(restores.promotePlaces, [false, true, false]);
    // Held for its turn, none frozen meanwhile, from its own bind's stamp for the promote's hold.
    assert.deepEqual(restores.heldTurns.map(([held]) => held), [key]);
    const heldAt = (restores.heldTurns[0]?.[1] ?? 0) - 1_500;
    const lease = await run(readLease(env.pool, key));
    assert.equal(lease?.spec?.holderIdentity, bound.pod);
    // Bound again as the turn's bayma is reached: the same pod, no restore; and claimed by the bind, before it was through, its
    // Lease stamped past the promote's own and no longer marked held by it.
    assert.deepEqual(await Effect.runPromise(binder.bind(env.pool, key, placement)), bound);
    assert.deepEqual(restores.made, [key]);
    const claimed = await run(readLease(env.pool, key));
    assert.ok((activeAt(claimed!) ?? 0) > heldAt, "the turn's bind did not claim it");
    assert.equal(claimed?.metadata?.annotations?.[PROMOTED_ANNOTATION], undefined);
    // The front stamps the binding active as the turn's bind is through: claimed, it is not released as its hold ends.
    await run(touchLease(env.pool, key, Date.now()));
    assert.equal(await Effect.runPromise(Fiber.join(promoted)), "bound");
    assert.deepEqual(restores.released, []);
    assert.equal((await run(readLease(env.pool, key)))?.spec?.holderIdentity, bound.pod);
  });
  assert.deepEqual(counted, { "alasio.gateway.promote.outcome=bound,alasio.gateway.promote.kind=session": 1 });
  assert.ok(inputs.wastedShareOf(env.namespace, "fs-promoted") < SEED_WASTED_SHARE);
});

test("a promote of a chat with no hint does nothing: no Lease taken, nothing restored, and the front answers it at once", { timeout: TEST_MS }, async () => {
  const { env, restores, promotes } = await promotesOf();
  const counted = await added(PROMOTES, async () => {
    assert.equal(await outcome(promotes, env, "2002"), "no-hint");
    // A hint of another environment's chat, or of another chat, hints nothing of this one.
    await hinted(promotes, env, "2003", "fs-other");
    assert.equal(await outcome(promotes, env, "2002"), "no-hint");
    assert.equal(await outcome(promotes, { ...env, name: "elsewhere" }, "2003"), "no-hint");
  });
  assert.deepEqual(counted, { "alasio.gateway.promote.outcome=no-hint,alasio.gateway.promote.kind=session": 3 });
  assert.deepEqual(restores.made, []);
  assert.equal(await run(readLease(env.pool, sessionKey("fs-other"))), null);
});

test("a hint is of a session of its own environment's chat alone, its body none or its conversation's gaps, which the tier policy is told, and a promote is asked with the intake's own token alone, answered at once", { timeout: TEST_MS }, async () => {
  const { env, promotes, inputs } = await promotesOf();
  const asked = (claims: TokenClaims, path: string, body = "") => Effect.runPromise(promotes.operate(claims, { method: "PUT", path, query: new URLSearchParams(), body: new TextEncoder().encode(body) }));
  assert.equal((await asked(hintClaims(env, "fs-a"), `/hints/${env.name}/1`, JSON.stringify({ gaps: [0, 100, 0, 0, 0, 0, 0, 0] }))).status, 204);
  assert.deepEqual(inputs.gapsOf(env.namespace, "fs-a"), seeded([0, 100, 0, 0, 0, 0, 0, 0]));
  for (const body of ["{}", "[]", JSON.stringify({ gaps: [1, 2] }), JSON.stringify({ gaps: [0, 0, 0, 0, 0, 0, 0, -1] }), "not json"]) {
    assert.equal((await asked(hintClaims(env, "fs-a"), `/hints/${env.name}/1`, body)).status, 400, body);
  }
  assert.equal((await asked(hintClaims(env, "fs-a"), `/hints/elsewhere/1`)).status, 403);
  assert.equal((await asked({ ...hintClaims(env, "fs-a"), key: "harness:telegram:1" }, `/hints/${env.name}/1`)).status, 400);
  assert.equal((await asked(hintClaims(env, "fs-a"), `/hints/${env.name}/not-a-chat`)).status, 400);
  const body = new TextEncoder().encode(JSON.stringify({ environment: env.name, chat: "3003" }));
  assert.equal((await Effect.runPromise(promotes.promote(`Bearer ${promoteToken(randomBytes(32))}`, body))).status, 401);
  assert.equal((await Effect.runPromise(promotes.promote(undefined, body))).status, 401);
  assert.equal((await Effect.runPromise(promotes.promote(`Bearer ${promoteToken(CALLER_KEY)}`, new TextEncoder().encode("{}")))).status, 400);
  assert.equal((await Effect.runPromise(promotes.promote(`Bearer ${promoteToken(CALLER_KEY)}`, body))).status, 202);
});

test("the front answers POST /promote by the promotes, at once, and passes no caller's token for it", { timeout: TEST_MS }, async () => {
  const { env, restores, sessions, promotes } = await promotesOf();
  await hinted(promotes, env, "3004", "fs-fronted");
  restores.gate = gate();
  const scope = Effect.runSync(Scope.make());
  scopes.push(scope);
  // Each promote the front is asked forked as the test's, so one that holds its answer, failing the test, is ended with it.
  const served = await Effect.runPromise(Effect.provide(
    serveBinder({ port: 0, host: "127.0.0.1", callerKey: CALLER_KEY, bindingKey: randomBytes(32), podPort: 1, poolOf: (key, options) => sessions.place(key, options), promote: (authorization, body) => Fiber.join(forking(promotes.promote(authorization, body))), stopping: { callsMs: 1_000, lingerMs: 0 } }).pipe(Scope.provide(scope)),
    Layer.provideMerge(Binder.layer({ waitMs: 10_000 }), Layer.fresh(KubeClient.layer)),
  ));
  const post = (authorization: string | null) =>
    fetch(`http://127.0.0.1:${served.port}/promote`, { method: "POST", headers: authorization ? { authorization } : {}, body: JSON.stringify({ environment: env.name, chat: "3004" }), signal: AbortSignal.timeout(OUTCOME_MS) });
  assert.equal((await post(null)).status, 401);
  // A caller's token of the session is no promote's.
  assert.equal((await post(`Bearer ${mintToken(CALLER_KEY, hintClaims(env, "fs-fronted"))}`)).status, 401);
  // Answered while its restore is held up still.
  assert.equal((await post(`Bearer ${promoteToken(CALLER_KEY)}`)).status, 202);
  await leaseOnce(env.pool, sessionKey("fs-fronted"), (holder) => holder !== null, "the promote took no Lease");
  assert.deepEqual(restores.made, []);
  Effect.runSync(Deferred.succeed(restores.gate, undefined));
  await leaseOnce(env.pool, sessionKey("fs-fronted"), (holder) => Boolean(holder), "the promoted session was not bound");
});

test("a promote runs one at a time of a session, and two restores at once of every node's: one more is refused, nothing restored for it", { timeout: TEST_MS }, async () => {
  const { env, restores, promotes } = await promotesOf();
  restores.gate = gate();
  for (const [chat, volumeId] of [["4001", "fs-one"], ["4002", "fs-two"], ["4003", "fs-three"], ["4004", "fs-one"]] as const) await hinted(promotes, env, chat, volumeId);
  const counted = await added(PROMOTES, async () => {
    const first = promoting(promotes, env, "4001");
    await leaseOnce(env.pool, sessionKey("fs-one"), (holder) => holder !== null, "the first promote took no Lease");
    // The same session, by another chat's hint, or its own chat's again: refused while the first runs.
    assert.equal(await outcome(promotes, env, "4004"), "refused-session");
    assert.equal(await outcome(promotes, env, "4001"), "refused-session");
    const second = promoting(promotes, env, "4002");
    await leaseOnce(env.pool, sessionKey("fs-two"), (holder) => holder !== null, "the second promote took no Lease");
    // A third session's, while two restores run.
    assert.equal(await outcome(promotes, env, "4003"), "refused-restores");
    assert.equal(await run(readLease(env.pool, sessionKey("fs-three"))), null);
    Effect.runSync(Deferred.succeed(restores.gate!, undefined));
    await leaseOnce(env.pool, sessionKey("fs-one"), (holder) => Boolean(holder), "the first promote bound nothing");
    await leaseOnce(env.pool, sessionKey("fs-two"), (holder) => Boolean(holder), "the second promote bound nothing");
    assert.deepEqual(restores.made.toSorted(), [sessionKey("fs-one"), sessionKey("fs-two")]);
    // Their restores through, held now: a third restores.
    restores.gate = null;
    const third = promoting(promotes, env, "4003");
    await leaseOnce(env.pool, sessionKey("fs-three"), (holder) => Boolean(holder), "the third promote bound nothing");
    await Effect.runPromise(Effect.forEach([first, second, third], Fiber.interrupt, { discard: true }));
  });
  assert.deepEqual(counted, { "alasio.gateway.promote.outcome=refused-session,alasio.gateway.promote.kind=session": 2, "alasio.gateway.promote.outcome=refused-restores,alasio.gateway.promote.kind=session": 1 });
});

test("a promote is refused on a node within its margin of kubelet's threshold, whose status alasio status says is no pressure still, and on one whose kubelet says it is under memory pressure, whatever is available", { timeout: TEST_MS }, async () => {
  const { env, memory, promotes } = await promotesOf();
  await hinted(promotes, env, "5001", "fs-margin");
  // At the threshold, less than the margin above it: refused, a promote stopping short of eviction; alasio status's verdict of
  // the same node, which judges it at the threshold itself, that it is not short.
  const within = NODE_MEMORY_SOFT_EVICTION_BYTES + PROMOTE_MEMORY_MARGIN_BYTES - 1;
  memory.available = within;
  assert.equal(await outcome(promotes, env, "5001"), "refused-pressure");
  assert.deepEqual(describeMemoryPressure([{ name: "node-a", pressure: false, availableBytes: within, evictsBelowBytes: NODE_MEMORY_SOFT_EVICTION_BYTES }], new Map()), []);
  // Plenty available, as its agent reads it, but its kubelet saying MemoryPressure: refused all the same.
  memory.available = 8 * GIB;
  const said = (pressure: "True" | "False") =>
    core().readNode({ name: "node-a" }).then((node) =>
      core().replaceNodeStatus({ name: "node-a", body: { ...node, status: { ...node.status, conditions: [...(node.status?.conditions ?? []).filter(({ type }) => type !== "MemoryPressure"), { type: "MemoryPressure", status: pressure, reason: "KubeletHasInsufficientMemory", message: "" }] } } })
    );
  await said("True");
  try {
    assert.equal(await outcome(promotes, env, "5001"), "refused-pressure");
  } finally {
    await said("False");
  }
});

test("a promote is refused, nothing bound, while its node's memory is under pressure, kubelet's soft threshold and a margin, and while its node has no room for a sandbox's request and another's to spare, beside what the promotes' restores under way take, as the pods of alasio's namespaces request it", { timeout: TEST_MS }, async () => {
  const { env, restores, memory, promotes, roomIn } = await promotesOf();
  await hinted(promotes, env, "5001", "fs-pressed");
  const key = sessionKey("fs-pressed");
  memory.available = NODE_MEMORY_SOFT_EVICTION_BYTES + PROMOTE_MEMORY_MARGIN_BYTES - 1;
  assert.equal(await outcome(promotes, env, "5001"), "refused-pressure");
  // The node's 4 GiB requested, less the 256 MiB counted for pods outside alasio's namespaces, but for less than a sandbox's request
  // and another's to spare, by pods of any of alasio's namespaces on it; those ended count nothing.
  memory.available = NODE_MEMORY_SOFT_EVICTION_BYTES + PROMOTE_MEMORY_MARGIN_BYTES;
  const other = await environment();
  roomIn.push(other.namespace);
  const pod = (name: string, request: string) =>
    run(Effect.flatMap(KubeClient, (kube) => kube.create({ apiVersion: "v1", kind: "Pod", metadata: { name, namespace: other.namespace }, spec: { nodeName: "node-a", containers: [{ name: "c", image: "i", resources: { requests: { memory: request } } }] } })));
  await pod("taking", `${4 * 1024 - 256 - 1023}Mi`);
  // Of a namespace not alasio's, its pods are none the gateway reads, counted within OTHER_PODS_REQUEST_BYTES.
  const unread = await environment();
  await run(Effect.flatMap(KubeClient, (kube) => kube.create({ apiVersion: "v1", kind: "Pod", metadata: { name: "unread", namespace: unread.namespace }, spec: { nodeName: "node-a", containers: [{ name: "c", image: "i", resources: { requests: { memory: "1Gi" } } }] } })));
  assert.equal(await run(Effect.flatMap(KubeClient, (kube) => requestRoomOn(kube, "node-a", [...roomIn]))), 4 * GIB - OTHER_PODS_REQUEST_BYTES - (4 * 1024 - 256 - 1023) * MIB);
  assert.equal(await outcome(promotes, env, "5001"), "refused-room");
  assert.equal(await run(readLease(env.pool, key)), null);
  assert.deepEqual(restores.made, []);
  await run(Effect.flatMap(KubeClient, (kube) => kube.patchPodStatus(other.namespace, "taking", { status: { phase: "Succeeded" } })));
  // Room for one restore, and a sandbox's request to spare beside it, but not for two: of two promotes at once, the second refused.
  await pod("leaving", `${4 * 1024 - 256 - 1300}Mi`);
  await hinted(promotes, env, "5002", "fs-pressed-too");
  restores.gate = gate();
  const promoted = promoting(promotes, env, "5001");
  await leaseOnce(env.pool, key, (holder) => holder !== null, "the promote took no Lease once the node had room");
  assert.equal(await outcome(promotes, env, "5002"), "refused-room");
  Effect.runSync(Deferred.succeed(restores.gate, undefined));
  await leaseOnce(env.pool, key, (holder) => Boolean(holder), "the promote bound nothing once the node had room");
  assert.deepEqual(restores.made, [key]);
  await Effect.runPromise(Fiber.interrupt(promoted));
});

test("a promote refused says why in the gateway's log, as its outcome is counted: of a chat with no hint; of a node under memory pressure, with what its agent says is available; of one without the room asked", { timeout: TEST_MS }, async () => {
  const { env, memory, promotes, roomIn } = await promotesOf();
  const logged: string[] = [];
  const said = (chat: string) =>
    Effect.runPromise(promotes.promoted(env.name, chat).pipe(Effect.provide(Logger.layer([Logger.make(({ message }) => void logged.push(Arr.ensure(message).join(" ")))]))));
  assert.equal(await said("7001"), "no-hint");
  assert.ok(logged.some((line) => line.startsWith(`the promote of chat 7001 of ${env.name}: no-hint, `)), logged.join("\n"));
  await hinted(promotes, env, "7001", "fs-said");
  memory.available = NODE_MEMORY_SOFT_EVICTION_BYTES + PROMOTE_MEMORY_MARGIN_BYTES - 1;
  assert.equal(await said("7001"), "refused-pressure");
  assert.ok(logged.some((line) => line.includes("refused-pressure, node-a is under memory pressure, or within its margin of it,") && line.includes(`${memory.available} bytes available`)), logged.join("\n"));
  memory.available = NODE_MEMORY_SOFT_EVICTION_BYTES + PROMOTE_MEMORY_MARGIN_BYTES;
  const other = await environment();
  roomIn.push(other.namespace);
  await run(Effect.flatMap(KubeClient, (kube) => kube.create({ apiVersion: "v1", kind: "Pod", metadata: { name: "taking", namespace: other.namespace }, spec: { nodeName: "node-a", containers: [{ name: "c", image: "i", resources: { requests: { memory: `${4 * 1024 - 256 - 64}Mi` } } }] } })));
  assert.equal(await said("7001"), "refused-room");
  assert.ok(logged.some((line) => /refused-room, node-a has \d+ bytes of room, \d+ asked$/u.test(line)), logged.join("\n"));
});

test("a promote is refused, nothing restored, while a bind of a pool of its environment's sessions, of either internet, waits for a pod, or a turn's bind of its session is under way", { timeout: TEST_MS }, async () => {
  const { env, restores, binder, sessions, promotes } = await promotesOf();
  await hinted(promotes, env, "9001", "fs-waited");
  // A bind of another session of each pool, waiting for a free pod, as there is none.
  for (const pool of [env.pool, { name: "sandboxes-full", namespace: env.namespace }]) {
    const waiting = forking(binder.bind(pool, sessionKey(`fs-waiting-${pool.name}`)));
    for (const deadline = Date.now() + 5_000; (await Effect.runPromise(binder.waiting(pool))) === 0; await new Promise((resolve) => setTimeout(resolve, 20))) assert.ok(Date.now() < deadline, "the bind never waited");
    assert.equal(await outcome(promotes, env, "9001"), "refused-waiting", pool.name);
    await Effect.runPromise(Fiber.interrupt(waiting));
  }
  // The session's own turn's bind under way, its restore held up: the promote leaves it to it.
  restores.gate = gate();
  const key = sessionKey("fs-waited");
  const placement = await Effect.runPromise(sessions.place(key, { environment: env.name, mode: "none" }));
  const turn = forking(binder.bind(env.pool, key, placement));
  await leaseOnce(env.pool, key, (holder) => holder !== null, "the turn's bind took no Lease");
  assert.equal(await outcome(promotes, env, "9001"), "refused-bound");
  Effect.runSync(Deferred.succeed(restores.gate, undefined));
  await Effect.runPromise(Fiber.join(turn));
  assert.deepEqual(restores.made, [key]);
});

test("a promote whose session a turn's request was stamped on before the promote's own bind came back, as a turn's bind joining it is, is claimed: held, never released at its hold's end, however the Lease read after its bind says it", { timeout: TEST_MS }, async () => {
  const { env, restores, promotes } = await promotesOf({ holdMs: 1_000 });
  const key = sessionKey("fs-claimed");
  await hinted(promotes, env, "9101", "fs-claimed");
  // Its pod made, held by the promote's bind, but not yet serving, as a restore's is until it is resumed.
  restores.unready = true;
  const counted = await added(PROMOTES, async () => {
    const promoted = promoting(promotes, env, "9101");
    const lease = await leaseOnce(env.pool, key, (holder) => Boolean(holder), "the promote's bind named no pod");
    // A turn's request, its bind joining the promote's, stamped by the front before the promote's bind is through.
    await new Promise((resolve) => setTimeout(resolve, 20));
    await run(touchLease(env.pool, key, Date.now()));
    await run(Effect.flatMap(KubeClient, (kube) => kube.patchPodStatus(env.namespace, lease?.spec?.holderIdentity ?? "", { status: { phase: "Running", podIP: "127.0.0.1", conditions: [{ type: "Ready", status: "True" }] } })));
    assert.equal(await Effect.runPromise(Fiber.join(promoted)), "bound");
  });
  assert.deepEqual(counted, { "alasio.gateway.promote.outcome=bound,alasio.gateway.promote.kind=session": 1 });
  assert.deepEqual(restores.released, []);
  assert.ok((await run(readLease(env.pool, key)))?.spec?.holderIdentity);
});

test("a promoted session no bind claims within its hold is released, saved as an idle one is, and counted wasted, the tier policy charged it; one with no snapshot is bound by none", { timeout: TEST_MS }, async () => {
  const { env, restores, promotes, inputs } = await promotesOf({ holdMs: 1_000 });
  const key = sessionKey("fs-wasted");
  await hinted(promotes, env, "6001", "fs-wasted");
  const saved: string[] = [];
  restores.save = Effect.sync(() => void saved.push(key));
  const counted = await added(PROMOTES, async () => {
    const promoted = promoting(promotes, env, "6001");
    const lease = await leaseOnce(env.pool, key, (holder) => Boolean(holder), "the promote bound nothing");
    const pod = lease?.spec?.holderIdentity ?? "";
    assert.equal(await Effect.runPromise(Fiber.join(promoted)), "wasted");
    assert.deepEqual([restores.released, saved], [[pod], [key]]);
    assert.ok(inputs.wastedShareOf(env.namespace, "fs-wasted") > SEED_WASTED_SHARE);
    await leaseOnce(env.pool, key, (holder) => holder === null, "the wasted promote's binding was not let go");
    // Of a session with no snapshot to restore: no free pod claimed, nothing bound.
    restores.snapshotted = false;
    await hinted(promotes, env, "6002", "fs-fresh");
    assert.equal(await outcome(promotes, env, "6002"), "unrestorable");
    assert.equal(await run(readLease(env.pool, sessionKey("fs-fresh"))), null);
  });
  assert.deepEqual(counted, { "alasio.gateway.promote.outcome=wasted,alasio.gateway.promote.kind=session": 1, "alasio.gateway.promote.outcome=unrestorable,alasio.gateway.promote.kind=session": 1 });
});

test("a promote racing a release of its session is refused, never restoring it while its save runs; one of a session bound already is refused too", { timeout: TEST_MS }, async () => {
  const { env, restores, binder, sessions, promotes } = await promotesOf();
  const key = sessionKey("fs-saving");
  await hinted(promotes, env, "7001", "fs-saving");
  const placement = await Effect.runPromise(sessions.place(key, { environment: env.name, mode: "none" }));
  const bound = await Effect.runPromise(binder.bind(env.pool, key, placement));
  assert.equal(restores.made.length, 1);
  assert.equal(await outcome(promotes, env, "7001"), "refused-bound");
  // Its release's save held up, its Lease marked releasing meanwhile.
  const saving = gate();
  const savingBegun = gate();
  const release = forking(binder.release(env.pool, key, { before: () => Effect.andThen(Deferred.succeed(savingBegun, undefined), Deferred.await(saving)) }, bound.pod));
  await Effect.runPromise(Deferred.await(savingBegun));
  try {
    const counted = await added(PROMOTES, async () => {
      assert.equal(await outcome(promotes, env, "7001"), "refused-releasing");
    });
    assert.deepEqual(counted, { "alasio.gateway.promote.outcome=refused-releasing,alasio.gateway.promote.kind=session": 1 });
    assert.equal(restores.made.length, 1);
  } finally {
    // Its save let through, however the promote came out.
    Effect.runSync(Deferred.succeed(saving, undefined));
  }
  assert.equal(await Effect.runPromise(Fiber.join(release)), "released");
  await leaseOnce(env.pool, key, (holder) => holder === null, "the release did not let the binding go");
  // Released, saved, it is promoted.
  const promoted = promoting(promotes, env, "7001");
  await leaseOnce(env.pool, key, (holder) => Boolean(holder), "the promote after the release bound nothing");
  assert.equal(restores.made.length, 2);
  await Effect.runPromise(Fiber.interrupt(promoted));
});

test("a promote that comes as a release of its session is through, its pod's end and its Lease's under way, waits for them, then restores it from what the release saved; one whose release does not end within its wait is refused, saying so", { timeout: TEST_MS }, async () => {
  const { env, restores, binder, sessions, promotes } = await promotesOf({ releaseWaitMs: 3_000 });
  const key = sessionKey("fs-ending");
  await hinted(promotes, env, "7101", "fs-ending");
  const placement = await Effect.runPromise(sessions.place(key, { environment: env.name, mode: "none" }));
  /** Its release through, saved, what comes after it held up until `ending` opens, as its pod's end and its agent's detach are. */
  const released = async () => {
    const bound = await Effect.runPromise(binder.bind(env.pool, key, placement));
    const ending = gate();
    assert.equal(await Effect.runPromise(binder.release(env.pool, key, { after: () => Deferred.await(ending) }, bound.pod)), "released");
    return { bound, ending };
  };
  const first = await released();
  assert.equal(restores.made.length, 1);
  const counted = await added(PROMOTES, async () => {
    const promoted = promoting(promotes, env, "7101");
    await new Promise((resolve) => setTimeout(resolve, 500));
    // Waiting, nothing restored while the release ends.
    assert.equal(restores.made.length, 1);
    Effect.runSync(Deferred.succeed(first.ending, undefined));
    const lease = await leaseOnce(env.pool, key, (holder) => Boolean(holder) && holder !== first.bound.pod, "the promote waiting out the release's end restored nothing");
    assert.equal(restores.made.length, 2);
    assert.notEqual(lease?.spec?.holderIdentity, first.bound.pod);
    await Effect.runPromise(Fiber.interrupt(promoted));
    // Released again, its end held up past the promote's wait: refused, as one whose save runs is.
    const bound = (await run(readLease(env.pool, key)))?.spec?.holderIdentity ?? "";
    const again = gate();
    assert.equal(await Effect.runPromise(binder.release(env.pool, key, { after: () => Deferred.await(again) }, bound)), "released");
    assert.equal(await outcome(promotes, env, "7101"), "refused-releasing");
    assert.equal(restores.made.length, 2);
    Effect.runSync(Deferred.succeed(again, undefined));
  });
  assert.deepEqual(counted, { "alasio.gateway.promote.outcome=refused-releasing,alasio.gateway.promote.kind=session": 1 });
});

test("a promote waiting for a release of its session to end holds none of the restores under way: with two waiting, another session's promote restores at once", { timeout: TEST_MS }, async () => {
  const { env, restores, binder, sessions, promotes } = await promotesOf({ releaseWaitMs: 8_000 });
  /** Its session bound, then released, what comes after its save held up until the gate it returns opens. */
  const releasedEnding = async (volumeId: string) => {
    const key = sessionKey(volumeId);
    const placement = await Effect.runPromise(sessions.place(key, { environment: env.name, mode: "none" }));
    const bound = await Effect.runPromise(binder.bind(env.pool, key, placement));
    const ending = gate();
    assert.equal(await Effect.runPromise(binder.release(env.pool, key, { after: () => Deferred.await(ending) }, bound.pod)), "released");
    return ending;
  };
  const endings = [await releasedEnding("fs-ending-one"), await releasedEnding("fs-ending-two")];
  for (const [chat, volumeId] of [["7301", "fs-ending-one"], ["7302", "fs-ending-two"], ["7303", "fs-restored-now"]] as const) await hinted(promotes, env, chat, volumeId);
  const waiting = [promoting(promotes, env, "7301"), promoting(promotes, env, "7302")];
  await new Promise((resolve) => setTimeout(resolve, 500));
  // Two promotes waiting, nothing restored for them: a third session's promote restores at once, refused nothing.
  const third = promoting(promotes, env, "7303");
  await leaseOnce(env.pool, sessionKey("fs-restored-now"), (holder) => Boolean(holder), "the third promote, two waiting, restored nothing");
  assert.deepEqual(restores.made.filter((key) => key === sessionKey("fs-restored-now")), [sessionKey("fs-restored-now")]);
  for (const ending of endings) Effect.runSync(Deferred.succeed(ending, undefined));
  await Effect.runPromise(Effect.forEach([...waiting, third], Fiber.interrupt, { discard: true }));
});

test("a promote refused as its session's own promote runs, or holds it for its turn, is said in the log once for each chat while it does, and counted each time; one of a session with nothing to restore says so", { timeout: TEST_MS }, async () => {
  const { env, restores, promotes } = await promotesOf();
  const logged: string[] = [];
  const said = (chat: string) =>
    Effect.runPromise(promotes.promoted(env.name, chat).pipe(Effect.provide(Logger.layer([Logger.make(({ message }) => void logged.push(Arr.ensure(message).join(" ")))]))));
  await hinted(promotes, env, "7201", "fs-held");
  await hinted(promotes, env, "7202", "fs-held");
  const counted = await added(PROMOTES, async () => {
    const held = promoting(promotes, env, "7201");
    await leaseOnce(env.pool, sessionKey("fs-held"), (holder) => Boolean(holder), "the promote bound nothing");
    for (const chat of ["7201", "7201", "7201", "7202", "7202"]) assert.equal(await said(chat), "refused-session");
    await Effect.runPromise(Fiber.interrupt(held));
    restores.snapshotted = false;
    await hinted(promotes, env, "7203", "fs-unsaved");
    assert.equal(await said("7203"), "unrestorable");
  });
  assert.deepEqual(counted, { "alasio.gateway.promote.outcome=refused-session,alasio.gateway.promote.kind=session": 5, "alasio.gateway.promote.outcome=unrestorable,alasio.gateway.promote.kind=session": 1 });
  const refusals = (chat: string) => logged.filter((line) => line.startsWith(`the promote of chat ${chat} of ${env.name}: refused-session, `)).length;
  assert.deepEqual([refusals("7201"), refusals("7202")], [1, 1], logged.join("\n"));
  assert.ok(logged.some((line) => line === `the promote of chat 7203 of ${env.name}: unrestorable, ${sessionKey("fs-unsaved")} has no snapshot to restore`), logged.join("\n"));
});

test("a promote of a session bound and frozen thaws it, as a bind of it does, its binding left as it is and nothing restored; one bound and running is refused", { timeout: TEST_MS }, async () => {
  const { env, restores, binder, sessions, promotes } = await promotesOf();
  const key = sessionKey("fs-frozen");
  await hinted(promotes, env, "8001", "fs-frozen");
  const placement = await Effect.runPromise(sessions.place(key, { environment: env.name, mode: "none" }));
  const bound = await Effect.runPromise(binder.bind(env.pool, key, placement));
  const lease = await run(readLease(env.pool, key));
  assert.ok(await run(markTier(lease!, "T1")));
  const counted = await added(PROMOTES, async () => {
    assert.equal(await outcome(promotes, env, "8001"), "thawed");
    assert.equal(await outcome(promotes, env, "8001"), "refused-bound");
  });
  assert.deepEqual(counted, { "alasio.gateway.promote.outcome=thawed,alasio.gateway.promote.kind=session": 1, "alasio.gateway.promote.outcome=refused-bound,alasio.gateway.promote.kind=session": 1 });
  assert.deepEqual([restores.thawed, restores.made.length], [[bound.pod, bound.pod], 1]);
  const after = await run(readLease(env.pool, key));
  assert.deepEqual([after?.spec?.holderIdentity, after?.metadata?.annotations?.[TIER_ANNOTATION]], [bound.pod, "T0"]);
  // Stamped active as it was thawed, and held for its turn, so it is not frozen again before its turn comes.
  const stamped = activeAt(after!) ?? 0;
  assert.ok(stamped > (activeAt(lease!) ?? 0), "the thawed session was not stamped active");
  assert.deepEqual(restores.heldTurns, [[key, stamped + 60_000]]);
});
