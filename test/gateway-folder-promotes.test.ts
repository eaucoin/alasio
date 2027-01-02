import assert from "node:assert/strict";
import { randomBytes } from "node:crypto";
import { once } from "node:events";
import { createServer } from "node:http";
import type { AddressInfo } from "node:net";
import { after, afterEach, before, test } from "node:test";

import { type V1Lease, type V1Pod } from "@kubernetes/client-node";
import { Array as Arr, Effect, Exit, Fiber, Layer, Logger, Scope } from "effect";

import { coreApi } from "./support/core-api.ts";
import { added } from "./support/metrics.ts";
import { Binder } from "../src/binder/binder.ts";
import { activeAt, PROMOTED_ANNOTATION, readLease, RELEASING_ANNOTATION, touchLease } from "../src/binder/bindings.ts";
import { BINDING_LABEL, KEY_ANNOTATION, keyHash, type Pool } from "../src/binder/names.ts";
import type { TokenClaims } from "../src/binder/tokens.ts";
import type { Environments, SessionsEnvironment } from "../src/gateway/environments.ts";
import { makeFolderHints } from "../src/gateway/folder-hints.ts";
import { makeFolders } from "../src/gateway/folders.ts";
import { FOLDER_HINT_LABEL, folderHintLease, folderKey, promoteToken } from "../src/gateway/names.ts";
import { makePromotes, type PromoteOutcome, PROMOTES, type Promotes } from "../src/gateway/promotes.ts";
import type { Sessions } from "../src/gateway/sessions.ts";
import { KubeClient } from "../src/kube/client.ts";
import type { NodeAgents } from "../src/sandbox/node-agents.ts";
import { sessionKey } from "../src/sandbox/names.ts";
import { startKubeApiServer } from "./support/kube-apiserver.ts";
import { eventually } from "./support/wait.ts";

// The gateway's promotes of folder instances (../src/gateway/promotes.ts) on a real API server: each instance's pod made by
// the gateway's folder instances (../src/gateway/folders.ts), run as a kubelet would run it, at the loopback's address, where a
// stand-in for bayma answers /status; and the chats' folder hints kept in Leases of the folder namespace, as a gateway started
// again reads them (../src/gateway/folder-hints.ts).

const run = <A, E>(effect: Effect.Effect<A, E, KubeClient>): Promise<A> => Effect.runPromise(Effect.provide(effect, Layer.fresh(KubeClient.layer)));
const withKube = <A, E>(use: (kube: KubeClient["Service"]) => Effect.Effect<A, E>): Promise<A> => run(Effect.flatMap(KubeClient, use));

const GIB = 1024 ** 3;
const MIB = 1024 ** 2;
const CALLER_KEY = randomBytes(32);
const BINDING_KEY = randomBytes(32);
const TEST_MS = 60_000;
/** How long a promote a test awaits may take to come out. */
const OUTCOME_MS = 15_000;

/** A folder instance's bayma, as the folder template runs it, requesting 1 GiB. */
const TEMPLATE = {
  metadata: { labels: { "app.kubernetes.io/component": "folder-bayma" } },
  spec: {
    containers: [{ name: "bayma", image: "bayma", args: ["mcp-http"], resources: { requests: { memory: "1Gi" } } }],
    volumes: [{ name: "home", hostPath: { path: "/home/operator" } }],
  },
};

/** The stand-in of each folder instance's bayma: idle, running no exec, unless a test says one runs. */
const stand = { execsRunning: 0, port: 0 };
/** The folder namespaces whose pods the test's kubelet runs. */
const kubeletOf: string[] = [];

/** What the tests' end stops. */
const ends: (() => void)[] = [];
after(() => ends.forEach((end) => end()));

before(async () => {
  process.env["KUBECONFIG"] = (await startKubeApiServer()).kubeconfig;
  await coreApi().createNode({ body: { apiVersion: "v1", kind: "Node", metadata: { name: "node-a" } } });
  const node = await coreApi().readNode({ name: "node-a" });
  await coreApi().replaceNodeStatus({ name: "node-a", body: { ...node, status: { allocatable: { memory: "8Gi" }, capacity: { memory: "8Gi" }, conditions: [{ type: "Ready", status: "True", reason: "KubeletReady", message: "" }] } } });
  const server = createServer((_incoming, outgoing) => void outgoing.writeHead(200, { "content-type": "application/json" }).end(JSON.stringify({ execsRunning: stand.execsRunning, execsQueued: 0, idleSinceMs: stand.execsRunning > 0 ? null : Date.now() })));
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  server.unref();
  stand.port = (server.address() as AddressInfo).port;
  // A kubelet: each folder instance's pod run on node-a, at the loopback's address, its bayma serving.
  const kubelet = setInterval(() => {
    for (const namespace of kubeletOf) {
      void withKube((kube) =>
        Effect.gen(function*() {
          for (const pod of (yield* kube.list("v1", "Pod", namespace, "")) as V1Pod[]) {
            if (pod.status?.podIP || pod.metadata?.deletionTimestamp) continue;
            yield* kube.patchPodStatus(namespace, pod.metadata?.name ?? "", {
              status: { phase: "Running", podIP: "127.0.0.1", podIPs: [{ ip: "127.0.0.1" }], conditions: [{ type: "Ready", status: "True" }], containerStatuses: [{ name: "bayma", image: "bayma", imageID: "", ready: true, restartCount: 0, containerID: "containerd://c-0", state: { running: {} } }] },
            });
          }
        }).pipe(Effect.ignore)
      );
    }
  }, 50);
  // Stopped before the API server it asks is.
  ends.push(() => clearInterval(kubelet));
});

/** The scopes the running test opened and what it forked, closed and interrupted as it ends. */
const scopes: Scope.Closeable[] = [];
const forked: Fiber.Fiber<unknown, unknown>[] = [];
afterEach(async () => {
  stand.execsRunning = 0;
  await Effect.runPromise(Effect.forEach(forked.splice(0), Fiber.interrupt, { discard: true }));
  await Effect.runPromise(Effect.forEach(scopes.splice(0), (scope) => Scope.close(scope, Exit.void), { discard: true }));
});

let namespaces = 0;

/** A main environment of the test's own, its sessions' namespace and pool, and its folder namespace, which the test's kubelet runs. */
async function environment(): Promise<SessionsEnvironment & { readonly pool: Pool; readonly folders: string }> {
  namespaces += 1;
  const [namespace, folders] = [`folder-promotes-${namespaces}`, `folder-instances-${namespaces}`];
  for (const name of [namespace, folders]) await withKube((kube) => kube.create({ apiVersion: "v1", kind: "Namespace", metadata: { name } }));
  kubeletOf.push(folders);
  return { name: `main-${namespaces}`, namespace, parent: null, pool: { name: "sandboxes-none", namespace }, folders };
}

const found = (env: SessionsEnvironment): Environments => ({
  current: Effect.succeed([env]),
  named: (name) => Effect.succeed(name === env.name ? env : null),
  ofNamespace: (namespace) => Effect.succeed(namespace === env.namespace ? env : null),
});

/** Node agents that say node-a has 8 GiB available. */
const agents = { releaseNodes: Effect.succeed({ nodes: ["node-a"], others: [], unready: [], unseen: 0 }), availableMemory: () => Effect.succeed(8 * GIB) } as unknown as NodeAgents;

/** The sessions of `env`, of which no promote here restores any: its pools alone. */
const sessionsOf = (env: { readonly pool: Pool }): Pick<Sessions, "place" | "releaseUnclaimed" | "promoting" | "holdTurn" | "pools"> => ({
  place: () => Effect.die("no session is promoted here"),
  releaseUnclaimed: () => Effect.die("no session is promoted here"),
  promoting: (_pool, _key, effect) => effect,
  holdTurn: () => Effect.void,
  pools: Effect.succeed([env.pool]),
});

/**
 * A gateway of `env`'s, as it starts: its folder instances, its chats' folder hints, as recorded in the folder namespace, and
 * its promotes of both, held `holdMs`.
 */
async function gatewayOf(env: Awaited<ReturnType<typeof environment>>, { holdMs = 60_000 } = {}) {
  return Effect.runPromise(Effect.provide(Effect.gen(function*() {
    const binder = yield* Binder;
    const scope = yield* Scope.make();
    scopes.push(scope);
    const hints = yield* makeFolderHints(env.folders);
    const folders = yield* makeFolders({ namespace: env.folders, template: TEMPLATE, stateRoot: "/home/operator/.alasio/bayma", releaseAfterMs: 600_000, main: env.name, podPort: stand.port, bindingKey: BINDING_KEY, idlePollMs: 50, startMs: 10_000, pullMs: 3_000 }, binder).pipe(Scope.provide(scope));
    const promotes = yield* makePromotes({
      environments: found(env),
      sessions: sessionsOf(env),
      binder,
      agents,
      token: promoteToken(CALLER_KEY),
      requestBytes: () => 512 * MIB,
      holdMs,
      roomNamespaces: Effect.succeed([env.namespace, env.folders]),
      folders: { main: env.name, instances: folders, hints },
    }).pipe(Scope.provide(scope));
    return { binder, folders, hints, promotes, pool: folders.pool };
  }), Layer.provideMerge(Binder.layer({ waitMs: 10_000 }), Layer.fresh(KubeClient.layer))));
}

/** The claims of alasio's token of `key`, of `env`'s, as a turn of its folder instance tells it. */
const claimsOf = (env: SessionsEnvironment, key: string): TokenClaims => ({ key, expires: Date.now() + 60_000, options: { environment: env.name } });

/** Tells `promotes` that `chat`'s turn of `environment` ran in `key`: what it answered. */
const told = (promotes: Promotes, env: SessionsEnvironment, chat: string, key: string, environment = env.name) =>
  Effect.runPromise(promotes.operate(claimsOf(env, key), { method: "PUT", path: `/hints/${environment}/${chat}`, query: new URLSearchParams(), body: new Uint8Array() })).then(({ status }) => status);

/** How the promote of `chat` came out, `still promoting` where it has not within OUTCOME_MS, what it logged pushed onto `logged`. */
const outcome = (promotes: Promotes, env: SessionsEnvironment, chat: string, logged: string[] = []): Promise<PromoteOutcome | "still promoting"> =>
  Effect.runPromise(Fiber.join(promoting(promotes, env, chat, logged)).pipe(Effect.timeoutOrElse({ duration: OUTCOME_MS, orElse: () => Effect.succeed("still promoting" as const) })));

/** The promote of `chat`, forked, what it logs pushed onto `logged`. */
const promoting = (promotes: Promotes, env: SessionsEnvironment, chat: string, logged: string[] = []): Fiber.Fiber<PromoteOutcome> => {
  const fiber = Effect.runFork(promotes.promoted(env.name, chat).pipe(Effect.provide(Logger.layer([Logger.make(({ message }) => void logged.push(Arr.ensure(message).join(" ")))]))));
  forked.push(fiber);
  return fiber;
};

/** `key`'s Lease in `pool` once `done` holds of its holder, within ten seconds. */
const leaseOnce = async (pool: Pool, key: string, done: (holder: string | undefined | null) => boolean, what: string) => {
  for (const deadline = Date.now() + 10_000;; await new Promise((resolve) => setTimeout(resolve, 50))) {
    const lease = await run(readLease(pool, key));
    if (done(lease === null ? null : lease.spec?.holderIdentity)) return lease;
    assert.ok(Date.now() < deadline, what);
  }
};

/** The pods of the folder instance `key`, in `namespace`, not being deleted. */
const podsOf = async (namespace: string, key: string) =>
  ((await withKube((kube) => kube.list("v1", "Pod", namespace, `${BINDING_LABEL}=${keyHash(key)}`))) as V1Pod[]).filter((pod) => !pod.metadata?.deletionTimestamp).map((pod) => pod.metadata?.name ?? "");

/** The folder hints recorded in `namespace`, by their keys. */
const recorded = async (namespace: string) =>
  ((await withKube((kube) => kube.list("coordination.k8s.io/v1", "Lease", namespace, `${FOLDER_HINT_LABEL}=true`))) as V1Lease[]).map((lease) => lease.metadata?.annotations?.[KEY_ANNOTATION] ?? "").toSorted();

/** Binds `key` as a turn's bind does, through `gateway`'s folder instances. */
const turnBind = async (gateway: Awaited<ReturnType<typeof gatewayOf>>, env: SessionsEnvironment, key: string) => {
  const placement = await Effect.runPromise(gateway.folders.place(key, { environment: env.name }));
  return Effect.runPromise(gateway.binder.bind(placement.pool, key, placement));
};

test("a promote of a folder chat's released instance makes its pod, bound by no caller, as its turn's bind would; the turn's bind joins it, one pod made; and, claimed, it is held, counted bound, of a folder", { timeout: TEST_MS }, async () => {
  const env = await environment();
  const gateway = await gatewayOf(env, { holdMs: 1_500 });
  const key = folderKey("claude", "telegram:8001");
  assert.equal(await told(gateway.promotes, env, "8001", key), 204);
  const counted = await added(PROMOTES, async () => {
    const promoted = promoting(gateway.promotes, env, "8001");
    await leaseOnce(gateway.pool, key, (holder) => Boolean(holder), "the promote bound nothing");
    // Marked held by its promote once its bind is through.
    await eventually("its Lease marked held by its promote", async () => (await run(readLease(gateway.pool, key)))?.metadata?.annotations?.[PROMOTED_ANNOTATION]);
    const lease = await run(readLease(gateway.pool, key));
    // The turn's bind: the same pod, none made again, and the promote's hold claimed.
    const bound = await turnBind(gateway, env, key);
    assert.equal(bound.pod, lease?.spec?.holderIdentity);
    assert.deepEqual(await podsOf(env.folders, key), [bound.pod]);
    await run(touchLease(gateway.pool, key, Date.now()));
    assert.equal(await Effect.runPromise(Fiber.join(promoted)), "bound");
  });
  assert.deepEqual(counted, { "alasio.gateway.promote.outcome=bound,alasio.gateway.promote.kind=folder": 1 });
  assert.equal((await run(readLease(gateway.pool, key)))?.spec?.holderIdentity, (await podsOf(env.folders, key))[0]);
});

test("a promote of a folder instance bound already stamps it active, so its idle release does not come between the message and its turn: kept, counted, said nowhere; one no bind claims within its hold is released, its pod gone, counted wasted", { timeout: TEST_MS }, async () => {
  const env = await environment();
  const gateway = await gatewayOf(env, { holdMs: 1_000 });
  const [bound, wasted] = [folderKey("codex", "telegram:8101"), folderKey("claude", "telegram:8102")];
  await told(gateway.promotes, env, "8101", bound);
  await told(gateway.promotes, env, "8102", wasted);
  await turnBind(gateway, env, bound);
  const before = activeAt((await run(readLease(gateway.pool, bound)))!) ?? 0;
  const logged: string[] = [];
  const counted = await added(PROMOTES, async () => {
    await new Promise((resolve) => setTimeout(resolve, 20));
    assert.equal(await outcome(gateway.promotes, env, "8101", logged), "kept");
    assert.ok((activeAt((await run(readLease(gateway.pool, bound)))!) ?? 0) > before, "the bound instance was not stamped active");
    assert.ok(!logged.some((line) => line.includes("8101")), logged.join("\n"));
    // Promoted, then claimed by none: released as its hold ends, its pod gone, its REPL sessions dumped as it stops.
    assert.equal(await outcome(gateway.promotes, env, "8102", logged), "wasted");
    await leaseOnce(gateway.pool, wasted, (holder) => holder === null, "the wasted promote's binding was not let go");
    assert.deepEqual(await podsOf(env.folders, wasted), []);
  });
  assert.deepEqual(counted, { "alasio.gateway.promote.outcome=kept,alasio.gateway.promote.kind=folder": 1, "alasio.gateway.promote.outcome=wasted,alasio.gateway.promote.kind=folder": 1 });
  assert.ok(logged.includes(`released ${wasted}, promoted 1 s ago, which no bind claimed`), logged.join("\n"));
});

test("a promoted folder instance whose bayma runs an exec as its hold ends is kept, as a turn's is", { timeout: TEST_MS }, async () => {
  const env = await environment();
  const gateway = await gatewayOf(env, { holdMs: 1_000 });
  const key = folderKey("claude", "telegram:8151");
  await told(gateway.promotes, env, "8151", key);
  const promoted = promoting(gateway.promotes, env, "8151");
  await leaseOnce(gateway.pool, key, (holder) => Boolean(holder), "the promote bound nothing");
  stand.execsRunning = 1;
  assert.equal(await Effect.runPromise(Fiber.join(promoted)), "bound");
  assert.equal((await podsOf(env.folders, key)).length, 1);
});

test("as the gateway starts again, a folder chat's instance released and its binding's Lease gone, the chat's first message promotes it by the hint recorded, never saying no-hint", { timeout: TEST_MS }, async () => {
  const env = await environment();
  const key = folderKey("claude", "telegram:8201");
  // The gateway before: the chat's turn told, its instance bound, then released, as an upgrade lets it go.
  const before = await gatewayOf(env);
  assert.equal(await told(before.promotes, env, "8201", key), 204);
  await turnBind(before, env, key);
  const placement = await Effect.runPromise(before.folders.place(key, { environment: env.name }));
  assert.equal(await Effect.runPromise(before.binder.release(before.pool, key, placement.release)), "released");
  assert.equal(await run(readLease(before.pool, key)), null);
  // The gateway started again, knowing nothing in memory: the chat's message promotes the instance its last turn ran in.
  const after = await gatewayOf(env, { holdMs: 60_000 });
  const logged: string[] = [];
  const counted = await added(PROMOTES, async () => {
    const promoted = promoting(after.promotes, env, "8201", logged);
    await leaseOnce(after.pool, key, (holder) => Boolean(holder), "the instance was not promoted from its recorded hint");
    assert.equal((await podsOf(env.folders, key)).length, 1);
    // Said once its instance serves, which its binding's Lease, held before, does not wait for.
    for (const deadline = Date.now() + 10_000; Date.now() < deadline && !logged.some((line) => line.startsWith(`promoted ${key}`)); await new Promise((resolve) => setTimeout(resolve, 20)));
    await Effect.runPromise(Fiber.interrupt(promoted));
  });
  assert.deepEqual(counted, {});
  assert.ok(!logged.some((line) => line.includes("no-hint")), logged.join("\n"));
  assert.ok(logged.includes(`promoted ${key}, of chat 8201 of ${env.name}, into ${(await podsOf(env.folders, key))[0]}`), logged.join("\n"));
  // A chat no turn of which ran in a folder instance says no-hint, as before.
  assert.equal(await outcome(after.promotes, env, "8299"), "no-hint");
});

test("of a chat's folder instances, the one its last turn ran in is recalled, of two harnesses the one told later; its caller's release of one keeps it, as its chat works in its folder still; a session's turn of the chat forgets them", { timeout: TEST_MS }, async () => {
  const env = await environment();
  const gateway = await gatewayOf(env);
  const [claude, codex] = [folderKey("claude", "telegram:8301"), folderKey("codex", "telegram:8301")];
  const recall = async () => {
    const fresh = await gatewayOf(env);
    return Effect.runPromise(fresh.hints.recalled("8301"));
  };
  await told(gateway.promotes, env, "8301", claude);
  await new Promise((resolve) => setTimeout(resolve, 5));
  await told(gateway.promotes, env, "8301", codex);
  assert.equal(await recall(), codex);
  await new Promise((resolve) => setTimeout(resolve, 5));
  await told(gateway.promotes, env, "8301", claude);
  assert.equal(await recall(), claude);
  assert.deepEqual(await recorded(env.folders), [claude, codex]);
  // Its caller's release of the claude one, as alasio folder restart and an upgrade ask: kept, and recalled still.
  const placement = await Effect.runPromise(gateway.folders.place(claude, { environment: env.name }));
  await Effect.runPromise(placement.reset ?? Effect.void);
  assert.deepEqual(await recorded(env.folders), [claude, codex]);
  assert.equal(await recall(), claude);
  // A turn of the chat in a session: its folder instances forgotten, so none is promoted for it.
  const session = await Effect.runPromise(gateway.promotes.operate({ key: sessionKey("fs-8301"), expires: Date.now() + 60_000, options: { environment: env.name, mode: "none" } }, { method: "PUT", path: `/hints/${env.name}/8301`, query: new URLSearchParams(), body: new Uint8Array() }));
  assert.equal(session.status, 204);
  assert.deepEqual(await recorded(env.folders), []);
  assert.equal(await recall(), null);
});

test("a folder instance's hint is main's alone, and of its own chat's, recorded once while the chat's instance stays the same", { timeout: TEST_MS }, async () => {
  const env = await environment();
  const gateway = await gatewayOf(env);
  const key = folderKey("claude", "telegram:8401");
  // Another environment's, as a branch's chat would tell one: refused, as a branch has no folder instances.
  const branch = { ...env, name: "branch-1" };
  const branched = await Effect.runPromise(gateway.promotes.operate({ key, expires: Date.now() + 60_000, options: { environment: branch.name } }, { method: "PUT", path: `/hints/${branch.name}/8401`, query: new URLSearchParams(), body: new Uint8Array() }));
  assert.equal(branched.status, 403);
  // Another chat's instance.
  assert.equal(await told(gateway.promotes, env, "8402", key), 400);
  assert.deepEqual(await recorded(env.folders), []);
  // Recorded once: a second turn of the same instance writes nothing.
  assert.equal(await told(gateway.promotes, env, "8401", key), 204);
  const version = ((await withKube((kube) => kube.read("coordination.k8s.io/v1", "Lease", env.folders, folderHintLease(key)))) as V1Lease | null)?.metadata?.resourceVersion;
  assert.ok(version);
  assert.equal(await told(gateway.promotes, env, "8401", key), 204);
  assert.equal(((await withKube((kube) => kube.read("coordination.k8s.io/v1", "Lease", env.folders, folderHintLease(key)))) as V1Lease | null)?.metadata?.resourceVersion, version);
});

test("a promote of a folder instance whose binds failed one after another is refused, said once while it is held, and one of an instance being released is refused", { timeout: TEST_MS }, async () => {
  const env = await environment();
  const gateway = await gatewayOf(env);
  const key = folderKey("claude", "telegram:8501");
  await told(gateway.promotes, env, "8501", key);
  const placement = await Effect.runPromise(gateway.folders.place(key, { environment: env.name }));
  for (let failures = 0; failures < 3; failures += 1) await Effect.runPromise(placement.settled?.("its pod is pending") ?? Effect.void);
  const logged: string[] = [];
  const counted = await added(PROMOTES, async () => {
    assert.equal(await outcome(gateway.promotes, env, "8501", logged), "refused-held");
    assert.equal(await outcome(gateway.promotes, env, "8501", logged), "refused-held");
  });
  assert.deepEqual(counted, { "alasio.gateway.promote.outcome=refused-held,alasio.gateway.promote.kind=folder": 2 });
  assert.equal(logged.filter((line) => line.startsWith(`the promote of chat 8501 of ${env.name}: refused-held, `)).length, 1, logged.join("\n"));
  assert.deepEqual(await podsOf(env.folders, key), []);
  // Being released: left to the release, as the turn's own bind waits for it.
  const other = folderKey("codex", "telegram:8502");
  await told(gateway.promotes, env, "8502", other);
  await turnBind(gateway, env, other);
  const lease = await run(readLease(gateway.pool, other));
  await withKube((kube) => kube.patch("coordination.k8s.io/v1", "Lease", env.folders, lease?.metadata?.name ?? "", { metadata: { annotations: { [RELEASING_ANNOTATION]: String(Date.now()) } } }));
  assert.equal(await outcome(gateway.promotes, env, "8502"), "refused-releasing");
});
