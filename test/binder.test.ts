import assert from "node:assert/strict";
import { createServer, isIP } from "node:net";
import { before, test } from "node:test";

import type { KubernetesObject, V1Pod } from "@kubernetes/client-node";
import { Array as Arr, Deferred, Effect, Fiber, Layer, Logger } from "effect";

import { added } from "./support/metrics.ts";
import { childrenOf, ended, endedLater, endedSpan } from "./support/spans.ts";
import { BIND_DURATION, BindStepFailed, BindTimeout, Binder, type BinderOptions } from "../src/binder/binder.ts";
import { ACTIVE_ANNOTATION, type BindingLease, boundPod, claim, FROZEN_BY_ANNOTATION, markReleasing, markTier, readLease, reconcile, RELEASING_ANNOTATION, releaseLease, renewLease, takeLease, TIER_ANNOTATION, touchLease } from "../src/binder/bindings.ts";
import { BINDING_LABEL, boundLabels, FREE_LABEL, freeLabels, KEY_ANNOTATION, keyHash, leaseName, type Pool, POOL_LABEL, SERVING_CONDITION } from "../src/binder/names.ts";
import { KubeClient } from "../src/kube/client.ts";
import { TracingLayer } from "../src/telemetry/index.ts";
import { startKubeApiServer } from "./support/kube-apiserver.ts";
import { heldPort } from "./support/ports.ts";
import { eventually } from "./support/wait.ts";

// Bindings on a real API server, as the races between binders are its to decide: each
// binder a client of its own, with connections of its own.

/** A binder's client of the API server: its own, as each replica's is. */
const binder = (): Layer.Layer<KubeClient> => Layer.fresh(KubeClient.layer);

/** `use` of the client. */
const withKube = <A, E>(use: (kube: KubeClient["Service"]) => Effect.Effect<A, E>): Effect.Effect<A, E, KubeClient> => Effect.flatMap(KubeClient, use);

const run = <A, E>(layer: Layer.Layer<KubeClient>, effect: Effect.Effect<A, E, KubeClient>): Promise<A> => Effect.runPromise(Effect.provide(effect, layer));

let namespaces = 0;

/** A namespace of the test's own, holding a pool. */
async function pool(): Promise<Pool> {
  const name = `pool-${(namespaces += 1)}`;
  await run(binder(), withKube((kube) => kube.create({ apiVersion: "v1", kind: "Namespace", metadata: { name } })));
  return { name: "sandboxes", namespace: name };
}

/** Reports the pod `name` of `of` serving ready, at an address of its own, as kubelet would. */
let addresses = 0;
const serve = (client: KubeClient["Service"], of: Pool, name: string) =>
  client.patchPodStatus(of.namespace, name, { status: { phase: "Running", podIP: `10.42.0.${(addresses += 1) % 250}`, conditions: [{ type: "Ready", status: "True" }] } });

/** `count` free pods of `of`, serving ready, named from `first` on. */
async function freePods(of: Pool, count: number, first = 0): Promise<string[]> {
  const kube = binder();
  return Promise.all(Array.from({ length: count }, (_, n) =>
    run(kube, Effect.gen(function*() {
      const client = yield* KubeClient;
      const name = `free-${first + n}`;
      yield* client.create<V1Pod>({ apiVersion: "v1", kind: "Pod", metadata: { name, namespace: of.namespace, labels: { ...freeLabels(of) } }, spec: { containers: [{ name: "bayma", image: "agent" }] } });
      yield* serve(client, of, name);
      return name;
    }))
  ));
}

before(async () => {
  process.env["KUBECONFIG"] = (await startKubeApiServer()).kubeconfig;
});

test("of binders taking one key's Lease at once, one alone takes it, every time", async () => {
  const of = await pool();
  const binders = [binder(), binder(), binder(), binder()];
  const keys = Array.from({ length: 50 }, (_, n) => `sessionfs:workspace-${n}`);
  const taken = await Promise.all(keys.map((key) => Promise.all(binders.map((layer, n) => run(layer, takeLease(of, key, `binder-${n}`))))));
  assert.deepEqual(taken.map((each) => each.filter(({ taken }) => taken).length), keys.map(() => 1));
  // Those it was not taken for see it as the one that took it made it.
  for (const each of taken) {
    const [made] = each.filter(({ taken }) => taken);
    assert.ok(each.every(({ lease }) => lease.metadata?.annotations?.["alasio.dev/binder"] === made?.lease.metadata?.annotations?.["alasio.dev/binder"]));
  }
  const lease = await run(binder(), readLease(of, keys[0]!));
  assert.deepEqual([lease?.metadata?.name, lease?.metadata?.annotations?.[KEY_ANNOTATION], lease?.metadata?.labels?.[BINDING_LABEL]], [leaseName(keys[0]!), keys[0], keyHash(keys[0]!)]);
});

test("taking the Lease of a key bound already reads it and writes nothing, as a frozen session's bind does as a request thaws it", async () => {
  const of = await pool();
  await freePods(of, 1);
  const key = "sessionfs:read-first";
  const { pod } = await bindIn(binderOf({ waitMs: 2_000 }), (each) => each.bind(of, key));
  // A client of its own, its writes counted.
  let writes = 0;
  const counting = Layer.effect(KubeClient, Effect.map(KubeClient, (kube) => ({
    ...kube,
    create: <T extends KubernetesObject>(object: T) => Effect.suspend(() => ((writes += 1), kube.create(object))),
    replace: <T extends KubernetesObject>(object: T) => Effect.suspend(() => ((writes += 1), kube.replace(object))),
  }))).pipe(Layer.provide(binder()));
  const taken = await run(counting, takeLease(of, key, "another-binder"));
  assert.deepEqual([taken.taken, taken.lease.spec?.holderIdentity, writes], [false, pod, 0]);
});

test("a binding under way is taken over once it goes unrenewed for its timeout, and one holding a pod never is", async () => {
  const of = await pool();
  const kube = binder();
  const lease = (key: string, renewed: string, holder?: string): BindingLease => ({
    apiVersion: "coordination.k8s.io/v1",
    kind: "Lease",
    metadata: { name: leaseName(key), namespace: of.namespace, annotations: { [KEY_ANNOTATION]: key, "alasio.dev/binder": "gone" } },
    spec: { renewTime: renewed, leaseDurationSeconds: 60, ...(holder ? { holderIdentity: holder } : {}) },
  });
  const old = `${new Date(Date.now() - 61_000).toISOString().slice(0, -1)}000Z`;
  await run(kube, withKube((client) => Effect.all([
    client.create(lease("stale", old)),
    client.create(lease("recent", `${new Date().toISOString().slice(0, -1)}000Z`)),
    client.create(lease("bound", old, "pool-pod")),
  ])));
  const [stale, recent, bound] = await Promise.all(["stale", "recent", "bound"].map((key) => run(kube, takeLease(of, key, "binder-new"))));
  assert.deepEqual([stale?.taken, recent?.taken, bound?.taken], [true, false, false]);
  assert.equal(stale?.lease.metadata?.annotations?.["alasio.dev/binder"], "binder-new");
});

test("a Lease let go as it was read is kept where another binder changed it since", async () => {
  const of = await pool();
  const kube = binder();
  const { lease } = await run(kube, takeLease(of, "sessionfs:workspace", "binder"));
  const renewed = await run(kube, renewLease(lease));
  assert.ok(renewed);
  await assert.rejects(run(kube, releaseLease(lease)), (error: unknown) => error instanceof Error && "status" in error && error.status === 409);
  assert.ok(await run(kube, readLease(of, "sessionfs:workspace")));
  await run(kube, releaseLease(renewed));
  assert.equal(await run(kube, readLease(of, "sessionfs:workspace")), null);
});

test("of binders claiming a pool's free pods at once, each pod is claimed once, out of its Deployment's selector, and those left over claim none", async () => {
  const of = await pool();
  const pods = await freePods(of, 10);
  const binders = [binder(), binder(), binder()];
  const keys = Array.from({ length: 30 }, (_, n) => `sessionfs:workspace-${n}`);
  const claimed = await Promise.all(keys.map((key, n) => run(binders[n % binders.length]!, claim(of, key))));
  const won = claimed.flatMap((pod, n) => (pod ? [[pod.metadata?.name, keys[n]!] as const] : []));
  assert.equal(won.length, pods.length);
  assert.equal(new Set(won.map(([pod]) => pod)).size, pods.length);
  const held = await run(binder(), withKube((client) => client.list("v1", "Pod", of.namespace, ""))) as V1Pod[];
  for (const [name, key] of won) {
    const pod = held.find(({ metadata }) => metadata?.name === name);
    assert.deepEqual(
      [pod?.metadata?.labels?.[FREE_LABEL], pod?.metadata?.labels?.[POOL_LABEL], pod?.metadata?.labels?.[BINDING_LABEL], pod?.metadata?.annotations?.[KEY_ANNOTATION]],
      [undefined, of.name, keyHash(key), key],
    );
    // Its node kept while it is bound, as what it holds lives in it alone.
    assert.deepEqual(
      [pod?.metadata?.annotations?.["cluster-autoscaler.kubernetes.io/safe-to-evict"], pod?.metadata?.annotations?.["karpenter.sh/do-not-disrupt"]],
      ["false", "true"],
    );
  }
});

test("a claim takes a free pod that runs, ready or not, and passes over one not yet running, and one being deleted", async () => {
  const of = await pool();
  const kube = binder();
  await run(kube, withKube((client) =>
    client.create<V1Pod>({ apiVersion: "v1", kind: "Pod", metadata: { name: "starting", namespace: of.namespace, labels: { ...freeLabels(of) } }, spec: { containers: [{ name: "bayma", image: "agent" }] } })
  ));
  // Held by a finalizer as it is deleted, as kubelet holds a pod until its containers have stopped.
  const [ending] = await freePods(of, 1);
  await run(kube, withKube((client) => Effect.andThen(client.patch("v1", "Pod", of.namespace, ending!, { metadata: { finalizers: ["alasio.dev/test"] } }), client.remove("v1", "Pod", of.namespace, ending!))));
  assert.equal(await run(kube, claim(of, "sessionfs:workspace")), null);
  await run(kube, withKube((client) => client.patch("v1", "Pod", of.namespace, ending!, { metadata: { finalizers: null } })));
  // Running, its containers started, not ready, as a pool's pod waits for its workspace: claimed.
  await run(kube, withKube((client) => client.patchPodStatus(of.namespace, "starting", { status: { phase: "Running", conditions: [{ type: "Ready", status: "False" }] } })));
  assert.equal((await run(kube, claim(of, "sessionfs:workspace")))?.metadata?.name, "starting");
});

/** A binder's Binder, binds waiting up to `waitMs`, on a client of its own. */
const binderOf = (options: Partial<BinderOptions> = {}): Layer.Layer<Binder | KubeClient> => Layer.provideMerge(Binder.layer({ waitMs: 10_000, ...options }), binder());

const bindIn = <A, E>(layer: Layer.Layer<Binder | KubeClient>, use: (binder: Binder["Service"]) => Effect.Effect<A, E>): Promise<A> =>
  Effect.runPromise(Effect.provide(Effect.flatMap(Binder, use), layer));

/** The pods of `of` bound to any key. */
const boundPods = async (of: Pool) =>
  ((await run(binder(), withKube((client) => client.list("v1", "Pod", of.namespace, BINDING_LABEL)))) as V1Pod[]).filter(({ metadata }) => !metadata?.deletionTimestamp);


test("binders binding one key at once bind it to one pod, which each is routed to", async () => {
  const of = await pool();
  await freePods(of, 5);
  const binders = [binderOf(), binderOf(), binderOf()];
  const binds = await Promise.all(binders.map((layer) => bindIn(layer, (each) => each.bind(of, "sessionfs:workspace"))));
  // The one that got the pod says when it named it its Lease's holder, as the Lease's active stamp says; those that joined it, nothing.
  const held = binds.filter(({ heldAt }) => heldAt !== undefined);
  assert.equal(held.length, 1);
  assert.equal(String(held[0]?.heldAt), (await run(binder(), readLease(of, "sessionfs:workspace")))?.metadata?.annotations?.[ACTIVE_ANNOTATION]);
  const bound = binds.map(({ heldAt: _heldAt, ...served }) => served);
  assert.equal(new Set(bound.map(({ pod }) => pod)).size, 1);
  assert.equal(new Set(bound.map(({ address }) => address)).size, 1);
  assert.deepEqual((await boundPods(of)).map(({ metadata }) => metadata?.name), [bound[0]?.pod]);
  // Routed to the pod's own address, there as it serves, not a name of DNS's, whose record may come after.
  assert.equal(isIP(bound[0]?.address ?? ""), 4);
  assert.equal(bound[0]?.address, (await boundPods(of))[0]?.status?.podIP);
  const lease = await run(binder(), readLease(of, "sessionfs:workspace"));
  assert.equal(lease?.spec?.holderIdentity, bound[0]?.pod);
  // Bound already, a bind finds its pod.
  assert.deepEqual(await bindIn(binderOf(), (each) => each.bind(of, "sessionfs:workspace")), bound[0]);
});

test("a bind with no free pod waits for one, counted waiting meanwhile, and one that waits too long gives its Lease up", async () => {
  const of = await pool();
  const layer = binderOf({ waitMs: 5_000 });
  await Effect.runPromise(Effect.provide(Effect.gen(function*() {
    const each = yield* Binder;
    const waiting = yield* Effect.forkChild(each.bind(of, "sessionfs:waits"));
    for (let tries = 0; (yield* each.waiting(of)) === 0; tries += 1) {
      assert.ok(tries < 100, "the bind never waited");
      yield* Effect.sleep(50);
    }
    yield* Effect.promise(() => freePods(of, 1));
    const bound = yield* Fiber.join(waiting);
    assert.equal(bound.pod, "free-0");
    assert.equal(yield* each.waiting(of), 0);
    const timedOut = yield* Effect.flip(each.bind(of, "sessionfs:never"));
    assert.ok(timedOut instanceof BindTimeout && timedOut.waited === "free pod", String(timedOut));
    assert.equal(yield* each.waiting(of), 0);
  }), layer));
  assert.equal(await run(binder(), readLease(of, "sessionfs:never")), null);
});

test("a key bound to a pod frozen, as its Lease says, Ready as kubelet says it, is not served by it until thawed: a bind given no way to thaw it waits for it and gives up, and its binding as it is now is none; one whose thaw fails fails, its Lease frozen still; one that thaws it thaws it, then marks it running, then thaws it again, and is served", async () => {
  const of = await pool();
  await freePods(of, 1);
  const layer = binderOf({ waitMs: 2_000 });
  const key = "sessionfs:frozen";
  const { heldAt: _heldAt, ...first } = await bindIn(layer, (each) => each.bind(of, key));
  const tier = async () => (await run(binder(), readLease(of, key)))?.metadata?.annotations?.[TIER_ANNOTATION];
  const held = await run(binder(), readLease(of, key));
  assert.ok(await run(binder(), markTier(held!, "T1")));
  const waited = await bindIn(layer, (each) => Effect.flip(each.bind(of, key)));
  assert.ok(waited instanceof BindTimeout && waited.waited === "pod serving", String(waited));
  assert.equal(await bindIn(layer, (each) => each.bound(of, key)), null);
  // A thaw that fails fails the bind, which serves nothing, the Lease saying it is frozen still.
  const failed = await bindIn(layer, (each) => Effect.flip(each.bind(of, key, { thaw: () => Effect.fail(new BindStepFailed({ reason: "its agent could not thaw it" })) })));
  assert.ok(failed instanceof BindStepFailed, String(failed));
  assert.equal(await tier(), "T1");
  // Each thaw said with the tier its Lease said as it was asked; and another replica's freeze, its Lease read before this bind's
  // mark, pausing the pod just after the first thaw, as one may.
  const thawed: (readonly [string, string | undefined])[] = [];
  let paused = true;
  const thaw = {
    thaw: (pod: V1Pod) =>
      Effect.promise(async () => {
        thawed.push([pod.metadata?.name ?? "", await tier()]);
        paused = false;
        if (thawed.length === 1) setTimeout(() => void (paused = true), 0);
      }),
  };
  assert.deepEqual(await bindIn(layer, (each) => each.bind(of, key, thaw)), first);
  assert.deepEqual(thawed, [[first.pod, "T1"], [first.pod, "T0"]]);
  assert.equal(paused, false);
  assert.equal(await tier(), "T0");
  // Running again: bound again, nothing thawed; and its binding as it is now its pod's.
  assert.deepEqual(await bindIn(layer, (each) => each.bind(of, key, thaw)), first);
  assert.equal(thawed.length, 2);
  assert.deepEqual(await bindIn(layer, (each) => each.bound(of, key)), first);
});

test("a bind that thaws a frozen pod serves it as it read it before the thaw, Ready as a frozen pod stays, reading it no more; and says how long its thaw, its mark and its second thaw took", async () => {
  const of = await pool();
  await freePods(of, 1);
  const layer = binderOf({ waitMs: 2_000 });
  const key = "sessionfs:thawed-at-once";
  const { heldAt: _heldAt, ...first } = await bindIn(layer, (each) => each.bind(of, key));
  const held = await run(binder(), readLease(of, key));
  assert.ok(await run(binder(), markTier(held!, "T1")));
  // Its second thaw done, the pod said unready: a bind that read it again would wait for it, and give up.
  let thaws = 0;
  const thaw = (pod: V1Pod) =>
    Effect.promise(async () => {
      thaws += 1;
      if (thaws === 2) await run(binder(), withKube((client) => client.patchPodStatus(of.namespace, pod.metadata?.name ?? "", { status: { conditions: [{ type: "Ready", status: "False" }] } })));
    });
  const logged: string[] = [];
  const { heldAt: _again, ...bound } = await bindIn(layer, (each) => each.bind(of, key, { thaw }).pipe(Effect.provide(Logger.layer([Logger.make(({ message }) => void logged.push(Arr.ensure(message).join(" ")))]))));
  assert.deepEqual(bound, first);
  assert.equal(thaws, 2);
  assert.ok(logged.some((line) => new RegExp(`^thawed ${key}'s pod ${first.pod} for a bind in \\d+ ms: its Lease read in \\d+ ms, its pod in \\d+ ms, thawed in \\d+ ms; its Lease marked running in \\d+ ms, then thawed again$`, "u").test(line)), logged.join("\n"));
});

/**
 * A binder whose client says each call it makes in `calls`; each of its writes of a Lease waiting first for what `gate` gives, where
 * it gives one.
 */
const observedBinder = (calls: string[], gate: () => Promise<void> | undefined = () => undefined): Layer.Layer<Binder | KubeClient> =>
  Layer.provideMerge(
    Binder.layer({ waitMs: 2_000 }),
    Layer.effect(KubeClient, Effect.map(KubeClient, (kube) => ({
      ...kube,
      read: (...args: Parameters<typeof kube.read>) => Effect.suspend(() => (calls.push(`read ${args[1]}`), kube.read(...args))),
      list: (...args: Parameters<typeof kube.list>) => Effect.suspend(() => (calls.push(`list ${args[1]}`), kube.list(...args))),
      patch: (...args: Parameters<typeof kube.patch>) => Effect.suspend(() => (calls.push(`patch ${args[1]}`), kube.patch(...args))),
      replace: <T extends KubernetesObject>(object: T) =>
        Effect.suspend(() => {
          calls.push(`replace ${object.kind}`);
          const waiting = object.kind === "Lease" ? gate() : undefined;
          return waiting ? Effect.flatMap(Effect.promise(() => waiting), () => kube.replace(object)) : kube.replace(object);
        }),
    }))).pipe(Layer.provide(binder())),
  );

/** A gate: closed until `open` is called. */
const gateOf = () => {
  let open = () => {};
  const opened = new Promise<void>((resolve) => (open = resolve));
  return { opened, open: () => open() };
};

test("a bind of a running key given what its caller's watches say of its Lease and its pod, serving, reads neither; of a Lease being released, or a pod not serving, it reads them", async () => {
  const of = await pool();
  await freePods(of, 1);
  const key = "sessionfs:known-running";
  const { heldAt: _heldAt, ...first } = await bindIn(binderOf({ waitMs: 2_000 }), (each) => each.bind(of, key));
  const lease = (await run(binder(), readLease(of, key)))!;
  const pod = (await run(binder(), boundPod(of, key)))!;
  const calls: string[] = [];
  const bindWith = (known: { readonly lease: BindingLease; readonly pod: V1Pod }) => bindIn(observedBinder(calls), (each) => each.bind(of, key, { known }));
  // Served as they said, nothing read, and saying so, for its caller to read afresh where its request never reaches the pod.
  assert.deepEqual(await bindWith({ lease, pod }), { ...first, watched: true });
  assert.deepEqual(calls, []);
  // Of a Lease being released as the watches heard of it: read, as given nothing, and so waited for.
  const releasing = { ...lease, metadata: { ...lease.metadata, annotations: { ...lease.metadata?.annotations, [RELEASING_ANNOTATION]: "another-binder" } } };
  assert.deepEqual(await bindWith({ lease: releasing, pod }), first);
  assert.deepEqual(calls.splice(0).slice(0, 2), ["read Lease", "list Pod"]);
  // Of a pod not serving as they heard of it: read until it serves.
  const unready = { ...pod, status: { ...pod.status, conditions: [{ type: "Ready", status: "False" }] } };
  assert.deepEqual(await bindWith({ lease, pod: unready }), first);
  assert.deepEqual(calls.splice(0), ["read Pod"]);
});

test("a bind of a key in a pool given what its caller's watches say of its binding in another pool of its namespace, as a conversation's harness switched, binds it anew in the pool asked, never served by the other's pod", async () => {
  const of = await pool();
  const other: Pool = { name: "others", namespace: of.namespace };
  await freePods(of, 1);
  await freePods(other, 1, 1);
  const key = "harness:switched";
  const first = await bindIn(binderOf({ waitMs: 2_000 }), (each) => each.bind(of, key));
  const lease = (await run(binder(), readLease(of, key)))!;
  const pod = (await run(binder(), boundPod(of, key)))!;
  const again = await bindIn(binderOf({ waitMs: 2_000 }), (each) => each.bind(other, key, { known: { lease, pod } }));
  assert.notEqual(again.pod, first.pod);
  assert.equal(again.pod, "free-1");
  assert.equal((await run(binder(), readLease(other, key)))?.spec?.holderIdentity, "free-1");
});

test("a bind of a frozen key given what its caller's watches say of its Lease and its pod reads neither before it thaws it, and reads them where its thaw of the pod they said fails", async () => {
  const of = await pool();
  await freePods(of, 1);
  const key = "sessionfs:known";
  const first = await bindIn(binderOf({ waitMs: 2_000 }), (each) => each.bind(of, key));
  assert.ok(await run(binder(), markTier((await run(binder(), readLease(of, key)))!, "T1")));
  const lease = (await run(binder(), readLease(of, key)))!;
  const pod = (await run(binder(), boundPod(of, key)))!;
  const calls: string[] = [];
  const thaw = { thaw: () => Effect.sync(() => void calls.push("thaw")) };
  const bound = await bindIn(observedBinder(calls), (each) => each.bind(of, key, { ...thaw, known: { lease, pod } }));
  assert.deepEqual([bound.pod, bound.address], [first.pod, first.address]);
  assert.equal(calls.indexOf("thaw"), 0, calls.join(", "));
  assert.equal(await run(binder(), readLease(of, key)).then((now) => now?.metadata?.annotations?.[TIER_ANNOTATION]), "T0");
  // Not given them, it reads them first, as before.
  assert.ok(await run(binder(), markTier((await run(binder(), readLease(of, key)))!, "T1")));
  calls.splice(0);
  await bindIn(observedBinder(calls), (each) => each.bind(of, key, thaw));
  assert.deepEqual(calls.slice(0, calls.indexOf("thaw")), ["read Lease", "list Pod"]);
  // Given them as they were, its pod's thaw failing as of a pod gone or changed since: it looks again, reading them, and thaws it.
  assert.ok(await run(binder(), markTier((await run(binder(), readLease(of, key)))!, "T1")));
  const said = { lease: (await run(binder(), readLease(of, key)))!, pod: (await run(binder(), boundPod(of, key)))! };
  calls.splice(0);
  const failingOnce = {
    thaw: () => (calls.includes("thaw failed") ? Effect.sync(() => void calls.push("thaw")) : Effect.fail(new BindStepFailed({ reason: (calls.push("thaw failed"), "its pod is gone") }))),
  };
  assert.equal((await bindIn(observedBinder(calls), (each) => each.bind(of, key, { ...failingOnce, known: said }))).pod, first.pod);
  assert.deepEqual(calls.slice(0, calls.indexOf("thaw")), ["thaw failed", "read Lease", "list Pod"]);
});

test("a front's bind of a frozen key is through once its pod is thawed, its Lease marked running after; a request racing a freeze of it again, or a stamp of it, as the mark is under way, never stalls, nor leaves its Lease saying a tier its pod is not in", async () => {
  const of = await pool();
  await freePods(of, 1);
  const key = "sessionfs:marked-after";
  const first = await bindIn(binderOf({ waitMs: 2_000 }), (each) => each.bind(of, key));
  const tierNow = () => run(binder(), readLease(of, key)).then((now) => now?.metadata?.annotations?.[TIER_ANNOTATION]);
  // Its pod as its node's agent leaves it: paused by a freeze, resumed by a thaw.
  let paused = false;
  let thaws = 0;
  const thaw = { thaw: () => Effect.sync(() => void ((thaws += 1), (paused = false))) };
  /** Another replica's freeze of it: its Lease marked frozen, by it, then its pod paused. */
  const frozenBy = async (by: string) => {
    assert.ok(await run(binder(), markTier((await run(binder(), readLease(of, key)))!, "T1", { [FROZEN_BY_ANNOTATION]: by })));
    paused = true;
  };
  const calls: string[] = [];
  let gate = gateOf();
  const layer = observedBinder(calls, () => gate.opened);
  const BOUND_WITHIN_MS = 1_000;
  /** A front's bind, its Lease's mark held at the gate: through, and its pod running, all the while the mark waits. */
  const bindNow = (each: Binder["Service"]) =>
    Effect.gen(function*() {
      const asked = Date.now();
      const bound = yield* each.bind(of, key, { ...thaw, markAfter: true }).pipe(Effect.timeout(BOUND_WITHIN_MS));
      const tookMs = Date.now() - asked;
      assert.ok(tookMs < BOUND_WITHIN_MS, `the bind took ${tookMs} ms`);
      assert.deepEqual([bound.pod, bound.marking, paused, yield* Effect.promise(tierNow)], [first.pod, true, false, "T1"]);
    });
  /** Its mark through, or given up, once the gate opened at `from` of its client's calls. */
  const markedFrom = (from: number) =>
    Effect.promise(() => eventually("its mark through", () => (calls.slice(from).some((call) => call === "patch Lease" || call === "replace Lease") || undefined), { timeoutMs: 5_000, seen: () => calls }));
  await bindIn(layer, (each) =>
    Effect.gen(function*() {
      // Frozen by this replica, which so thaws it once; frozen again by another as the mark is under way: the mark refused, its Lease
      // left as that freeze says, frozen, as its pod is, its request's stamp alone written.
      yield* Effect.promise(() => frozenBy(`${each.replica}:1`));
      yield* bindNow(each);
      yield* Effect.promise(() => frozenBy("another-replica:2"));
      const from = calls.length;
      gate.open();
      yield* markedFrom(from);
      assert.deepEqual([yield* Effect.promise(tierNow), paused, thaws, calls.slice(from)], ["T1", true, 1, ["read Lease", "patch Lease"]]);
      // Stamped by a request as the mark is under way: marked again, then thawed again, as another replica froze it.
      gate = gateOf();
      yield* bindNow(each);
      yield* Effect.promise(() => run(binder(), touchLease(of, key, Date.now())));
      gate.open();
      yield* Effect.promise(() => eventually("its Lease running", async () => ((await tierNow()) === "T0" && thaws === 3) || undefined));
      assert.equal(paused, false);
      // Paused by another replica's freeze that read its Lease before the mark, just after the thaw: thawed again after the mark.
      yield* Effect.promise(() => frozenBy("another-replica:3"));
      gate = gateOf();
      yield* bindNow(each);
      paused = true;
      gate.open();
      yield* Effect.promise(() => eventually("its Lease running, its pod thawed again", async () => ((await tierNow()) === "T0" && !paused) || undefined));
    }));
});

test("a release just after a front's bind of a frozen key lets the bind's mark of its Lease, written in the background, land first, so the release is never told busy for it", async () => {
  const of = await pool();
  await freePods(of, 1);
  const key = "sessionfs:marked-then-released";
  await bindIn(binderOf({ waitMs: 2_000 }), (each) => each.bind(of, key));
  assert.ok(await run(binder(), markTier((await run(binder(), readLease(of, key)))!, "T1", { [FROZEN_BY_ANNOTATION]: "another-replica:1" })));
  // The mark held until the release writes the Lease, then landing just before that write, as a mark written late may; or after half
  // a second, where no write comes.
  let writes = 0;
  let second = () => {};
  const secondAsked = Promise.race([new Promise<void>((resolve) => (second = resolve)), new Promise<void>((resolve) => setTimeout(resolve, 500))]);
  let first = () => {};
  const firstLanded = Promise.race([new Promise<void>((resolve) => (first = resolve)), new Promise<void>((resolve) => setTimeout(resolve, 2_000))]);
  const raced = Layer.provideMerge(
    Binder.layer({ waitMs: 2_000 }),
    Layer.effect(KubeClient, Effect.map(KubeClient, (kube) => ({
      ...kube,
      replace: <T extends KubernetesObject>(object: T) => {
        if (object.kind !== "Lease") return kube.replace(object);
        writes += 1;
        if (writes === 1) return Effect.promise(() => secondAsked).pipe(Effect.andThen(kube.replace(object)), Effect.ensuring(Effect.sync(first)));
        if (writes === 2) return Effect.sync(second).pipe(Effect.andThen(Effect.promise(() => firstLanded)), Effect.andThen(kube.replace(object)));
        return kube.replace(object);
      },
    }))).pipe(Layer.provide(binder())),
  );
  const released = await bindIn(raced, (each) =>
    Effect.gen(function*() {
      yield* each.bind(of, key, { thaw: () => Effect.void, markAfter: true });
      return yield* each.release(of, key);
    }));
  assert.equal(released, "released");
  assert.equal(await run(binder(), readLease(of, key)), null);
});

test("a front's bind's mark of its Lease after it thawed its pod thaws it again, whoever froze it, as a freeze that wrote nothing new, its Lease saying frozen already, may have paused it between; and gives way to any change of its Lease but a request's stamp, a release begun as a freeze", async () => {
  const of = await pool();
  await freePods(of, 1);
  const key = "sessionfs:marked-and-yielded";
  await bindIn(binderOf({ waitMs: 2_000 }), (each) => each.bind(of, key));
  let paused = false;
  let thaws = 0;
  const thaw = { thaw: () => Effect.sync(() => void ((thaws += 1), (paused = false))) };
  const tierNow = () => run(binder(), readLease(of, key)).then((now) => now?.metadata?.annotations?.[TIER_ANNOTATION]);
  const frozenBy = async (by: string) => assert.ok(await run(binder(), markTier((await run(binder(), readLease(of, key)))!, "T1", { [FROZEN_BY_ANNOTATION]: by })));
  const calls: string[] = [];
  let gate = gateOf();
  await bindIn(observedBinder(calls, () => gate.opened), (each) =>
    Effect.gen(function*() {
      // Frozen by this replica's own freeze, thawed by the bind, its mark held; paused again meanwhile, as a freeze whose mark of
      // the Lease wrote nothing new may pause it: thawed again once the mark is through.
      yield* Effect.promise(() => frozenBy(`${each.replica}:1`));
      paused = true;
      yield* each.bind(of, key, { ...thaw, markAfter: true });
      assert.equal(paused, false);
      paused = true;
      gate.open();
      yield* Effect.promise(() => eventually("its Lease running, its pod thawed again", async () => ((await tierNow()) === "T0" && !paused) || undefined, { timeoutMs: 5_000, seen: () => ({ paused, thaws }) }));
      assert.equal(thaws, 2);
      // Frozen again, by another, the mark held; stamped by a request, then a release begun: the mark gives way, its Lease as the
      // release left it, frozen and being released, never marked running, the request's stamp alone written.
      yield* Effect.promise(() => frozenBy("another-replica:1"));
      gate = gateOf();
      yield* each.bind(of, key, { ...thaw, markAfter: true });
      yield* Effect.promise(() => run(binder(), touchLease(of, key, Date.now())));
      yield* Effect.promise(async () => assert.ok(await run(binder(), markReleasing((await run(binder(), readLease(of, key)))!, "a-releaser"))));
      const from = calls.length;
      gate.open();
      yield* Effect.promise(() => eventually("the mark given up", () => (calls.slice(from).includes("patch Lease") || undefined), { timeoutMs: 5_000, seen: () => calls }));
      const after = yield* Effect.promise(() => run(binder(), readLease(of, key)));
      assert.deepEqual([after?.metadata?.annotations?.[TIER_ANNOTATION], after?.metadata?.annotations?.[RELEASING_ANNOTATION]], ["T1", "a-releaser"]);
    }));
});

test("a key bound to a pod that ended, as kubelet's eviction ends one frozen, is neither thawed nor waited on to serve: its bind waits for the binding's release, then binds anew", async () => {
  const of = await pool();
  await freePods(of, 2);
  const layer = binderOf({ waitMs: 6_000 });
  const key = "sessionfs:evicted";
  const { pod: first } = await bindIn(layer, (each) => each.bind(of, key));
  const held = await run(binder(), readLease(of, key));
  assert.ok(await run(binder(), markTier(held!, "T1")));
  // Ended as kubelet ends a pod it evicts: failed, its container terminated.
  await run(binder(), withKube((client) => client.patchPodStatus(of.namespace, first, { status: { phase: "Failed", containerStatuses: [{ name: "bayma", image: "agent", imageID: "", ready: false, restartCount: 0, state: { terminated: { exitCode: 137, reason: "Error" } } }] } })));
  const thawed: string[] = [];
  const bound = await bindIn(layer, (each) =>
    Effect.gen(function*() {
      const binding = yield* Effect.forkChild(each.bind(of, key, { thaw: (pod) => Effect.sync(() => void thawed.push(pod.metadata?.name ?? "")) }));
      yield* Effect.sleep("1 second");
      assert.equal(binding.pollUnsafe(), undefined);
      // Released, as the gateway releases a binding whose pod ended: the bind waiting on it binds anew.
      assert.equal(yield* each.release(of, key, {}, first), "released");
      return yield* Fiber.join(binding);
    })
  );
  assert.deepEqual(thawed, []);
  assert.notEqual(bound.pod, first);
});

test("a release its `unless` says to keep, as its Lease is read, keeps the binding, not marked releasing, its pod as it was", async () => {
  const of = await pool();
  await freePods(of, 1);
  const layer = binderOf({ waitMs: 2_000 });
  const key = "sessionfs:kept";
  const bound = await bindIn(layer, (each) => each.bind(of, key));
  const seen: (string | undefined)[] = [];
  const kept = await bindIn(layer, (each) => each.release(of, key, { unless: (lease) => (seen.push(lease.spec?.holderIdentity), true), before: () => Effect.die("released") }));
  assert.equal(kept, "kept");
  assert.deepEqual(seen, [bound.pod]);
  const lease = await run(binder(), readLease(of, key));
  assert.deepEqual([lease?.spec?.holderIdentity, lease?.metadata?.annotations?.[RELEASING_ANNOTATION]], [bound.pod, undefined]);
  assert.equal(await bindIn(layer, (each) => each.release(of, key, { unless: () => false })), "released");
});

test("a key whose Lease names a pod gone is bound anew, to another pod", async () => {
  const of = await pool();
  await freePods(of, 2);
  const layer = binderOf();
  const first = await bindIn(layer, (each) => each.bind(of, "sessionfs:workspace"));
  await run(binder(), withKube((client) => client.remove("v1", "Pod", of.namespace, first.pod)));
  const again = await bindIn(layer, (each) => each.bind(of, "sessionfs:workspace"));
  assert.notEqual(again.pod, first.pod);
  assert.equal((await run(binder(), readLease(of, "sessionfs:workspace")))?.spec?.holderIdentity, again.pod);
});

test("a bind that makes its own pod makes it bound to the key from the first, given the binding it makes it for, and claims none", async () => {
  const of = await pool();
  await freePods(of, 1);
  const made: Record<string, string>[][] = [];
  const bindings: string[] = [];
  const layer = binderOf();
  const bound = await bindIn(layer, (each) =>
    each.bind(of, "sessionfs:restored", {
      make: (labels, annotations, binding) =>
        withKube((client) =>
          Effect.gen(function*() {
            made.push([{ ...labels }, { ...annotations }]);
            bindings.push(binding);
            const pod = yield* client.create<V1Pod>({ apiVersion: "v1", kind: "Pod", metadata: { name: "restored", namespace: of.namespace, labels: { ...labels }, annotations: { ...annotations } }, spec: { containers: [{ name: "bayma", image: "agent" }] } });
            yield* serve(client, of, "restored");
            return pod;
          })
        ).pipe(Effect.provide(binder())),
    })
  );
  assert.equal(bound.pod, "restored");
  assert.deepEqual(made, [[boundLabels(of, "sessionfs:restored"), {
    [KEY_ANNOTATION]: "sessionfs:restored",
    "cluster-autoscaler.kubernetes.io/safe-to-evict": "false",
    "karpenter.sh/do-not-disrupt": "true",
  }]]);
  assert.deepEqual((await boundPods(of)).map(({ metadata }) => metadata?.name), ["restored"]);
  // The binding's, its Lease's uid, as its pod's token names it.
  assert.deepEqual(bindings, [bound.binding]);
});

test("a key bound again while the pod of its binding before is still ending, its name listed first, is bound to its new pod, as a look at its binding and a bind again find it", async () => {
  const of = await pool();
  const layer = binderOf();
  const key = "sessionfs:again";
  /** A bind of the key that makes its pod, `name`, on a node, so that the API server keeps it until its kubelet, which there is none of, says it ended. */
  const bindTo = (name: string) =>
    bindIn(layer, (each) =>
      each.bind(of, key, {
        make: (labels, annotations) =>
          withKube((client) =>
            Effect.gen(function*() {
              const pod = yield* client.create<V1Pod>({ apiVersion: "v1", kind: "Pod", metadata: { name, namespace: of.namespace, labels: { ...labels }, annotations: { ...annotations } }, spec: { nodeName: "node-a", containers: [{ name: "bayma", image: "agent" }] } });
              yield* serve(client, of, name);
              return pod;
            })
          ).pipe(Effect.provide(binder())),
      })
    );
  await bindTo("a-before");
  await bindIn(layer, (each) => each.release(of, key));
  const ending = (await run(binder(), withKube((client) => client.read("v1", "Pod", of.namespace, "a-before")))) as V1Pod | null;
  assert.ok(ending?.metadata?.deletionTimestamp, "the pod of the binding before is not ending");
  const { heldAt: _heldAt, ...again } = await bindTo("b-after");
  assert.equal(again.pod, "b-after");
  assert.deepEqual(await bindIn(layer, (each) => each.bound(of, key)), again);
  assert.deepEqual(await bindIn(binderOf(), (each) => each.bind(of, key)), again);
  assert.equal((await run(binder(), readLease(of, key)))?.spec?.holderIdentity, "b-after");
});

test("a pod gated on a condition serves once the condition holds, whatever kubelet said of its containers before it was set, before kubelet says it ready, to a bind and to a look at its binding alike, and not before, nor once its containers are unready since", async () => {
  const of = await pool();
  const layer = binderOf({ waitMs: 3_000 });
  const key = "sessionfs:gated";
  /** Each condition as it holds, and when it last changed, `[status, time]`, the API server keeping its time to the second. */
  const status = (conditions: Record<string, string | readonly [string, string]>) => ({
    status: {
      phase: "Running",
      podIP: "10.42.0.251",
      conditions: Object.entries(conditions).map(([type, said]) => (typeof said === "string" ? { type, status: said } : { type, status: said[0], lastTransitionTime: said[1] })),
    },
  });
  const set = (conditions: Record<string, string | readonly [string, string]>) => run(binder(), withKube((client) => client.patchPodStatus(of.namespace, "gated", status(conditions))));
  const [probed, resumed, later] = ["2026-11-08T10:00:00Z", "2026-11-08T10:00:02Z", "2026-11-08T10:00:05Z"];
  // Made running, gated on alasio.dev/resumed, not yet set, its containers not ready, as a probe of kubelet's that failed before it could serve leaves them: kubelet says it unready.
  const bound = await bindIn(layer, (each) =>
    Effect.gen(function*() {
      const binding = yield* Effect.forkChild(each.bind(of, key, {
        make: (labels, annotations) =>
          withKube((client) =>
            client.create<V1Pod>({ apiVersion: "v1", kind: "Pod", metadata: { name: "gated", namespace: of.namespace, labels: { ...labels }, annotations: { ...annotations } }, spec: { containers: [{ name: "bayma", image: "agent" }], readinessGates: [{ conditionType: "alasio.dev/resumed" }] } })
          ).pipe(Effect.provide(binder())),
        prepare: () => Effect.promise(() => set({ ContainersReady: ["False", probed], Ready: ["False", probed] })),
      }));
      // Not serving while its gate's condition does not hold.
      yield* Effect.sleep("1 second");
      assert.equal(binding.pollUnsafe(), undefined);
      assert.equal(yield* each.bound(of, key), null);
      // Its condition set, kubelet not yet told, nor its probe passed again: serving, to the bind waiting on it, and to a look at its binding.
      yield* Effect.promise(() => set({ ContainersReady: ["False", probed], Ready: ["False", probed], "alasio.dev/resumed": ["True", resumed] }));
      const { heldAt: _heldAt, ...got } = yield* Fiber.join(binding);
      assert.deepEqual(yield* each.bound(of, key), got);
      // Its containers unready since, as its probe failing after makes them, or within the second it was set: serving no more, whatever its gate says.
      for (const since of [later, resumed]) {
        yield* Effect.promise(() => set({ ContainersReady: ["False", since], Ready: ["False", since], "alasio.dev/resumed": ["True", resumed] }));
        assert.equal(yield* each.bound(of, key), null, since);
      }
      return got;
    })
  );
  assert.equal(bound.pod, "gated");
  // A pod gated on nothing serves only once kubelet says it ready, its containers ready or not.
  await run(binder(), withKube((client) => client.create<V1Pod>({ apiVersion: "v1", kind: "Pod", metadata: { name: "ungated", namespace: of.namespace, labels: { ...freeLabels(of) } }, spec: { containers: [{ name: "bayma", image: "agent" }] } })));
  await run(binder(), withKube((client) => client.patchPodStatus(of.namespace, "ungated", status({ ContainersReady: "True", Ready: "False" }))));
  const ungated = await bindIn(layer, (each) => Effect.flip(each.bind(of, "sessionfs:ungated")));
  assert.ok(ungated instanceof BindTimeout && ungated.waited === "pod serving", String(ungated));
});

test("a pod whose readiness is its binder's, gated on its serving condition and probed by no kubelet, serves once it accepts on its port, the bind setting its condition then, and not before", async () => {
  const of = await pool();
  const layer = binderOf({ waitMs: 8_000 });
  const key = "sessionfs:accepting";
  // A port of the test's own, held for it, nothing accepting on it until the test listens.
  const listener = createServer((socket) => socket.end());
  const { host, port, release } = await heldPort();
  try {
    // Free, running at that address, its container running, and Ready not, as kubelet says a pod whose gate's condition is unset.
    await run(binder(), withKube((client) =>
      Effect.gen(function*() {
        yield* client.create<V1Pod>({ apiVersion: "v1", kind: "Pod", metadata: { name: "accepting", namespace: of.namespace, labels: { ...freeLabels(of) } }, spec: { containers: [{ name: "bayma", image: "agent", ports: [{ name: "mcp", containerPort: port }] }], readinessGates: [{ conditionType: SERVING_CONDITION }] } });
        yield* client.patchPodStatus(of.namespace, "accepting", { status: { phase: "Running", podIP: host, conditions: [{ type: "ContainersReady", status: "True" }, { type: "Ready", status: "False" }] } });
      })
    ));
    const bound = await bindIn(layer, (each) =>
      Effect.gen(function*() {
        const binding = yield* Effect.forkChild(each.bind(of, key));
        // Not serving while nothing accepts on its port.
        yield* Effect.sleep("1500 millis");
        assert.equal(binding.pollUnsafe(), undefined);
        assert.equal(yield* each.bound(of, key), null);
        // Accepting: serving, to the bind waiting on it, kubelet saying it Ready or not.
        yield* Effect.promise(() => new Promise<void>((resolve) => listener.listen(port, host, resolve)));
        const { heldAt: _heldAt, ...got } = yield* Fiber.join(binding);
        assert.deepEqual(yield* each.bound(of, key), got);
        return got;
      })
    );
    assert.deepEqual([bound.pod, bound.address], ["accepting", host]);
    const pod = await run(binder(), withKube((client) => client.read("v1", "Pod", of.namespace, "accepting"))) as V1Pod | null;
    assert.deepEqual(pod?.status?.conditions?.filter(({ type }) => type === SERVING_CONDITION).map(({ status, reason }) => [status, reason]), [["True", "Accepting"]]);
  } finally {
    listener.close();
    await release();
  }
});

test("a binding under way is renewed however long its pod takes to make, so no other binder takes it over meanwhile", async () => {
  const of = await pool();
  const timing = { renewMs: 300, staleMs: 1_500 };
  let made = 0;
  const slow = (labels: Readonly<Record<string, string>>, annotations: Readonly<Record<string, string>>) =>
    withKube((client) =>
      Effect.gen(function*() {
        made += 1;
        // Longer than a binding goes unrenewed before it is stale, as a restore may be.
        yield* Effect.sleep(4_000);
        const name = `restored-${made}`;
        const pod = yield* client.create<V1Pod>({ apiVersion: "v1", kind: "Pod", metadata: { name, namespace: of.namespace, labels: { ...labels }, annotations: { ...annotations } }, spec: { containers: [{ name: "bayma", image: "agent" }] } });
        yield* serve(client, of, name);
        return pod;
      })
    ).pipe(Effect.provide(binder()));
  const first = bindIn(binderOf(timing), (each) => each.bind(of, "sessionfs:slow", { make: slow }));
  await new Promise((resolve) => setTimeout(resolve, 2_500));
  const second = await bindIn(binderOf(timing), (each) => each.bind(of, "sessionfs:slow", { make: slow }));
  assert.equal(made, 1);
  // The first bind's, which made its pod, the second joining it.
  const { heldAt, ...served } = await first;
  assert.equal(typeof heldAt, "number");
  assert.deepEqual(second, served);
});

test("reconciling a pool deletes a bound pod no Lease names and lets go a Lease whose pod is gone, what comes before run while it holds, telling of it, and leaves a binding whole, under way, or whose pod is ending", async () => {
  const of = await pool();
  await freePods(of, 4);
  const layer = binderOf();
  const whole = await bindIn(layer, (each) => each.bind(of, "sessionfs:whole"));
  // A pod claimed by a bind that ended before it named it, then gave its Lease up.
  const orphan = await run(binder(), claim(of, "sessionfs:orphan"));
  // A Lease whose pod was deleted.
  const gone = await bindIn(layer, (each) => each.bind(of, "sessionfs:gone"));
  await run(binder(), withKube((client) => client.remove("v1", "Pod", of.namespace, gone.pod)));
  // A binding under way.
  await run(binder(), takeLease(of, "sessionfs:under-way", "binder"));
  // A binding whose pod is being deleted, held there as its binder saves it as it ends.
  const ending = await bindIn(layer, (each) => each.bind(of, "sessionfs:ending"));
  await run(binder(), withKube((client) => client.patch("v1", "Pod", of.namespace, ending.pod, { metadata: { finalizers: ["alasio.dev/test"] } })));
  await run(binder(), withKube((client) => client.remove("v1", "Pod", of.namespace, ending.pod)));
  const told: string[] = [];
  const held: boolean[] = [];
  const set = await run(binder(), reconcile(
    of,
    (lease) => Effect.sync(() => void told.push(`${lease.metadata?.annotations?.[KEY_ANNOTATION]} ${lease.metadata?.uid === gone.binding} ${lease.spec?.holderIdentity === gone.pod}`)),
    (lease) => Effect.map(readLease(of, lease.metadata?.annotations?.[KEY_ANNOTATION] ?? ""), (still) => held.push(still !== null) > 0).pipe(Effect.provide(binder()), Effect.orDie),
  ));
  assert.deepEqual(set, { pods: [orphan?.metadata?.name], leases: [leaseName("sessionfs:gone")], broken: [] });
  // The binding whose pod went, as what binds may say lost: its key, binding and pod; what comes before run while its Lease held.
  assert.deepEqual(told, ["sessionfs:gone true true"]);
  assert.deepEqual(held, [true]);
  assert.equal((await run(binder(), readLease(of, "sessionfs:ending")))?.spec?.holderIdentity, ending.pod);
  await run(binder(), withKube((client) => client.patch("v1", "Pod", of.namespace, ending.pod, { metadata: { finalizers: null } })));
  assert.ok(await run(binder(), readLease(of, "sessionfs:under-way")));
  assert.equal((await run(binder(), readLease(of, "sessionfs:whole")))?.spec?.holderIdentity, whole.pod);
  assert.deepEqual((await boundPods(of)).map(({ metadata }) => metadata?.name), [whole.pod]);
});

test("reconciling a pool keeps a pod bound between its look at the Leases and its look at the pods", async () => {
  const of = await pool();
  await freePods(of, 1);
  const layer = binderOf();
  let bound: string | undefined;
  /** A client that, as the pods of bindings are first listed, has another binder bind one, the Leases listed already. */
  const between = Layer.effect(KubeClient)(Effect.map(KubeClient, (kube) => ({
    ...kube,
    list: (...asked: Parameters<typeof kube.list>) =>
      Effect.gen(function*() {
        if (asked[1] === "Pod" && bound === undefined) bound = (yield* Effect.promise(() => bindIn(layer, (each) => each.bind(of, "sessionfs:between")))).pod;
        return yield* kube.list(...asked);
      }),
  }))).pipe(Layer.provide(binder()));
  assert.deepEqual(await run(between, reconcile(of)), { pods: [], leases: [], broken: [] });
  assert.ok(bound);
  assert.deepEqual((await boundPods(of)).map(({ metadata }) => metadata?.name), [bound]);
  assert.equal((await run(binder(), readLease(of, "sessionfs:between")))?.spec?.holderIdentity, bound);
});

test("a free pod a container of which started again, or ended, is never claimed, and reconciling its pool deletes it, for its Deployment to make another", async () => {
  const of = await pool();
  const [again, ended] = await freePods(of, 3);
  const status = (name: string, state: object, restartCount: number) =>
    run(binder(), withKube((client) => client.patchPodStatus(of.namespace, name, { status: { containerStatuses: [{ name: "bayma", image: "agent", imageID: "", ready: false, restartCount, ...state }] } })));
  // Started again in place, as a container whose rootfs failed under it is; and one ended, not yet started again.
  await status(again!, { state: { running: { startedAt: new Date().toISOString() } }, lastState: { terminated: { exitCode: 135, reason: "Error" } } }, 1);
  await status(ended!, { state: { terminated: { exitCode: 135, reason: "Error" } } }, 0);
  const first = await run(binder(), claim(of, "sessionfs:first"));
  assert.equal(first?.metadata?.name, "free-2");
  assert.equal(await run(binder(), claim(of, "sessionfs:second")), null);
  const set = await run(binder(), reconcile(of));
  assert.deepEqual(set.broken.sort(), [again, ended].sort());
  for (const name of [again!, ended!]) assert.equal(await run(binder(), withKube((client) => client.read("v1", "Pod", of.namespace, name))), null);
});

test("a release of a key's binding of one pod releases none the key was bound to anew since, of another pod", async () => {
  const of = await pool();
  await freePods(of, 2);
  const layer = binderOf();
  const first = await bindIn(layer, (each) => each.bind(of, "sessionfs:workspace"));
  await run(binder(), withKube((client) => client.remove("v1", "Pod", of.namespace, first.pod)));
  const again = await bindIn(layer, (each) => each.bind(of, "sessionfs:workspace"));
  let before = 0;
  assert.equal(await bindIn(layer, (each) => each.release(of, "sessionfs:workspace", { before: () => Effect.sync(() => void (before += 1)) }, first.pod)), "unbound");
  assert.equal(before, 0);
  assert.equal((await run(binder(), readLease(of, "sessionfs:workspace")))?.spec?.holderIdentity, again.pod);
  assert.deepEqual((await boundPods(of)).map(({ metadata }) => metadata?.name), [again.pod]);
  assert.equal(await bindIn(layer, (each) => each.release(of, "sessionfs:workspace", {}, again.pod)), "released");
});

test("reconciling a pool leaves a binding being released to its releaser, its pod gone first, unless its releaser stopped renewing it", async () => {
  const of = await pool();
  await freePods(of, 2);
  const layer = binderOf();
  const releasing = await Promise.all(["sessionfs:releasing", "sessionfs:left"].map((key) => bindIn(layer, (each) => each.bind(of, key))));
  for (const key of ["sessionfs:releasing", "sessionfs:left"]) {
    const lease = await run(binder(), readLease(of, key));
    assert.ok(lease);
    await run(binder(), markReleasing(lease, "releaser"));
  }
  // Its releaser's: its pod deleted, as a release deletes it before its Lease. The other's releaser ended a while ago.
  const old = `${new Date(Date.now() - 61_000).toISOString().slice(0, -1)}000Z`;
  await run(binder(), withKube((client) => client.patch("coordination.k8s.io/v1", "Lease", of.namespace, leaseName("sessionfs:left"), { spec: { renewTime: old } })));
  for (const { pod } of releasing) await run(binder(), withKube((client) => client.remove("v1", "Pod", of.namespace, pod)));
  const told: string[] = [];
  const set = await run(binder(), reconcile(of, (lease) => Effect.sync(() => void told.push(lease.metadata?.annotations?.[KEY_ANNOTATION] ?? ""))));
  assert.deepEqual([set.leases, told], [[leaseName("sessionfs:left")], ["sessionfs:left"]]);
  assert.ok(await run(binder(), readLease(of, "sessionfs:releasing")));
});

test("a release runs what comes before it, its Lease renewed, then deletes the pod and its Lease; a bind meanwhile waits for it, and binds anew after", async () => {
  const of = await pool();
  await freePods(of, 2);
  const layer = binderOf({ renewMs: 300, staleMs: 1_500 });
  const first = await bindIn(layer, (each) => each.bind(of, "sessionfs:workspace"));
  const happened: string[] = [];
  const releasing = bindIn(layer, (each) =>
    each.release(of, "sessionfs:workspace", {
      before: ({ pod, binding }) =>
        Effect.gen(function*() {
          happened.push(`before ${pod} ${binding === first.binding}`);
          // Longer than a release goes unrenewed before it is stale, as a checkpoint may be.
          yield* Effect.sleep(3_000);
          happened.push("checkpointed");
        }),
    })
  );
  await new Promise((resolve) => setTimeout(resolve, 500));
  const again = bindIn(binderOf({ renewMs: 300, staleMs: 1_500 }), (each) => Effect.tap(each.bind(of, "sessionfs:workspace"), () => Effect.sync(() => void happened.push("bound again"))));
  assert.equal(await releasing, "released");
  const bound = await again;
  assert.deepEqual(happened, [`before ${first.pod} true`, "checkpointed", "bound again"]);
  assert.notEqual(bound.pod, first.pod);
  assert.notEqual(bound.binding, first.binding);
});

test("a bind that waits for its key's release asks it to be aborted, again where the ask fails, until asked: the release's save failing as it aborts, the binding is kept, and the bind is served by the same pod", async () => {
  const of = await pool();
  await freePods(of, 2);
  const layer = binderOf({ renewMs: 300, staleMs: 1_500 });
  const first = await bindIn(layer, (each) => each.bind(of, "sessionfs:workspace"));
  const happened: string[] = [];
  let aborted = false;
  const releasing = bindIn(layer, (each) =>
    each.release(of, "sessionfs:workspace", {
      before: () =>
        Effect.gen(function*() {
          happened.push("saving");
          // Its save runs until it is aborted, as a copy-on-write release does, then fails, its sandbox running on.
          while (!aborted) yield* Effect.sleep(50);
          return yield* Effect.fail({ message: "the release was aborted, and its sandbox runs on" });
        }),
    }).pipe(Effect.flip)
  );
  await new Promise((resolve) => setTimeout(resolve, 300));
  let asks = 0;
  const bound = await bindIn(binderOf({ renewMs: 300, staleMs: 1_500 }), (each) =>
    each.bind(of, "sessionfs:workspace", {
      abortRelease: (pod) =>
        Effect.suspend(() => {
          asks += 1;
          happened.push(`abort ${pod === first.pod}`);
          // The first ask comes before the save can be aborted, as one asked before runsc began does.
          if (asks === 1) return Effect.fail({ message: "no release of the container is under way" });
          aborted = true;
          return Effect.succeed(true);
        }),
    }));
  assert.equal((await releasing).message, "the release was aborted, and its sandbox runs on");
  assert.equal(bound.pod, first.pod);
  assert.equal(bound.binding, first.binding);
  assert.deepEqual(happened, ["saving", "abort true", "abort true"]);
});

test("a bind that waits for its key's release asks no more once told the release cannot be aborted, as of a sandbox that takes no copy-on-write checkpoints: it waits for the release, and binds anew after", async () => {
  const of = await pool();
  await freePods(of, 2);
  const layer = binderOf({ renewMs: 300, staleMs: 1_500 });
  const first = await bindIn(layer, (each) => each.bind(of, "sessionfs:workspace"));
  // Its save, a second long, as a release that is not aborted runs it out.
  const releasing = bindIn(layer, (each) => each.release(of, "sessionfs:workspace", { before: () => Effect.sleep(1_000) }));
  await new Promise((resolve) => setTimeout(resolve, 300));
  let asks = 0;
  const bound = await bindIn(binderOf({ renewMs: 300, staleMs: 1_500 }), (each) =>
    each.bind(of, "sessionfs:workspace", { abortRelease: () => Effect.sync(() => (asks += 1, false)) }));
  assert.equal(await releasing, "released");
  assert.equal(asks, 1);
  assert.notEqual(bound.pod, first.pod);
});

test("a bind asks no abort of a release whose save is through, its pod ending: it waits for it, and binds anew after", async () => {
  const of = await pool();
  await freePods(of, 2);
  const layer = binderOf({ renewMs: 300, staleMs: 1_500 });
  const first = await bindIn(layer, (each) => each.bind(of, "sessionfs:workspace"));
  let asks = 0;
  const released = await bindIn(layer, (each) =>
    each.release(of, "sessionfs:workspace", {
      before: () => Effect.void,
      // Its pod's end after the save, slow, in the background.
      after: () => Effect.sleep(1_500),
    }));
  assert.equal(released, "released");
  const bound = await bindIn(binderOf({ renewMs: 300, staleMs: 1_500 }), (each) =>
    each.bind(of, "sessionfs:workspace", { abortRelease: () => Effect.sync(() => (asks += 1, true)) }));
  assert.equal(asks, 0);
  assert.notEqual(bound.pod, first.pod);
});

test("a release whose releaser stopped renewing it, as its gateway ended part way, is taken on by the next: run whole where its step before was not through, else its end alone, said ended; one renewed is its releaser's", async () => {
  const of = await pool();
  await freePods(of, 3);
  const layer = binderOf();
  const old = `${new Date(Date.now() - 61_000).toISOString().slice(0, -1)}000Z`;
  const left = async (key: string, annotations: Record<string, string>, renewTime?: string) => {
    const { pod } = await bindIn(layer, (each) => each.bind(of, key));
    const lease = await run(binder(), readLease(of, key));
    assert.ok(lease);
    await run(binder(), markReleasing(lease, "ended-gateway"));
    await run(binder(), withKube((client) => client.patch("coordination.k8s.io/v1", "Lease", of.namespace, leaseName(key), { metadata: { annotations }, ...(renewTime ? { spec: { renewTime } } : {}) })));
    return pod;
  };
  const pods = [await left("sessionfs:saving", {}, old), await left("sessionfs:ending", { "alasio.dev/released": "true" }, old)];
  const renewed = await left("sessionfs:renewed", {});
  const ran: string[] = [];
  const release = (key: string) => bindIn(binderOf(), (each) => each.release(of, key, { before: ({ pod }) => Effect.sync(() => void ran.push(pod)) }));
  assert.deepEqual([await release("sessionfs:saving"), await release("sessionfs:ending"), await release("sessionfs:renewed")], ["released", "ended", "busy"]);
  assert.deepEqual(ran, pods);
  assert.deepEqual([await run(binder(), readLease(of, "sessionfs:saving")), await run(binder(), readLease(of, "sessionfs:ending"))], [null, null]);
  assert.deepEqual((await boundPods(of)).map(({ metadata }) => metadata?.name), [renewed]);
});

test("a release with a step after is through once its step before is: the step after runs on, its Lease held, marked releasing and renewed, so a bind meanwhile waits for it, and a release asked again finds none; then its pod and Lease go, and the key binds anew", async () => {
  const of = await pool();
  await freePods(of, 2);
  const layer = binderOf({ renewMs: 300, staleMs: 1_500 });
  const first = await bindIn(layer, (each) => each.bind(of, "sessionfs:workspace"));
  const happened: string[] = [];
  const ending = Effect.runSync(Deferred.make<void>());
  const released = await bindIn(layer, (each) =>
    each.release(of, "sessionfs:workspace", {
      before: () => Effect.sync(() => void happened.push("saved")),
      after: ({ pod }) => Effect.andThen(Deferred.await(ending), Effect.sync(() => void happened.push(`ended ${pod}`))),
    }));
  assert.deepEqual([released, happened], ["released", ["saved"]]);
  const lease = await run(binder(), readLease(of, "sessionfs:workspace"));
  assert.deepEqual([lease?.spec?.holderIdentity, lease?.metadata?.annotations?.["alasio.dev/released"]], [first.pod, "true"]);
  assert.deepEqual((await boundPods(of)).map(({ metadata }) => metadata?.name), [first.pod]);
  assert.equal(await bindIn(binderOf(), (each) => each.release(of, "sessionfs:workspace", { before: () => Effect.sync(() => void happened.push("saved again")) })), "unbound");
  const again = bindIn(binderOf({ renewMs: 300, staleMs: 1_500 }), (each) => Effect.tap(each.bind(of, "sessionfs:workspace"), () => Effect.sync(() => void happened.push("bound again"))));
  // Longer than a release goes unrenewed before it is stale, as a pod's containers may take to stop.
  await new Promise((resolve) => setTimeout(resolve, 2_000));
  assert.deepEqual(happened, ["saved"]);
  Effect.runSync(Deferred.succeed(ending, undefined));
  const bound = await again;
  assert.deepEqual(happened, ["saved", `ended ${first.pod}`, "bound again"]);
  assert.notEqual(bound.pod, first.pod);
  assert.deepEqual((await boundPods(of)).map(({ metadata }) => metadata?.name), [bound.pod]);
});

test("a bind and a release are traced step by step, their spans saying the key, its pool and what the binder is told to say of it beside: a bind's Lease taken, its pod got, and its wait for it to serve; a release's step before, and its end, which runs on after it, a trace of its own linked to the release's", async () => {
  const of = await pool();
  await freePods(of, 1);
  const layer = binderOf({ attributesOf: (key) => ({ "alasio.sandbox.name": key.slice("sessionfs:".length) }) });
  const since = ended().length;
  await bindIn(layer, (each) => each.bind(of, "sessionfs:fs-traced").pipe(Effect.provide(TracingLayer)));
  const bind = endedSpan("alasio.binder.bind");
  assert.deepEqual(childrenOf(bind).map(({ name }) => name), ["alasio.binder.lease", "alasio.binder.pod_for", "alasio.binder.serving"]);
  assert.deepEqual(
    ["alasio.sandbox.key", "alasio.sandbox.name", "alasio.binder.pool", "k8s.namespace.name", "alasio.binder.start"].map((name) => bind.attributes[name]),
    ["sessionfs:fs-traced", "fs-traced", of.name, of.namespace, "warm"],
  );
  await bindIn(layer, (each) => each.release(of, "sessionfs:fs-traced", { before: () => Effect.void, after: () => Effect.void }).pipe(Effect.provide(TracingLayer)));
  const release = endedSpan("alasio.binder.release");
  assert.deepEqual([childrenOf(release).map(({ name }) => name), release.attributes["alasio.binder.release.outcome"]], [["alasio.binder.release.save"], "released"]);
  const end = await endedLater("alasio.binder.release.end", since);
  assert.deepEqual([end.parentSpanContext, end.links.map(({ context }) => context.spanId)], [undefined, [release.spanContext().spanId]]);
});

test("a hold of a key whose release is through waits for what comes after it, as its releaser's caller was told it is released, then holds the key", async () => {
  const of = await pool();
  await freePods(of, 1);
  const layer = binderOf();
  await bindIn(layer, (each) => each.bind(of, "sessionfs:workspace"));
  const happened: string[] = [];
  const ending = Effect.runSync(Deferred.make<void>());
  assert.equal(await bindIn(layer, (each) => each.release(of, "sessionfs:workspace", { after: () => Effect.andThen(Deferred.await(ending), Effect.sync(() => void happened.push("ended"))) })), "released");
  const holding = bindIn(binderOf(), (each) => each.hold(of, "sessionfs:workspace", Effect.sync(() => void happened.push("held"))));
  await new Promise((resolve) => setTimeout(resolve, 1_000));
  assert.deepEqual(happened, []);
  Effect.runSync(Deferred.succeed(ending, undefined));
  assert.deepEqual(await holding, { value: undefined });
  assert.deepEqual(happened, ["ended", "held"]);
});

test("a release whose step after fails, once it was through, keeps the binding, no longer marked releasing but released still, for the next release to end, which says it ended it, not released it", async () => {
  const of = await pool();
  await freePods(of, 1);
  const layer = binderOf();
  const bound = await bindIn(layer, (each) => each.bind(of, "sessionfs:workspace"));
  const failing = { message: "its containers had not stopped" };
  assert.equal(await bindIn(layer, (each) => each.release(of, "sessionfs:workspace", { after: () => Effect.fail(failing) })), "released");
  for (const deadline = Date.now() + 5_000; (await run(binder(), readLease(of, "sessionfs:workspace")))?.metadata?.annotations?.["alasio.dev/releasing"]; await new Promise((resolve) => setTimeout(resolve, 50))) {
    assert.ok(Date.now() < deadline, "its binding stayed marked releasing");
  }
  const kept = await run(binder(), readLease(of, "sessionfs:workspace"));
  assert.deepEqual([kept?.spec?.holderIdentity, kept?.metadata?.annotations?.["alasio.dev/released"]], [bound.pod, "true"]);
  let ended = 0;
  assert.equal(await bindIn(layer, (each) => each.release(of, "sessionfs:workspace", { after: () => Effect.sync(() => void (ended += 1)) })), "ended");
  for (const deadline = Date.now() + 5_000; (await run(binder(), readLease(of, "sessionfs:workspace"))) !== null; await new Promise((resolve) => setTimeout(resolve, 50))) {
    assert.ok(Date.now() < deadline, "its binding was not let go");
  }
  assert.equal(ended, 1);
  assert.deepEqual(await boundPods(of), []);
});

test("of two releases of one binding at once one alone goes on, and one whose step before fails keeps the binding", async () => {
  const of = await pool();
  await freePods(of, 1);
  const layer = binderOf();
  const bound = await bindIn(layer, (each) => each.bind(of, "sessionfs:workspace"));
  const failing = await Effect.runPromise(Effect.provide(Effect.flatMap(Binder, (each) => Effect.flip(each.release(of, "sessionfs:workspace", { before: () => Effect.fail("the checkpoint failed") }))), layer));
  assert.equal(failing, "the checkpoint failed");
  const lease = await run(binder(), readLease(of, "sessionfs:workspace"));
  assert.deepEqual([lease?.spec?.holderIdentity, lease?.metadata?.annotations?.["alasio.dev/releasing"]], [bound.pod, undefined]);
  let before = 0;
  const released = await Promise.all([binderOf(), binderOf()].map((each) => bindIn(each, (binderService) => binderService.release(of, "sessionfs:workspace", { before: () => Effect.sleep(500).pipe(Effect.andThen(Effect.sync(() => void (before += 1)))) }))));
  assert.deepEqual([released.toSorted(), before], [["busy", "released"], 1]);
  assert.equal(await run(binder(), readLease(of, "sessionfs:workspace")), null);
  assert.equal(await bindIn(layer, (each) => each.release(of, "sessionfs:workspace")), "unbound");
});

test("a release of a key a bind is under way of releases none and says so, and one of a bind under way whose binder ended finds none to release", async () => {
  const of = await pool();
  await run(binder(), takeLease(of, "sessionfs:under-way", "binder"));
  await run(binder(), takeLease(of, "sessionfs:ended", "ended", 1_000));
  await new Promise((resolve) => setTimeout(resolve, 1_500));
  assert.equal(await bindIn(binderOf(), (each) => each.release(of, "sessionfs:under-way")), "busy");
  assert.equal(await bindIn(binderOf({ staleMs: 1_000 }), (each) => each.release(of, "sessionfs:ended")), "unbound");
});

test("a bind of a key whose release was left unrenewed, its releaser ended, given nothing to release it by, ends its pod and binds the key anew", async () => {
  const of = await pool();
  await freePods(of, 2);
  const layer = binderOf({ staleMs: 1_500 });
  const first = await bindIn(layer, (each) => each.bind(of, "sessionfs:workspace"));
  const lease = await run(binder(), readLease(of, "sessionfs:workspace"));
  assert.ok(lease);
  await run(binder(), markReleasing(lease, "ended"));
  await new Promise((resolve) => setTimeout(resolve, 1_600));
  const again = await bindIn(layer, (each) => each.bind(of, "sessionfs:workspace"));
  assert.notEqual(again.pod, first.pod);
  assert.deepEqual((await boundPods(of)).map(({ metadata }) => metadata?.name), [again.pod]);
});

test("a request's stamp of a binding's Lease as it is bound or released, which moves its version, takes it from nobody: its bind and its release go on, and leave no Lease behind", async () => {
  const of = await pool();
  await freePods(of, 1);
  const layer = binderOf({ renewMs: 60_000 });
  const stamp = touchLease(of, "sessionfs:workspace", Date.now()).pipe(Effect.provide(binder()), Effect.orDie);
  const held: boolean[] = [];
  const stamped = ({ holding }: { readonly holding: Effect.Effect<boolean, unknown> }) =>
    Effect.gen(function*() {
      yield* stamp;
      held.push(yield* Effect.orDie(holding));
      // And again, just before what the binder writes next.
      yield* stamp;
    });
  const bound = await bindIn(layer, (each) => each.bind(of, "sessionfs:workspace", { prepare: (_pod, _binding, holding) => stamped({ holding }) }));
  assert.equal((await run(binder(), readLease(of, "sessionfs:workspace")))?.spec?.holderIdentity, bound.pod);
  assert.equal(await bindIn(layer, (each) => Effect.andThen(each.release(of, "sessionfs:workspace", { before: stamped, after: stamped }), (done) => eventuallyGone(of, "sessionfs:workspace").pipe(Effect.as(done)))), "released");
  assert.deepEqual(held, [true, true, true]);
  assert.deepEqual(await boundPods(of), []);
});

/** Waits until `key` has no Lease in `of`, for 5 s: well within the minute an unrenewed one is another's to take. */
const eventuallyGone = (of: Pool, key: string): Effect.Effect<void> =>
  Effect.gen(function*() {
    for (let tries = 0; tries < 50; tries += 1) {
      if ((yield* readLease(of, key).pipe(Effect.provide(binder()), Effect.orDie)) === null) return;
      yield* Effect.sleep(100);
    }
    assert.fail(`${key}'s Lease was left`);
  });

/** The binding of `key` left as a gateway that ended part way through its release leaves it: marked releasing, and unrenewed. */
const releaseLeft = async (of: Pool, key: string): Promise<void> => {
  const lease = await run(binder(), readLease(of, key));
  assert.ok(lease);
  await run(binder(), markReleasing(lease, "ended"));
  await new Promise((resolve) => setTimeout(resolve, 1_600));
};

test("a bind of a key whose release was left unrenewed, given how its release goes, runs it whole, its pod saved before it is deleted, then binds the key anew", async () => {
  const of = await pool();
  await freePods(of, 2);
  const layer = binderOf({ staleMs: 1_500 });
  const first = await bindIn(layer, (each) => each.bind(of, "sessionfs:workspace"));
  await releaseLeft(of, "sessionfs:workspace");
  const happened: string[] = [];
  const there = (pod: string) => withKube((client) => client.read("v1", "Pod", of.namespace, pod)).pipe(Effect.provide(binder()), Effect.orDie, Effect.map((read) => read !== null));
  const again = await bindIn(layer, (each) =>
    each.bind(of, "sessionfs:workspace", {
      release: {
        before: ({ pod }) => Effect.map(there(pod), (is) => void happened.push(`saved ${pod} ${is}`)),
        after: ({ pod }) => Effect.sync(() => void happened.push(`ended ${pod}`)),
      },
    }));
  assert.deepEqual(happened, [`saved ${first.pod} true`, `ended ${first.pod}`]);
  assert.notEqual(again.pod, first.pod);
  assert.deepEqual((await boundPods(of)).map(({ metadata }) => metadata?.name), [again.pod]);
});

test("a bind that cannot finish a release left unrenewed, as its pod's save fails and it runs on, is served by that pod, its binding kept", async () => {
  const of = await pool();
  await freePods(of, 2);
  const layer = binderOf({ staleMs: 1_500 });
  const first = await bindIn(layer, (each) => each.bind(of, "sessionfs:workspace"));
  await releaseLeft(of, "sessionfs:workspace");
  const again = await bindIn(layer, (each) => each.bind(of, "sessionfs:workspace", { release: { before: () => Effect.fail({ message: "its sandbox was not saved, and runs on" }) } }));
  assert.deepEqual([again.pod, again.binding], [first.pod, first.binding]);
  assert.equal((await run(binder(), readLease(of, "sessionfs:workspace")))?.metadata?.annotations?.["alasio.dev/releasing"], undefined);
});

test("a bind that takes over one whose binder ended takes the pod that one left bound where its caller says it is whole, readying it no more, and gets another where it does not; a bind that made its Lease itself takes none", async () => {
  const of = await pool();
  await freePods(of, 6);
  const kube = binder();
  const layer = binderOf({ staleMs: 1_000 });
  const bindWith = async (key: string, whole: boolean, left: boolean) => {
    if (left) await run(kube, takeLease(of, key, "ended", 1_000));
    const pod = (await run(kube, claim(of, key)))?.metadata?.name;
    await new Promise((resolve) => setTimeout(resolve, 1_100));
    const readied: (string | undefined)[] = [];
    const asked: (string | undefined)[] = [];
    const bound = await bindIn(layer, (each) =>
      each.bind(of, key, {
        adopt: ({ metadata }) => Effect.sync(() => (asked.push(metadata?.name), whole)),
        prepare: ({ metadata }) => Effect.sync(() => void readied.push(metadata?.name)),
      }));
    return { pod, bound: bound.pod, asked, readied };
  };
  const whole = await bindWith("sessionfs:whole", true, true);
  assert.deepEqual([whole.bound, whole.asked, whole.readied], [whole.pod, [whole.pod], []]);
  const part = await bindWith("sessionfs:part", false, true);
  assert.notEqual(part.bound, part.pod);
  assert.deepEqual([part.asked, part.readied], [[part.pod], [part.bound]]);
  const orphan = await bindWith("sessionfs:orphan", true, false);
  assert.notEqual(orphan.bound, orphan.pod);
  assert.deepEqual(orphan.asked, []);
});

test("a release and a bind say whether their Lease is their binder's still: one taken over meanwhile, as its binder was cut off for as long, ends nothing of the binding that is another's", async () => {
  const of = await pool();
  await freePods(of, 2);
  // Renewed so seldom that only what asks finds the Lease taken over.
  const layer = binderOf({ renewMs: 60_000, staleMs: 1_000 });
  const first = await bindIn(layer, (each) => each.bind(of, "sessionfs:workspace"));
  const said: boolean[] = [];
  const released = await bindIn(layer, (each) =>
    each.release(of, "sessionfs:workspace", {
      before: ({ holding }) =>
        Effect.gen(function*() {
          said.push(yield* holding);
          yield* Effect.sleep(1_100);
          const lease = yield* readLease(of, "sessionfs:workspace").pipe(Effect.provide(binder()));
          assert.ok(lease);
          yield* markReleasing(lease, "another").pipe(Effect.provide(binder()));
          said.push(yield* holding);
        }),
    }));
  assert.deepEqual([released, said], ["released", [true, false]]);
  // The other's release under way still: its pod, and its Lease, are as they were.
  assert.deepEqual((await boundPods(of)).map(({ metadata }) => metadata?.name), [first.pod]);
  assert.equal((await run(binder(), readLease(of, "sessionfs:workspace")))?.metadata?.annotations?.["alasio.dev/releasing"], "another");
});

test("a pod once bound is never claimed again, even labelled free again", async () => {
  const of = await pool();
  await freePods(of, 1);
  const layer = binderOf({ waitMs: 1_000 });
  const first = await bindIn(layer, (each) => each.bind(of, "sessionfs:first"));
  // Its release left half done, its pod labelled free again, as by hand.
  await run(binder(), withKube((client) => client.patch("v1", "Pod", of.namespace, first.pod, { metadata: { labels: { [FREE_LABEL]: "true" } } })));
  assert.equal(await run(binder(), claim(of, "sessionfs:second")), null);
  const timedOut = await Effect.runPromise(Effect.provide(Effect.flatMap(Binder, (each) => Effect.flip(each.bind(of, "sessionfs:second"))), layer));
  assert.ok(timedOut instanceof BindTimeout && timedOut.waited === "free pod", String(timedOut));
});

test("a bind readies the pod it got before it is the binding's, and one it cannot ready is deleted, its Lease let go", async () => {
  const of = await pool();
  await freePods(of, 2);
  const layer = binderOf();
  const readied: string[] = [];
  const bound = await bindIn(layer, (each) =>
    each.bind(of, "sessionfs:workspace", {
      prepare: (pod, binding) =>
        Effect.gen(function*() {
          const lease = yield* withKube((client) => client.read("coordination.k8s.io/v1", "Lease", of.namespace, leaseName("sessionfs:workspace"))).pipe(Effect.provide(binder()), Effect.orDie);
          // Not yet the binding's: its Lease names no holder while it is readied.
          readied.push(`${pod.metadata?.name} ${binding === lease?.metadata?.uid} ${(lease as BindingLease | null)?.spec?.holderIdentity ?? "none"}`);
        }),
    })
  );
  assert.deepEqual(readied, [`${bound.pod} true none`]);
  const failed = await Effect.runPromise(Effect.provide(Effect.flatMap(Binder, (each) => Effect.flip(each.bind(of, "sessionfs:failing", { prepare: () => Effect.fail(new BindStepFailed({ reason: "the attach was refused" })) }))), layer));
  assert.ok(failed instanceof BindStepFailed, String(failed));
  assert.equal(await run(binder(), readLease(of, "sessionfs:failing")), null);
  assert.deepEqual((await boundPods(of)).map(({ metadata }) => metadata?.name), [bound.pod]);
});

test("a bind that finds a pod bound to the key and not yet held, as a binder that ended left it, deletes it and gets another", async () => {
  const of = await pool();
  await freePods(of, 2);
  // A binder that took the Lease and claimed a pod, then ended: its Lease stale, its pod unheld.
  const kube = binder();
  await run(kube, takeLease(of, "sessionfs:workspace", "ended", 1_000));
  const left = await run(kube, claim(of, "sessionfs:workspace"));
  await new Promise((resolve) => setTimeout(resolve, 1_100));
  const bound = await bindIn(binderOf({ staleMs: 1_000 }), (each) => each.bind(of, "sessionfs:workspace"));
  assert.notEqual(bound.pod, left?.metadata?.name);
  assert.deepEqual((await boundPods(of)).map(({ metadata }) => metadata?.name), [bound.pod]);
});

test("each binding a binder makes is timed, by its pool and how its pod came: claimed at once, waited for, or made; a bind of a key bound already is not", async () => {
  const of = await pool();
  await freePods(of, 1);
  const layer = binderOf({ waitMs: 10_000 });
  const timed = await added(BIND_DURATION, () =>
    Effect.runPromise(Effect.provide(Effect.gen(function*() {
      const each = yield* Binder;
      yield* each.bind(of, "sessionfs:warm");
      yield* each.bind(of, "sessionfs:warm");
      const waiting = yield* Effect.forkChild(each.bind(of, "sessionfs:cold"));
      for (let tries = 0; (yield* each.waiting(of)) === 0; tries += 1) {
        assert.ok(tries < 100, "the bind never waited");
        yield* Effect.sleep(50);
      }
      yield* Effect.promise(() => freePods(of, 1, 1));
      yield* Fiber.join(waiting);
      yield* each.bind(of, "sessionfs:made", {
        make: (labels, annotations) =>
          withKube((client) =>
            Effect.gen(function*() {
              const pod = yield* client.create<V1Pod>({ apiVersion: "v1", kind: "Pod", metadata: { name: "made", namespace: of.namespace, labels: { ...labels }, annotations: { ...annotations } }, spec: { containers: [{ name: "bayma", image: "agent" }] } });
              yield* serve(client, of, "made");
              return pod;
            })
          ).pipe(Effect.provide(binder())),
      });
    }), layer)));
  const of_ = (start: string) => `alasio.binder.pool=sandboxes,k8s.namespace.name=${of.namespace},alasio.binder.start=${start}`;
  assert.deepEqual(timed, { [of_("warm")]: 1, [of_("cold")]: 1, [of_("made")]: 1 });
});

test("a bind whose maker declines, as it finds under the binding's Lease, claims a free pod instead, its maker asked while it holds the Lease", async () => {
  const of = await pool();
  await freePods(of, 1);
  const layer = binderOf();
  const held: (string | undefined)[] = [];
  const bound = await bindIn(layer, (each) =>
    each.bind(of, "sessionfs:declined", {
      make: () =>
        readLease(of, "sessionfs:declined").pipe(
          Effect.map((lease) => (held.push(lease?.metadata?.annotations?.["alasio.dev/binder"]), null)),
          Effect.provide(binder()),
        ),
    })
  );
  assert.equal(bound.pod, "free-0");
  assert.equal(held.length, 1);
  assert.ok(held[0]);
});

test("a hold of a key runs what it holds for under the key's Lease, a bind meanwhile waiting for it, then lets it go; one of a key bound runs nothing, and one whose effect fails lets the Lease go", async () => {
  const of = await pool();
  await freePods(of, 1);
  const layer = binderOf();
  await Effect.runPromise(Effect.provide(Effect.gen(function*() {
    const each = yield* Binder;
    const order: string[] = [];
    const held = yield* each.hold(of, "sessionfs:held", Effect.gen(function*() {
      const lease = yield* Effect.promise(() => run(binder(), readLease(of, "sessionfs:held")));
      assert.ok(lease && !lease.spec?.holderIdentity, "its Lease is not held under way");
      // A bind meanwhile, by another binder, waits for it.
      const binding = yield* Effect.forkChild(Effect.promise(() => bindIn(binderOf(), (other) => other.bind(of, "sessionfs:held"))).pipe(Effect.tap(() => Effect.sync(() => order.push("bound")))));
      yield* Effect.sleep("1500 millis");
      order.push("held");
      return binding;
    }));
    assert.ok(held);
    const bound = yield* Fiber.join(held.value);
    assert.deepEqual(order, ["held", "bound"]);
    // Bound: nothing run.
    let ran = false;
    assert.equal(yield* each.hold(of, "sessionfs:held", Effect.sync(() => (ran = true))), null);
    assert.equal(ran, false);
    assert.equal((yield* Effect.promise(() => run(binder(), readLease(of, "sessionfs:held"))))?.spec?.holderIdentity, bound.pod);
    // Failed: its failure given, the Lease let go.
    assert.equal(yield* Effect.flip(each.hold(of, "sessionfs:failing", Effect.fail("it failed"))), "it failed");
    assert.equal(yield* Effect.promise(() => run(binder(), readLease(of, "sessionfs:failing"))), null);
  }), layer));
});
