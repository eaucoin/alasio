/**
 * Bindings: a key, what a binding is for, bound to one pod of a pool, on the Kubernetes API
 * alone, so whatever binds holds no state of its own and runs as many replicas as it likes.
 *
 * A pool is a Deployment's pods, each labelled with the pool's name and free; the
 * Deployment's selector selects both labels. A binding is first a Lease, named by the key's
 * hash, which only one creator can make, so a key is never bound twice at once; then a pod
 * carrying the key's hash as a label and the key as an annotation, the Lease's holder. A pod
 * is either claimed, a free pod of the pool relabelled by an update conditioned on the
 * resourceVersion it was read at, so of two claims of one pod one alone succeeds, its free
 * label taken off, which takes it out of its Deployment's selector, so its ReplicaSet
 * replaces it and nothing that rolls out or scales the pool touches it again; or made, by
 * what binds, carrying the binding's labels from the first (as a restore's pod is).
 *
 * A Lease whose binding is under way names no holder; one whose binder ended before it
 * named one is taken over once it has gone unrenewed for a while, BINDING_TIMEOUT_MS by default. A pod
 * serves one binding in its life: claimed, bound, released, deleted, never returned to its
 * pool, nor claimed again whatever its labels come to say, so nothing of one key's can reach
 * the next's. Bound, it says what keeps a node autoscaler from removing its node while it is
 * (BUSY_ANNOTATIONS), as what it holds lives only in it until its release.
 */
import type { KubernetesObject, V1Pod } from "@kubernetes/client-node";
import { Clock, Effect } from "effect";

import { hasStatus, type KubeApiError, KubeClient } from "../kube/client.ts";
import { BINDING_LABEL, boundAnnotations, boundLabels, FREE_LABEL, freeLabels, KEY_ANNOTATION, keyHash, leaseName, type Pool, POOL_LABEL } from "./names.ts";

/** The annotation of a binding's Lease while it is released: the releasing binder. */
export const RELEASING_ANNOTATION = "alasio.dev/releasing";
/**
 * The annotation of a binding's Lease whose release was through, and told of, what of its pod
 * comes after it under way, or left to the next release to end, where it failed: `true`, until
 * the Lease goes, so the binding is told of as released once.
 */
export const RELEASED_ANNOTATION = "alasio.dev/released";

/** How long a binding under way may go unrenewed before another binder takes it over, by default. */
export const BINDING_TIMEOUT_MS = 60_000;

/**
 * A binding's Lease, as the API takes it: its times in its MicroTime format, microseconds and
 * all, which client-node's model, a Date, sends in milliseconds, and the API refuses.
 */
export interface BindingLease extends KubernetesObject {
  readonly spec?: {
    readonly holderIdentity?: string;
    readonly renewTime?: string;
    readonly leaseDurationSeconds?: number;
  };
}

/** `ms`, as the API's MicroTime. */
const microTime = (ms: number): string => `${new Date(ms).toISOString().slice(0, -1)}000Z`;

const selector = (labels: Readonly<Record<string, string>>): string => Object.entries(labels).map(([label, value]) => `${label}=${value}`).join(",");

/** Whether `pod` runs, its containers started, and is not being deleted: free to be claimed, as it waits for what it is to serve. */
export const running = (pod: V1Pod): boolean => !pod.metadata?.deletionTimestamp && pod.status?.phase === "Running";

/**
 * Whether a container of `pod` ended, or was started again in it, as one whose rootfs failed
 * under it does: a free pod so serves no binding, as what binds takes a bound pod whose container
 * ended or started again for broken (src/gateway/sessions.ts, src/gateway/harnesses.ts hostEnded),
 * and is never claimed, but deleted, for its Deployment to make another (reconcile).
 */
export const restarted = (pod: V1Pod): boolean =>
  (pod.status?.containerStatuses ?? []).some(({ restartCount, state, lastState }) => restartCount > 0 || state?.terminated !== undefined || lastState?.terminated !== undefined);

/**
 * Whether `pod` has ended, never to serve its binding again: its phase Failed or Succeeded, or each of its containers
 * terminated, as kubelet's eviction of it ends it. What releases such a binding (src/gateway/sessions.ts) is a bind's to wait
 * for.
 */
export const finished = (pod: V1Pod): boolean => {
  const statuses = pod.status?.containerStatuses ?? [];
  return pod.status?.phase === "Failed" || pod.status?.phase === "Succeeded" || (statuses.length > 0 && statuses.every(({ state }) => state?.terminated !== undefined));
};

/**
 * Whether `pod` runs ready, and is not being deleted: serving its binding. Ready as kubelet says
 * it; or, of a pod of readiness gates, once every condition they name is true, whatever kubelet
 * said of its containers before the last of them was set: what sets them checks the pod serves
 * before it does, as a restore's pod's resumed one is set once its node's agent found it accepting
 * on its port, as kubelet's probe would (src/gateway/snapshots.ts), and a pool's pod's serving one
 * once its bind found it so (./binder.ts). kubelet takes a condition set
 * through the API server a second or more after it is set, and runs its readiness probe of a
 * container started before the pod could serve only every probe period, either of which a bind
 * would otherwise wait on. Its containers unready since, as of the same second or later, as the
 * API server keeps a condition's time, as a probe that fails after makes them, it serves no more.
 * What it says is the pod's alone: a pod of a binding frozen (frozen) serves it not, whatever this
 * says, as kubelet calls it Ready all the same; ./binder.ts asks both.
 */
export const serving = (pod: V1Pod): boolean => {
  const conditions = pod.status?.conditions ?? [];
  const holds = (type: string) => conditions.some((condition) => condition.type === type && condition.status === "True");
  /** When the condition `type` last changed, in milliseconds since the epoch: 0 where it has not been said. */
  const changedAt = (type: string) => new Date(conditions.find((condition) => condition.type === type)?.lastTransitionTime ?? 0).getTime() || 0;
  const gates = pod.spec?.readinessGates ?? [];
  const gated = gates.length > 0 && gates.every(({ conditionType }) => holds(conditionType));
  const unreadySince = conditions.some(({ type, status }) => type === "ContainersReady" && status !== "True") ? changedAt("ContainersReady") : null;
  return running(pod) && (holds("Ready") || (gated && (unreadySince === null || unreadySince < Math.max(...gates.map(({ conditionType }) => changedAt(conditionType))))));
};

/** A Lease as the API holds it, by its key: null where there is none. */
export const readLease = Effect.fnUntraced(function*(pool: Pool, key: string): Effect.fn.Return<BindingLease | null, KubeApiError, KubeClient> {
  const kube = yield* KubeClient;
  return (yield* kube.read("coordination.k8s.io/v1", "Lease", pool.namespace, leaseName(key))) as BindingLease | null;
});

/** The Lease of a binding of `key` under way, by `binder`, renewed now. */
const leaseUnderWay = (pool: Pool, key: string, binder: string, now: number, staleMs: number): BindingLease => ({
  apiVersion: "coordination.k8s.io/v1",
  kind: "Lease",
  metadata: { name: leaseName(key), namespace: pool.namespace, labels: { [POOL_LABEL]: pool.name, [BINDING_LABEL]: keyHash(key) }, annotations: { [KEY_ANNOTATION]: key, "alasio.dev/binder": binder } },
  spec: { renewTime: microTime(now), leaseDurationSeconds: Math.ceil(staleMs / 1000) },
});

/** Whether `lease` has gone unrenewed for `staleMs` by `now`. */
export const stale = (lease: BindingLease, staleMs: number, now: number): boolean => now - (Date.parse(lease.spec?.renewTime ?? "") || 0) >= staleMs;

/** What taking a key's Lease came to: taken, by this binder, `over` where from another that stopped renewing it; or held by another binding, bound to a pod or under way. */
export type Taken = { readonly taken: true; readonly lease: BindingLease; readonly over: boolean } | { readonly taken: false; readonly lease: BindingLease };

/**
 * Takes the Lease of `key`'s binding for `binder`: made, where there is none; or taken over,
 * by an update conditioned on the version read, where a binding under way names no holder
 * and has gone unrenewed for `staleMs`. Otherwise it is another binding's. Read first, so a
 * key bound already, as a frozen session's is as a request thaws it, costs its bind no write.
 */
export const takeLease = Effect.fnUntraced(function*(pool: Pool, key: string, binder: string, staleMs: number = BINDING_TIMEOUT_MS): Effect.fn.Return<Taken, KubeApiError, KubeClient> {
  const kube = yield* KubeClient;
  for (;;) {
    const now = yield* Clock.currentTimeMillis;
    const held = yield* readLease(pool, key);
    if (!held) {
      const made = yield* kube.create(leaseUnderWay(pool, key, binder, now, staleMs)).pipe(
        Effect.map((lease): Taken => ({ taken: true, lease, over: false })),
        Effect.catchIf(hasStatus(409), () => Effect.succeed(null)),
      );
      // Made by another between the two: read again.
      if (made) return made;
      continue;
    }
    if (held.spec?.holderIdentity || !stale(held, staleMs, now)) return { taken: false, lease: held };
    const fresh = leaseUnderWay(pool, key, binder, now, staleMs);
    const over = yield* kube.replace({ ...held, metadata: { ...held.metadata, annotations: fresh.metadata?.annotations ?? {} }, spec: fresh.spec ?? {} }).pipe(
      Effect.map((lease): Taken => ({ taken: true, lease, over: true })),
      Effect.catchIf((error) => hasStatus(409)(error) || hasStatus(404)(error), () => Effect.succeed(null)),
    );
    if (over) return over;
  }
});

/**
 * Names `pod` the holder of the Lease `lease`, stamped active now (ACTIVE_ANNOTATION) in the same
 * update, conditioned on its version: the Lease, or null where another binder took it over
 * meanwhile. So a binding is never found idle from before it was held: its pod may have been made
 * long before, as a standby or a free pod is, and its bayma, restored, says it has been idle since
 * the binding before it, while a sweep may read the Lease before any request of it is stamped.
 */
export const holdLease = Effect.fnUntraced(function*(lease: BindingLease, pod: string): Effect.fn.Return<BindingLease | null, KubeApiError, KubeClient> {
  const kube = yield* KubeClient;
  const now = yield* Clock.currentTimeMillis;
  return yield* kube.replace({
    ...lease,
    metadata: { ...lease.metadata, annotations: { ...lease.metadata?.annotations, [ACTIVE_ANNOTATION]: String(now) } },
    spec: { ...lease.spec, holderIdentity: pod },
  }).pipe(
    Effect.catchIf((error) => hasStatus(409)(error) || hasStatus(404)(error), () => Effect.succeed(null)),
  );
});

/** Marks the Lease `lease` of a binding released by `binder`, renewed now, by an update conditioned on its version: the Lease, or null where it changed meanwhile. */
export const markReleasing = Effect.fnUntraced(function*(lease: BindingLease, binder: string): Effect.fn.Return<BindingLease | null, KubeApiError, KubeClient> {
  const kube = yield* KubeClient;
  const now = yield* Clock.currentTimeMillis;
  return yield* kube.replace({ ...lease, metadata: { ...lease.metadata, annotations: { ...lease.metadata?.annotations, [RELEASING_ANNOTATION]: binder } }, spec: { ...lease.spec, renewTime: microTime(now) } }).pipe(
    Effect.catchIf((error) => hasStatus(409)(error) || hasStatus(404)(error), () => Effect.succeed(null)),
  );
});

/** The annotation of a binding's Lease saying when it was last active, in ms: stamped as it names its pod (holdLease), and by its binders as requests of its key come, now and then. */
export const ACTIVE_ANNOTATION = "alasio.dev/active-at";

/** Stamps the Lease of `key`'s binding with a request of it at `now`, whatever its version: the Lease as it is then, or null where it is gone. */
export const touchLease = Effect.fnUntraced(function*(pool: Pool, key: string, now: number): Effect.fn.Return<BindingLease | null, KubeApiError, KubeClient> {
  const kube = yield* KubeClient;
  return yield* kube.patch("coordination.k8s.io/v1", "Lease", pool.namespace, leaseName(key), { metadata: { annotations: { [ACTIVE_ANNOTATION]: String(now) } } }).pipe(
    Effect.map((lease) => lease as BindingLease),
    Effect.catchIf(hasStatus(404), () => Effect.succeed(null)),
  );
});

/** When the binding `lease` was last active, as it was held or a request of it came, as its binders stamped it; null where none ever did. */
export const activeAt = (lease: BindingLease): number | null => {
  const at = Number(lease.metadata?.annotations?.[ACTIVE_ANNOTATION]);
  return Number.isFinite(at) && at > 0 ? at : null;
};

/**
 * The annotation of a binding's Lease that says its tier: `T1` while its pod is frozen, its
 * sandbox paused with all it holds, which kubelet still calls running and Ready, so it serves its
 * binding only once thawed; `T0` once it runs again. A Lease that says none runs, as one never
 * frozen does. Its version, as the Lease's, is the version of what it says.
 */
export const TIER_ANNOTATION = "alasio.dev/tier";

/** A binding's tier, as TIER_ANNOTATION says it. */
export type Tier = "T0" | "T1";

/** Whether the binding `lease` is frozen, as its tier says. */
export const frozen = (lease: BindingLease): boolean => lease.metadata?.annotations?.[TIER_ANNOTATION] === "T1";

/**
 * The annotation of a frozen binding's Lease that says which freeze froze it: the replica of the gateway's binder that froze it
 * (Binder's `replica`), and when, `<replica>:<ms>`; none where none says. A freeze's own, so each freeze changes the Lease
 * it marks, and a bind's mark after it thawed its pod (./binder.ts runningAgain) reads a freeze since as a change.
 */
export const FROZEN_BY_ANNOTATION = "alasio.dev/frozen-by";

/**
 * Writes `annotations` on the Lease `lease`, as read or listed, by an update conditioned on its version, each one given
 * undefined removed: the Lease, or null where it changed meanwhile, or is gone.
 */
const annotated = Effect.fnUntraced(function*(lease: BindingLease, annotations: Readonly<Record<string, string | undefined>>): Effect.fn.Return<BindingLease | null, KubeApiError, KubeClient> {
  const kube = yield* KubeClient;
  const merged: Record<string, string | undefined> = { ...lease.metadata?.annotations, ...annotations };
  const written = Object.fromEntries(Object.entries(merged).filter((entry): entry is [string, string] => entry[1] !== undefined));
  // Of a Lease as a list gives it too, which says no kind.
  return yield* kube.replace({ ...lease, apiVersion: "coordination.k8s.io/v1", kind: "Lease", metadata: { ...lease.metadata, annotations: written } }).pipe(
    Effect.catchIf((error) => hasStatus(409)(error) || hasStatus(404)(error), () => Effect.succeed(null)),
  );
});

/**
 * Writes `tier` on the Lease `lease`, as read or listed, by an update conditioned on its version, with `annotations` beside,
 * each one given undefined removed: the Lease, or null where it changed meanwhile.
 */
export const markTier = (lease: BindingLease, tier: Tier, annotations: Readonly<Record<string, string | undefined>> = {}): Effect.Effect<BindingLease | null, KubeApiError, KubeClient> =>
  // Running, it names no freeze, nor a reclaim, which its thaw closed; frozen anew, no reclaim yet.
  annotated(lease, { ...(tier === "T0" ? { [FROZEN_BY_ANNOTATION]: undefined } : {}), [RECLAIMED_ANNOTATION]: undefined, ...annotations, [TIER_ANNOTATION]: tier });

/**
 * The annotation of a frozen binding's Lease that says its sandbox's memory was moved to its node's swap, as its
 * agent said (../node-agent/freeze.ts reclaim): how much of it, in bytes.
 */
export const RECLAIMED_ANNOTATION = "alasio.dev/reclaimed";

/** What a frozen binding's Lease says was reclaimed of it (RECLAIMED_ANNOTATION); null where none was. */
export const reclaimedOf = (lease: BindingLease): { readonly movedBytes: number } | null => {
  const said = lease.metadata?.annotations?.[RECLAIMED_ANNOTATION] ?? "";
  return /^[0-9]+$/u.test(said) ? { movedBytes: Number(said) } : null;
};

/** Marks the frozen Lease `lease` reclaimed, as `reclaimed` says, by an update conditioned on its version: null where it moved meanwhile, as a bind's thaw moves it. */
export const markReclaimed = (lease: BindingLease, reclaimed: { readonly movedBytes: number }): Effect.Effect<BindingLease | null, KubeApiError, KubeClient> =>
  annotated(lease, { [RECLAIMED_ANNOTATION]: String(reclaimed.movedBytes) });

/**
 * The annotation of a binding's Lease that a promote holds for its session's turn: the stamp of the promote's own bind (Bound
 * heldAt), which the hold's release reads as unclaimed while the Lease's stamp is still it (../gateway/promotes.ts hold). A bind
 * of the binding claims it before it is through (claimPromoted), by an update conditioned on its version, so a release, by
 * the version it read, never ends a session a turn's bind has bound, however late the front's own stamp is written.
 */
export const PROMOTED_ANNOTATION = "alasio.dev/promoted";

/**
 * Marks the Lease of `key`'s binding in `pool` held by a promote whose own bind stamped it at `heldAt`, where nothing stamped it
 * since, by an update conditioned on the version read: whether it marked it, false where it is gone or a bind claimed it.
 */
export const markPromoted = Effect.fnUntraced(function*(pool: Pool, key: string, heldAt: number): Effect.fn.Return<boolean, KubeApiError, KubeClient> {
  for (;;) {
    const lease = yield* readLease(pool, key);
    if (lease === null || activeAt(lease) !== heldAt) return false;
    if ((yield* annotated(lease, { [PROMOTED_ANNOTATION]: String(heldAt) })) !== null) return true;
  }
});

/** Claims the Lease `lease` a promote held, for a bind at `now`: stamped active, unmarked, by an update conditioned on its version; null where it changed meanwhile. */
export const claimPromoted = (lease: BindingLease, now: number): Effect.Effect<BindingLease | null, KubeApiError, KubeClient> =>
  annotated(lease, { [ACTIVE_ANNOTATION]: String(now), [PROMOTED_ANNOTATION]: undefined });

/** The bindings of `pool` whose pods are named, as their Leases hold them. */
export const heldLeases = Effect.fnUntraced(function*(pool: Pool): Effect.fn.Return<readonly BindingLease[], KubeApiError, KubeClient> {
  const kube = yield* KubeClient;
  const leases = (yield* kube.list("coordination.k8s.io/v1", "Lease", pool.namespace, `${POOL_LABEL}=${pool.name},${BINDING_LABEL}`)) as BindingLease[];
  return leases.filter(({ spec }) => spec?.holderIdentity);
});

/** Marks the Lease `lease` of a binding being released through (RELEASED_ANNOTATION), by an update conditioned on its version: the Lease, or null where it changed meanwhile. */
export const markReleased = Effect.fnUntraced(function*(lease: BindingLease): Effect.fn.Return<BindingLease | null, KubeApiError, KubeClient> {
  const kube = yield* KubeClient;
  return yield* kube.replace({ ...lease, metadata: { ...lease.metadata, annotations: { ...lease.metadata?.annotations, [RELEASED_ANNOTATION]: "true" } } }).pipe(
    Effect.catchIf((error) => hasStatus(409)(error) || hasStatus(404)(error), () => Effect.succeed(null)),
  );
});

/** Takes the releasing mark off the Lease `lease`, by an update conditioned on its version: the Lease, or null where it changed meanwhile. */
export const unmarkReleasing = Effect.fnUntraced(function*(lease: BindingLease): Effect.fn.Return<BindingLease | null, KubeApiError, KubeClient> {
  const kube = yield* KubeClient;
  const annotations = { ...lease.metadata?.annotations };
  delete annotations[RELEASING_ANNOTATION];
  return yield* kube.replace({ ...lease, metadata: { ...lease.metadata, annotations } }).pipe(
    Effect.catchIf((error) => hasStatus(409)(error) || hasStatus(404)(error), () => Effect.succeed(null)),
  );
});

/** Renews the Lease `lease` of a binding under way, or being released, by an update conditioned on its version: the Lease, or null where another binder took it over meanwhile. */
export const renewLease = Effect.fnUntraced(function*(lease: BindingLease): Effect.fn.Return<BindingLease | null, KubeApiError, KubeClient> {
  const kube = yield* KubeClient;
  const now = yield* Clock.currentTimeMillis;
  return yield* kube.replace({ ...lease, spec: { ...lease.spec, renewTime: microTime(now) } }).pipe(
    Effect.catchIf((error) => hasStatus(409)(error) || hasStatus(404)(error), () => Effect.succeed(null)),
  );
});

/**
 * Claims a free pod of `pool` that runs for `key`, ready or not, as one is ready only once
 * what it serves is readied for it (BindOptions' prepare): each tried in turn, from a random
 * one on, so binders claiming at once mostly try apart, relabelled by an update conditioned
 * on the version read; one another claimed first is passed over, and so is one a container of
 * which ended or started again (restarted). The pod claimed, or null where none was free.
 */
export const claim = Effect.fnUntraced(function*(pool: Pool, key: string): Effect.fn.Return<V1Pod | null, KubeApiError, KubeClient> {
  const kube = yield* KubeClient;
  // A pod that was ever bound is never claimed, whatever its labels came to say since: it
  // serves one binding in its life, as a sandbox released can still reach what it was given.
  const free = ((yield* kube.list("v1", "Pod", pool.namespace, selector(freeLabels(pool)))) as V1Pod[]).filter((pod) =>
    running(pod) && !restarted(pod) && pod.metadata?.labels?.[BINDING_LABEL] === undefined && pod.metadata?.annotations?.[KEY_ANNOTATION] === undefined
  );
  const from = Math.floor(Math.random() * free.length);
  for (let n = 0; n < free.length; n += 1) {
    const pod = free[(from + n) % free.length]!;
    const labels = { ...pod.metadata?.labels };
    delete labels[FREE_LABEL];
    const claimed = yield* kube.replace<V1Pod>({
      ...pod,
      // A listed object's own, as a list's items come without them.
      apiVersion: "v1",
      kind: "Pod",
      metadata: { ...pod.metadata, labels: { ...labels, ...boundLabels(pool, key) }, annotations: { ...pod.metadata?.annotations, ...boundAnnotations(key) } },
    }).pipe(Effect.catchIf((error) => hasStatus(409)(error) || hasStatus(404)(error), () => Effect.succeed(null)));
    if (claimed) return claimed;
  }
  return null;
});

/**
 * The pod bound to `key` in `pool`, serving or not: one not being deleted, where there is one, as the pod of the
 * key's binding before, released, may still be ending, with the key's labels, beside the one bound since; else one
 * being deleted; null where there is none.
 */
export const boundPod = Effect.fnUntraced(function*(pool: Pool, key: string): Effect.fn.Return<V1Pod | null, KubeApiError, KubeClient> {
  const kube = yield* KubeClient;
  const pods = ((yield* kube.list("v1", "Pod", pool.namespace, selector(boundLabels(pool, key)))) as V1Pod[]).filter((pod) => pod.metadata?.annotations?.[KEY_ANNOTATION] === key);
  return pods.find((pod) => !pod.metadata?.deletionTimestamp) ?? pods[0] ?? null;
});

/** Lets the Lease `lease` go, as it is: one changed since, by another binder, is kept (409). */
export const releaseLease = Effect.fnUntraced(function*(lease: BindingLease): Effect.fn.Return<void, KubeApiError, KubeClient> {
  const kube = yield* KubeClient;
  yield* kube.remove("coordination.k8s.io/v1", "Lease", lease.metadata?.namespace ?? "", lease.metadata?.name ?? "", lease.metadata?.resourceVersion);
});

/** How many keys are bound in `namespace`, of every pool there. */
export const boundIn = Effect.fnUntraced(function*(namespace: string): Effect.fn.Return<number, KubeApiError, KubeClient> {
  const kube = yield* KubeClient;
  const leases = (yield* kube.list("coordination.k8s.io/v1", "Lease", namespace, POOL_LABEL)) as BindingLease[];
  return leases.filter(({ spec }) => spec?.holderIdentity).length;
});

/** How many of `pool`'s pods are free and running, none of whose containers ended or started again, and how many of its keys are bound. */
export const counts = Effect.fnUntraced(function*(pool: Pool): Effect.fn.Return<{ readonly free: number; readonly bound: number }, KubeApiError, KubeClient> {
  const kube = yield* KubeClient;
  const free = ((yield* kube.list("v1", "Pod", pool.namespace, selector(freeLabels(pool)))) as V1Pod[]).filter((pod) => running(pod) && !restarted(pod)).length;
  const leases = (yield* kube.list("coordination.k8s.io/v1", "Lease", pool.namespace, `${POOL_LABEL}=${pool.name}`)) as BindingLease[];
  return { free, bound: leases.filter(({ spec }) => spec?.holderIdentity).length };
});

/**
 * Sets `pool`'s bindings right where a binder ended between their steps: a bound pod no Lease
 * of its key names, read again after it, is deleted as it was read, as one claimed by a bind that then gave up; and a Lease naming
 * a pod gone is let go, as it was read, `before` run while it holds still, as what binds may
 * record of it, and the Lease kept where it says it could not, then told of (`letGo`), as a binding whose pod went while it was bound, which
 * what binds may say lost. A pod being deleted is not gone while it is there, as its binder may
 * be saving it as it ends. A binding under way, its pod not yet named, is left to its binder,
 * or to the next to take it over; and so is one being released, whose releaser deletes its pod
 * before its Lease, and tells of its release itself, unless it has stopped renewing it, so a
 * binding released is never told of as lost too; nor is one whose release was through, its
 * pod's end failing after (RELEASED_ANNOTATION), told of as it is let go. And a free pod a container of which ended or
 * started again (restarted), which no bind claims, is deleted as it was read, for its Deployment
 * to make another; one claimed since is left to its binder. What was set right, as names.
 */
export const reconcile = Effect.fnUntraced(function*(
  pool: Pool,
  letGo: (lease: BindingLease) => Effect.Effect<void> = () => Effect.void,
  before: (lease: BindingLease) => Effect.Effect<boolean> = () => Effect.succeed(true),
): Effect.fn.Return<{ readonly pods: string[]; readonly leases: string[]; readonly broken: string[] }, KubeApiError, KubeClient> {
  const kube = yield* KubeClient;
  const leases = (yield* kube.list("coordination.k8s.io/v1", "Lease", pool.namespace, `${POOL_LABEL}=${pool.name},${BINDING_LABEL}`)) as BindingLease[];
  const there = (yield* kube.list("v1", "Pod", pool.namespace, `${POOL_LABEL}=${pool.name},${BINDING_LABEL}`)) as V1Pod[];
  const pods = there.filter(({ metadata }) => !metadata?.deletionTimestamp);
  const held = new Map(leases.map((lease) => [lease.metadata?.labels?.[BINDING_LABEL] ?? "", lease]));
  const running = new Set(there.map(({ metadata }) => metadata?.name ?? ""));
  const orphanOf = (pod: V1Pod, lease: BindingLease | null | undefined): boolean => !lease || (!!lease.spec?.holderIdentity && lease.spec.holderIdentity !== pod.metadata?.name);
  // The Leases were listed before the pods, so a pod bound between the two is none's as listed: its Lease, made before it was its key's, is read again.
  const orphans = yield* Effect.filter(pods.filter((pod) => orphanOf(pod, held.get(pod.metadata?.labels?.[BINDING_LABEL] ?? ""))), (pod) => {
    const key = pod.metadata?.annotations?.[KEY_ANNOTATION];
    return key === undefined ? Effect.succeed(true) : Effect.map(readLease(pool, key), (lease) => orphanOf(pod, lease));
  });
  /** Deletes each of `which` as it was read: whether it did, a changed one left to the next look. */
  const removed = (which: readonly V1Pod[]) => Effect.filter(which, ({ metadata }) =>
    kube.remove("v1", "Pod", pool.namespace, metadata?.name ?? "", metadata?.resourceVersion).pipe(Effect.as(true), Effect.catchIf(hasStatus(409), () => Effect.succeed(false))));
  const now = yield* Clock.currentTimeMillis;
  const released = (lease: BindingLease) => lease.metadata?.annotations?.[RELEASING_ANNOTATION] !== undefined && !stale(lease, BINDING_TIMEOUT_MS, now);
  const gone = leases.filter((lease) => lease.spec?.holderIdentity && !running.has(lease.spec.holderIdentity) && !released(lease));
  const orphaned = yield* removed(orphans);
  // One changed since it was read, as by its binder, is no more this one's to let go, nor to tell of.
  const letGone = yield* Effect.forEach(gone, (lease) =>
    Effect.flatMap(before(lease), (recorded) => (recorded ? releaseLease(lease).pipe(Effect.as(true), Effect.catchIf(hasStatus(409), () => Effect.succeed(false))) : Effect.succeed(false))));
  yield* Effect.forEach(gone.filter((lease, n) => letGone[n] && lease.metadata?.annotations?.[RELEASED_ANNOTATION] === undefined), letGo, { discard: true });
  const free = (yield* kube.list("v1", "Pod", pool.namespace, selector(freeLabels(pool)))) as V1Pod[];
  const broken = free.filter((pod) => !pod.metadata?.deletionTimestamp && restarted(pod) && pod.metadata?.labels?.[BINDING_LABEL] === undefined && pod.metadata?.annotations?.[KEY_ANNOTATION] === undefined);
  const deleted = yield* removed(broken);
  return {
    pods: orphaned.map(({ metadata }) => metadata?.name ?? ""),
    leases: gone.filter((_, n) => letGone[n]).map(({ metadata }) => metadata?.name ?? ""),
    broken: deleted.map(({ metadata }) => metadata?.name ?? ""),
  };
});
